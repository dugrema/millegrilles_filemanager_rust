use std::collections::{HashMap, HashSet};
use millegrilles_common_rust::common_messages::RequeteDechiffrage;
use millegrilles_common_rust::constantes::{Securite, COMMANDE_AJOUTER_CLE_DOMAINES, DOMAINE_NOM_MAITREDESCLES, MAITREDESCLES_REQUETE_DECHIFFRAGE_V2};
use millegrilles_common_rust::error::Error as CommonError;
use millegrilles_common_rust::generateur_messages::RoutageMessageAction;
use millegrilles_common_rust::millegrilles_cryptographie::messages_structs::{MessageKind, MessageMilleGrillesOwned};
use millegrilles_common_rust::v3::{FormatService, MessagingService};
use millegrilles_common_rust::v3::models::DecryptedKey;
use millegrilles_common_rust::bson::doc;
use millegrilles_common_rust::millegrilles_cryptographie::chiffrage::FormatChiffrage;
use millegrilles_common_rust::millegrilles_cryptographie::chiffrage_cles::CleSecreteSerialisee;
use millegrilles_common_rust::millegrilles_cryptographie::x509::EnveloppeCertificat;
use millegrilles_common_rust::mongo_dao::MongoDaoTyped;
use millegrilles_common_rust::serde_json;
use millegrilles_common_rust::tokio_stream::StreamExt;
use millegrilles_common_rust::tracing::{debug, warn};
use millegrilles_common_rust::v3::facades::message_outbound::MessageOutboundFacade;
use millegrilles_common_rust::v3::models::ErrorMessage;
use millegrilles_common_rust::v3::impls::rabbitmq_consumer::DeliveryInfo;
use serde::Serialize;
use crate::constants::DOMAIN_NAME;
use crate::external::mongo::*;
use crate::external::mongo_struct::{MediaOwnedRow, NodeFichierVersionOwned};

/// structfix D-033: `ResponseRequestDechiffrageV2Cle` et `CleSecreteSerialisee`
/// ont convergé en une seule struct — la conversion est désormais une
/// identification (`DecryptedKey.key`). La signature est retirée du fil
/// (obsolete): les cles sont identifiées par leur `keyId`.
pub fn convert_decrypted_key_into_v2(key: DecryptedKey) -> Result<CleSecreteSerialisee, CommonError> {
    Ok(key.key)
}

pub fn convert_decrypted_key_vec_into_v2(keys: Vec<DecryptedKey>) -> Result<Vec<CleSecreteSerialisee>, CommonError> {
    let mut converted_keys = Vec::with_capacity(keys.len());
    for key in keys {
        converted_keys.push(convert_decrypted_key_into_v2(key)?);
    }
    Ok(converted_keys)
}

/// Relays the key message to the keymaster. Does not change/sign/verify the message.
/// Raise error if keymaster reports failure.
pub async fn relay_attached_key(
    messaging: &dyn MessagingService,
    key_message: MessageMilleGrillesOwned
) -> Result<(), CommonError> {
    let routing = RoutageMessageAction::builder(
        DOMAINE_NOM_MAITREDESCLES, COMMANDE_AJOUTER_CLE_DOMAINES, vec![Securite::L1Public])
        .correlation_id(&key_message.id)
        .timeout_blocking(5_000)
        .build();
    let result = messaging.send(key_message.try_into()?, routing).await?;
    match result.is_err()? {
        (true, e) => Err(CommonError::String(format!("Error saving key: {:?}", e))),
        (false, _) => Ok(())
    }
}

pub async fn allow_key_decryption(
    messaging: &dyn MessagingService,
    format: &dyn FormatService,
    outbound: &MessageOutboundFacade,
    key_ids: Vec<String>,
    delivery_info: DeliveryInfo,
    certificate: &EnveloppeCertificat
) -> Result<(), CommonError> {

    // structfix fail-fast (equivalent cote client de la gate WS-2 / D-029): le
    // certificat de rechiffrage doit porter l'extension X-Key — KeyMaster (mode
    // V2-only) repond 401 (KeyDecryptionRefused) sinon. Rejeter localement avec
    // 401 au lieu de relayer (pas de round-trip inutile, message identique a la
    // gate KeyMaster). Le job de conversion reste a l'etat courant — comportement
    // identique a un 401 renvoye par KeyMaster.
    if certificate.get_x_key()?.is_none() {
        warn!("allow_key_decryption: certificat de rechiffrage sans extension X-Key — rejection 401");
        outbound.respond(delivery_info.clone(), ErrorMessage::err_code(401, "Access denied: X-Key required")).await?;
        return Ok(());
    }

    // let cle_id = inner.cle_id;
    // structfix D-033: RequeteDechiffrage unifie — `cle_ids` → `keyIds`;
    // champs `liste_hachage_bytes`/`inclure_signature` supprimes (obsolete).
    let request = RequeteDechiffrage {
        domaine: DOMAIN_NAME.to_string(),
        key_ids: Some(key_ids),
        certificat_rechiffrage: Some(certificate.chaine_pem()?),
    };

    // Extract reply information, keymaster will reply directly
    let reply_properties = &delivery_info.properties;
    let (reply_to, correlation_id) = match (reply_properties.reply_to(), reply_properties.correlation_id()) {
        (Some(reply_to), Some(correlation_id)) => (reply_to.to_string(), correlation_id.to_string()),
        _ => return Err(CommonError::Str("Missing reply information"))
    };

    let routing = RoutageMessageAction::builder(
        DOMAINE_NOM_MAITREDESCLES,
        MAITREDESCLES_REQUETE_DECHIFFRAGE_V2,
        vec![Securite::L3Protege]
    )
        .reply_to(reply_to)
        .correlation_id(correlation_id)
        .blocking(false)
        .build();

    // The response is handled by KeyMaster. Emit a request (do not wait for response)
    let value = serde_json::to_value(request)?;
    let (response, _id) = format.build_action_message(
        MessageKind::Requete, &routing, value)?;

    messaging.emit(response, Some(routing)).await
}

#[derive(Serialize)]
pub struct FileDecryptionInformation {
    fuuid: String,
    decryption: CleSecreteSerialisee,
    filesize: u64,
    mimetype: String,
}

pub async fn fetch_decryption_information<M>(
    mongo: &M,
    outbound: &MessageOutboundFacade,
    user_id: &str,
    fuuids: &Vec<String>,
) -> Result<HashMap<String, FileDecryptionInformation>, CommonError> where M: MongoDaoTyped {
    // Start by fetching all decryption info for the matching fuuids. Some may be in the media table.

    let mut response_map = HashMap::with_capacity(fuuids.len());
    let mut media_fuuids = Vec::new();  // List of video fuuids, need to look-up in media collection

    // Build map of fuuids with their key, inject decryption information in keys (nonce, format).
    let collection_versions = mongo.get_collection_typed::<NodeFichierVersionOwned>(NOM_COLLECTION_VERSIONS)?;
    let filter = doc! { CHAMP_FUUIDS_RECLAMES: { "$in": fuuids } };
    let mut cursor = collection_versions.find(filter).await?;
    while let Some(row) = cursor.next().await {
        let row = row?;

        if fuuids.contains(&row.fuuid) {
            // Information is being requested for the original, create an entry
            response_map.insert(
                row.fuuid.clone(),
                FileDecryptionInformation {
                    fuuid: row.fuuid.clone(),
                    decryption: CleSecreteSerialisee {
                        // structfix D-033: `cle_secrete_base64` → `secret_base64`,
                        // `cle_id` → `keyId` (valeurs legacy V1 conservées, A1).
                        secret_base64: Default::default(), // Placeholder
                        keyId: match row.cle_id {
                            Some(inner) => Some(inner.as_str().try_into().map_err(|_| CommonError::Str("Error mapping key_id to 128 chars"))?),
                            None => Some(row.fuuid.as_str().try_into().map_err(|_| CommonError::Str("Error mapping key_id to 128 chars"))?),  // Old key type
                        },
                        format: row.format,
                        nonce: match row.nonce { Some(inner) => Some(inner.as_str().try_into().map_err(|_| CommonError::Str("Error mapping nonce to 64 chars"))?), None => None },
                        verification: match row.verification { Some(inner) => Some(inner.as_str().try_into().map_err(|_| CommonError::Str("Error mapping nonce to 128 chars"))?), None => None },
                    },
                    filesize: row.taille,
                    mimetype: row.mimetype,
                }
            );
        }

        if row.flag_media == Some(VALUE_MEDIA_VIDEO.to_string()) {
            // Also check the media table for transcoded versions of this video
            media_fuuids.push(row.fuuid.clone());
        }
    }

    // Only look-up the media table when necessary (e.g. keys are missing and there are media fuuids)
    if response_map.len() < fuuids.len() && ! media_fuuids.is_empty() {
        debug!("Loading information for fuuids with video: {:?}", media_fuuids);
        let filter = doc!{
            FIELD_FUUID: { "$in": &media_fuuids },
            FIELD_USER_ID: user_id
        };
        let collection_media = mongo.get_collection_typed::<MediaOwnedRow>(NOM_COLLECTION_MEDIA)?;
        let mut cursor = collection_media.find(filter).await?;
        while let Some(row) = cursor.next().await {
            let row = row?;

            // Only check videos, the other types of media (images, audio) are not supported.
            if let Some(video) = row.video {
                for video_item in video.values() {
                    if fuuids.contains(&video_item.fuuid_video) {
                        let format: Option<FormatChiffrage> = match video_item.format.as_ref() {
                            Some(inner) => Some(inner.as_str().try_into().map_err(|_| CommonError::Str("Error mapping encryption format"))?),
                            None => Some(FormatChiffrage::MGS4)  // Legacy support
                        };

                        response_map.insert(
                            video_item.fuuid_video.clone(),
                            FileDecryptionInformation {
                                fuuid: video_item.fuuid_video.clone(),
                                decryption: CleSecreteSerialisee {
                                    secret_base64: Default::default(), // Placeholder
                                    keyId: match video_item.cle_id.as_ref() {
                                        Some(inner) => Some(inner.as_str().try_into().map_err(|_| CommonError::Str("Error mapping key_id to 128 chars"))?),
                                        None => Some(row.fuuid.as_str().try_into().map_err(|_| CommonError::Str("Error mapping key_id to 128 chars"))?),  // Old key type
                                    },
                                    format,
                                    nonce: match video_item.nonce.as_ref() {
                                        Some(inner) => Some(inner.as_str().try_into().map_err(|_| CommonError::Str("Error mapping nonce to 64 chars"))?),
                                        None => match video_item.header.as_ref() {
                                            Some(inner) => {
                                                // Legacy support - the header has the "m" multibase base64 marker, remove it
                                                let nonce = &inner[1..];
                                                Some(nonce.try_into().map_err(|_| CommonError::Str("Error mapping nonce to 64 chars"))?)
                                            },
                                            None => return Err(CommonError::Str("Missing nonce/header decryption information for video"))
                                        }
                                    },
                                    verification: None,
                                },
                                filesize: video_item.taille_fichier,
                                mimetype: video_item.mimetype.clone(),
                            }
                        );
                    }
                }
            }
        }
    }

    if response_map.len() < fuuids.len() {
        debug!("Missing fuuids from decryption request.\nRequested: {:?}\nFound: {:?}", fuuids, response_map.keys());
        return Err(CommonError::Str("Unable to find all requested files"))
    }

    // Make a deduped list of key_ids
    let mut key_ids = HashSet::with_capacity(fuuids.len());
    for value in response_map.values() {
        if let Some(key_id) = value.decryption.keyId.as_ref() {
            key_ids.insert(key_id.to_string());
        }
    }

    // Retrieve decryption keys
    // structfix D-033: get_keys(domain, key_ids) — parametre `inclure_signature` supprime.
    let keys = outbound.get_keys(DOMAIN_NAME, key_ids.into_iter().collect()).await?;

    // Create map of response keys, by keyId.
    let mut decrypted_key_map = HashMap::with_capacity(keys.len());
    for key in keys {
        if let Some(key_id) = key.key.keyId.as_ref() {
            decrypted_key_map.insert(key_id.clone(), key);
        }
    }

    // Inject decrypted keys to matching key_ids in the map
    for value in response_map.values_mut() {
        if let Some(key_id) = value.decryption.keyId.as_ref() {
            match decrypted_key_map.get(key_id) {
                Some(key) => {
                    value.decryption.secret_base64 = key.key.secret_base64.clone();
                    // Legacy format, copy over key information
                    if value.decryption.nonce.is_none() {
                        value.decryption.nonce = key.key.nonce.clone();
                    }
                    if value.decryption.format.is_none() {
                        value.decryption.format = key.key.format.clone();
                    }
                },
                None => return Err(CommonError::Str("Missing decryption information from keymaster response"))
            }
        }
    }

    Ok(response_map)
}
