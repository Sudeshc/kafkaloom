// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

use crate::error::{AppError, AppResult};
use crate::models::{SaslConfig, SaslMechanism};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use chrono::Utc;
use hmac::{Hmac, Mac};
use pbkdf2::pbkdf2_hmac;
use rand::RngCore;
use sha2::{Digest, Sha256, Sha512};
use std::collections::BTreeMap;

type HmacSha256 = Hmac<Sha256>;
type HmacSha512 = Hmac<Sha512>;

pub fn mechanism_wire_name(mech: &SaslMechanism) -> Option<&'static str> {
    match mech {
        SaslMechanism::None => None,
        SaslMechanism::Plain => Some("PLAIN"),
        SaslMechanism::ScramSha256 => Some("SCRAM-SHA-256"),
        SaslMechanism::ScramSha512 => Some("SCRAM-SHA-512"),
        SaslMechanism::OauthBearer => Some("OAUTHBEARER"),
        SaslMechanism::AwsMskIam => Some("AWS_MSK_IAM"),
    }
}

/// Build SASL PLAIN initial response: `\0username\0password`
pub fn build_plain_payload(cfg: &SaslConfig) -> AppResult<Vec<u8>> {
    let user = cfg.username.as_deref().unwrap_or_default();
    let pass = cfg.password.as_deref().unwrap_or_default();
    let mut buf = Vec::with_capacity(user.len() + pass.len() + 2);
    buf.push(0);
    buf.extend_from_slice(user.as_bytes());
    buf.push(0);
    buf.extend_from_slice(pass.as_bytes());
    Ok(buf)
}

/// Fetch or use static OAUTHBEARER token and wrap in RFC 7628 GS2 header frame.
pub async fn build_oauthbearer_payload(cfg: &SaslConfig) -> AppResult<Vec<u8>> {
    let token = if let Some(static_tok) = cfg
        .oauth_static_token
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        static_tok.trim().to_string()
    } else {
        let token_url = cfg
            .oauth_token_url
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                AppError::Auth(
                    "OAUTHBEARER requires either oauth_static_token or oauth_token_url".into(),
                )
            })?;
        let client_id = cfg
            .oauth_client_id
            .as_deref()
            .ok_or_else(|| AppError::Auth("OAUTHBEARER requires oauth_client_id".into()))?;
        let client_secret = cfg
            .oauth_client_secret
            .as_deref()
            .ok_or_else(|| AppError::Auth("OAUTHBEARER requires oauth_client_secret".into()))?;

        let mut form = vec![
            ("grant_type", "client_credentials"),
            ("client_id", client_id),
            ("client_secret", client_secret),
        ];
        if let Some(scope) = cfg.oauth_scope.as_deref().filter(|s| !s.trim().is_empty()) {
            form.push(("scope", scope));
        }

        let http = reqwest::Client::new();
        let resp = http
            .post(token_url)
            .form(&form)
            .send()
            .await
            .map_err(|e| AppError::Auth(format!("OIDC token request failed: {e}")))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(AppError::Auth(format!(
                "OIDC token endpoint returned {status}: {text}"
            )));
        }

        let json: serde_json::Value = resp
            .json()
            .await
            .map_err(|e| AppError::Auth(format!("Invalid OIDC JSON response: {e}")))?;
        json.get("access_token")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .ok_or_else(|| AppError::Auth("OIDC response missing access_token".into()))?
    };

    // RFC 7628: n,,\x01auth=Bearer <token>\x01\x01
    Ok(format!("n,,\x01auth=Bearer {token}\x01\x01").into_bytes())
}

/// Native AWS_MSK_IAM SASL payload generator using AWS SigV4.
/// Conforms to the aws-msk-iam-auth specification (`2020_10_22`).
pub fn build_aws_msk_iam_payload(cfg: &SaslConfig, broker_host: &str) -> AppResult<Vec<u8>> {
    let access_key = cfg
        .aws_access_key_id
        .clone()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| std::env::var("AWS_ACCESS_KEY_ID").ok())
        .ok_or_else(|| {
            AppError::Auth(
                "AWS_MSK_IAM requires aws_access_key_id (or AWS_ACCESS_KEY_ID env var)".into(),
            )
        })?;

    let secret_key = cfg
        .aws_secret_access_key
        .clone()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| std::env::var("AWS_SECRET_ACCESS_KEY").ok())
        .ok_or_else(|| {
            AppError::Auth(
                "AWS_MSK_IAM requires aws_secret_access_key (or AWS_SECRET_ACCESS_KEY env var)"
                    .into(),
            )
        })?;

    let session_token = cfg
        .aws_session_token
        .clone()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| std::env::var("AWS_SESSION_TOKEN").ok());

    let region = cfg
        .aws_region
        .clone()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| std::env::var("AWS_REGION").ok())
        .or_else(|| std::env::var("AWS_DEFAULT_REGION").ok())
        .or_else(|| infer_aws_region_from_host(broker_host))
        .unwrap_or_else(|| "us-east-1".to_string());

    let now = Utc::now();
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = now.format("%Y%m%d").to_string();
    let service = "kafka-cluster";
    let credential_scope = format!("{date_stamp}/{region}/{service}/aws4_request");
    let credential = format!("{access_key}/{credential_scope}");
    let signed_headers = "host";
    let expires = "900";

    let mut query_params: BTreeMap<&str, String> = BTreeMap::new();
    query_params.insert("Action", "kafka-cluster:Connect".to_string());
    query_params.insert("X-Amz-Algorithm", "AWS4-HMAC-SHA256".to_string());
    query_params.insert("X-Amz-Credential", credential.clone());
    query_params.insert("X-Amz-Date", amz_date.clone());
    query_params.insert("X-Amz-Expires", expires.to_string());
    if let Some(ref tok) = session_token {
        query_params.insert("X-Amz-Security-Token", tok.clone());
    }
    query_params.insert("X-Amz-SignedHeaders", signed_headers.to_string());

    let canonical_query = query_params
        .iter()
        .map(|(k, v)| format!("{}={}", aws_uri_encode(k), aws_uri_encode(v)))
        .collect::<Vec<_>>()
        .join("&");

    let host_lower = broker_host.to_lowercase();
    let canonical_headers = format!("host:{host_lower}\n");
    let payload_hash = hex::encode(Sha256::digest(b""));
    let canonical_request =
        format!("GET\n/\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}");

    let canonical_request_hash = hex::encode(Sha256::digest(canonical_request.as_bytes()));
    let string_to_sign =
        format!("AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{canonical_request_hash}");

    let k_date = hmac_sha256(format!("AWS4{secret_key}").as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    let mut payload = serde_json::Map::new();
    payload.insert("version".into(), serde_json::Value::String("2020_10_22".into()));
    payload.insert("host".into(), serde_json::Value::String(host_lower));
    payload.insert(
        "user-agent".into(),
        serde_json::Value::String("kafkaloom/0.1.0".into()),
    );
    payload.insert(
        "action".into(),
        serde_json::Value::String("kafka-cluster:Connect".into()),
    );
    payload.insert(
        "x-amz-algorithm".into(),
        serde_json::Value::String("AWS4-HMAC-SHA256".into()),
    );
    payload.insert(
        "x-amz-credential".into(),
        serde_json::Value::String(credential),
    );
    payload.insert("x-amz-date".into(), serde_json::Value::String(amz_date));
    payload.insert(
        "x-amz-signedheaders".into(),
        serde_json::Value::String(signed_headers.into()),
    );
    payload.insert(
        "x-amz-expires".into(),
        serde_json::Value::String(expires.into()),
    );
    payload.insert(
        "x-amz-signature".into(),
        serde_json::Value::String(signature),
    );
    if let Some(tok) = session_token {
        payload.insert(
            "x-amz-security-token".into(),
            serde_json::Value::String(tok),
        );
    }

    serde_json::to_vec(&serde_json::Value::Object(payload))
        .map_err(|e| AppError::Auth(format!("Failed to serialize AWS_MSK_IAM payload: {e}")))
}

fn infer_aws_region_from_host(host: &str) -> Option<String> {
    // e.g. b-1.cluster.abc.c2.kafka.us-east-1.amazonaws.com
    let parts: Vec<&str> = host.split('.').collect();
    for window in parts.windows(2) {
        if window[0] == "kafka" {
            return Some(window[1].to_string());
        }
    }
    None
}

fn aws_uri_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => {
                out.push_str(&format!("%{:02X}", b));
            }
        }
    }
    out
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts any key size");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn hmac_sha512(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha512::new_from_slice(key).expect("HMAC accepts any key size");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

// ---------------------------------------------------------------------------
// SCRAM-SHA-256 / SCRAM-SHA-512 Client (RFC 5802)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
pub enum ScramAlg {
    Sha256,
    Sha512,
}

pub struct ScramClient {
    alg: ScramAlg,
    password: String,
    client_nonce: String,
    client_first_bare: String,
    expected_server_sig: Option<Vec<u8>>,
}

impl ScramClient {
    pub fn new(alg: ScramAlg, username: &str, password: &str) -> Self {
        let mut nonce_bytes = [0u8; 24];
        rand::rng().fill_bytes(&mut nonce_bytes);
        let client_nonce = B64.encode(nonce_bytes);
        let escaped_user = username.replace('=', "=3D").replace(',', "=2C");
        let client_first_bare = format!("n={escaped_user},r={client_nonce}");
        Self {
            alg,
            password: password.to_string(),
            client_nonce,
            client_first_bare,
            expected_server_sig: None,
        }
    }

    pub fn client_first_message(&self) -> Vec<u8> {
        format!("n,,{}", self.client_first_bare).into_bytes()
    }

    pub fn process_server_first(&mut self, server_first_bytes: &[u8]) -> AppResult<Vec<u8>> {
        let server_first = std::str::from_utf8(server_first_bytes)
            .map_err(|_| AppError::Auth("Invalid UTF-8 in SCRAM server-first message".into()))?;

        let mut server_nonce = None;
        let mut salt_b64 = None;
        let mut iterations = None;

        for part in server_first.split(',') {
            if let Some(val) = part.strip_prefix("r=") {
                server_nonce = Some(val.to_string());
            } else if let Some(val) = part.strip_prefix("s=") {
                salt_b64 = Some(val.to_string());
            } else if let Some(val) = part.strip_prefix("i=") {
                iterations = val.parse::<u32>().ok();
            }
        }

        let server_nonce = server_nonce
            .ok_or_else(|| AppError::Auth("SCRAM server-first missing nonce (r=)".into()))?;
        if !server_nonce.starts_with(&self.client_nonce) {
            return Err(AppError::Auth(
                "SCRAM server nonce does not begin with client nonce".into(),
            ));
        }

        let salt = B64
            .decode(
                salt_b64
                    .ok_or_else(|| AppError::Auth("SCRAM server-first missing salt (s=)".into()))?,
            )
            .map_err(|e| AppError::Auth(format!("Invalid base64 SCRAM salt: {e}")))?;

        let iterations = iterations
            .filter(|&i| i > 0)
            .ok_or_else(|| AppError::Auth("SCRAM server-first missing/invalid iterations".into()))?;

        let channel_binding = B64.encode(b"n,,");
        let client_final_without_proof = format!("c={channel_binding},r={server_nonce}");
        let auth_message = format!(
            "{},{},{}",
            self.client_first_bare, server_first, client_final_without_proof
        );

        let (client_proof, server_signature) = match self.alg {
            ScramAlg::Sha256 => {
                let mut salted = [0u8; 32];
                pbkdf2_hmac::<Sha256>(self.password.as_bytes(), &salt, iterations, &mut salted);
                let client_key = hmac_sha256(&salted, b"Client Key");
                let stored_key = Sha256::digest(&client_key);
                let client_sig = hmac_sha256(&stored_key, auth_message.as_bytes());
                let proof: Vec<u8> = client_key
                    .iter()
                    .zip(client_sig.iter())
                    .map(|(a, b)| a ^ b)
                    .collect();
                let server_key = hmac_sha256(&salted, b"Server Key");
                let server_sig = hmac_sha256(&server_key, auth_message.as_bytes());
                (proof, server_sig)
            }
            ScramAlg::Sha512 => {
                let mut salted = [0u8; 64];
                pbkdf2_hmac::<Sha512>(self.password.as_bytes(), &salt, iterations, &mut salted);
                let client_key = hmac_sha512(&salted, b"Client Key");
                let stored_key = Sha512::digest(&client_key);
                let client_sig = hmac_sha512(&stored_key, auth_message.as_bytes());
                let proof: Vec<u8> = client_key
                    .iter()
                    .zip(client_sig.iter())
                    .map(|(a, b)| a ^ b)
                    .collect();
                let server_key = hmac_sha512(&salted, b"Server Key");
                let server_sig = hmac_sha512(&server_key, auth_message.as_bytes());
                (proof, server_sig)
            }
        };

        self.expected_server_sig = Some(server_signature);
        let proof_b64 = B64.encode(client_proof);
        Ok(format!("{client_final_without_proof},p={proof_b64}").into_bytes())
    }

    pub fn verify_server_final(&self, server_final_bytes: &[u8]) -> AppResult<()> {
        let server_final = std::str::from_utf8(server_final_bytes)
            .map_err(|_| AppError::Auth("Invalid UTF-8 in SCRAM server-final".into()))?;
        if let Some(err) = server_final.strip_prefix("e=") {
            return Err(AppError::Auth(format!("SCRAM server error: {err}")));
        }
        let verifier_b64 = server_final
            .split(',')
            .find_map(|p| p.strip_prefix("v="))
            .ok_or_else(|| AppError::Auth("SCRAM server-final missing verifier (v=)".into()))?;
        let verifier = B64
            .decode(verifier_b64)
            .map_err(|e| AppError::Auth(format!("Invalid base64 server verifier: {e}")))?;
        if self.expected_server_sig.as_deref() != Some(verifier.as_slice()) {
            return Err(AppError::Auth("SCRAM server signature verification failed".into()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_plain_payload() {
        let cfg = SaslConfig {
            mechanism: SaslMechanism::Plain,
            username: Some("alice".into()),
            password: Some("secret".into()),
            ..Default::default()
        };
        assert_eq!(build_plain_payload(&cfg).unwrap(), b"\0alice\0secret");
    }

    #[test]
    fn test_aws_msk_iam_payload_format() {
        let cfg = SaslConfig {
            mechanism: SaslMechanism::AwsMskIam,
            aws_region: Some("us-east-1".into()),
            aws_access_key_id: Some("AKIAIOSFODNN7EXAMPLE".into()),
            aws_secret_access_key: Some("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
            ..Default::default()
        };
        let bytes =
            build_aws_msk_iam_payload(&cfg, "b-1.demo.abc.c2.kafka.us-east-1.amazonaws.com")
                .unwrap();
        let val: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(val["version"], "2020_10_22");
        assert_eq!(val["action"], "kafka-cluster:Connect");
        assert_eq!(val["x-amz-algorithm"], "AWS4-HMAC-SHA256");
        assert!(val["x-amz-signature"].as_str().unwrap().len() == 64);
    }
}
