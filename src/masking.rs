// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

use crate::models::{KafkaMessage, PiiMaskingConfig};
use regex::Regex;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::sync::LazyLock;

const DEFAULT_SENSITIVE_FIELDS: &[&str] = &[
    "password",
    "passwd",
    "secret",
    "api_key",
    "apikey",
    "token",
    "access_token",
    "refresh_token",
    "ssn",
    "social_security",
    "credit_card",
    "card_number",
    "cvv",
    "cvc",
    "iban",
    "email",
    "phone",
    "phone_number",
    "mobile",
    "date_of_birth",
    "dob",
    "address",
];

static EMAIL_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\b[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}\b").unwrap());
static SSN_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b\d{3}-\d{2}-\d{4}\b").unwrap());
static CARD_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b(?:\d[ -]*?){13,19}\b").unwrap());
static BEARER_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)Bearer\s+[A-Za-z0-9\-._~+/]+=*").unwrap());

pub fn mask_messages(messages: &mut [KafkaMessage], cfg: &PiiMaskingConfig) {
    if !cfg.enabled {
        return;
    }
    let sensitive: HashSet<String> = if cfg.field_names.is_empty() {
        DEFAULT_SENSITIVE_FIELDS
            .iter()
            .map(|s| s.to_string())
            .collect()
    } else {
        cfg.field_names
            .iter()
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty())
            .collect()
    };

    for msg in messages {
        if let Some(ref mut val) = msg.value {
            if let Ok(mut json) = serde_json::from_str::<Value>(val) {
                mask_json_value(&mut json, &sensitive, &cfg.mode, cfg.mask_common_patterns);
                if let Ok(serialized) = serde_json::to_string(&json) {
                    *val = serialized;
                }
            } else if cfg.mask_common_patterns {
                *val = mask_patterns_in_text(val, &cfg.mode);
            }
        }
        // Clear raw base64 when PII masking is enabled so sensitive data cannot bypass masking via hex/base64 tab
        msg.value_base64 = None;

        for hdr in &mut msg.headers {
            let k_lower = hdr.key.to_lowercase();
            let is_sens_hdr = k_lower.contains("auth")
                || k_lower.contains("token")
                || k_lower.contains("secret")
                || k_lower.contains("cookie")
                || sensitive.contains(&k_lower);
            if is_sens_hdr {
                if let Some(ref mut hv) = hdr.value {
                    *hv = mask_scalar(hv, &cfg.mode);
                }
            } else if cfg.mask_common_patterns {
                if let Some(ref mut hv) = hdr.value {
                    *hv = mask_patterns_in_text(hv, &cfg.mode);
                }
            }
        }
    }
}

fn mask_json_value(
    val: &mut Value,
    sensitive: &HashSet<String>,
    mode: &str,
    mask_patterns: bool,
) {
    match val {
        Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                let kl = k.to_lowercase();
                let key_hit = sensitive.contains(&kl)
                    || sensitive.iter().any(|s| kl.contains(s.as_str()));
                if key_hit {
                    mask_leaf_value(v, mode);
                } else {
                    mask_json_value(v, sensitive, mode, mask_patterns);
                }
            }
        }
        Value::Array(arr) => {
            for item in arr.iter_mut() {
                mask_json_value(item, sensitive, mode, mask_patterns);
            }
        }
        Value::String(s) if mask_patterns => {
            *s = mask_patterns_in_text(s, mode);
        }
        _ => {}
    }
}

fn mask_leaf_value(v: &mut Value, mode: &str) {
    match v {
        Value::Null => {}
        Value::String(s) => *s = mask_scalar(s, mode),
        other => {
            let s = other.to_string();
            *other = Value::String(mask_scalar(&s, mode));
        }
    }
}

fn mask_patterns_in_text(input: &str, mode: &str) -> String {
    let s1 = EMAIL_RE.replace_all(input, |caps: &regex::Captures| {
        mask_email(&caps[0], mode)
    });
    let s2 = SSN_RE.replace_all(&s1, |caps: &regex::Captures| mask_scalar(&caps[0], mode));
    let s3 = BEARER_RE.replace_all(&s2, |caps: &regex::Captures| {
        format!("Bearer {}", mask_scalar(&caps[0], mode))
    });
    let s4 = CARD_RE.replace_all(&s3, |caps: &regex::Captures| {
        let digits: String = caps[0].chars().filter(|c| c.is_ascii_digit()).collect();
        if digits.len() >= 13 && digits.len() <= 19 {
            mask_scalar(&caps[0], mode)
        } else {
            caps[0].to_string()
        }
    });
    s4.into_owned()
}

fn mask_email(email: &str, mode: &str) -> String {
    match mode {
        "redact" => "[REDACTED]".to_string(),
        "hash" => short_hash(email),
        _ => {
            if let Some((local, domain)) = email.split_once('@') {
                let first = local.chars().next().unwrap_or('*');
                format!("{first}***@{domain}")
            } else {
                "***".to_string()
            }
        }
    }
}

fn mask_scalar(raw: &str, mode: &str) -> String {
    match mode {
        "redact" => "[REDACTED]".to_string(),
        "hash" => short_hash(raw),
        _ => {
            let chars: Vec<char> = raw.chars().collect();
            if chars.len() <= 4 {
                "****".to_string()
            } else {
                let tail: String = chars[chars.len() - 4..].iter().collect();
                format!("****{tail}")
            }
        }
    }
}

fn short_hash(raw: &str) -> String {
    let digest = hex::encode(Sha256::digest(raw.as_bytes()));
    format!("sha256:{}", &digest[..12])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::MessageHeader;

    #[test]
    fn test_pii_masking_json_and_patterns() {
        let mut msgs = vec![KafkaMessage {
            topic: "users".into(),
            partition: 0,
            offset: 1,
            timestamp_ms: 0,
            key: Some("u1".into()),
            key_base64: None,
            value: Some(
                r#"{"user":"alice","email":"alice@corp.com","ssn":"123-45-6789","note":"contact bob@test.io"}"#
                    .into(),
            ),
            value_base64: Some("c2VjcmV0".into()),
            value_format: "json".into(),
            schema_id: None,
            headers: vec![MessageHeader {
                key: "Authorization".into(),
                value: Some("Bearer supersecrettoken123".into()),
            }],
            size_bytes: 50,
        }];
        let cfg = PiiMaskingConfig {
            enabled: true,
            field_names: vec![],
            mode: "partial".into(),
            mask_common_patterns: true,
        };
        mask_messages(&mut msgs, &cfg);
        let val = msgs[0].value.as_ref().unwrap();
        assert!(!val.contains("alice@corp.com"));
        assert!(!val.contains("123-45-6789"));
        assert!(!val.contains("bob@test.io"));
        assert!(val.contains("b***@test.io"));
        assert!(msgs[0].value_base64.is_none());
        assert!(!msgs[0].headers[0].value.as_ref().unwrap().contains("supersecret"));
    }
}
