// Copyright (c) 2026 Sudesh
// SPDX-License-Identifier: MIT

use crate::error::{AppError, AppResult};
use crate::kafka::auth::{
    ScramAlg, ScramClient, build_aws_msk_iam_payload, build_oauthbearer_payload,
    build_plain_payload, mechanism_wire_name,
};
use crate::models::{ClusterProfile, SaslMechanism, SecurityProtocol, TlsConfig};
use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, ApiVersionsResponse, RequestHeader, ResponseHeader,
    SaslAuthenticateRequest, SaslAuthenticateResponse, SaslHandshakeRequest, SaslHandshakeResponse,
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use kafka_protocol::ResponseError;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, Error as RustlsError, RootCertStore, SignatureScheme};
use std::collections::HashMap;
use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;

trait AsyncStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncStream for T {}

pub struct BrokerConn {
    stream: Box<dyn AsyncStream>,
    correlation_id: i32,
    timeout: Duration,
    pub host: String,
    pub port: u16,
    pub api_versions: HashMap<i16, (i16, i16)>,
}

impl BrokerConn {
    pub async fn connect(profile: &ClusterProfile, host: &str, port: u16) -> AppResult<Self> {
        let req_timeout = Duration::from_millis(profile.request_timeout_ms.max(1_000));
        let addr = format!("{host}:{port}");
        let tcp = timeout(req_timeout, TcpStream::connect(&addr))
            .await
            .map_err(|_| AppError::Kafka(format!("Connection timed out to {addr}")))?
            .map_err(|e| AppError::Kafka(format!("Failed to connect to {addr}: {e}")))?;

        let _ = tcp.set_nodelay(true);

        let use_tls = matches!(
            profile.security_protocol,
            SecurityProtocol::Ssl | SecurityProtocol::SaslSsl
        ) || profile.tls.enabled;

        let stream: Box<dyn AsyncStream> = if use_tls {
            let tls_config = build_tls_config(&profile.tls)?;
            let connector = TlsConnector::from(Arc::new(tls_config));
            let sni_host = profile
                .tls
                .server_name_override
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(host);
            let server_name = ServerName::try_from(sni_host.to_string())
                .map_err(|_| AppError::Auth(format!("Invalid TLS SNI hostname '{sni_host}'")))?;
            let tls_stream = timeout(req_timeout, connector.connect(server_name, tcp))
                .await
                .map_err(|_| AppError::Auth(format!("TLS handshake timed out with {addr}")))?
                .map_err(|e| AppError::Auth(format!("TLS handshake failed with {addr}: {e}")))?;
            Box::new(tls_stream)
        } else {
            Box::new(tcp)
        };

        let mut conn = Self {
            stream,
            correlation_id: 1,
            timeout: req_timeout,
            host: host.to_string(),
            port,
            api_versions: HashMap::new(),
        };

        // 1. Negotiate ApiVersions (required before SASL in modern Kafka and tells us supported versions)
        conn.negotiate_api_versions().await?;

        // 2. Perform SASL authentication if configured
        let use_sasl = matches!(
            profile.security_protocol,
            SecurityProtocol::SaslPlaintext | SecurityProtocol::SaslSsl
        ) && !matches!(profile.sasl.mechanism, SaslMechanism::None);

        if use_sasl {
            conn.authenticate_sasl(profile).await?;
        }

        Ok(conn)
    }

    async fn negotiate_api_versions(&mut self) -> AppResult<()> {
        let mut req = ApiVersionsRequest::default();
        req.client_software_name = StrBytes::from_static_str("kafkaloom");
        req.client_software_version = StrBytes::from_static_str(env!("CARGO_PKG_VERSION"));

        // Try ApiVersions v3 first; if broker returns UNSUPPORTED_VERSION (35), fall back to v0.
        let resp = match self.send_api_versions(3, &req).await {
            Ok(r) if r.error_code == 0 => r,
            Ok(r) if r.error_code == ResponseError::UnsupportedVersion.code() => {
                self.send_api_versions(0, &ApiVersionsRequest::default())
                    .await?
            }
            Ok(r) => {
                return Err(AppError::Kafka(format!(
                    "ApiVersions returned error code {}",
                    r.error_code
                )));
            }
            Err(_) => {
                self.send_api_versions(0, &ApiVersionsRequest::default())
                    .await?
            }
        };

        if resp.error_code != 0 {
            return Err(AppError::Kafka(format!(
                "ApiVersions failed with error code {}",
                resp.error_code
            )));
        }

        self.api_versions.clear();
        for api in resp.api_keys {
            self.api_versions
                .insert(api.api_key, (api.min_version, api.max_version));
        }
        Ok(())
    }

    async fn send_api_versions(
        &mut self,
        version: i16,
        req: &ApiVersionsRequest,
    ) -> AppResult<ApiVersionsResponse> {
        let corr_id = self.next_correlation_id();
        let mut header = RequestHeader::default();
        header.request_api_key = ApiKey::ApiVersions as i16;
        header.request_api_version = version;
        header.correlation_id = corr_id;
        header.client_id = Some(StrBytes::from_static_str("kafkaloom"));

        let req_header_ver = ApiVersionsRequest::header_version(version);
        let mut payload = BytesMut::new();
        header
            .encode(&mut payload, req_header_ver)
            .map_err(|e| AppError::Kafka(format!("Encode ApiVersions header failed: {e}")))?;
        req.encode(&mut payload, version)
            .map_err(|e| AppError::Kafka(format!("Encode ApiVersions body failed: {e}")))?;

        let mut resp_buf = self.exchange_raw(&payload).await?;
        // Per Kafka protocol spec (KIP-511), ApiVersionsResponse ALWAYS uses response header v0!
        let resp_header = ResponseHeader::decode(&mut resp_buf, 0)
            .map_err(|e| AppError::Kafka(format!("Decode ApiVersions response header failed: {e}")))?;
        if resp_header.correlation_id != corr_id {
            return Err(AppError::Kafka(format!(
                "Correlation ID mismatch: expected {corr_id}, got {}",
                resp_header.correlation_id
            )));
        }
        ApiVersionsResponse::decode(&mut resp_buf, version)
            .map_err(|e| AppError::Kafka(format!("Decode ApiVersions response failed: {e}")))
    }

    async fn authenticate_sasl(&mut self, profile: &ClusterProfile) -> AppResult<()> {
        let mech_name = mechanism_wire_name(&profile.sasl.mechanism)
            .ok_or_else(|| AppError::Auth("SASL enabled but no mechanism selected".into()))?;

        // Step 1: SaslHandshake (v1 supports SaslAuthenticate framing)
        let hs_ver = self.pick_version(ApiKey::SaslHandshake, 1, 1)?;
        let mut hs_req = SaslHandshakeRequest::default();
        hs_req.mechanism = StrBytes::from_string(mech_name.to_string());
        let hs_resp: SaslHandshakeResponse = self.request(hs_req, hs_ver).await?;
        if hs_resp.error_code != 0 {
            let enabled: Vec<String> = hs_resp
                .mechanisms
                .iter()
                .map(|m| m.to_string())
                .collect();
            return Err(AppError::Auth(format!(
                "SASL handshake rejected mechanism '{mech_name}' (code {}). Broker supports: [{}]",
                hs_resp.error_code,
                enabled.join(", ")
            )));
        }

        let auth_ver = self.pick_version(ApiKey::SaslAuthenticate, 0, 2)?;

        match profile.sasl.mechanism {
            SaslMechanism::Plain => {
                let bytes = build_plain_payload(&profile.sasl)?;
                let mut req = SaslAuthenticateRequest::default();
                req.auth_bytes = Bytes::from(bytes);
                let resp: SaslAuthenticateResponse = self.request(req, auth_ver).await?;
                if resp.error_code != 0 {
                    return Err(AppError::Auth(format!(
                        "SASL/PLAIN authentication failed (code {}): {}",
                        resp.error_code,
                        resp.error_message
                            .map(|s| s.to_string())
                            .unwrap_or_default()
                    )));
                }
            }
            SaslMechanism::ScramSha256 | SaslMechanism::ScramSha512 => {
                let alg = match profile.sasl.mechanism {
                    SaslMechanism::ScramSha256 => ScramAlg::Sha256,
                    _ => ScramAlg::Sha512,
                };
                let user = profile.sasl.username.as_deref().unwrap_or_default();
                let pass = profile.sasl.password.as_deref().unwrap_or_default();
                let mut scram = ScramClient::new(alg, user, pass);

                let mut req1 = SaslAuthenticateRequest::default();
                req1.auth_bytes = Bytes::from(scram.client_first_message());
                let resp1: SaslAuthenticateResponse = self.request(req1, auth_ver).await?;
                if resp1.error_code != 0 {
                    return Err(AppError::Auth(format!(
                        "SCRAM step 1 failed (code {}): {}",
                        resp1.error_code,
                        resp1
                            .error_message
                            .map(|s| s.to_string())
                            .unwrap_or_default()
                    )));
                }

                let client_final = scram.process_server_first(&resp1.auth_bytes)?;
                let mut req2 = SaslAuthenticateRequest::default();
                req2.auth_bytes = Bytes::from(client_final);
                let resp2: SaslAuthenticateResponse = self.request(req2, auth_ver).await?;
                if resp2.error_code != 0 {
                    return Err(AppError::Auth(format!(
                        "SCRAM authentication failed (code {}): {}",
                        resp2.error_code,
                        resp2
                            .error_message
                            .map(|s| s.to_string())
                            .unwrap_or_default()
                    )));
                }
                scram.verify_server_final(&resp2.auth_bytes)?;
            }
            SaslMechanism::OauthBearer => {
                let bytes = build_oauthbearer_payload(&profile.sasl).await?;
                let mut req = SaslAuthenticateRequest::default();
                req.auth_bytes = Bytes::from(bytes);
                let resp: SaslAuthenticateResponse = self.request(req, auth_ver).await?;
                if resp.error_code != 0 {
                    return Err(AppError::Auth(format!(
                        "OAUTHBEARER authentication failed (code {}): {}",
                        resp.error_code,
                        resp.error_message
                            .map(|s| s.to_string())
                            .unwrap_or_default()
                    )));
                }
            }
            SaslMechanism::AwsMskIam => {
                let bytes = build_aws_msk_iam_payload(&profile.sasl, &self.host)?;
                let mut req = SaslAuthenticateRequest::default();
                req.auth_bytes = Bytes::from(bytes);
                let resp: SaslAuthenticateResponse = self.request(req, auth_ver).await?;
                if resp.error_code != 0 {
                    return Err(AppError::Auth(format!(
                        "AWS_MSK_IAM authentication failed (code {}): {}",
                        resp.error_code,
                        resp.error_message
                            .map(|s| s.to_string())
                            .unwrap_or_default()
                    )));
                }
            }
            SaslMechanism::None => {}
        }

        Ok(())
    }

    /// Pick the highest version within `[client_min, client_max]` also supported by the broker.
    pub fn pick_version(&self, key: ApiKey, client_min: i16, client_max: i16) -> AppResult<i16> {
        let code = key as i16;
        if let Some(&(broker_min, broker_max)) = self.api_versions.get(&code) {
            let min = client_min.max(broker_min);
            let max = client_max.min(broker_max);
            if min <= max {
                return Ok(max);
            }
            return Err(AppError::Kafka(format!(
                "Broker supports {:?} versions {broker_min}..={broker_max}, incompatible with client {client_min}..={client_max}",
                key
            )));
        }
        Err(AppError::Kafka(format!(
            "Broker does not advertise support for API {:?}",
            key
        )))
    }

    pub fn supports_api(&self, key: ApiKey) -> bool {
        self.api_versions.contains_key(&(key as i16))
    }

    /// Send any typed Kafka Request and decode its matching Response.
    pub async fn request<Req, Resp>(&mut self, req: Req, version: i16) -> AppResult<Resp>
    where
        Req: Request + Encodable + HeaderVersion,
        Resp: Decodable + HeaderVersion,
    {
        let corr_id = self.next_correlation_id();
        let mut header = RequestHeader::default();
        header.request_api_key = Req::KEY;
        header.request_api_version = version;
        header.correlation_id = corr_id;
        header.client_id = Some(StrBytes::from_static_str("kafkaloom"));

        let req_header_ver = Req::header_version(version);
        let resp_header_ver = Resp::header_version(version);

        let mut payload = BytesMut::new();
        header
            .encode(&mut payload, req_header_ver)
            .map_err(|e| AppError::Kafka(format!("Encode request header failed: {e}")))?;
        req.encode(&mut payload, version)
            .map_err(|e| AppError::Kafka(format!("Encode request body failed: {e}")))?;

        let mut resp_buf = self.exchange_raw(&payload).await?;
        let resp_header = ResponseHeader::decode(&mut resp_buf, resp_header_ver)
            .map_err(|e| AppError::Kafka(format!("Decode response header failed: {e}")))?;

        if resp_header.correlation_id != corr_id {
            return Err(AppError::Kafka(format!(
                "Correlation ID mismatch: expected {corr_id}, got {}",
                resp_header.correlation_id
            )));
        }

        Resp::decode(&mut resp_buf, version)
            .map_err(|e| AppError::Kafka(format!("Decode response body failed: {e}")))
    }

    async fn exchange_raw(&mut self, payload: &[u8]) -> AppResult<Bytes> {
        let len = i32::try_from(payload.len())
            .map_err(|_| AppError::Kafka("Request payload exceeds i32::MAX".into()))?;
        let mut frame = BytesMut::with_capacity(4 + payload.len());
        frame.put_i32(len);
        frame.extend_from_slice(payload);

        timeout(self.timeout, async {
            self.stream.write_all(&frame).await?;
            self.stream.flush().await?;
            let resp_len = self.stream.read_i32().await?;
            if resp_len < 0 || resp_len > 128 * 1024 * 1024 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("Invalid Kafka frame length: {resp_len}"),
                ));
            }
            let mut buf = vec![0u8; resp_len as usize];
            self.stream.read_exact(&mut buf).await?;
            Ok(Bytes::from(buf))
        })
        .await
        .map_err(|_| {
            AppError::Kafka(format!(
                "Request to {}:{} timed out after {}ms",
                self.host,
                self.port,
                self.timeout.as_millis()
            ))
        })?
        .map_err(|e| AppError::Kafka(format!("Socket I/O error on {}:{}: {e}", self.host, self.port)))
    }

    fn next_correlation_id(&mut self) -> i32 {
        let id = self.correlation_id;
        self.correlation_id = self.correlation_id.wrapping_add(1).max(1);
        id
    }
}

fn build_tls_config(tls: &TlsConfig) -> AppResult<ClientConfig> {
    let mut root_store = RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

    if let Some(ca_pem) = tls.ca_cert_pem.as_deref().filter(|s| !s.trim().is_empty()) {
        let mut cursor = Cursor::new(ca_pem.as_bytes());
        let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cursor)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| AppError::Auth(format!("Invalid CA certificate PEM: {e}")))?;
        for cert in certs {
            root_store
                .add(cert)
                .map_err(|e| AppError::Auth(format!("Failed to add CA cert to store: {e}")))?;
        }
    }

    let provider = Arc::new(rustls::crypto::ring::default_provider());

    let client_auth: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)> =
        match (
            tls.client_cert_pem.as_deref().filter(|s| !s.trim().is_empty()),
            tls.client_key_pem.as_deref().filter(|s| !s.trim().is_empty()),
        ) {
            (Some(cert_pem), Some(key_pem)) => {
                let mut cert_cur = Cursor::new(cert_pem.as_bytes());
                let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cert_cur)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| AppError::Auth(format!("Invalid client cert PEM: {e}")))?;
                let mut key_cur = Cursor::new(key_pem.as_bytes());
                let key = rustls_pemfile::private_key(&mut key_cur)
                    .map_err(|e| AppError::Auth(format!("Invalid client private key PEM: {e}")))?
                    .ok_or_else(|| AppError::Auth("No private key found in client_key_pem".into()))?;
                Some((certs, key))
            }
            (Some(_), None) | (None, Some(_)) => {
                return Err(AppError::Auth(
                    "mTLS requires both client_cert_pem and client_key_pem".into(),
                ));
            }
            (None, None) => None,
        };

    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| AppError::Auth(format!("TLS protocol version setup error: {e}")))?;

    let config = if tls.skip_verify {
        let danger_builder = builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoCertificateVerification));
        match client_auth {
            Some((certs, key)) => danger_builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| AppError::Auth(format!("mTLS client cert error: {e}")))?,
            None => danger_builder.with_no_client_auth(),
        }
    } else {
        let std_builder = builder.with_root_certificates(root_store);
        match client_auth {
            Some((certs, key)) => std_builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| AppError::Auth(format!("mTLS client cert error: {e}")))?,
            None => std_builder.with_no_client_auth(),
        }
    };

    Ok(config)
}

#[derive(Debug)]
struct NoCertificateVerification;

impl ServerCertVerifier for NoCertificateVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, RustlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![
            SignatureScheme::RSA_PKCS1_SHA256,
            SignatureScheme::RSA_PKCS1_SHA384,
            SignatureScheme::RSA_PKCS1_SHA512,
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::ECDSA_NISTP384_SHA384,
            SignatureScheme::ECDSA_NISTP521_SHA512,
            SignatureScheme::RSA_PSS_SHA256,
            SignatureScheme::RSA_PSS_SHA384,
            SignatureScheme::RSA_PSS_SHA512,
            SignatureScheme::ED25519,
        ]
    }
}

pub fn parse_host_port(addr: &str) -> AppResult<(String, u16)> {
    let trimmed = addr.trim();
    if let Some(rest) = trimmed.strip_prefix('[') {
        let (host, port_part) = rest
            .split_once("]:")
            .ok_or_else(|| AppError::BadRequest(format!("Invalid IPv6 host:port '{addr}'")))?;
        let port = port_part
            .parse::<u16>()
            .map_err(|_| AppError::BadRequest(format!("Invalid port in '{addr}'")))?;
        return Ok((host.to_string(), port));
    }
    if let Some((host, port_str)) = trimmed.rsplit_once(':') {
        let port = port_str
            .parse::<u16>()
            .map_err(|_| AppError::BadRequest(format!("Invalid port in '{addr}'")))?;
        Ok((host.to_string(), port))
    } else {
        Ok((trimmed.to_string(), 9092))
    }
}

pub fn kafka_error_msg(code: i16, detail: Option<&str>) -> String {
    let name = ResponseError::try_from_code(code)
        .map(|e| format!("{e:?}"))
        .unwrap_or_else(|| format!("ErrorCode({code})"));
    match detail.filter(|s| !s.is_empty()) {
        Some(d) => format!("{name}: {d}"),
        None => name,
    }
}
