use std::time::{SystemTime, UNIX_EPOCH};

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use rsa::pkcs1::DecodeRsaPrivateKey;
use rsa::pkcs8::DecodePrivateKey;
use rsa::pss::SigningKey;
use rsa::RsaPrivateKey;
use sha2::Sha256;
use signature::{RandomizedSigner, SignatureEncoding};
use tungstenite::client::IntoClientRequest;

use crate::config::KalshiCredentials;

pub const REST_BASE: &str = "https://external-api.kalshi.com/trade-api/v2";
pub const WS_URL: &str = "wss://external-api-ws.kalshi.com/trade-api/ws/v2";

pub struct KalshiSigner {
    key_id: String,
    signing_key: SigningKey<Sha256>,
}

impl KalshiSigner {
    pub fn new(credentials: &KalshiCredentials) -> Result<Self, String> {
        let private_key = RsaPrivateKey::from_pkcs8_pem(credentials.private_key_pem())
            .or_else(|_| RsaPrivateKey::from_pkcs1_pem(credentials.private_key_pem()))
            .map_err(|error| format!("failed to parse kalshi private key: {error}"))?;
        Ok(Self {
            key_id: credentials.key_id.clone(),
            signing_key: SigningKey::<Sha256>::new_with_salt_len(private_key, 32),
        })
    }

    pub fn key_id(&self) -> &str {
        &self.key_id
    }

    fn timestamp_and_signature(&self, method: &str, path: &str) -> (String, String) {
        let timestamp = unix_time_ms().to_string();
        let message = format!("{timestamp}{method}{path}");
        let mut rng = rand::rngs::OsRng;
        let signature = self.signing_key.sign_with_rng(&mut rng, message.as_bytes());
        (timestamp, BASE64.encode(signature.to_bytes()))
    }

    /// Apply KALSHI-ACCESS-* headers to a reqwest blocking request builder.
    pub fn sign_request(
        &self,
        request: reqwest::blocking::RequestBuilder,
        method: &str,
        url: &str,
    ) -> Result<reqwest::blocking::RequestBuilder, String> {
        let path = url::Url::parse(url)
            .map_err(|error| format!("invalid url {url}: {error}"))?
            .path()
            .to_owned();
        let (timestamp, signature) = self.timestamp_and_signature(method, &path);
        Ok(request
            .header("KALSHI-ACCESS-KEY", &self.key_id)
            .header("KALSHI-ACCESS-TIMESTAMP", timestamp)
            .header("KALSHI-ACCESS-SIGNATURE", signature))
    }

    /// Build an authenticated tungstenite handshake request for the Kalshi WS endpoint.
    pub fn websocket_request(&self) -> Result<tungstenite::handshake::client::Request, String> {
        let path = url::Url::parse(WS_URL)
            .map_err(|error| format!("invalid ws url: {error}"))?
            .path()
            .to_owned();
        let (timestamp, signature) = self.timestamp_and_signature("GET", &path);
        let mut request = WS_URL
            .into_client_request()
            .map_err(|error| format!("ws request build failed: {error}"))?;
        let headers = request.headers_mut();
        headers.insert(
            "KALSHI-ACCESS-KEY",
            tungstenite::http::HeaderValue::from_str(&self.key_id)
                .map_err(|_| "invalid key id header".to_owned())?,
        );
        headers.insert(
            "KALSHI-ACCESS-TIMESTAMP",
            tungstenite::http::HeaderValue::from_str(&timestamp)
                .map_err(|_| "invalid timestamp header".to_owned())?,
        );
        headers.insert(
            "KALSHI-ACCESS-SIGNATURE",
            tungstenite::http::HeaderValue::from_str(&signature)
                .map_err(|_| "invalid signature header".to_owned())?,
        );
        Ok(request)
    }
}

pub fn unix_time_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}
