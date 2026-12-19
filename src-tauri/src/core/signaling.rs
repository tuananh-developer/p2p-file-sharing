use std::time::Duration;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use reqwest::{Client, Method, Url, redirect::Policy};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

const INVITE_PREFIX: &str = "p2pfs1.";
const MAX_INVITE_LENGTH: usize = 4096;
const SIGNAL_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_POLL_WAIT_MS: u32 = 20_000;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct InternetInvite {
    pub version: u32,
    pub signaling_url: String,
    pub room_id: String,
    pub room_secret: String,
    pub host_peer_id: String,
    pub expires_at: i64,
    #[serde(default = "default_ice_policy")]
    pub ice_transport_policy: String,
}

fn default_ice_policy() -> String {
    "all".to_owned()
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SignalMessage {
    pub sequence: u64,
    #[serde(rename = "type")]
    pub message_type: String,
    pub from_peer_id: String,
    pub to_peer_id: String,
    #[serde(default)]
    pub payload: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct IceServer {
    #[serde(deserialize_with = "deserialize_ice_urls")]
    pub urls: Vec<String>,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub credential: String,
}

fn deserialize_ice_urls<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Urls {
        One(String),
        Many(Vec<String>),
    }
    match Urls::deserialize(deserializer)? {
        Urls::One(value) => Ok(vec![value]),
        Urls::Many(values) => Ok(values),
    }
}

#[derive(Clone)]
pub struct SignalingClient {
    http: Client,
    base_url: String,
    room_id: String,
    room_secret: String,
    local_peer_id: String,
}

impl SignalingClient {
    pub async fn create_room(
        server_url: &str,
        local_peer_id: &str,
    ) -> Result<(Self, String), String> {
        validate_peer_id(local_peer_id)?;
        let normalized = normalize_server_url(server_url)?;
        let http = build_http_client()?;
        let response: Value = send_json(
            &http,
            Method::POST,
            endpoint(&normalized, "/v1/rooms")?,
            None,
            Some(json!({ "peerId": local_peer_id.to_lowercase() })),
        )
        .await?;
        let room_id = required_string(&response, "roomId")?;
        let room_secret = required_string(&response, "roomSecret")?;
        let peer_id = required_string(&response, "peerId")?;
        let expires_at = response.get("expiresAt").and_then(Value::as_i64)
            .ok_or_else(|| "Signaling server returned an invalid room expiry.".to_owned())?;
        validate_room_credentials(&room_id, &room_secret, &peer_id, expires_at)?;
        if peer_id.to_lowercase() != local_peer_id.to_lowercase() {
            return Err("Signaling server returned a different local peer identity.".to_owned());
        }

        let invite = InternetInvite {
            version: 1,
            signaling_url: normalized.clone(),
            room_id: room_id.clone(),
            room_secret: room_secret.clone(),
            host_peer_id: local_peer_id.to_lowercase(),
            expires_at,
            ice_transport_policy: "all".to_owned(),
        };
        let client = Self {
            http,
            base_url: normalized,
            room_id,
            room_secret,
            local_peer_id: local_peer_id.to_lowercase(),
        };
        Ok((client, encode_invite(&invite)?))
    }

    pub async fn join_invite(
        code: &str,
        local_peer_id: &str,
    ) -> Result<(Self, InternetInvite), String> {
        validate_peer_id(local_peer_id)?;
        let invite = decode_invite(code)?;
        if invite.host_peer_id.eq_ignore_ascii_case(local_peer_id) {
            return Err("You cannot join an invite created by this device.".to_owned());
        }
        let http = build_http_client()?;
        let client = Self {
            http,
            base_url: invite.signaling_url.clone(),
            room_id: invite.room_id.clone(),
            room_secret: invite.room_secret.clone(),
            local_peer_id: local_peer_id.to_lowercase(),
        };
        let _: Value = client.authorized_request(
            Method::POST,
            &format!("/v1/rooms/{}/join", client.room_id),
            Some(json!({ "peerId": client.local_peer_id })),
        ).await?;
        Ok((client, invite))
    }

    pub fn local_peer_id(&self) -> &str {
        &self.local_peer_id
    }

    pub fn room_id(&self) -> &str {
        &self.room_id
    }

    pub async fn turn_credentials(&self) -> Result<Vec<IceServer>, String> {
        let response: Value = self.authorized_request(
            Method::POST,
            &format!("/v1/rooms/{}/turn-credentials", self.room_id),
            None,
        ).await?;
        let servers = response.get("iceServers").cloned()
            .ok_or_else(|| "The signaling service did not return ICE server configuration.".to_owned())?;
        let servers: Vec<IceServer> = serde_json::from_value(servers)
            .map_err(|_| "Signaling service returned malformed ICE server settings.".to_owned())?;
        validate_ice_servers(&servers)?;
        Ok(servers)
    }

    pub async fn poll_messages(&self, after: u64) -> Result<Vec<SignalMessage>, String> {
        let path = format!(
            "/v1/rooms/{}/messages?after={after}&wait={MAX_POLL_WAIT_MS}",
            self.room_id,
        );
        let response = self.authorized_request(Method::GET, &path, None).await?;
        let messages = response.get("messages").and_then(Value::as_array)
            .ok_or_else(|| "Signaling poll response does not contain a messages array.".to_owned())?;
        let mut result = Vec::with_capacity(messages.len());
        for message in messages {
            let parsed = serde_json::from_value::<SignalMessage>(message.clone())
                .map_err(|_| "Signaling server returned a malformed message.".to_owned())?;
            if parsed.to_peer_id.eq_ignore_ascii_case(&self.local_peer_id)
                && parsed.from_peer_id != self.local_peer_id
                && parsed.sequence > after
            {
                validate_peer_id(&parsed.from_peer_id)?;
                if !matches!(parsed.message_type.as_str(), "peer-joined" | "peer-left" | "offer" | "answer" | "ice-candidate" | "hangup") {
                    return Err("Signaling server returned an unsupported message type.".to_owned());
                }
                result.push(parsed);
            }
        }
        result.sort_by_key(|message| message.sequence);
        Ok(result)
    }

    pub async fn send_message(
        &self,
        remote_peer_id: &str,
        message_type: &str,
        payload: Value,
    ) -> Result<(), String> {
        validate_peer_id(remote_peer_id)?;
        if remote_peer_id.eq_ignore_ascii_case(&self.local_peer_id) {
            return Err("Cannot send a signaling message to this device.".to_owned());
        }
        if !matches!(message_type, "offer" | "answer" | "ice-candidate" | "hangup") {
            return Err("Unsupported signaling message type.".to_owned());
        }
        let _: Value = self.authorized_request(
            Method::POST,
            &format!("/v1/rooms/{}/messages", self.room_id),
            Some(json!({
                "toPeerId": remote_peer_id.to_lowercase(),
                "type": message_type,
                "payload": payload,
            })),
        ).await?;
        Ok(())
    }

    pub async fn leave(&self) -> Result<(), String> {
        let _: Value = self.authorized_request(
            Method::POST,
            &format!("/v1/rooms/{}/leave", self.room_id),
            None,
        ).await?;
        Ok(())
    }

    async fn authorized_request(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value, String> {
        send_json(
            &self.http,
            method,
            endpoint(&self.base_url, path)?,
            Some((&self.room_secret, &self.local_peer_id)),
            body,
        ).await
    }
}

pub fn encode_invite(invite: &InternetInvite) -> Result<String, String> {
    validate_invite(invite)?;
    let json = serde_json::to_vec(invite)
        .map_err(|_| "Could not encode the Internet invite.".to_owned())?;
    Ok(format!("{INVITE_PREFIX}{}", URL_SAFE_NO_PAD.encode(json)))
}

pub fn decode_invite(code: &str) -> Result<InternetInvite, String> {
    let code = code.trim();
    if !code.starts_with(INVITE_PREFIX) || code.len() > MAX_INVITE_LENGTH {
        return Err("Invite code is invalid or too long.".to_owned());
    }
    let encoded = &code[INVITE_PREFIX.len()..];
    let bytes = URL_SAFE_NO_PAD.decode(encoded)
        .map_err(|_| "Invite code could not be decoded.".to_owned())?;
    let invite: InternetInvite = serde_json::from_slice(&bytes)
        .map_err(|_| "Invite payload is malformed.".to_owned())?;
    validate_invite(&invite)?;
    Ok(invite)
}

fn validate_invite(invite: &InternetInvite) -> Result<(), String> {
    if invite.version != 1 {
        return Err("Unsupported Internet invite version.".to_owned());
    }
    let normalized_url = normalize_server_url(&invite.signaling_url)?;
    if normalized_url != invite.signaling_url {
        return Err("Invite signaling URL is not normalized.".to_owned());
    }
    if !valid_room_id(&invite.room_id)
        || !valid_room_secret(&invite.room_secret)
        || !matches!(invite.ice_transport_policy.as_str(), "all" | "relay")
        || invite.expires_at <= chrono::Utc::now().timestamp_millis()
    {
        return Err("Invite code is malformed or expired.".to_owned());
    }
    validate_peer_id(&invite.host_peer_id)
}

fn validate_room_credentials(room_id: &str, room_secret: &str, peer_id: &str, expires_at: i64) -> Result<(), String> {
    if !valid_room_id(room_id) || !valid_room_secret(room_secret) {
        return Err("Signaling server returned invalid room credentials.".to_owned());
    }
    validate_peer_id(peer_id)?;
    if expires_at <= chrono::Utc::now().timestamp_millis() {
        return Err("Signaling server returned an expired room.".to_owned());
    }
    Ok(())
}

fn valid_room_id(value: &str) -> bool {
    (20..=40).contains(&value.len()) && value.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn valid_room_secret(value: &str) -> bool {
    (40..=64).contains(&value.len()) && value.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn validate_peer_id(value: &str) -> Result<(), String> {
    Uuid::parse_str(value).map(|_| ())
        .map_err(|_| "Peer identity must be a valid UUID.".to_owned())
}

fn normalize_server_url(value: &str) -> Result<String, String> {
    let url = Url::parse(value.trim())
        .map_err(|_| "Signaling URL must be a valid HTTPS URL.".to_owned())?;
    let local_http = url.scheme() == "http"
        && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "::1" | "[::1]"));
    if url.scheme() != "https" && !local_http {
        return Err("Signaling URL must use HTTPS (HTTP is allowed only for localhost testing).".to_owned());
    }
    if !url.username().is_empty() || url.password().is_some() || url.query().is_some() || url.fragment().is_some() {
        return Err("Signaling URL must not contain credentials, query parameters or a fragment.".to_owned());
    }
    let host = url.host_str().ok_or_else(|| "Signaling URL must include a hostname.".to_owned())?;
    if host.is_empty() {
        return Err("Signaling URL must include a hostname.".to_owned());
    }
    let origin = url.origin().ascii_serialization();
    let path = url.path().trim_end_matches('/');
    let normalized = format!("{origin}{path}");
    if normalized.is_empty() { return Err("Signaling URL is invalid.".to_owned()); }
    if normalized.contains("/../") || normalized.ends_with("/..") {
        return Err("Signaling URL path traversal is not allowed.".to_owned());
    }
    Ok(normalized)
}

fn endpoint(base_url: &str, path: &str) -> Result<Url, String> {
    Url::parse(&format!("{}{}", base_url.trim_end_matches('/'), path))
        .map_err(|_| "Could not construct a signaling request URL.".to_owned())
}

fn build_http_client() -> Result<Client, String> {
    Client::builder()
        .redirect(Policy::none())
        .timeout(SIGNAL_TIMEOUT)
        .connect_timeout(Duration::from_secs(10))
        .pool_idle_timeout(Duration::from_secs(30))
        .build()
        .map_err(|error| format!("Could not initialize secure signaling HTTP client: {error}"))
}

async fn send_json(
    client: &Client,
    method: Method,
    url: Url,
    authorization: Option<(&str, &str)>,
    body: Option<Value>,
) -> Result<Value, String> {
    let mut request = client.request(method, url).header("accept", "application/json").header("cache-control", "no-store");
    if let Some((secret, peer_id)) = authorization {
        request = request.bearer_auth(secret).header("x-peer-id", peer_id);
    }
    if let Some(body) = body {
        request = request.json(&body);
    }
    let response = request.send().await
        .map_err(|error| format!("Signaling connection failed: {error}"))?;
    let status = response.status();
    let bytes = response.bytes().await
        .map_err(|error| format!("Could not read signaling response: {error}"))?;
    if !status.is_success() {
        let error = serde_json::from_slice::<Value>(&bytes).ok()
            .and_then(|body| body.pointer("/error/message").and_then(Value::as_str).map(str::to_owned));
        return Err(error.unwrap_or_else(|| format!("Signaling server returned HTTP {}.", status.as_u16())));
    }
    if status == reqwest::StatusCode::NO_CONTENT || bytes.is_empty() {
        return Ok(Value::Object(serde_json::Map::new()));
    }
    serde_json::from_slice(&bytes)
        .map_err(|_| "Signaling server returned an invalid JSON response.".to_owned())
}

fn required_string(object: &Value, key: &str) -> Result<String, String> {
    object.get(key).and_then(Value::as_str).filter(|v| !v.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| format!("Signaling server response is missing {key}."))
}

fn validate_ice_servers(servers: &[IceServer]) -> Result<(), String> {
    for server in servers {
        if server.urls.is_empty() || server.urls.len() > 8 {
            return Err("ICE server configuration has an invalid URL list.".to_owned());
        }
        for url in &server.urls {
            let lower = url.to_ascii_lowercase();
            if !lower.starts_with("stun:")
                && !lower.starts_with("stuns:")
                && !lower.starts_with("turn:")
                && !lower.starts_with("turns:")
            {
                return Err("ICE server URL uses an unsupported scheme.".to_owned());
            }
            if lower.starts_with("turn:") || lower.starts_with("turns:") {
                if server.username.is_empty() || server.credential.is_empty() {
                    return Err("TURN server is missing its required credentials.".to_owned());
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn invite() -> InternetInvite {
        InternetInvite {
            version: 1,
            signaling_url: "https://signaling.example.test".to_owned(),
            room_id: "abcdefghijklmnopqrstuvwxyz".to_owned(),
            room_secret: "A".repeat(48),
            host_peer_id: "550e8400-e29b-41d4-a716-446655440000".to_owned(),
            expires_at: chrono::Utc::now().timestamp_millis() + 60_000,
            ice_transport_policy: "relay".to_owned(),
        }
    }

    #[test]
    fn invite_round_trip_uses_compatible_base64url_prefix() {
        let invite = invite();
        let encoded = encode_invite(&invite).unwrap();
        assert!(encoded.starts_with("p2pfs1."));
        assert!(!encoded.contains('='));
        assert_eq!(decode_invite(&encoded).unwrap(), invite);
    }

    #[test]
    fn invite_rejects_expired_room_and_non_normalized_signaling_url() {
        let mut expired = invite();
        expired.expires_at = chrono::Utc::now().timestamp_millis() - 1;
        assert!(encode_invite(&expired).is_err());
        let mut url = invite();
        url.signaling_url = "http://signaling.example.test".to_owned();
        assert!(encode_invite(&url).is_err());
    }

    #[test]
    fn signaling_url_rejects_redirect_credentials_and_non_local_http() {
        assert!(normalize_server_url("http://signaling.example.test").is_err());
        assert!(normalize_server_url("https://user:pass@example.test").is_err());
        assert!(normalize_server_url("https://example.test?token=x").is_err());
        assert!(normalize_server_url("https://example.test/#fragment").is_err());
        assert_eq!(normalize_server_url("https://example.test/").unwrap(), "https://example.test");
        assert_eq!(normalize_server_url("https://example.test:8443/signaling///").unwrap(), "https://example.test:8443/signaling");
        assert!(normalize_server_url("http://127.0.0.1:8787").is_ok());
        assert!(normalize_server_url("http://[::1]:8787").is_ok());
        assert!(normalize_server_url("http://example.test").is_err());
    }

    #[test]
    fn ice_server_urls_may_be_string_or_array() {
        let one: IceServer = serde_json::from_value(json!({"urls":"stun:stun.example.test"})).unwrap();
        let many: IceServer = serde_json::from_value(json!({"urls":["turn:turn.example.test"],"username":"u","credential":"p"})).unwrap();
        assert_eq!(one.urls, vec!["stun:stun.example.test"]);
        assert_eq!(many.urls.len(), 1);
        assert!(validate_ice_servers(std::slice::from_ref(&many)).is_ok());
    }
}
