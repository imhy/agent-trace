use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use hmac::{Hmac, Mac};
use serde::{Serialize, de::DeserializeOwned};
use sha2::Sha256;

pub const MAX_HANDLE_BYTES: usize = 512 * 1024;

type Tag = Hmac<Sha256>;
fn tag(secret: &str, purpose: &str, payload: &[u8]) -> Tag {
    let mut mac =
        Tag::new_from_slice(secret.as_bytes()).expect("HMAC accepts arbitrary key lengths");
    mac.update(purpose.as_bytes());
    mac.update(&[0]);
    mac.update(payload);
    mac
}
pub fn sign<T: Serialize>(secret: &str, purpose: &str, value: &T) -> Result<String> {
    let bytes = serde_json::to_vec(value)?;
    Ok(format!(
        "{}.{}",
        B64.encode(&bytes),
        B64.encode(tag(secret, purpose, &bytes).finalize().into_bytes())
    ))
}
pub fn open<T: DeserializeOwned>(secret: &str, purpose: &str, token: &str) -> Result<T> {
    ensure!(token.len() <= MAX_HANDLE_BYTES, "handle too large");
    let (payload, signature) = token.split_once('.').context("invalid handle")?;
    let bytes = B64.decode(payload)?;
    tag(secret, purpose, &bytes).verify_slice(&B64.decode(signature)?)?;
    Ok(serde_json::from_slice(&bytes)?)
}
