//! Governed manifests bind the admitted bytes. Pack locations can move under a catalog lock.
use anyhow::{Context, Result, ensure};
use fastcdc::v2020::FastCDC;
use flate2::{Compression, read::ZlibDecoder, write::ZlibEncoder};
use futures::TryStreamExt;
use hmac::{Hmac, Mac};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use ring::{
    aead,
    rand::{SecureRandom, SystemRandom},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Postgres, Transaction};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    sync::Arc,
};
use trajectory_catalog::Catalog;
use trajectory_model::Storage;
use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
#[error("payload erased")]
pub struct Erased;

type Tx<'a> = Transaction<'a, Postgres>;
type Location = (String, i64, i64, i64);
#[derive(Clone)]
pub struct Payloads {
    catalog: Catalog,
    store: Arc<dyn ObjectStore>,
    secret: String,
}
#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    Whole,
    Fastcdc,
}
#[derive(Deserialize, Serialize)]
pub struct Descriptor {
    pub subject: String,
    pub policy: String,
    pub kind: String,
    pub name: Option<String>,
    pub mode: Mode,
}
#[derive(Deserialize, Serialize)]
struct Manifest {
    version: u8,
    codec: String,
    chunker: String,
    kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    length: usize,
    digest: String,
    chunks: Vec<String>,
}
#[derive(Serialize)]
pub struct Attachment {
    pub name: String,
    pub length: usize,
    pub sha256: String,
}
#[derive(Default, Serialize)]
pub struct ReadMeter {
    pub gets: u64,
    pub bytes: u64,
}
fn random<const N: usize>() -> Result<[u8; N]> {
    let mut out = [0; N];
    SystemRandom::new()
        .fill(&mut out)
        .map_err(|_| anyhow::anyhow!("secure RNG unavailable"))?;
    Ok(out)
}
fn key(bytes: &[u8]) -> Result<aead::LessSafeKey> {
    Ok(aead::LessSafeKey::new(
        aead::UnboundKey::new(&aead::AES_256_GCM, bytes)
            .map_err(|_| anyhow::anyhow!("invalid domain key"))?,
    ))
}
fn encode(enc: &aead::LessSafeKey, raw: &[u8], id: &str) -> Result<Vec<u8>> {
    let mut compressor = ZlibEncoder::new(Vec::new(), Compression::new(6));
    compressor.write_all(raw)?;
    let mut body = compressor.finish()?;
    let nonce = random::<12>()?;
    enc.seal_in_place_append_tag(
        aead::Nonce::assume_unique_for_key(nonce),
        aead::Aad::from(id.as_bytes()),
        &mut body,
    )
    .map_err(|_| anyhow::anyhow!("pack encryption failed"))?;
    Ok([&nonce[..], body.as_slice()].concat())
}
fn keyed(secret: &[u8], pieces: &[&[u8]]) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC key");
    for piece in pieces {
        mac.update(&(piece.len() as u64).to_be_bytes());
        mac.update(piece);
    }
    hex::encode(mac.finalize().into_bytes())
}
/// The in-memory recording cache retains ciphertext. Every hit reads current key custody.
pub struct CachedRecording {
    domain: String,
    nonce: [u8; 12],
    sealed: Vec<u8>,
}
impl CachedRecording {
    pub async fn open(&self, catalog: &Catalog) -> Result<Vec<u8>> {
        let secret: Option<Vec<u8>> =
            sqlx::query_scalar("SELECT encryption_key FROM payload_domain WHERE id=$1")
                .bind(&self.domain)
                .fetch_one(&catalog.0)
                .await?;
        let mut bytes = self.sealed.clone();
        let size = key(&secret.ok_or(Erased)?)?
            .open_in_place(
                aead::Nonce::assume_unique_for_key(self.nonce),
                aead::Aad::from(b"trajectory/recording-cache/v1"),
                &mut bytes,
            )
            .map_err(|_| anyhow::anyhow!("recording verification failed"))?
            .len();
        bytes.truncate(size);
        Ok(bytes)
    }
}
/// Read the immutable manifest bindings registered at admission. The writer
/// copies these opaque identifiers into the pinned Lance dependency relation.
pub async fn manifest_domains(
    catalog: &Catalog,
    ids: Vec<String>,
) -> Result<BTreeMap<String, String>> {
    let rows: Vec<(String, String)> =
        sqlx::query_as("SELECT id,domain FROM payload_manifest WHERE id=ANY($1)")
            .bind(ids)
            .fetch_all(&catalog.0)
            .await?;
    Ok(rows.into_iter().collect())
}

impl Payloads {
    pub async fn new(catalog: Catalog, storage: &Storage) -> Result<Self> {
        let secret = catalog.signing_key().await?;
        Ok(Self {
            catalog,
            store: storage.object_store()?,
            secret,
        })
    }
    pub fn domain(&self, subject: &str, policy: &str) -> Result<String> {
        ensure!(
            !subject.is_empty()
                && !policy.is_empty()
                && subject.len() <= 256
                && policy.len() <= 256,
            "invalid erasure domain"
        );
        Ok(keyed(
            self.secret.as_bytes(),
            &[
                b"domain",
                self.catalog.1.name().as_bytes(),
                subject.as_bytes(),
                policy.as_bytes(),
            ],
        ))
    }
    fn prefix(&self, domain: &str) -> String {
        self.catalog.1.object(&format!("managed/{domain}"))
    }
    async fn lock(&self, tx: &mut Tx<'_>, domain: &str) -> Result<()> {
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 481))")
            .bind(domain)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }
    async fn body(&self, location: &Location, meter: &mut ReadMeter) -> Result<Vec<u8>> {
        let (pack, offset, length, _) = location;
        let begin = u64::try_from(*offset)?;
        let end = begin
            .checked_add(u64::try_from(*length)?)
            .context("invalid pack range")?;
        let body = self
            .store
            .get_range(&Path::from(pack.as_str()), begin..end)
            .await?;
        ensure!(body.len() as i64 == *length, "truncated pack range");
        meter.gets += 1;
        meter.bytes += body.len() as u64;
        Ok(body.to_vec())
    }
    async fn reconstruct(
        &self,
        tx: &mut Tx<'_>,
        domain: &str,
        enc_key: &[u8],
        manifest: &Manifest,
    ) -> Result<(Vec<u8>, ReadMeter)> {
        let enc = key(enc_key)?;
        let mut output = Vec::with_capacity(manifest.length);
        let mut meter = ReadMeter::default();
        for id in &manifest.chunks {
            let location:Location=sqlx::query_as("SELECT pack,off_bytes,stored_bytes,raw_bytes FROM payload_chunk WHERE domain=$1 AND id=$2")
                .bind(domain).bind(id).fetch_one(&mut **tx).await?;
            let mut stored = self.body(&location, &mut meter).await?;
            ensure!(stored.len() >= 12, "missing nonce");
            let (nonce, body) = stored.split_at_mut(12);
            let compressed = enc
                .open_in_place(
                    aead::Nonce::try_assume_unique_for_key(nonce)
                        .map_err(|_| anyhow::anyhow!("invalid nonce"))?,
                    aead::Aad::from(id.as_bytes()),
                    body,
                )
                .map_err(|_| anyhow::anyhow!("chunk authentication failed"))?;
            let start = output.len();
            ZlibDecoder::new(compressed as &[u8])
                .take(location.3 as u64 + 1)
                .read_to_end(&mut output)?;
            ensure!(
                (output.len() - start) as i64 == location.3
                    && keyed(enc_key, &[b"chunk", &output[start..]]) == *id,
                "chunk digest mismatch"
            );
        }
        ensure!(
            output.len() == manifest.length
                && hex::encode(Sha256::digest(&output)) == manifest.digest,
            "payload digest mismatch"
        );
        Ok((output, meter))
    }
    pub async fn store(&self, d: &Descriptor, raw: &[u8]) -> Result<String> {
        ensure!(
            matches!(
                d.kind.as_str(),
                "prompt" | "tool_definition" | "tool_result" | "attachment"
            ),
            "unsupported payload kind"
        );
        ensure!(
            match (&d.name, d.kind.as_str()) {
                (Some(name), "attachment") =>
                    !name.is_empty() && name.len() <= 256 && !name.contains('\0'),
                (None, "attachment") | (Some(_), _) => false,
                _ => true,
            },
            "expected a name only for a named attachment"
        );
        let domain = self.domain(&d.subject, &d.policy)?;
        let mut tx = self.catalog.0.begin().await?;
        self.lock(&mut tx, &domain).await?;
        sqlx::query(
            "INSERT INTO payload_domain(id,encryption_key) VALUES($1,$2) ON CONFLICT DO NOTHING",
        )
        .bind(&domain)
        .bind(random::<32>()?.as_slice())
        .execute(&mut *tx)
        .await?;
        let secret: Option<Vec<u8>> =
            sqlx::query_scalar("SELECT encryption_key FROM payload_domain WHERE id=$1")
                .bind(&domain)
                .fetch_one(&mut *tx)
                .await?;
        let secret = secret.ok_or(Erased)?;
        let enc = key(&secret)?;
        let parts: Vec<&[u8]> = match d.mode {
            Mode::Whole => vec![raw],
            Mode::Fastcdc => FastCDC::new(raw, 2048, 8192, 32768)
                .map(|p| &raw[p.offset..p.offset + p.length])
                .collect(),
        };
        let mut chunks = Vec::new();
        let mut pack = Vec::new();
        let mut fresh = BTreeMap::new();
        for part in parts {
            let id = keyed(&secret, &[b"chunk", part]);
            chunks.push(id.clone());
            if fresh.contains_key(&id) {
                continue;
            }
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM payload_chunk WHERE domain=$1 AND id=$2)",
            )
            .bind(&domain)
            .bind(&id)
            .fetch_one(&mut *tx)
            .await?;
            if !exists {
                let body = encode(&enc, part, &id)?;
                fresh.insert(
                    id,
                    (pack.len() as i64, body.len() as i64, part.len() as i64),
                );
                pack.extend(body);
            }
        }
        if !fresh.is_empty() {
            let name = format!("{}/{}", self.prefix(&domain), Uuid::new_v4());
            self.store
                .put(&Path::from(name.as_str()), pack.into())
                .await?;
            for (id, (off, stored, raw)) in fresh {
                sqlx::query("INSERT INTO payload_chunk(domain,id,pack,off_bytes,stored_bytes,raw_bytes) VALUES($1,$2,$3,$4,$5,$6)")
                    .bind(&domain).bind(id).bind(&name).bind(off).bind(stored).bind(raw).execute(&mut *tx).await?;
            }
        }
        let manifest = Manifest {
            version: 1,
            codec: "zlib/6".into(),
            chunker: match d.mode {
                Mode::Whole => "whole/v1",
                Mode::Fastcdc => "fastcdc/v2020/2048/8192/32768",
            }
            .into(),
            kind: d.kind.clone(),
            name: d.name.clone(),
            length: raw.len(),
            digest: hex::encode(Sha256::digest(raw)),
            chunks,
        };
        let id = keyed(
            self.secret.as_bytes(),
            &[
                b"manifest",
                domain.as_bytes(),
                &serde_json::to_vec(&manifest)?,
            ],
        );
        self.reconstruct(&mut tx, &domain, &secret, &manifest)
            .await?;
        sqlx::query("INSERT INTO payload_manifest(id,domain,manifest) VALUES($1,$2,$3) ON CONFLICT DO NOTHING").bind(&id).bind(&domain).bind(sqlx::types::Json(manifest)).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(id)
    }
    pub async fn read(&self, id: &str) -> Result<(Vec<u8>, ReadMeter)> {
        let (body, meter, _, _) = self.read_bound(id, None).await?;
        Ok((body, meter))
    }
    pub async fn recorded(&self, id: &str) -> Result<(Vec<u8>, CachedRecording)> {
        let (body, _, domain, secret) = self.read_bound(id, Some("tool_result")).await?;
        let nonce = random::<12>()?;
        let mut sealed = body.clone();
        key(&secret)?
            .seal_in_place_append_tag(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(b"trajectory/recording-cache/v1"),
                &mut sealed,
            )
            .map_err(|_| anyhow::anyhow!("recording encryption failed"))?;
        Ok((
            body,
            CachedRecording {
                domain,
                nonce,
                sealed,
            },
        ))
    }
    pub async fn attachment_metadata(&self, id: &str) -> Result<Option<Attachment>> {
        let mut tx = self.catalog.0.begin().await?;
        let (_, manifest, _) = match self.verified_manifest(&mut tx, id).await {
            Ok(parts) => parts,
            Err(error) if error.is::<Erased>() => return Ok(None),
            Err(error) => return Err(error),
        };
        tx.commit().await?;
        Ok(manifest.name.map(|name| Attachment {
            name,
            length: manifest.length,
            sha256: manifest.digest,
        }))
    }

    pub async fn read_attachment(&self, id: &str) -> Result<(Vec<u8>, ReadMeter)> {
        let (body, meter, _, _) = self.read_bound(id, Some("attachment")).await?;
        Ok((body, meter))
    }

    async fn verified_manifest(
        &self,
        tx: &mut Tx<'_>,
        id: &str,
    ) -> Result<(String, Manifest, Vec<u8>)> {
        let (domain, manifest): (String, sqlx::types::Json<Manifest>) =
            sqlx::query_as("SELECT domain,manifest FROM payload_manifest WHERE id=$1")
                .bind(id)
                .fetch_one(&mut **tx)
                .await?;
        self.lock(tx, &domain).await?;
        let secret: Option<Vec<u8>> =
            sqlx::query_scalar("SELECT encryption_key FROM payload_domain WHERE id=$1")
                .bind(&domain)
                .fetch_one(&mut **tx)
                .await?;
        let secret = secret.ok_or(Erased)?;
        ensure!(
            id == keyed(
                self.secret.as_bytes(),
                &[
                    b"manifest",
                    domain.as_bytes(),
                    &serde_json::to_vec(&manifest.0)?
                ]
            ),
            "manifest digest mismatch"
        );
        Ok((domain, manifest.0, secret))
    }

    async fn read_bound(
        &self,
        id: &str,
        kind: Option<&str>,
    ) -> Result<(Vec<u8>, ReadMeter, String, Vec<u8>)> {
        let mut tx = self.catalog.0.begin().await?;
        let (domain, manifest, secret) = self.verified_manifest(&mut tx, id).await?;
        ensure!(
            kind.map_or(manifest.kind != "attachment", |k| k == manifest.kind),
            "payload kind mismatch"
        );
        let result = self
            .reconstruct(&mut tx, &domain, &secret, &manifest)
            .await?;
        tx.commit().await?;
        Ok((result.0, result.1, domain, secret))
    }
    pub async fn active_domain(&self, domain: &str) -> Result<bool> {
        Ok(sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM payload_domain WHERE id=$1 AND NOT erased AND encryption_key IS NOT NULL)")
            .bind(domain).fetch_one(&self.catalog.0).await?)
    }

    pub async fn inventory(&self, subject: &str, policy: &str) -> Result<serde_json::Value> {
        let domain = self.domain(subject, policy)?;
        let mut tx = self.catalog.0.begin().await?;
        self.lock(&mut tx, &domain).await?;
        let prefix = Path::from(self.prefix(&domain));
        let mut objects = self.store.list(Some(&prefix));
        let mut packs = BTreeMap::new();
        while let Some(obj) = objects.try_next().await? {
            packs.insert(obj.location.to_string(), obj.size);
        }
        let metadata:i64=sqlx::query_scalar("SELECT (SELECT COALESCE(sum(pg_column_size(m)),0) FROM payload_manifest m WHERE domain=$1)
           +(SELECT COALESCE(sum(pg_column_size(c)),0) FROM payload_chunk c WHERE domain=$1)
           +(SELECT COALESCE(sum(pg_column_size(d)),0) FROM payload_domain d WHERE id=$1)").bind(&domain).fetch_one(&mut *tx).await?;
        let bytes: u64 = packs.values().sum();
        tx.commit().await?;
        Ok(
            serde_json::json!({"pack_bytes":bytes,"metadata_bytes":metadata,"packs":packs,"stored_bytes":bytes+metadata as u64}),
        )
    }
    pub async fn maintain(&self, subject: &str, policy: &str, op: &str) -> Result<()> {
        let domain = self.domain(subject, policy)?;
        let mut tx = self.catalog.0.begin().await?;
        self.lock(&mut tx, &domain).await?;
        let (held, erased): (bool, bool) =
            sqlx::query_as("SELECT held,erased FROM payload_domain WHERE id=$1")
                .bind(&domain)
                .fetch_one(&mut *tx)
                .await?;
        match op {
            "hold" | "release_hold" => {
                ensure!(!erased, "payload erased");
                sqlx::query("UPDATE payload_domain SET held=$2 WHERE id=$1")
                    .bind(&domain)
                    .bind(op == "hold")
                    .execute(&mut *tx)
                    .await?;
            }
            "erase" => {
                ensure!(!held, "subject has an active hold");
                sqlx::query(
                    "UPDATE payload_domain SET erased=true,encryption_key=NULL WHERE id=$1",
                )
                .bind(&domain)
                .execute(&mut *tx)
                .await?;
                sqlx::query("DELETE FROM payload_chunk WHERE domain=$1")
                    .bind(&domain)
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await?;
                let prefix = Path::from(self.prefix(&domain));
                let mut objects = self.store.list(Some(&prefix));
                while let Some(meta) = objects.try_next().await? {
                    self.store.delete(&meta.location).await?;
                }
                return Ok(());
            }
            "compact" => {
                ensure!(!erased, "payload erased");
                let rows:Vec<(String,String,i64,i64,i64)>=sqlx::query_as("SELECT id,pack,off_bytes,stored_bytes,raw_bytes FROM payload_chunk WHERE domain=$1 ORDER BY id").bind(&domain).fetch_all(&mut *tx).await?;
                let mut pack = Vec::new();
                let mut name = format!("{}/{}", self.prefix(&domain), Uuid::new_v4());
                for (id, old, off, len, raw) in rows {
                    if pack.len() >= 4 * 1024 * 1024 {
                        self.store
                            .put(&Path::from(name.as_str()), std::mem::take(&mut pack).into())
                            .await?;
                        name = format!("{}/{}", self.prefix(&domain), Uuid::new_v4());
                    }
                    let offset = pack.len() as i64;
                    pack.extend(
                        self.body(&(old, off, len, raw), &mut ReadMeter::default())
                            .await?,
                    );
                    sqlx::query(
                        "UPDATE payload_chunk SET pack=$3,off_bytes=$4 WHERE domain=$1 AND id=$2",
                    )
                    .bind(&domain)
                    .bind(id)
                    .bind(&name)
                    .bind(offset)
                    .execute(&mut *tx)
                    .await?;
                }
                if !pack.is_empty() {
                    self.store
                        .put(&Path::from(name.as_str()), pack.into())
                        .await?;
                }
            }
            _ => anyhow::bail!("unknown maintenance operation"),
        }
        tx.commit().await?;
        Ok(())
    }
}
