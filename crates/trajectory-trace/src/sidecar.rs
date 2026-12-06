//! Immutable per-Lance-version lexical sidecar. Leaf-local byte trigram positions
//! allow a literal match only when every posting intersects at the same leaf and offset.
use anyhow::{Context, Result, ensure};
use crc::{CRC_32_ISCSI, Crc};
use fst::{Map, MapBuilder};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use roaring::RoaringTreemap;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use simd_json::{Node, StaticNode};
use std::collections::{BTreeMap, BTreeSet};
use trajectory_catalog::TableVersion;
use trajectory_model::Scope;

const BLOCK: usize = 65536;
const LIMIT: u64 = (1 << 20) - 1;
const CRC: Crc<u32> = Crc::<u32>::new(&CRC_32_ISCSI);
pub fn locator(scope: &Scope, table: &TableVersion) -> String {
    let id = Sha256::digest(serde_json::to_vec(&(&table.uri, table.version)).unwrap());
    scope.object(&format!("lexical/{}.trjsidx", hex::encode(id)))
}
#[derive(Default, Serialize, Deserialize)]
struct Metadata {
    rows: Vec<String>,
    leaves: Vec<u32>,
    residual: BTreeSet<u32>,
    // Coverage by observed leaf type. Per-path validity is decided by the residual kernel.
    validity: [BTreeSet<u32>; 7],
}
type Terms = BTreeMap<Vec<u8>, RoaringTreemap>;
type Leaves = Vec<(Vec<u8>, String)>;
fn walk(
    nodes: &[Node],
    cursor: &mut usize,
    path: &mut Vec<String>,
    out: &mut Leaves,
    states: &mut BTreeSet<usize>,
) -> Result<()> {
    ensure!(path.len() <= 64 && out.len() <= 8192, "overflow");
    let node = nodes[*cursor];
    *cursor += 1;
    match node {
        Node::Object { len, .. } => {
            let mut keys = BTreeSet::new();
            for _ in 0..len {
                let Node::String(k) = nodes[*cursor] else {
                    anyhow::bail!("invalid key")
                };
                *cursor += 1;
                if !keys.insert(k) {
                    states.insert(4);
                    anyhow::bail!("duplicate key");
                }
                path.push(k.to_owned());
                walk(nodes, cursor, path, out, states)?;
                path.pop();
            }
        }
        Node::Array { len, .. } => {
            for _ in 0..len {
                walk(nodes, cursor, path, out, states)?;
            }
        }
        Node::String(s) => {
            out.push((serde_json::to_vec(path)?, s.into()));
            states.insert(0);
        }
        Node::Static(StaticNode::Null) => {
            states.insert(2);
        }
        _ => {
            states.insert(3);
        }
    }
    Ok(())
}
fn dictionary(entries: impl Iterator<Item = (Vec<u8>, u64)>) -> Result<Vec<u8>> {
    let mut map = MapBuilder::memory();
    for (key, value) in entries {
        map.insert(key, value)?;
    }
    Ok(map.into_inner()?)
}
fn put_posting(post: &mut Vec<u8>, bytes: &[u8]) -> Result<u64> {
    let length = bytes.len() as u64;
    let offset = post.len() as u64;
    ensure!(offset < 1 << 44, "posting offset overflow");
    if length >= LIMIT {
        post.extend_from_slice(&length.to_le_bytes());
    }
    post.extend_from_slice(&CRC.checksum(bytes).to_le_bytes());
    post.extend_from_slice(bytes);
    Ok((offset << 20) | length.min(LIMIT))
}
pub fn build(key: &str, rows: &[Value]) -> Result<Vec<u8>> {
    let mut metadata = Metadata::default();
    let mut paths = BTreeMap::new();
    let mut terms = Terms::new();
    for row in rows {
        let Some(raw) = row["document"].as_str() else {
            continue;
        };
        let row_id = u32::try_from(metadata.rows.len())?;
        metadata
            .rows
            .push(row["run_id"].as_str().context("missing run ID")?.into());
        let mut bytes = raw.as_bytes().to_vec();
        let mut leaves = vec![];
        let mut states = BTreeSet::new();
        let parsed = match simd_json::to_tape(&mut bytes) {
            Ok(t) => walk(&t.0, &mut 0, &mut vec![], &mut leaves, &mut states).is_ok(),
            Err(_) => {
                states.insert(
                    if serde_json::from_str::<&serde_json::value::RawValue>(raw).is_ok() {
                        5
                    } else {
                        6
                    },
                );
                false
            }
        };
        for s in states {
            metadata.validity[s].insert(row_id);
        }
        if !parsed || leaves.iter().map(|(_, s)| s.len()).sum::<usize>() > 8192 {
            metadata.residual.insert(row_id);
            continue;
        }
        for (path, s) in leaves {
            let next = paths.len() as u32;
            let id = *paths.entry(path).or_insert(next);
            let leaf = u32::try_from(metadata.leaves.len())?;
            metadata.leaves.push(row_id);
            for (offset, gram) in s.as_bytes().windows(3).enumerate() {
                let mut k = id.to_be_bytes().to_vec();
                k.push(0);
                k.extend(gram);
                terms
                    .entry(k)
                    .or_default()
                    .insert((u64::from(leaf) << 32) | offset as u64);
            }
        }
    }
    let path_dict = dictionary(paths.into_iter().map(|(k, v)| (k, u64::from(v))))?;
    let mut posting = vec![];
    let mut descriptors = vec![];
    for (key, bits) in terms {
        let mut bytes = vec![];
        bits.serialize_into(&mut bytes)?;
        descriptors.push((key, put_posting(&mut posting, &bytes)?));
    }
    let term_dict = dictionary(descriptors.into_iter())?;
    let mut out = vec![0; BLOCK];
    out[..8].copy_from_slice(b"TRJSIDX1");
    out[8..12].copy_from_slice(&1u32.to_le_bytes());
    out[12..16].copy_from_slice(&1u32.to_le_bytes());
    out[16..48].copy_from_slice(&Sha256::digest(key.as_bytes()));
    for (i, section) in [
        path_dict,
        term_dict,
        serde_json::to_vec(&metadata)?,
        posting,
    ]
    .into_iter()
    .enumerate()
    {
        let start = out.len();
        let len = section.len();
        let off = 48 + i * 48;
        out[off..off + 8].copy_from_slice(&(start as u64).to_le_bytes());
        out[off + 8..off + 16].copy_from_slice(&(len as u64).to_le_bytes());
        out[off + 16..off + 48].copy_from_slice(&Sha256::digest(&section));
        out.extend(section);
        out.resize(out.len().next_multiple_of(BLOCK), 0);
    }
    let crc = CRC.checksum(&out[..240]);
    out[240..244].copy_from_slice(&crc.to_le_bytes());
    Ok(out)
}

#[derive(Default, Serialize)]
pub struct Io {
    pub index_bytes: u64,
    pub gets: u64,
    pub charged_bytes: u64,
    pub gap_bytes: u64,
}
impl Io {
    async fn get(
        &mut self,
        store: &dyn ObjectStore,
        path: &Path,
        start: u64,
        end: u64,
        grant: u64,
    ) -> Result<Vec<u8>> {
        let len = end.checked_sub(start).context("invalid range")?;
        ensure!(
            len <= grant.saturating_sub(self.charged_bytes),
            "sidecar byte grant exceeded"
        );
        if len == 0 {
            return Ok(vec![]);
        }
        let data = store.get_range(path, start..end).await?;
        ensure!(data.len() as u64 == len, "short sidecar");
        self.gets += 1;
        self.charged_bytes += len;
        Ok(data.to_vec())
    }
}
fn number(s: &[u8]) -> u64 {
    u64::from_le_bytes(s.try_into().unwrap())
}
struct Section {
    start: u64,
    len: u64,
    hash: Vec<u8>,
}
pub async fn candidates(
    store: &dyn ObjectStore,
    key: &str,
    path: &[String],
    literal: &str,
    grant: u64,
    gap: u64,
    io: &mut Io,
) -> Result<BTreeSet<String>> {
    ensure!(literal.len() >= 3, "short literal requires residual scan");
    let object = Path::from(key);
    let head = io.get(store, &object, 0, BLOCK as u64, grant).await?;
    ensure!(
        &head[..8] == b"TRJSIDX1"
            && head[8..16] == [1, 0, 0, 0, 1, 0, 0, 0]
            && head[16..48] == Sha256::digest(key.as_bytes())[..]
            && head[240..244] == CRC.checksum(&head[..240]).to_le_bytes(),
        "wrong sidecar identity or header"
    );
    let mut sections = vec![];
    let mut minimum = BLOCK as u64;
    for h in head[48..240].chunks_exact(48) {
        let start = number(&h[..8]);
        let len = number(&h[8..16]);
        ensure!(start == minimum, "invalid section order");
        minimum = start
            .checked_add(len)
            .and_then(|n| n.checked_next_multiple_of(BLOCK as u64))
            .context("invalid section bounds")?;
        sections.push(Section {
            start,
            len,
            hash: h[16..48].to_vec(),
        });
    }
    io.index_bytes = minimum;
    let base = sections[0].start;
    let end = sections[2].start + sections[2].len;
    let dir = io.get(store, &object, base, end, grant).await?;
    let section = |i: usize| -> Result<&[u8]> {
        let s = &sections[i];
        let a = (s.start - base) as usize;
        let b = a + s.len as usize;
        let bytes = dir.get(a..b).context("invalid directory range")?;
        ensure!(
            Sha256::digest(bytes)[..] == s.hash,
            "invalid section checksum"
        );
        Ok(bytes)
    };
    let paths = Map::new(section(0)?)?;
    let terms = Map::new(section(1)?)?;
    let metadata: Metadata = serde_json::from_slice(section(2)?)?;
    let mut selected = metadata.residual.clone();
    if let Some(id) = paths.get(serde_json::to_vec(path)?) {
        let mut keys = vec![];
        for gram in literal.as_bytes().windows(3) {
            let mut k = u32::try_from(id)?.to_be_bytes().to_vec();
            k.push(0);
            k.extend(gram);
            let Some(descriptor) = terms.get(k) else {
                keys.clear();
                break;
            };
            keys.push(descriptor);
        }
        let post = &sections[3];
        let mut ranges = vec![];
        for desc in keys.iter().copied().collect::<BTreeSet<_>>() {
            let relative = desc >> 20;
            let mut len = desc & LIMIT;
            let mut prefix = 0;
            ensure!(relative <= post.len, "invalid posting pointer");
            let at = post.start + relative;
            if len == LIMIT {
                ensure!(post.len - relative >= 8, "invalid overflow pointer");
                len = number(&io.get(store, &object, at, at + 8, grant).await?);
                ensure!(len >= LIMIT, "invalid overflow descriptor");
                prefix = 8;
            }
            ensure!(
                post.len - relative >= 4 + prefix && len <= post.len - relative - prefix - 4,
                "invalid posting length"
            );
            ranges.push((at + prefix, at + prefix + 4 + len, desc));
        }
        ranges.sort();
        let mut lists = BTreeMap::new();
        let mut i = 0;
        while i < ranges.len() {
            let start = ranges[i].0;
            let mut end = ranges[i].1;
            let mut j = i + 1;
            while j < ranges.len()
                && ranges[j].0.saturating_sub(end) <= gap
                && ranges[j].1 - start <= grant.saturating_sub(io.charged_bytes)
            {
                io.gap_bytes += ranges[j].0.saturating_sub(end);
                end = end.max(ranges[j].1);
                j += 1;
            }
            let bytes = io.get(store, &object, start, end, grant).await?;
            for &(a, b, k) in &ranges[i..j] {
                let raw = &bytes[(a - start) as usize..(b - start) as usize];
                ensure!(
                    raw[..4] == CRC.checksum(&raw[4..]).to_le_bytes(),
                    "invalid posting checksum"
                );
                lists.insert(k, RoaringTreemap::deserialize_from(&raw[4..])?);
            }
            i = j;
        }
        if let Some(first) = keys.first() {
            for pos in lists[first].iter() {
                let leaf = pos >> 32;
                if keys.iter().enumerate().skip(1).all(|(i, k)| {
                    pos.checked_add(i as u64)
                        .is_some_and(|p| p >> 32 == leaf && lists[k].contains(p))
                }) {
                    selected.insert(*metadata.leaves.get(leaf as usize).context("invalid leaf")?);
                }
            }
        }
    }
    selected
        .into_iter()
        .map(|row| {
            metadata
                .rows
                .get(row as usize)
                .cloned()
                .context("invalid residual row")
        })
        .collect()
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn overflow_and_alignment() {
        let mut post = vec![];
        let bytes = vec![1; LIMIT as usize + 32];
        assert_eq!(put_posting(&mut post, &bytes).unwrap(), LIMIT);
        assert_eq!(number(&post[..8]), bytes.len() as u64);
        let object = build("example", &[]).unwrap();
        assert_eq!(&object[..8], b"TRJSIDX1");
        assert!(object.len().is_multiple_of(BLOCK));
    }
}

#[cfg(test)]
mod integrity {
    use super::*;
    use object_store::memory::InMemory;
    #[tokio::test]
    async fn damaged_sections_never_prove_absence() {
        let store = InMemory::new();
        let path = Path::from("golden");
        let index = build(
            "golden",
            &[serde_json::json!({"run_id":"r","document":"{\"a\":\"xyz\"}"})],
        )
        .unwrap();
        let fields = vec!["a".into()];
        store.put(&path, index.clone().into()).await.unwrap();
        assert_eq!(
            candidates(
                &store,
                "golden",
                &fields,
                "xyz",
                1000000,
                65536,
                &mut Io::default()
            )
            .await
            .unwrap(),
            BTreeSet::from(["r".into()])
        );
        for pos in [
            12,
            number(&index[48..56]) as usize,
            number(&index[96..104]) as usize,
            number(&index[144..152]) as usize,
            number(&index[192..200]) as usize,
        ] {
            let mut bad = index.clone();
            bad[pos] ^= 1;
            store.put(&path, bad.into()).await.unwrap();
            assert!(
                candidates(
                    &store,
                    "golden",
                    &fields,
                    "xyz",
                    1000000,
                    65536,
                    &mut Io::default()
                )
                .await
                .is_err()
            );
            store
                .put(&path, index[..pos].to_vec().into())
                .await
                .unwrap();
            assert!(
                candidates(
                    &store,
                    "golden",
                    &fields,
                    "xyz",
                    1000000,
                    65536,
                    &mut Io::default()
                )
                .await
                .is_err()
            );
        }
    }
}
