//! Content-addressed aligned WAL frames. All lengths and checksums are little endian.
use anyhow::{Result, ensure};
use bytes::Bytes;
use crc::{CRC_32_ISCSI, Crc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;
const MAGIC: &[u8; 8] = b"TRJWAL09";
pub const ALIGN: usize = 4096;
const FIXED: usize = 32;
const CRC: Crc<u32> = Crc::<u32>::new(&CRC_32_ISCSI);
#[derive(Debug, Serialize, Deserialize)]
pub struct Decision {
    pub scope: String,
    pub incarnation: Uuid,
    pub partition: i16,
    pub epoch: i64,
    pub seq: i64,
    pub protocol: String,
    pub token: String,
    pub count: i32,
    pub digest: String,
}
pub fn digest(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}
pub fn encode(decision: &Decision, body: &[u8]) -> Result<Bytes> {
    let meta = serde_json::to_vec(decision)?;
    let used = FIXED + meta.len() + body.len();
    ensure!(used <= 8 * 1024 * 1024, "oversized frame");
    let mut out = vec![0; used.next_multiple_of(ALIGN)];
    out[..8].copy_from_slice(MAGIC);
    for (off, n) in [
        (8, 1),
        (12, meta.len() as u32),
        (16, body.len() as u32),
        (20, CRC.checksum(&meta)),
        (24, CRC.checksum(body)),
    ] {
        out[off..off + 4].copy_from_slice(&n.to_le_bytes());
    }
    let checksum = CRC.checksum(&out[..28]);
    out[28..32].copy_from_slice(&checksum.to_le_bytes());
    out[FIXED..FIXED + meta.len()].copy_from_slice(&meta);
    out[FIXED + meta.len()..used].copy_from_slice(body);
    Ok(out.into())
}
pub fn decode(frame: Bytes) -> Result<(Decision, Bytes)> {
    ensure!(
        frame.len() >= ALIGN
            && frame.len().is_multiple_of(ALIGN)
            && frame.len() <= 8 * 1024 * 1024
            && &frame[..8] == MAGIC,
        "invalid frame length or magic"
    );
    let num = |off: usize| u32::from_le_bytes(frame[off..off + 4].try_into().unwrap());
    ensure!(
        num(8) == 1 && num(28) == CRC.checksum(&frame[..28]),
        "invalid WAL header"
    );
    let split = FIXED + num(12) as usize;
    let end = split + num(16) as usize;
    ensure!(
        end <= frame.len()
            && end.next_multiple_of(ALIGN) == frame.len()
            && frame[end..].iter().all(|v| *v == 0),
        "invalid frame bounds"
    );
    let meta = &frame[FIXED..split];
    let body = frame.slice(split..end);
    ensure!(
        CRC.checksum(meta) == num(20) && CRC.checksum(&body) == num(24),
        "WAL checksum mismatch"
    );
    let decision: Decision = serde_json::from_slice(meta)?;
    ensure!(
        (0..2).contains(&decision.partition)
            && decision.epoch > 0
            && decision.seq > 0
            && decision.count > 0
            && digest(&body) == decision.digest,
        "invalid WAL decision"
    );
    Ok((decision, body))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_corruption_and_truncation() {
        let d = Decision {
            scope: "t/p".into(),
            incarnation: Uuid::nil(),
            partition: 0,
            epoch: 1,
            seq: 7,
            protocol: "native".into(),
            token: "b".into(),
            count: 1,
            digest: digest(b"body"),
        };
        let frame = encode(&d, b"body").unwrap();
        assert_eq!(decode(frame.clone()).unwrap().1.as_ref(), b"body");
        for pos in [
            0,
            12,
            28,
            40,
            FIXED + serde_json::to_vec(&d).unwrap().len(),
            4095,
        ] {
            let mut bad = frame.to_vec();
            bad[pos] ^= 1;
            assert!(decode(bad.into()).is_err());
        }
        assert!(decode(frame.slice(..100)).is_err());
    }
}
