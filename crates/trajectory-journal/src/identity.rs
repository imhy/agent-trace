//! Partition coverage is measured in registered batch sequences. Both partitions must
//! cover the same observed catalog cut before a negative can bypass the exact directory.
use anyhow::{Result, ensure};
use sha2::{Digest, Sha256};
use sqlx::PgConnection;
use uuid::Uuid;

fn mix(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}
fn identity(protocol: &str, token: &str) -> u64 {
    let mut sha = Sha256::new();
    sha.update((protocol.len() as u64).to_le_bytes());
    sha.update(protocol);
    sha.update(token);
    u64::from_le_bytes(sha.finalize()[..8].try_into().unwrap())
}
struct Cuckoo {
    buckets: Vec<[u16; 4]>,
}
impl Cuckoo {
    fn new(cap: usize) -> Self {
        Self {
            buckets: vec![[0; 4]; (cap.div_ceil(2)).max(2).next_power_of_two()],
        }
    }
    fn alternate(&self, bucket: usize, tag: u16) -> usize {
        bucket ^ ((mix(tag as u64) as usize | 1) & (self.buckets.len() - 1))
    }
    fn positions(&self, key: u64) -> (usize, usize, u16) {
        let first = key as usize & (self.buckets.len() - 1);
        let tag = (key >> 48) as u16 | 1;
        (first, self.alternate(first, tag), tag)
    }
    fn contains(&self, key: u64) -> bool {
        let (a, b, f) = self.positions(key);
        self.buckets[a].contains(&f) || self.buckets[b].contains(&f)
    }
    fn insert(&mut self, key: u64) -> bool {
        let (a, b, mut f) = self.positions(key);
        for i in [a, b] {
            if let Some(empty) = self.buckets[i].iter_mut().find(|x| **x == 0) {
                *empty = f;
                return true;
            }
        }
        let mut i = a;
        for kick in 0..64 {
            let slot = (mix(key.wrapping_add(kick)) % 4) as usize;
            std::mem::swap(&mut self.buckets[i][slot], &mut f);
            i = self.alternate(i, f);
            if let Some(empty) = self.buckets[i].iter_mut().find(|x| **x == 0) {
                *empty = f;
                return true;
            }
        }
        false // The caller discards the mutated table before it can serve a negative.
    }
}
/// Banded GF(2) elimination. Each key constrains one 64-column ribbon to its fingerprint.
struct Ribbon {
    seed: u64,
    slots: Vec<u8>,
}
impl Ribbon {
    fn equation(key: u64, seed: u64, n: usize) -> (usize, u64, u8) {
        let h = mix(key ^ seed);
        (
            (h as usize) % (n - 63),
            mix(h ^ 0x57932819) | 1,
            (mix(h ^ 0xf1680a35) >> 56) as u8,
        )
    }
    fn build(keys: &[u64]) -> Option<Self> {
        let n = keys.len() * 5 / 4 + 64;
        for seed in 0..8 {
            let mut rows = vec![(0u64, 0u8); n];
            let mut consistent = true;
            for key in keys {
                let (mut base, mut mask, mut rhs) = Self::equation(*key, seed, n);
                loop {
                    if mask == 0 {
                        consistent = rhs == 0;
                        break;
                    }
                    let shift = mask.trailing_zeros();
                    base += shift as usize;
                    mask >>= shift;
                    let pivot = rows[base];
                    if pivot.0 == 0 {
                        rows[base] = (mask, rhs);
                        break;
                    }
                    mask ^= pivot.0;
                    rhs ^= pivot.1;
                }
                if !consistent {
                    break;
                }
            }
            if consistent {
                let mut slots = vec![0; n];
                for (i, (mask, rhs)) in rows.into_iter().enumerate().rev() {
                    slots[i] = rhs ^ Self::parity(&slots, i, mask & !1);
                }
                let filter = Self { seed, slots };
                if keys.iter().all(|key| filter.contains(*key)) {
                    return Some(filter);
                }
            }
        }
        None
    }
    fn parity(slots: &[u8], i: usize, mut mask: u64) -> u8 {
        let mut out = 0;
        while mask != 0 {
            out ^= slots[i + mask.trailing_zeros() as usize];
            mask &= mask - 1;
        }
        out
    }
    fn contains(&self, key: u64) -> bool {
        let (i, m, r) = Self::equation(key, self.seed, self.slots.len());
        Self::parity(&self.slots, i, m) == r
    }
}

struct Partition {
    owner: Option<(Uuid, i64, i64)>,
    next: i64,
    active: Cuckoo,
    keys: Vec<u64>,
    sealed: Vec<Ribbon>,
}
impl Partition {
    fn new(cap: usize) -> Self {
        Self {
            owner: None,
            next: 1,
            active: Cuckoo::new(cap),
            keys: vec![],
            sealed: vec![],
        }
    }
    fn push(&mut self, key: u64, cap: usize) -> bool {
        self.keys.push(key);
        if self.keys.len() == cap || !self.active.insert(key) {
            let Some(sealed) = Ribbon::build(&self.keys) else {
                return false;
            };
            self.sealed.push(sealed);
            self.keys.clear();
            self.active = Cuckoo::new(cap);
        }
        self.next += 1;
        true
    }
    fn contains(&self, key: u64) -> bool {
        self.active.contains(key) || self.sealed.iter().any(|f| f.contains(key))
    }
}
pub struct Directory {
    partitions: [Partition; 2],
    cap: usize,
    trace: bool,
}
impl Directory {
    pub fn from_env() -> Result<Option<Self>> {
        let mode = trajectory_model::setting("TRAJECTORY_IDENTITY", "exact");
        if mode == "exact" {
            return Ok(None);
        }
        ensure!(mode == "tiered", "unknown TRAJECTORY_IDENTITY");
        let cap: usize =
            trajectory_model::setting("TRAJECTORY_IDENTITY_SEGMENT", "1024").parse()?;
        ensure!(
            (2..=1048576).contains(&cap),
            "invalid identity segment size"
        );
        Ok(Some(Self {
            partitions: std::array::from_fn(|_| Partition::new(cap)),
            cap,
            trace: std::env::var_os("TRAJECTORY_IDENTITY_TRACE").is_some(),
        }))
    }
    pub async fn negative(
        &mut self,
        conn: &mut PgConnection,
        protocol: &str,
        token: &str,
    ) -> Result<bool> {
        let heads:Vec<(i16,Uuid,i64,i64,i64)>=sqlx::query_as("SELECT partition,incarnation,generation,next_batch,e.value FROM source_head CROSS JOIN identity_epoch e ORDER BY partition").fetch_all(&mut *conn).await?;
        if heads.len() != 2 {
            return Ok(false);
        }
        for (p, inc, generation, end, erasure) in heads {
            let part = &mut self.partitions[p as usize];
            if part.owner != Some((inc, generation, erasure)) || part.next > end {
                *part = Partition::new(self.cap);
                part.owner = Some((inc, generation, erasure));
            }
            while part.next < end {
                let rows:Vec<(i64,String,String)>=sqlx::query_as("SELECT batch_seq,protocol,token FROM receipt_batch WHERE partition=$1 AND incarnation=$2 AND batch_seq >= $3 AND batch_seq < $4 ORDER BY batch_seq LIMIT 1024")
                    .bind(p).bind(inc).bind(part.next).bind(end).fetch_all(&mut *conn).await?;
                if rows.is_empty() {
                    return Ok(false);
                }
                for (seq, proto, tok) in rows {
                    if part.next != seq || !part.push(identity(&proto, &tok), self.cap) {
                        *part = Partition::new(self.cap);
                        return Ok(false);
                    }
                }
            }
        }
        let negative = !self
            .partitions
            .iter()
            .any(|p| p.contains(identity(protocol, token)));
        if self.trace {
            eprintln!(
                "identity_filter negative={} ribbons={}",
                negative,
                self.partitions
                    .iter()
                    .map(|p| p.sealed.len())
                    .sum::<usize>()
            );
        }
        Ok(negative)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn no_false_negative_through_rollover() {
        let mut part = Partition::new(33);
        for i in 0..400 {
            assert!(part.push(mix(i), 33));
            assert!((0..=i).all(|j| part.contains(mix(j))));
        }
        assert!(part.sealed.len() >= 12);
        assert!((400..800).any(|j| !part.contains(mix(j))));
    }
}
