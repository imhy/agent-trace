use anyhow::{Result, ensure};
use serde_json::{Value, json};
use std::time::Instant;
use trajectory_writer::latency::Histogram;

fn rows(n: usize) -> Vec<Value> {
    (0..n).map(|i|json!({"start_time":"2026-01-01T00:00:00Z","end_time":format!("2026-01-01T00:00:00.{:09}Z",(i*37)%999_999_999)})).collect()
}
fn main() -> Result<()> {
    let mut samples = rows(4096);
    let mut signed = Histogram::restore(&samples)?;
    let (mut signed_ns, mut rebuild_ns) = (0, 0);
    for i in 0..64 {
        let index = i * 63;
        let old = samples[index].clone();
        samples[index]["end_time"] = json!(format!("2026-01-01T00:05:00.{:09}Z", i * 4321));
        let start = Instant::now();
        signed.change("project", &[old], &samples[index..index + 1])?;
        signed_ns += start.elapsed().as_nanos();
        let start = Instant::now();
        let rebuilt = Histogram::restore(&samples)?;
        rebuild_ns += start.elapsed().as_nanos();
        ensure!(
            signed.snapshot("project")? == rebuilt.snapshot("project")?,
            "incremental and rebuilt population differ"
        );
    }
    let mut empty = Histogram::default();
    ensure!(
        empty.change("project", &samples[..1], &[]).is_err(),
        "negative bucket accepted"
    );
    println!(
        "{}",
        json!({"samples":samples.len(),"corrections":64,"signed_ns":signed_ns as u64,"rebuild_ns":rebuild_ns as u64,
        "serialized_state_bytes":serde_json::to_vec(&signed.snapshot("project")?)?.len(),"default":"signed"})
    );
    Ok(())
}
