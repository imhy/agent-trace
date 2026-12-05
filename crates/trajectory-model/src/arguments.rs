use anyhow::{Result, ensure};
use serde_json::Value;
use sha2::{Digest, Sha256};

/// Canonical replay arguments v1. Sort object keys by UTF-8 bytes at every depth,
/// preserve array order and exact integers, and fold equivalent small integral floats.
pub fn argument_digest(args: &Value) -> Result<String> {
    ensure!(args.is_object(), "tool arguments must be a JSON object");
    fn emit(v: &Value, out: &mut Vec<u8>) -> Result<()> {
        match v {
            Value::Object(map) => {
                out.push(b'{');
                let mut keys: Vec<_> = map.keys().collect();
                keys.sort();
                for (i, key) in keys.into_iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    serde_json::to_writer(&mut *out, key)?;
                    out.push(b':');
                    emit(&map[key], out)?;
                }
                out.push(b'}');
            }
            Value::Array(values) => {
                out.push(b'[');
                for (i, v) in values.iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    emit(v, out)?;
                }
                out.push(b']');
            }
            Value::Number(n)
                if n.is_f64()
                    && n.as_f64().is_some_and(|f| {
                        f.fract() == 0.0 && f.abs() <= 9_007_199_254_740_991.0
                    }) =>
            {
                serde_json::to_writer(out, &(n.as_f64().unwrap() as i64))?;
            }
            _ => serde_json::to_writer(out, v)?,
        }
        Ok(())
    }
    let mut bytes = b"trajectory/arguments/v1\0".to_vec();
    emit(args, &mut bytes)?;
    Ok(hex::encode(Sha256::digest(bytes)))
}
