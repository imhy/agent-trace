//! The negative prefilter is safe only on complete, escape-free input.
use anyhow::Result;
use serde::Serialize;
use serde_json::Value;

#[derive(Default, Serialize)]
pub struct Counters {
    pub byte_rejections: usize,
    pub decoded: usize,
}

pub fn matches(
    raw: &str,
    path: &[String],
    literal: &str,
    exhaustive: bool,
    counters: &mut Counters,
) -> Result<bool> {
    if !exhaustive && raw.len() <= 4096 && !raw.contains('\\') && !raw.contains(literal) {
        counters.byte_rejections += 1;
        return Ok(false);
    }
    counters.decoded += 1;
    let document: Value = serde_json::from_str(raw)?;
    Ok(at_path(&document, path, literal))
}

fn at_path(value: &Value, path: &[String], literal: &str) -> bool {
    match (value, path.split_first()) {
        (Value::Array(items), _) => items.iter().any(|v| at_path(v, path, literal)),
        (Value::Object(map), Some((key, rest))) => {
            map.get(key).is_some_and(|v| at_path(v, rest, literal))
        }
        (Value::String(text), None) => text.contains(literal),
        _ => false,
    }
}
