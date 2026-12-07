//! Authorized literal search over individual JSON string leaves.
pub mod document;
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{MapAccess, Visitor},
};
use serde_json::value::RawValue;
use simd_json::{Node, StaticNode};
use std::{collections::BTreeMap, fmt};

#[derive(Default, Serialize)]
pub struct Counters {
    pub byte_rejections: usize,
    pub decoded: usize,
    pub tape_rows: usize,
    pub scalar_rows: usize,
    pub validity: BTreeMap<&'static str, usize>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Finding {
    pub state: &'static str,
    pub hit: bool,
}
impl Finding {
    fn state(state: &'static str) -> Self {
        Self { state, hit: false }
    }
    fn string(value: &str, needle: &str) -> Self {
        Self {
            state: "valid",
            hit: value.contains(needle),
        }
    }
    fn merge(self, other: Self) -> Self {
        const ORDER: [&str; 7] = [
            "absent",
            "json_null",
            "type_error",
            "numeric_overflow",
            "valid",
            "duplicate_key_ambiguous",
            "invalid_encoding",
        ];
        if self.state == other.state {
            return Self {
                state: self.state,
                hit: self.hit || other.hit,
            };
        }
        if ORDER.iter().position(|v| *v == self.state)
            > ORDER.iter().position(|v| *v == other.state)
        {
            self
        } else {
            other
        }
    }
}
/// Raw children preserve duplicate keys and numeric spelling for the reference evaluator.
struct Pairs(Vec<(String, Box<RawValue>)>);
impl<'de> Deserialize<'de> for Pairs {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Object;
        impl<'de> Visitor<'de> for Object {
            type Value = Pairs;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("object")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Pairs, A::Error> {
                let mut out = vec![];
                while let Some(entry) = map.next_entry()? {
                    out.push(entry);
                }
                Ok(Pairs(out))
            }
        }
        d.deserialize_map(Object)
    }
}
fn scalar(raw: &RawValue, path: &[String], literal: &str) -> Finding {
    let s = raw.get();
    match s.as_bytes()[0] {
        b'{' => {
            let Some((key, rest)) = path.split_first() else {
                return Finding::state("type_error");
            };
            let Ok(Pairs(fields)) = serde_json::from_str(s) else {
                return Finding::state("invalid_encoding");
            };
            let mut selected = fields.iter().filter(|(k, _)| k == key);
            let Some((_, value)) = selected.next() else {
                return Finding::state("absent");
            };
            if selected.next().is_some() {
                Finding::state("duplicate_key_ambiguous")
            } else {
                scalar(value, rest, literal)
            }
        }
        b'[' => match serde_json::from_str::<Vec<Box<RawValue>>>(s) {
            Ok(items) => items.iter().fold(Finding::state("absent"), |a, b| {
                a.merge(scalar(b, path, literal))
            }),
            Err(_) => Finding::state("invalid_encoding"),
        },
        b'"' if path.is_empty() => serde_json::from_str::<String>(s)
            .map(|v| Finding::string(&v, literal))
            .unwrap_or(Finding::state("invalid_encoding")),
        b'n' if path.is_empty() => Finding::state("json_null"),
        b'0'..=b'9' | b'-' if path.is_empty() && overflow(s) => Finding::state("numeric_overflow"),
        _ => Finding::state("type_error"),
    }
}
fn overflow(s: &str) -> bool {
    if s.contains(['e', 'E', '.']) {
        s.parse::<f64>().map_or(true, |n| !n.is_finite())
    } else {
        s.parse::<i64>().is_err() && s.parse::<u64>().is_err()
    }
}
fn next(nodes: &[Node], i: usize) -> usize {
    match nodes[i] {
        Node::Object { count, .. } | Node::Array { count, .. } => i + 1 + count,
        _ => i + 1,
    }
}
fn tape(nodes: &[Node], i: usize, path: &[String], literal: &str) -> Finding {
    match nodes[i] {
        Node::Object { len, .. } => {
            let Some((key, rest)) = path.split_first() else {
                return Finding::state("type_error");
            };
            let mut j = i + 1;
            let mut selected = None;
            for _ in 0..len {
                if matches!(nodes[j],Node::String(k) if k==key) {
                    if selected.is_some() {
                        return Finding::state("duplicate_key_ambiguous");
                    }
                    selected = Some(j + 1);
                }
                j = next(nodes, j + 1);
            }
            selected
                .map(|j| tape(nodes, j, rest, literal))
                .unwrap_or(Finding::state("absent"))
        }
        Node::Array { len, .. } => {
            let mut j = i + 1;
            let mut found = Finding::state("absent");
            for _ in 0..len {
                found = found.merge(tape(nodes, j, path, literal));
                j = next(nodes, j);
            }
            found
        }
        Node::String(s) if path.is_empty() => Finding::string(s, literal),
        Node::Static(StaticNode::Null) if path.is_empty() => Finding::state("json_null"),
        _ => Finding::state("type_error"),
    }
}

pub fn evaluate(
    raw: &[u8],
    path: &[String],
    literal: &str,
    exhaustive: bool,
    validity: bool,
    counts: &mut Counters,
) -> Finding {
    if !exhaustive
        && !validity
        && memchr::memchr(b'\\', raw).is_none()
        && memchr::memmem::find(raw, literal.as_bytes()).is_none()
    {
        counts.byte_rejections += 1;
        return Finding::state("unexamined");
    }
    counts.decoded += 1;
    let reference = || {
        serde_json::from_slice::<Box<RawValue>>(raw)
            .map(|r| scalar(&r, path, literal))
            .unwrap_or(Finding::state("invalid_encoding"))
    };
    let finding = if exhaustive {
        counts.scalar_rows += 1;
        reference()
    } else {
        let mut buf = raw.to_vec();
        match simd_json::to_tape(&mut buf) {
            Ok(doc) => {
                counts.tape_rows += 1;
                tape(&doc.0, 0, path, literal)
            }
            Err(_) => {
                counts.scalar_rows += 1;
                reference()
            }
        }
    };
    if validity {
        *counts.validity.entry(finding.state).or_default() += 1;
    }
    finding
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn seven_states_and_escapes() {
        for (raw, state, hit) in [
            (r#"{"a":["e","rr"]}"#, "valid", false),
            (r#"{"\u0061":["\u0065rr"]}"#, "valid", true),
            (r#"{"b":1}"#, "absent", false),
            (r#"{"a":null}"#, "json_null", false),
            (r#"{"a":false}"#, "type_error", false),
            (
                r#"{"a":"err","\u0061":null}"#,
                "duplicate_key_ambiguous",
                false,
            ),
            (r#"{"a":1e9999}"#, "numeric_overflow", false),
            (r#"{"a":"err""#, "invalid_encoding", false),
        ] {
            for exhaustive in [false, true] {
                assert_eq!(
                    evaluate(
                        raw.as_bytes(),
                        &["a".into()],
                        "err",
                        exhaustive,
                        true,
                        &mut Counters::default()
                    ),
                    Finding { state, hit },
                    "{raw}"
                );
            }
        }
    }
}
