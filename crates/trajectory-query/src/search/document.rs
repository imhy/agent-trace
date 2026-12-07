//! Exact predicates over the authorized paths of a retained JSON document.
use super::Pairs;
use anyhow::{Result, ensure};
use bigdecimal::BigDecimal;
use lance_index::scalar::trigram_json::TrigramQuery;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::{collections::BTreeSet, ops::Bound, str::FromStr};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(untagged)]
pub enum Component {
    Key(String),
    Index(usize),
}
pub type Path = Vec<Component>;

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Test {
    Exists,
    StringEquals {
        value: String,
    },
    BooleanEquals {
        value: bool,
    },
    NumberEquals {
        decimal: String,
    },
    IsNull,
    Range {
        gte: Option<String>,
        gt: Option<String>,
        lte: Option<String>,
        lt: Option<String>,
    },
    Text {
        mode: Mode,
        query: String,
    },
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Tokens,
    Phrase,
    TokenPrefix,
    Substring,
    Wildcard,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Clause {
    path: Path,
    test: Test,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Predicate {
    At {
        path: Path,
        test: Test,
    },
    PathPrefix {
        path: Path,
    },
    Text {
        paths: Option<Vec<Path>>,
        mode: Mode,
        query: String,
    },
    SameElement {
        path: Path,
        all: Vec<Clause>,
    },
}

fn keys(path: &[Component]) -> Vec<String> {
    path.iter()
        .filter_map(|p| match p {
            Component::Key(s) => Some(s.clone()),
            _ => None,
        })
        .collect()
}
fn key_path(keys: &[String]) -> Path {
    keys.iter().cloned().map(Component::Key).collect()
}

/// Decode independently selected members so an unsupported neighboring number
/// cannot suppress a valid witness, grouping field or recorded tool call.
pub(crate) fn object_fields(
    doc: Option<&str>,
    allowed: impl Fn(&str) -> bool,
) -> serde_json::Value {
    let Some(Pairs(fields)) = doc.and_then(|s| serde_json::from_str(s).ok()) else {
        return serde_json::Value::Null;
    };
    let mut selected = serde_json::Map::new();
    let mut seen = BTreeSet::new();
    for (key, value) in fields {
        if !allowed(&key) {
            continue;
        }
        if !seen.insert(key.clone()) {
            selected.remove(&key);
        } else if let Ok(v) = serde_json::from_str(value.get()) {
            selected.insert(key, v);
        }
    }
    serde_json::Value::Object(selected)
}

/// Resolve a referenced message string through decoded object keys. A repeated
/// component is ambiguous and yields no content.
pub(crate) fn string_at(doc: Option<&str>, path: &[String]) -> Option<String> {
    let mut raw = serde_json::from_str::<Box<RawValue>>(doc?).ok()?;
    for key in path {
        let Pairs(fields) = serde_json::from_str(raw.get()).ok()?;
        let mut found = fields.into_iter().filter(|(k, _)| k == key);
        raw = found.next()?.1;
        if found.next().is_some() {
            return None;
        }
    }
    serde_json::from_str(raw.get()).ok()
}

/// A string facet counts each distinct decoded value once per visible run.
pub(crate) fn strings_at(doc: Option<&str>, path: &[String]) -> BTreeSet<String> {
    fn strings(raw: &RawValue, output: &mut BTreeSet<String>) -> Option<bool> {
        if raw.get().starts_with('[') {
            let entries: Vec<Box<RawValue>> = serde_json::from_str(raw.get()).ok()?;
            for item in entries {
                strings(&item, output)?;
            }
        } else if raw.get().starts_with('"') {
            output.insert(serde_json::from_str(raw.get()).ok()?);
        }
        Some(true)
    }
    let mut output = BTreeSet::new();
    if let Some(raw) = doc.and_then(|v| serde_json::from_str::<&RawValue>(v).ok()) {
        visit(raw, &key_path(path), &mut |v| strings(v, &mut output));
    }
    output
}

// Decimal comparisons support 76 digits and scales between -76 and +76.
// Keep original evidence untouched and propagate unsupported values as unknown.
fn number(text: &str) -> Option<BigDecimal> {
    serde_json::from_str::<&RawValue>(text).ok()?;
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    if !unsigned.starts_with(|c: char| c.is_ascii_digit()) {
        return None;
    }
    let (mantissa, exp) = unsigned.split_once(['e', 'E']).unwrap_or((unsigned, "0"));
    let decimals = mantissa.split_once('.').map_or(0, |(_, frac)| frac.len());
    let digits = mantissa.replace('.', "");
    let significant = digits.trim_start_matches('0');
    if significant.is_empty() {
        return Some(BigDecimal::from(0));
    }
    let coefficient = significant.trim_end_matches('0');
    let trailing = significant.len() - coefficient.len();
    let scale = (decimals as i128) - (exp.parse::<i64>().ok()? as i128) - (trailing as i128);
    if coefficient.len() > 76 || !(-76..=76).contains(&scale) {
        return None;
    }
    let sign = if unsigned == text { "" } else { "-" };
    BigDecimal::from_str(&format!("{sign}{coefficient}e{}", -scale)).ok()
}

pub enum Match {
    Exists,
    String(String),
    Boolean(bool),
    Number(BigDecimal),
    Null,
    Range {
        lower: Option<(BigDecimal, bool)>,
        upper: Option<(BigDecimal, bool)>,
    },
    Tokens(Vec<String>),
    Phrase(Vec<String>),
    TokenPrefix(String),
    Substring(String),
    Wildcard(Regex),
}

impl Test {
    fn compile(self) -> Result<Match> {
        let bound = |s: String| number(&s).ok_or_else(|| anyhow::anyhow!("invalid decimal bound"));
        Ok(match self {
            Self::Exists => Match::Exists,
            Self::StringEquals { value } => Match::String(value),
            Self::BooleanEquals { value } => Match::Boolean(value),
            Self::IsNull => Match::Null,
            Self::NumberEquals { decimal } => Match::Number(bound(decimal)?),
            Self::Range { gte, gt, lte, lt } => {
                ensure!(
                    !(gt.is_some() && gte.is_some() || lt.is_some() && lte.is_some()),
                    "duplicate range bound"
                );
                let lo = gte.is_some();
                let hi = lte.is_some();
                let lower = gte.or(gt).map(bound).transpose()?.map(|n| (n, lo));
                let upper = lte.or(lt).map(bound).transpose()?.map(|n| (n, hi));
                ensure!(lower.is_some() || upper.is_some(), "missing range bound");
                Match::Range { lower, upper }
            }
            Self::Text { mode, query } => {
                ensure!(!query.is_empty(), "empty text query");
                let words: Vec<_> = query.split_whitespace().map(str::to_owned).collect();
                match mode {
                    Mode::Phrase | Mode::Tokens => {
                        ensure!(!words.is_empty(), "empty token sequence");
                        if matches!(mode, Mode::Tokens) {
                            Match::Tokens(words)
                        } else {
                            Match::Phrase(words)
                        }
                    }
                    Mode::TokenPrefix => {
                        ensure!(
                            words.len() == 1 && words[0] == query,
                            "expected one token prefix"
                        );
                        Match::TokenPrefix(query)
                    }
                    Mode::Substring => Match::Substring(query),
                    Mode::Wildcard => {
                        let mut pattern = String::from(r"(?s)\A");
                        let mut chars = query.chars();
                        while let Some(c) = chars.next() {
                            match c {
                                '*' => pattern.push_str(".*"),
                                '\\' => pattern.push_str(&regex::escape(
                                    &chars
                                        .next()
                                        .ok_or_else(|| anyhow::anyhow!("dangling wildcard escape"))?
                                        .to_string(),
                                )),
                                ch => pattern.push_str(&regex::escape(&ch.to_string())),
                            }
                        }
                        pattern.push_str(r"\z");
                        Match::Wildcard(Regex::new(&pattern)?)
                    }
                }
            }
        })
    }
}

pub enum Prepared {
    Fields(Vec<Path>, Match),
    Prefix(Vec<Path>),
    Elements(Path, Vec<(Path, Match)>),
}

impl Predicate {
    pub fn prepare(self, grants: &BTreeSet<Vec<String>>) -> Result<Prepared> {
        let authorize = |path: &Path| -> Result<()> {
            ensure!(
                !path.is_empty() && grants.contains(&keys(path)),
                "field access denied"
            );
            Ok(())
        };
        Ok(match self {
            Self::At { path, test } => {
                authorize(&path)?;
                Prepared::Fields(vec![path], test.compile()?)
            }
            Self::Text { paths, mode, query } => {
                let paths = paths.unwrap_or_else(|| grants.iter().map(|p| key_path(p)).collect());
                ensure!(!paths.is_empty(), "empty authorized field mask");
                for p in &paths {
                    authorize(p)?;
                }
                Prepared::Fields(paths, Test::Text { mode, query }.compile()?)
            }
            Self::PathPrefix { path } => {
                let base = keys(&path);
                let paths: Vec<_> = grants
                    .iter()
                    .filter(|p| p.starts_with(&base) && p.len() > base.len())
                    .map(|p| {
                        let mut full = path.clone();
                        full.extend(key_path(&p[base.len()..]));
                        full
                    })
                    .collect();
                ensure!(
                    !paths.is_empty() || grants.contains(&base),
                    "field access denied"
                );
                Prepared::Prefix(paths)
            }
            Self::SameElement { path, all } => {
                ensure!(!all.is_empty(), "empty element conjunction");
                let mut clauses = Vec::new();
                for clause in all {
                    let mut absolute = path.clone();
                    absolute.extend(clause.path.iter().cloned());
                    authorize(&absolute)?;
                    clauses.push((clause.path, clause.test.compile()?));
                }
                Prepared::Elements(path, clauses)
            }
        })
    }
}

// None is unknown. A missing field or a type mismatch is a known nonmatch.
// Unknown survives negation, while a definite match satisfies an existential.
fn any(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    if a == Some(true) || b == Some(true) {
        Some(true)
    } else {
        a.and(b)
    }
}
fn visit(
    raw: &RawValue,
    path: &[Component],
    leaf: &mut dyn FnMut(&RawValue) -> Option<bool>,
) -> Option<bool> {
    let Some((head, tail)) = path.split_first() else {
        return leaf(raw);
    };
    let s = raw.get();
    if s.starts_with('[') {
        let items: Vec<Box<RawValue>> = serde_json::from_str(s).ok()?;
        return match head {
            Component::Index(i) => items.get(*i).map_or(Some(false), |r| visit(r, tail, leaf)),
            Component::Key(_) => items
                .iter()
                .fold(Some(false), |a, r| any(a, visit(r, path, leaf))),
        };
    }
    if let Component::Key(key) = head
        && s.starts_with('{')
    {
        let Pairs(fields) = serde_json::from_str(s).ok()?;
        let mut values = fields.iter().filter(|(k, _)| k == key);
        let Some((_, v)) = values.next() else {
            return Some(false);
        };
        if values.next().is_some() {
            return None;
        }
        return visit(v, tail, leaf);
    }
    Some(false)
}

impl Match {
    fn leaf(&self, raw: &RawValue, found: &mut BTreeSet<String>) -> Option<bool> {
        let s = raw.get();
        if matches!(self, Self::Exists) {
            return Some(true);
        }
        if s.starts_with('[') {
            let items: Vec<Box<RawValue>> = serde_json::from_str(s).ok()?;
            return items
                .iter()
                .fold(Some(false), |a, r| any(a, self.leaf(r, found)));
        }
        if matches!(self, Self::Null) {
            return Some(s == "null");
        }
        if let Self::Boolean(v) = self {
            return Some(if *v { s == "true" } else { s == "false" });
        }
        if matches!(self, Self::Number(_) | Self::Range { .. }) {
            if !s.starts_with(|c: char| c == '-' || c.is_ascii_digit()) {
                return Some(false);
            }
            let value = number(s)?;
            return Some(match self {
                Self::Number(want) => value == *want,
                Self::Range { lower, upper } => {
                    lower
                        .as_ref()
                        .is_none_or(|(lo, eq)| value > *lo || *eq && value == *lo)
                        && upper
                            .as_ref()
                            .is_none_or(|(hi, eq)| value < *hi || *eq && value == *hi)
                }
                _ => unreachable!(),
            });
        }
        if !s.starts_with('"') {
            return Some(false);
        }
        let value: String = serde_json::from_str(s).ok()?;
        Some(match self {
            Self::String(want) => value == *want,
            Self::Substring(q) => value.contains(q),
            Self::Wildcard(pattern) => pattern.is_match(&value),
            Self::TokenPrefix(q) => value.split_whitespace().any(|w| w.starts_with(q)),
            Self::Phrase(want) => value
                .split_whitespace()
                .collect::<Vec<_>>()
                .windows(want.len())
                .any(|w| w == want),
            Self::Tokens(want) => {
                for word in value.split_whitespace() {
                    if want.iter().any(|q| q == word) {
                        found.insert(word.to_owned());
                    }
                }
                want.iter().all(|w| found.contains(w))
            }
            _ => unreachable!(),
        })
    }
    fn on_paths(
        &self,
        raw: &RawValue,
        paths: impl IntoIterator<Item = impl AsRef<[Component]>>,
    ) -> Option<bool> {
        let mut found = BTreeSet::new();
        paths.into_iter().fold(Some(false), |a, p| {
            any(a, visit(raw, p.as_ref(), &mut |r| self.leaf(r, &mut found)))
        })
    }
}

impl Prepared {
    /// A necessary positive condition at one path in the retained JSON.
    /// Numeric subscripts are discarded by Lance's existential array traversal.
    pub(crate) fn index_query(&self, grant: u64) -> Result<Option<TrigramQuery>> {
        let gap = 262144;
        let (path, test) = match self {
            Self::Fields(paths, test) if paths.len() == 1 => (keys(&paths[0]), Some(test)),
            Self::Prefix(paths) if paths.len() == 1 => (keys(&paths[0]), None),
            Self::Elements(base, clauses) if !clauses.is_empty() => {
                let (relative, test) = &clauses[0];
                let mut path = keys(base);
                path.extend(keys(relative));
                (path, Some(test))
            }
            _ => return Ok(None),
        };
        let query = match test {
            Some(Match::String(text)) => TrigramQuery::string_equals(path, text, grant, gap),
            Some(Match::Boolean(value)) => TrigramQuery::boolean_equals(path, *value, grant, gap),
            Some(Match::Null) => TrigramQuery::is_null(path, grant, gap),
            Some(Match::Number(value)) => {
                let text = value.to_plain_string();
                TrigramQuery::decimal_range(
                    path,
                    Bound::Included(&text),
                    Bound::Included(&text),
                    grant,
                    gap,
                )?
            }
            Some(Match::Range { lower, upper }) => {
                let bound = |value: &Option<(BigDecimal, bool)>| match value {
                    Some((n, true)) => Bound::Included(n.to_plain_string()),
                    Some((n, false)) => Bound::Excluded(n.to_plain_string()),
                    None => Bound::Unbounded,
                };
                let (lower, upper) = (bound(lower), bound(upper));
                TrigramQuery::decimal_range(
                    path,
                    lower.as_ref().map(String::as_str),
                    upper.as_ref().map(String::as_str),
                    grant,
                    gap,
                )?
            }
            condition => {
                let literal = match condition {
                    Some(Match::TokenPrefix(text) | Match::Substring(text)) => Some(text),
                    Some(Match::Tokens(words) | Match::Phrase(words)) => {
                        words.iter().max_by_key(|s| s.len())
                    }
                    _ => None,
                };
                if let Some(text) = literal.filter(|s| s.len() >= 3) {
                    TrigramQuery::new(path, text.clone(), grant, gap)
                } else {
                    TrigramQuery::path_exists(path, grant, gap)
                }
            }
        };
        Ok(Some(query))
    }

    pub fn evaluate(&self, document: Option<&str>) -> (Option<bool>, Vec<&Path>) {
        let Some(doc) = document else {
            return (Some(false), vec![]);
        };
        let Ok(raw) = serde_json::from_str::<&RawValue>(doc) else {
            return (None, vec![]);
        };
        match self {
            Self::Fields(paths, test) => (test.on_paths(raw, paths), vec![]),
            Self::Prefix(paths) => {
                let mut out = Vec::new();
                let mut result = Some(false);
                for p in paths {
                    let hit = visit(raw, p, &mut |_| Some(true));
                    if hit == Some(true) {
                        out.push(p);
                    }
                    result = any(result, hit);
                }
                (result, out)
            }
            Self::Elements(path, clauses) => {
                let yes = visit(raw, path, &mut |r| {
                    if !r.get().starts_with('[') {
                        return Some(false);
                    }
                    let items: Vec<Box<RawValue>> = serde_json::from_str(r.get()).ok()?;
                    let mut matched = Some(false);
                    for item in items {
                        let mut all = Some(true);
                        for (p, test) in clauses {
                            let hit = test.on_paths(&item, [p]);
                            if hit == Some(false) {
                                all = Some(false);
                                break;
                            }
                            if hit.is_none() {
                                all = None;
                            }
                        }
                        matched = any(matched, all);
                    }
                    matched
                });
                (yes, vec![])
            }
        }
    }
}
