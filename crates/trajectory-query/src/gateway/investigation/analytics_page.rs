//! Public analytics cursors bind the query, reader, release and complete last key.
use super::*;

#[derive(Default, Deserialize)]
pub(super) struct Paging {
    pub release: Option<i64>,
    pub cursor: Option<String>,
    pub size: Option<usize>,
}
#[derive(Serialize, Deserialize)]
struct Bookmark {
    operation: String,
    selection: String,
    policy: String,
    release: i64,
    after: Value,
}
pub(super) struct Page {
    pub release: Release,
    size: usize,
    bookmark: Bookmark,
}
impl Page {
    pub async fn open(
        server: &Server,
        reader: &Reader,
        scope: &str,
        operation: &str,
        selection: &impl Serialize,
        request: Paging,
    ) -> Result<Self> {
        let gateway = server.project(reader, scope)?;
        let size = request.size.unwrap_or(100);
        ensure!((1..=2048).contains(&size), "expected page size 1..2048");
        let hash = hex::encode(Sha256::digest(serde_json::to_vec(selection)?));
        let mut bookmark = Bookmark {
            operation: operation.into(),
            selection: hash,
            policy: reader.policy.clone(),
            release: 0,
            after: Value::Null,
        };
        let id = if let Some(token) = request.cursor {
            let saved: Bookmark = handles::open(&server.key, "analytics-page-v1", &token)?;
            ensure!(
                saved.operation == operation
                    && saved.selection == bookmark.selection
                    && saved.policy == reader.policy
                    && request.release.is_none_or(|id| id == saved.release),
                "analytics cursor no longer valid"
            );
            bookmark = saved;
            Some(bookmark.release)
        } else {
            request.release
        };
        let release = gateway.pin(id).await?;
        bookmark.release = release.id;
        Ok(Self {
            release,
            size,
            bookmark,
        })
    }
    pub fn finish(mut self, key: &str, rows: Vec<(Value, Value)>) -> Result<Value> {
        let start = if self.bookmark.after.is_null() {
            0
        } else {
            rows.iter()
                .position(|(k, _)| k == &self.bookmark.after)
                .context("missing pinned page key")?
                + 1
        };
        let more = rows.len().saturating_sub(start) > self.size;
        let mut page = Vec::new();
        for (after, v) in rows.into_iter().skip(start).take(self.size) {
            self.bookmark.after = after;
            page.push(v);
        }
        let next = more
            .then(|| handles::sign(key, "analytics-page-v1", &self.bookmark))
            .transpose()?;
        Ok(json!({"release":self.release.id,"rows":page,"next_cursor":next}))
    }
}
