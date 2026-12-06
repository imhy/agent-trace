//! One independently durable Linux replica. Run each instance against its own filesystem.
use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, put},
};
use io_uring::{IoUring, opcode, types};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    os::{fd::AsRawFd, unix::fs::OpenOptionsExt},
    path::{Path as FsPath, PathBuf},
    sync::{Arc, Mutex},
};
use trajectory_journal::frame::{self, ALIGN};
use uuid::Uuid;
#[derive(Clone)]
struct Replica {
    root: PathBuf,
    id: Uuid,
    token: String,
    mutex: Arc<Mutex<()>>,
}
#[repr(align(4096))]
#[derive(Clone)]
struct Block([u8; ALIGN]);
fn durable_write(file: &File, data: &[u8]) -> Result<()> {
    let mut blocks = vec![Block([0; ALIGN]); data.len() / ALIGN];
    for (block, src) in blocks.iter_mut().zip(data.chunks_exact(ALIGN)) {
        block.0.copy_from_slice(src);
    }
    let mut ring = IoUring::new(2).context("open io_uring")?;
    let fd = types::Fd(file.as_raw_fd());
    let write = opcode::Write::new(fd, blocks.as_ptr().cast(), data.len() as u32).build();
    for (op, expected) in [
        (write, data.len() as i32),
        (opcode::Fsync::new(fd).build(), 0),
    ] {
        // Aligned storage and the fd stay alive and unchanged through the completion.
        unsafe {
            ring.submission()
                .push(&op)
                .map_err(|_| anyhow::anyhow!("ring full"))?;
        }
        ring.submit_and_wait(1)?;
        let n = ring
            .completion()
            .next()
            .context("missing completion")?
            .result();
        if n < 0 {
            return Err(std::io::Error::from_raw_os_error(-n).into());
        }
        ensure!(n == expected, "short WAL write");
    }
    Ok(())
}
fn install(root: &FsPath, path: &FsPath, data: &[u8], direct: bool) -> Result<()> {
    let tmp = root.join(format!(".tmp-{}", Uuid::new_v4()));
    let result = (|| -> Result<()> {
        let mut f = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .custom_flags(if direct { libc::O_DIRECT } else { 0 })
            .open(&tmp)?;
        if direct {
            durable_write(&f, data)?;
        } else {
            f.write_all(data)?;
            f.sync_all()?;
        }
        fs::rename(&tmp, path)?;
        File::open(root)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(tmp);
    }
    result
}
impl Replica {
    fn fence(&self, inc: Uuid, p: i16, epoch: i64) -> Result<()> {
        ensure!((0..2).contains(&p) && epoch > 0, "invalid fence");
        let path = self.root.join(format!("epoch-{inc}-{p}"));
        let old = match fs::read_to_string(&path) {
            Ok(v) => v.parse()?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e.into()),
        };
        ensure!(epoch >= old, "stale epoch");
        if epoch > old {
            install(&self.root, &path, epoch.to_string().as_bytes(), false)?;
        }
        Ok(())
    }
    fn path(&self, id: &str) -> Result<PathBuf> {
        ensure!(
            id.len() == 64 && id.bytes().all(|x| x.is_ascii_hexdigit()),
            "invalid digest"
        );
        Ok(self.root.join(id))
    }
}
async fn auth(State(s): State<Replica>, req: Request, next: Next) -> Response {
    if req
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        != Some(&s.token)
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    next.run(req).await
}
async fn work<T: IntoResponse + Send + 'static>(
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> Response {
    match tokio::task::spawn_blocking(f).await {
        Ok(Ok(v)) => v.into_response(),
        Ok(Err(e)) => (StatusCode::CONFLICT, e.to_string()).into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}
async fn fence(
    State(s): State<Replica>,
    Path((inc, p, epoch)): Path<(Uuid, i16, i64)>,
) -> Response {
    work(move || {
        let _guard = s.mutex.lock().unwrap();
        s.fence(inc, p, epoch)?;
        Ok(s.id.to_string())
    })
    .await
}
async fn store(State(s): State<Replica>, Path(id): Path<String>, body: Bytes) -> Response {
    work(move || {
        let path = s.path(&id)?;
        ensure!(frame::digest(&body) == id, "wrong frame digest");
        let (d, _) = frame::decode(body.clone())?;
        let _guard = s.mutex.lock().unwrap();
        s.fence(d.incarnation, d.partition, d.epoch)?;
        if path.exists() {
            ensure!(
                frame::digest(&fs::read(&path)?) == id,
                "corrupt stored frame"
            );
        } else {
            install(&s.root, &path, &body, true)?;
        }
        Ok(s.id.to_string())
    })
    .await
}
fn drives(sys: &FsPath, out: &mut Vec<String>) -> Result<()> {
    let path = fs::canonicalize(sys)?;
    if path.join("partition").exists() {
        return drives(path.parent().context("missing block parent")?, out);
    }
    let slaves = path.join("slaves");
    let mut lower = vec![];
    if slaves.exists() {
        for entry in fs::read_dir(slaves)? {
            lower.push(entry?.path());
        }
    }
    if lower.is_empty() {
        ensure!(
            path.file_name()
                .and_then(|v| v.to_str())
                .is_some_and(|s| s.starts_with("nvme")),
            "non-NVMe backing store"
        );
        let serial = fs::read_to_string(path.join("device/serial"))?
            .trim()
            .to_owned();
        ensure!(!serial.is_empty(), "unknown NVMe serial");
        out.push(serial);
    } else {
        for entry in lower {
            drives(&entry, out)?;
        }
    }
    Ok(())
}
async fn replica_info(State(s): State<Replica>) -> Response {
    work(move||{
        use std::os::unix::fs::MetadataExt;
        let dev=fs::metadata(&s.root)?.dev();let mut serials=vec![];
        let path=format!("/sys/dev/block/{}:{}",libc::major(dev),libc::minor(dev));
        if drives(FsPath::new(&path),&mut serials).is_err(){serials.clear();}
        serials.sort();serials.dedup();
        Ok(axum::Json(serde_json::json!({"replica":s.id,"boot_id":fs::read_to_string("/proc/sys/kernel/random/boot_id")?.trim(),"nvme_serials":serials})))
    }).await
}
async fn read(State(s): State<Replica>, Path(id): Path<String>) -> Response {
    work(move || Ok(fs::read(s.path(&id)?)?)).await
}
async fn remove(State(s): State<Replica>, Path(id): Path<String>) -> Response {
    work(move || {
        let _guard = s.mutex.lock().unwrap();
        let path = s.path(&id)?;
        if path.exists() {
            fs::remove_file(path)?;
            File::open(&s.root)?.sync_all()?;
        }
        Ok(s.id.to_string())
    })
    .await
}
#[tokio::main]
async fn main() -> Result<()> {
    let root = PathBuf::from(std::env::var("TRAJECTORY_WAL_DIR")?);
    fs::create_dir_all(&root)?;
    let lock = File::create(root.join(".lock"))?;
    lock.try_lock()?;
    let identity = root.join("replica-id");
    if !identity.exists() {
        install(
            &root,
            &identity,
            Uuid::new_v4().to_string().as_bytes(),
            false,
        )?;
    }
    let token = std::env::var("TRAJECTORY_WAL_TOKEN")?;
    ensure!(!token.is_empty(), "empty replica credential");
    let s = Replica {
        id: fs::read_to_string(identity)?.parse()?,
        root,
        mutex: Default::default(),
        token,
    };
    let app = Router::new()
        .route("/v1/identity", get(replica_info))
        .route("/v1/fence/{inc}/{p}/{epoch}", put(fence))
        .route("/v1/frames/{id}", get(read).put(store).delete(remove))
        .layer(DefaultBodyLimit::max(8 * 1024 * 1024))
        .layer(middleware::from_fn_with_state(s.clone(), auth))
        .with_state(s);
    let listen = tokio::net::TcpListener::bind(std::env::var("TRAJECTORY_WAL_LISTEN")?).await?;
    axum::serve(listen, app).await?;
    drop(lock);
    Ok(())
}
