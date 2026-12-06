//! Attach only to the gated child of the collector which launched this process.
use anyhow::{Context, Result, ensure};
use aya::{
    EbpfLoader,
    maps::RingBuf,
    programs::{RawTracePoint, TracePoint, UProbe, uprobe::UProbeScope},
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{fs, io::Write, num::NonZeroU32, time::Duration};

#[derive(Deserialize)]
struct Profile {
    stack: String,
    version: String,
    object: String,
    symbol: String,
    sha256: String,
}
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    ensure!(
        args.len() == 4,
        "usage: trajectory-aya CHILD_PID SOCKET_FD BPF_OBJECT TLS_PROFILE"
    );
    let child: u32 = args[0].parse()?;
    let socket: i32 = args[1].parse()?;
    let status = fs::read_to_string(format!("/proc/{child}/status"))?;
    let parent = status
        .lines()
        .find_map(|s| s.strip_prefix("PPid:"))
        .context("missing parent")?
        .trim()
        .parse::<i32>()?;
    ensure!(
        parent == unsafe { libc::getppid() },
        "only a newly launched collector child is supported"
    );
    let profile: Profile = serde_json::from_slice(&fs::read(&args[3])?)?;
    ensure!(
        !profile.version.is_empty()
            && hex::encode(Sha256::digest(fs::read(&profile.object)?)) == profile.sha256,
        "unrecognized TLS artifact"
    );
    ensure!(
        match profile.stack.as_str() {
            "openssl" | "boringssl" =>
                matches!(profile.symbol.as_str(), "SSL_read" | "SSL_read_ex"),
            "go" => profile.symbol == "crypto/tls.(*Conn).Read",
            "rustls" =>
                profile.symbol.contains("rustls")
                    && profile.symbol.contains("Reader")
                    && profile.symbol.contains("read"),
            _ => false,
        },
        "undeclared TLS read boundary"
    );
    let mut bpf = EbpfLoader::new()
        .override_global("ROOT", &child, true)
        .override_global("SOCKET", &socket, true)
        .load_file(&args[2])?;
    for (name, target) in [
        ("forked", "sched_process_fork"),
        ("exited", "sched_process_exit"),
        ("execed", "sched_process_exec"),
    ] {
        let prog: &mut RawTracePoint = bpf
            .program_mut(name)
            .context("missing process probe")?
            .try_into()?;
        prog.load()?;
        prog.attach(target)
            .with_context(|| format!("attach {target}"))?;
    }
    for (name, target) in [
        ("connect_fd", "sys_enter_connect"),
        ("read_enter", "sys_enter_read"),
        ("recv_enter", "sys_enter_recvfrom"),
        ("read_exit", "sys_exit_read"),
        ("recv_exit", "sys_exit_recvfrom"),
    ] {
        let prog: &mut TracePoint = bpf
            .program_mut(name)
            .context("missing syscall probe")?
            .try_into()?;
        prog.load()?;
        prog.attach("syscalls", target)
            .with_context(|| format!("attach {target}"))?;
    }
    let tls: &mut UProbe = bpf
        .program_mut("tls_read")
        .context("missing TLS probe")?
        .try_into()?;
    tls.load()?;
    tls.attach(
        profile.symbol.as_str(),
        &profile.object,
        UProbeScope::OneProcess(NonZeroU32::new(child).context("invalid child")?),
    )
    .context("attach TLS read uprobe")?;
    let mut events = RingBuf::try_from(bpf.take_map("EVENTS").context("missing event ring")?)?;
    let drops = aya::maps::Array::<_, u64>::try_from(
        bpf.take_map("DROPS").context("missing drop counter")?,
    )?;
    println!("READY");
    std::io::stdout().flush()?;
    loop {
        ensure!(drops.get(&0, 0)? == 0, "Aya metadata ring dropped events");
        while let Some(record) = events.next() {
            ensure!(record.len() == 32, "unknown metadata record");
            let ns = u64::from_ne_bytes(record[..8].try_into()?);
            let word =
                |i: usize| i64::from(i32::from_ne_bytes(record[i..i + 4].try_into().unwrap()));
            let (pid, a, b) = (word(12), word(16), word(20));
            match record[8] {
                b'F' => println!("F {ns} {pid} {a}"),
                b'X' => println!(
                    "X {ns} {pid} {a} {}",
                    b * unsafe { libc::sysconf(libc::_SC_PAGESIZE) } / 1024
                ),
                b'E' => println!("E {ns} {pid}"),
                b'D' => println!("D {ns} {pid} {a}"),
                b'T' => println!("T {ns} {pid}"),
                _ => anyhow::bail!("unknown record kind"),
            }
        }
        std::io::stdout().flush()?;
        std::thread::sleep(Duration::from_millis(1));
    }
}
