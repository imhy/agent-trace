use anyhow::Result;
use rustls::{
    ClientConfig, ClientConnection, RootCertStore, StreamOwned,
    pki_types::{CertificateDer, ServerName},
};
use std::{
    io::{Read, Write},
    net::TcpStream,
    sync::Arc,
};
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from(std::fs::read(&args[1])?))?;
    let config = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let conn = ClientConnection::new(Arc::new(config), ServerName::try_from("localhost")?)?;
    let mut tls = StreamOwned::new(conn, TcpStream::connect(&args[0])?);
    tls.write_all(b"GET / HTTP/1.0\r\n\r\n")?;
    let mut buf = [0; 512];
    loop {
        match tls.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                std::io::stdout().write_all(&buf[..n])?;
                std::io::stdout().flush()?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}
