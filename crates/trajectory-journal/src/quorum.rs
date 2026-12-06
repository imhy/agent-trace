use crate::frame::{self, Decision};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use futures::{StreamExt, stream::FuturesUnordered};
use reqwest::{Client, Method};
use std::{collections::HashSet, time::Duration};
use uuid::Uuid;

#[derive(Clone)]
pub struct Quorum {
    peers: Vec<String>,
    client: Client,
    token: String,
}
impl Quorum {
    pub fn configured() -> Result<Option<Self>> {
        match trajectory_model::setting("TRAJECTORY_JOURNAL", "segment").as_str() {
            "segment" => return Ok(None),
            "nvme" => (),
            _ => anyhow::bail!("unknown TRAJECTORY_JOURNAL"),
        }
        let addresses = std::env::var("TRAJECTORY_WAL_REPLICAS")?;
        let peers: Vec<_> = addresses
            .split(',')
            .map(|s| s.trim().trim_end_matches('/').to_owned())
            .collect();
        ensure!(
            peers.len() == 3 && peers.iter().collect::<HashSet<_>>().len() == 3,
            "three different WAL replicas required"
        );
        let token = std::env::var("TRAJECTORY_WAL_TOKEN")?;
        ensure!(!token.is_empty(), "missing WAL credential");
        Ok(Some(Self {
            peers,
            client: Client::builder().timeout(Duration::from_secs(5)).build()?,
            token,
        }))
    }
    async fn votes(
        &self,
        method: Method,
        path: &str,
        data: Bytes,
        minimum: usize,
    ) -> Result<Vec<Uuid>> {
        let mut pending = FuturesUnordered::new();
        for peer in &self.peers {
            let req = self
                .client
                .request(method.clone(), format!("{peer}{path}"))
                .bearer_auth(&self.token)
                .body(data.clone());
            pending.push(async move {
                Ok::<Uuid, anyhow::Error>(
                    req.send()
                        .await?
                        .error_for_status()?
                        .text()
                        .await?
                        .parse()?,
                )
            });
        }
        let mut voters = HashSet::new();
        let mut last_error = None;
        while let Some(answer) = pending.next().await {
            match answer {
                Ok(id) => {
                    voters.insert(id);
                }
                Err(e) => last_error = Some(e),
            }
        }
        ensure!(
            voters.len() >= minimum,
            "insufficient durable WAL replicas ({}/{}), last error {:?}",
            voters.len(),
            minimum,
            last_error
        );
        Ok(voters.into_iter().collect())
    }
    pub async fn write(&self, d: &Decision, body: &[u8]) -> Result<(String, Vec<Uuid>)> {
        let frame = frame::encode(d, body)?;
        let key = frame::digest(&frame);
        let voters = self
            .votes(Method::PUT, &format!("/v1/frames/{key}"), frame, 2)
            .await?;
        Ok((key, voters))
    }
    pub async fn read(&self, key: &str) -> Result<(Decision, Bytes)> {
        let mut requests = FuturesUnordered::new();
        for peer in &self.peers {
            let req = self
                .client
                .get(format!("{peer}/v1/frames/{key}"))
                .bearer_auth(&self.token);
            requests.push(async move {
                let frame = req.send().await?.error_for_status()?.bytes().await?;
                ensure!(frame::digest(&frame) == key, "wrong WAL frame identity");
                frame::decode(frame)
            });
        }
        while let Some(answer) = requests.next().await {
            if let Ok(frame) = answer {
                return Ok(frame);
            }
        }
        anyhow::bail!("no verified replica for registered frame {key}")
    }
    pub async fn fence(&self, inc: Uuid, p: i16, epoch: i64) -> Result<()> {
        self.votes(
            Method::PUT,
            &format!("/v1/fence/{inc}/{p}/{epoch}"),
            Bytes::new(),
            2,
        )
        .await?;
        Ok(())
    }
    pub async fn collect(&self, key: &str) -> Result<()> {
        self.votes(
            Method::DELETE,
            &format!("/v1/frames/{key}"),
            Bytes::new(),
            3,
        )
        .await
        .context("retry collection when all replicas return")?;
        Ok(())
    }
}
