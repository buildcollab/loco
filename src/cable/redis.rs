//! Redis pub/sub backend.
//!
//! Uses Redis' native `PUBLISH` / `SUBSCRIBE`. Multi-node out of the box, no
//! polling. Messages are not persisted — subscribers only receive what is
//! published while they are connected (matching standard Redis pub/sub
//! semantics).

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::StreamExt;
use redis::{aio::ConnectionManager, AsyncCommands, Client};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::{
    cable::pubsub::{PubSub, Subscription},
    config::RedisCableConfig,
    Error, Result,
};

pub struct RedisPubSub {
    client: Client,
    /// Used for `PUBLISH` only — subscribe needs a dedicated connection.
    /// Reconnects by itself after a dropped connection.
    publisher: ConnectionManager,
    /// Parent of every subscription's token; cancelled by `shutdown`.
    shutdown: CancellationToken,
}

impl RedisPubSub {
    pub async fn connect(cfg: &RedisCableConfig) -> Result<Arc<Self>> {
        // `rediss://` resolves rustls' process-default provider: make it ring
        // (what `redis_tls` compiles in) rather than leave it ambiguous.
        #[cfg(feature = "redis_tls")]
        crate::tls_provider::ensure_ring_provider();
        let client = Client::open(cfg.uri.as_str()).map_err(Error::wrap)?;
        let publisher = client.get_connection_manager().await.map_err(Error::wrap)?;
        Ok(Arc::new(Self {
            client,
            publisher,
            shutdown: CancellationToken::new(),
        }))
    }
}

#[async_trait]
impl PubSub for RedisPubSub {
    async fn publish(&self, topic: &str, payload: Bytes) -> Result<()> {
        let mut conn = self.publisher.clone();
        let _: i64 = conn
            .publish(topic, payload.as_ref())
            .await
            .map_err(Error::wrap)?;
        Ok(())
    }

    async fn subscribe(&self, topic: &str) -> Result<Subscription> {
        // Each subscription gets its own dedicated connection — Redis
        // requires this. The first connection is made here so a
        // misconfiguration is reported to the caller.
        let first = self.client.get_async_pubsub().await.map_err(Error::wrap)?;
        let cancel = self.shutdown.child_token();
        let (tx, rx) = mpsc::unbounded_channel::<Bytes>();
        let topic_owned = topic.to_string();
        let cancel_for_task = cancel.clone();
        let client = self.client.clone();

        tokio::spawn(async move {
            let mut conn = Some(first);
            // One pass per connection. When Redis drops it (a restart, a
            // failover), connect and subscribe again: without this a
            // subscription would sit silent for the rest of its life. Messages
            // published while disconnected are lost, as with any Redis pub/sub.
            loop {
                let mut pubsub = match conn.take() {
                    Some(pubsub) => pubsub,
                    None => {
                        tokio::select! {
                            () = cancel_for_task.cancelled() => return,
                            () = tokio::time::sleep(RECONNECT_PAUSE) => {}
                        }
                        match client.get_async_pubsub().await {
                            Ok(pubsub) => pubsub,
                            Err(err) => {
                                tracing::warn!(error = %err, topic = %topic_owned, "cable_redis: reconnect failed");
                                continue;
                            }
                        }
                    }
                };
                if let Err(err) = pubsub.subscribe(&topic_owned).await {
                    tracing::warn!(error = %err, topic = %topic_owned, "cable_redis: subscribe failed");
                    continue;
                }
                let mut stream = pubsub.on_message();
                loop {
                    tokio::select! {
                        () = cancel_for_task.cancelled() => return,
                        msg = stream.next() => match msg {
                            Some(m) => {
                                let payload: Vec<u8> = match m.get_payload() {
                                    Ok(p) => p,
                                    Err(err) => {
                                        tracing::warn!(error = %err, "cable_redis: bad payload");
                                        continue;
                                    }
                                };
                                if tx.send(Bytes::from(payload)).is_err() {
                                    return;
                                }
                            }
                            // Connection closed: reconnect.
                            None => break,
                        }
                    }
                }
                tracing::warn!(topic = %topic_owned, "cable_redis: connection lost; resubscribing");
            }
        });

        Ok(Subscription::new(rx, RedisDropGuard { cancel }))
    }

    fn shutdown(&self) {
        // Each subscription task ends and drops its sender.
        self.shutdown.cancel();
    }
}

impl Drop for RedisPubSub {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

/// How long a subscription waits before reconnecting after its connection drops.
const RECONNECT_PAUSE: std::time::Duration = std::time::Duration::from_millis(500);

struct RedisDropGuard {
    cancel: CancellationToken,
}

impl Drop for RedisDropGuard {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// Build a [`PubSub`] from configuration.
///
/// # Errors
/// Returns an error if the Redis client / connection can't be established.
pub async fn create_provider(cfg: &RedisCableConfig) -> Result<Arc<dyn PubSub>> {
    let provider = RedisPubSub::connect(cfg).await?;
    Ok(provider as Arc<dyn PubSub>)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// Needs a real Redis: runs when `AGUI_TEST_REDIS_URL` is set.
    #[tokio::test]
    async fn a_subscription_survives_its_connection_being_cut() {
        let Ok(uri) = std::env::var("AGUI_TEST_REDIS_URL") else {
            return;
        };
        let cable = RedisPubSub::connect(&RedisCableConfig { uri: uri.clone() })
            .await
            .unwrap();
        let topic = format!("test:{}", uuid::Uuid::new_v4().simple());
        let mut sub = cable.subscribe(&topic).await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        cable
            .publish(&topic, Bytes::from_static(b"before"))
            .await
            .unwrap();
        let got = tokio::time::timeout(Duration::from_secs(2), sub.recv()).await;
        assert_eq!(got.unwrap().unwrap(), Bytes::from_static(b"before"));

        // Cut this client's connections, as a restart or failover would.
        let mut admin = Client::open(uri.as_str())
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap();
        for kind in ["pubsub", "normal"] {
            let _: redis::RedisResult<i64> = redis::cmd("CLIENT")
                .arg("KILL")
                .arg("TYPE")
                .arg(kind)
                .arg("SKIPME")
                .arg("yes")
                .query_async(&mut admin)
                .await;
        }

        // Publishing works again, and the subscription hears it.
        let mut heard = None;
        for _ in 0..40 {
            let _ = cable.publish(&topic, Bytes::from_static(b"after")).await;
            if let Ok(Some(msg)) =
                tokio::time::timeout(Duration::from_millis(250), sub.recv()).await
            {
                heard = Some(msg);
                break;
            }
        }
        assert_eq!(heard, Some(Bytes::from_static(b"after")));
    }
}
