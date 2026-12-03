//! Realtime cable metrics (feature `cable`).
//!
//! - `loco_cable_connections{channel}` — open WebSocket and SSE connections.
//!   `channel` is the channel type's name (the `Channel` implementation's
//!   type, without its module path), so it is bounded by the code.
//! - `loco_cable_messages_total{channel}` — messages published through
//!   [`Cable::publish`](crate::cable::Cable::publish). Topics are not
//!   labelled: they usually embed ids. `channel` here is the topic's
//!   namespace, the text before the first `:` (`agui:run:42` gives `agui`), or
//!   `unscoped` for a topic with no `:`. Name topics `namespace:id` to get a
//!   useful split.

use std::sync::{Arc, LazyLock};

use super::registry::{registry, Counter, Gauge};

static CONNECTIONS: LazyLock<Arc<Gauge>> = LazyLock::new(|| {
    registry().gauge(
        "loco_cable_connections",
        "Open cable connections (WebSocket and SSE), by channel.",
        &["channel"],
    )
});
static MESSAGES: LazyLock<Arc<Counter>> = LazyLock::new(|| {
    registry().counter(
        "loco_cable_messages_total",
        "Messages published to the cable, by topic namespace.",
        &["channel"],
    )
});

/// Register the cable families so they are rendered before first use.
pub(crate) fn register() {
    LazyLock::force(&CONNECTIONS);
    LazyLock::force(&MESSAGES);
}

/// The unqualified name of channel type `C`.
#[must_use]
pub fn channel_name<C: ?Sized>() -> String {
    let full = std::any::type_name::<C>();
    let base = full.split('<').next().unwrap_or(full);
    base.rsplit("::").next().unwrap_or(base).to_owned()
}

/// Counts one open connection while it lives.
pub struct ConnectionGuard {
    channel: String,
}

impl ConnectionGuard {
    /// Count a new connection to `channel`.
    #[must_use]
    pub fn open(channel: String) -> Self {
        CONNECTIONS.inc(&[&channel]);
        Self { channel }
    }
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        CONNECTIONS.dec(&[&self.channel]);
    }
}

/// Count one message published on `topic`.
pub fn record_publish(topic: &str) {
    let namespace =
        topic.split_once(':').map_or(
            "unscoped",
            |(ns, _)| if ns.is_empty() { "unscoped" } else { ns },
        );
    MESSAGES.inc(&[namespace]);
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Chat;
    struct Generic<T>(T);

    #[test]
    fn channel_names_drop_the_module_path_and_generics() {
        assert_eq!(channel_name::<Chat>(), "Chat");
        assert_eq!(channel_name::<Generic<u8>>(), "Generic");
    }

    #[test]
    fn topics_are_labelled_by_namespace() {
        record_publish("cabletest:room:1");
        record_publish("cabletest:room:2");
        record_publish("no-namespace-9f31");
        assert_eq!(MESSAGES.get(&["cabletest"]), 2);
        assert!(!registry().render().contains("room:1"));
        assert!(!registry().render().contains("no-namespace-9f31"));
    }

    #[test]
    fn connection_guard_counts_up_and_down() {
        let g = ConnectionGuard::open("GuardTest".into());
        assert_eq!(CONNECTIONS.get(&["GuardTest"]), 1.0);
        drop(g);
        assert_eq!(CONNECTIONS.get(&["GuardTest"]), 0.0);
    }
}
