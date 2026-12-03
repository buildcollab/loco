to: src/channels/mod.rs
skip_exists: true
injections:
- into: src/lib.rs
  skip_if: "pub mod channels;"
  after: "pub mod app;"
  content: "pub mod channels;"
- into: src/app.rs
  skip_if: "fn register_channels"
  after: "impl Hooks for App"
  content: |2-
        /// Registers the realtime cable channels (`cargo loco generate channel <name>`).
        async fn register_channels(
            _ctx: &AppContext,
            registry: &mut loco_rs::cable::ChannelRegistry,
        ) -> Result<()> {
            crate::channels::register(registry);
            Ok(())
        }
---
//! Realtime cable channels (WebSocket / SSE). Add one with
//! `cargo loco generate channel <name>`.
//!
//! Needs the `cable` feature (or a `cable_*` backend) on `loco-rs` and a
//! `cable:` section in `config/*.yaml`.

// Per-channel modules (added by the generator):
// channels-mod-inject (do not remove)

use loco_rs::cable::ChannelRegistry;

/// Registers every channel under its name. Called from
/// `Hooks::register_channels`.
#[allow(unused_variables)]
pub fn register(registry: &mut ChannelRegistry) {
    // channels-register-inject (do not remove)
}
