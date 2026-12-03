//! The process-wide rustls crypto provider, for the TLS clients Loco builds
//! without a provider of their own.
//!
//! Loco's TLS stack is ring (pure Rust, no C toolchain). Some of its clients
//! (the agent runtime's reqwest 0.13 built as `rustls-no-provider`, the Redis
//! client's `rediss://` path) ask rustls for the process default when they
//! build a connection. rustls can pick one by itself only when exactly one
//! provider is compiled in; an application graph that also contains aws-lc-rs
//! (through `opendal`'s reqwest 0.13, say) has two, and then the choice is
//! left to whichever code installs a default first. [`ensure_ring_provider`]
//! makes it deterministic: ring, unless the application installed its own.

/// Install ring as the process default provider if none is set. A provider the
/// application installed itself is left alone, so this never overrides a
/// choice. Safe to call any number of times, from any thread.
pub fn ensure_ring_provider() {
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        // `Err` means another thread installed one first: fine.
        let _ = rustls::crypto::ring::default_provider().install_default();
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn installs_a_provider_and_is_idempotent() {
        super::ensure_ring_provider();
        assert!(rustls::crypto::CryptoProvider::get_default().is_some());
        super::ensure_ring_provider();
    }
}
