//! TLS for Redis connections (`rediss://`).
//!
//! The Redis client's TLS is rustls, which needs exactly one crypto backend
//! selected for the process. It can pick one by itself only when a single
//! backend is compiled in; an application's dependency graph often has both
//! (or neither wired up), and the first TLS connection then panics. So before
//! opening a Redis connection, [`ensure_crypto_provider`] installs one.

/// Make sure the process has a rustls crypto backend, installing aws-lc-rs if
/// none is set. Leaves a backend the application installed itself alone. Safe
/// to call any number of times.
pub fn ensure_crypto_provider() {
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        // An error here means another thread installed one first: fine.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
}
