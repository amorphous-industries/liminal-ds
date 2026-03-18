/// Initialise a `tracing` subscriber for integration tests.
///
/// Safe to call multiple times — `try_init` is a no-op after the first.
/// Controlled by `RUST_LOG` (e.g. `RUST_LOG=debug cargo test`).
/// Uses `with_test_writer()` so output is captured by the test harness.
pub fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
}
