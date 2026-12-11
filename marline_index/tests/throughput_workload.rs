// Run the benchmark's unit tests with the standard Rust test harness.
#[allow(dead_code, reason = "the integration test imports the benchmark for its unit tests")]
#[path = "../benches/throughput.rs"]
mod throughput;
