use std::fs;
use std::path::Path;
use std::process::Command;

const INPUT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/files/ferris.png");
const SETTINGS: [&str; 12] = [
    "--cdc-min",
    "49152",
    "--cdc-avg",
    "65536",
    "--cdc-max",
    "131072",
    "--feature-popcount",
    "9",
    "--bloom-popcount",
    "6",
    "--mask-seed",
    "0x12",
];

fn run_online(cdc_max: &str, options: &[&str], inputs: &[&Path]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_marline"))
        .args([
            "--online",
            "--cdc-min",
            "4096",
            "--cdc-avg",
            "8192",
            "--cdc-max",
            cdc_max,
            "--feature-popcount",
            "8",
            "--bloom-popcount",
            "5",
            "--mask-seed",
            "12345",
        ])
        .args(options)
        .args(inputs)
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout).unwrap()
}

fn stored_bytes(stdout: &str) -> u64 {
    stdout
        .lines()
        .find_map(|line| line.trim_start().strip_prefix("Stored bytes: "))
        .expect("online CLI must report stored bytes")
        .parse()
        .expect("stored bytes must be an integer")
}

#[test]
fn test_online_cli_deduplicates_between_files() {
    let output = Command::new(env!("CARGO_BIN_EXE_marline"))
        .args(SETTINGS)
        .args(["--online", INPUT, INPUT])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("SpeedSketchOnline"));
    assert_eq!(stored_bytes(&stdout), fs::metadata(INPUT).unwrap().len());
    assert!(stdout.contains("Dedup ratio: 2.000000"));
}

#[test]
fn test_online_cli_applies_no_zstd_to_stored_deltas() {
    let directory = tempfile::tempdir().unwrap();
    let base_path = directory.path().join("base.bin");
    let child_path = directory.path().join("child.bin");
    let base = [0; 1024];
    let mut child = base;
    child[512] = 1;
    fs::write(&base_path, base).unwrap();
    fs::write(&child_path, child).unwrap();

    let inputs = [base_path.as_path(), child_path.as_path()];
    let compressed = run_online("65536", &[], &inputs);
    let uncompressed = run_online("65536", &["--no-zstd"], &inputs);
    assert!(compressed.contains("Zstd deltas: enabled"));
    assert!(uncompressed.contains("Zstd deltas: disabled"));

    let compressed_bytes = stored_bytes(&compressed);
    let uncompressed_bytes = stored_bytes(&uncompressed);
    assert!(
        uncompressed_bytes < (base.len() + child.len()) as u64,
        "expected an uncompressed delta"
    );
    assert!(
        compressed_bytes < uncompressed_bytes,
        "Zstd must reduce stored delta bytes, got {compressed_bytes} with Zstd and {uncompressed_bytes} without it"
    );
}

#[test]
fn test_online_cli_applies_cdc_max_to_stored_chunks() {
    let directory = tempfile::tempdir().unwrap();
    let input = directory.path().join("repeated.bin");
    fs::write(&input, vec![0; 512 * 1024]).unwrap();

    // This input is cut into identical chunks of the configured maximum size.
    let at_64_kib = run_online("65536", &[], &[input.as_path()]);
    let at_128_kib = run_online("131072", &[], &[input.as_path()]);
    assert_eq!(stored_bytes(&at_64_kib), 64 * 1024);
    assert_eq!(stored_bytes(&at_128_kib), 128 * 1024);
}

#[test]
fn test_batch_cli_deduplicates_between_files() {
    let output = Command::new(env!("CARGO_BIN_EXE_marline"))
        .args(SETTINGS)
        .args([INPUT, INPUT])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("CDC dedup ratio: 2.000000"));
    assert!(stdout.contains("SBC dedup ratio: 2.000000"));
}
