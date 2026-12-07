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

#[test]
fn test_online_cli_deduplicates_between_files_and_enables_zstd() {
    let output = Command::new(env!("CARGO_BIN_EXE_marline"))
        .args(SETTINGS)
        .args(["--online", INPUT, INPUT])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stored_bytes = std::fs::metadata(INPUT).unwrap().len();
    assert!(stdout.contains("SpeedSketchOnline"));
    assert!(stdout.contains("Zstd deltas: enabled"));
    assert!(stdout.contains(&format!("Stored bytes: {stored_bytes}\n")));
    assert!(stdout.contains("Dedup ratio: 2.000000"));
}

#[test]
fn test_online_cli_accepts_no_zstd() {
    let output = Command::new(env!("CARGO_BIN_EXE_marline"))
        .args(SETTINGS)
        .args(["--online", "--no-zstd", INPUT])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("SpeedSketchOnline"));
    assert!(stdout.contains("Zstd deltas: disabled"));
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
