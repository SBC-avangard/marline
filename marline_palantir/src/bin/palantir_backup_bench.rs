use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::time::Instant;

use marline_palantir::encoder::GdeltaEncoder;
use marline_palantir::lifecycle_manager::LifecycleManager;
use marline_palantir::palantir_online::{OnlineSBC, PalantirOnline};
use marline_palantir::sf_generator::PalantirHasher;
use marline_palantir::types::TierConfig;
use marline_utils::MB;

/// Collects every file under `dir`, depth first, in sorted order, so that all
/// modes see the kernel as the same byte stream.
fn collect_paths(dir: &Path, paths: &mut Vec<PathBuf>) {
    let mut entries: Vec<PathBuf> =
        std::fs::read_dir(dir).unwrap().map(|entry| entry.unwrap().path()).collect();
    entries.sort();
    for p in entries {
        if p.is_file() {
            paths.push(p);
        } else if p.is_dir() {
            collect_paths(&p, paths);
        }
    }
}

fn kernel_paths(dir: &Path) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    collect_paths(dir, &mut paths);
    paths
}

fn total_size(paths: &[PathBuf]) -> usize {
    paths.iter().map(|p| std::fs::metadata(p).unwrap().len() as usize).sum()
}

/// Concatenates all files of a kernel in memory.
fn load_kernel(paths: &[PathBuf]) -> Vec<u8> {
    let mut all = Vec::with_capacity(total_size(paths));
    for p in paths {
        all.extend(std::fs::read(p).unwrap());
    }
    all
}

/// Reads the files of a kernel back to back as one stream, opening each file
/// only when the previous one is exhausted.
struct FilesReader {
    paths: std::vec::IntoIter<PathBuf>,
    current: Option<File>,
}

impl FilesReader {
    fn new(paths: Vec<PathBuf>) -> Self {
        Self { paths: paths.into_iter(), current: None }
    }
}

impl Read for FilesReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            if let Some(file) = &mut self.current {
                let n = file.read(buf)?;
                if n > 0 || buf.is_empty() {
                    return Ok(n);
                }
            }
            match self.paths.next() {
                Some(path) => self.current = Some(File::open(path)?),
                None => return Ok(0),
            }
        }
    }
}

/// How a kernel version is fed to the pipeline.
#[derive(Clone, Copy)]
enum Mode {
    /// Whole kernel loaded in memory, `write`, in-pass features.
    Opt,
    /// Whole kernel loaded in memory, `write`, features recomputed per chunk.
    Naive,
    /// Files streamed from disk through `write_stream`; the timing includes reading.
    Stream,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Mode::Opt => "opt",
            Mode::Naive => "naive",
            Mode::Stream => "stream",
        }
    }
}

fn main() {
    let base = match std::env::var_os("MARLINE_DATA_DIR") {
        Some(v) => PathBuf::from(v),
        None => {
            PathBuf::from(std::env::var("HOME").unwrap_or_else(|_| ".".into())).join(".marline")
        }
    };

    let scenario1 = ["linux-3.4.5", "linux-3.6.6"];
    let scenario2 = ["linux-3.10.8"];

    let mut kernels: Vec<(&str, &str)> = Vec::new();
    for k in &scenario1 {
        kernels.push(("A", k));
    }
    for k in &scenario2 {
        kernels.push(("B", k));
    }

    for &(group, version) in &kernels {
        let dir = base.join(version);
        assert!(
            dir.is_dir(),
            "kernel dataset missing: {} (place it in {})",
            version,
            base.display()
        );
        let size = total_size(&kernel_paths(&dir));
        println!("{} {}: {:.2} MiB", group, version, size as f64 / MB as f64);
    }

    let out = std::env::var_os("OUT").map(PathBuf::from);
    let runs: usize = std::env::var("RUNS").ok().and_then(|v| v.parse().ok()).unwrap_or(3);
    let mut csv =
        String::from("run,group,mode,kernel,kernel_mib,elapsed_s,mbps,stored_mib,dedup_ratio\n");

    const TIERS: [u32; 3] = [4, 3, 2];

    for run in 0..runs {
        for mode in [Mode::Opt, Mode::Naive, Mode::Stream] {
            let sf_gen = PalantirHasher::new(7, TIERS.to_vec());
            let mut online = PalantirOnline::new(
                sf_gen,
                GdeltaEncoder,
                TierConfig::new(TIERS),
                LifecycleManager::<3>::default_configs(),
                Default::default(),
            );
            online.set_naive(matches!(mode, Mode::Naive));

            let mut orig_total: usize = 0;
            for &(group, version) in &kernels {
                let paths = kernel_paths(&base.join(version));
                let size = total_size(&paths);
                orig_total += size;

                let elapsed = match mode {
                    Mode::Opt | Mode::Naive => {
                        let data = load_kernel(&paths);
                        let start = Instant::now();
                        online.write(&data).unwrap();
                        online.finish_version().unwrap();
                        start.elapsed()
                    }
                    Mode::Stream => {
                        let start = Instant::now();
                        online.write_stream(FilesReader::new(paths)).unwrap();
                        online.finish_version().unwrap();
                        start.elapsed()
                    }
                };

                let stored = online.bytes_stored();
                let mbps = size as f64 / elapsed.as_secs_f64() / MB as f64;
                let dedup = orig_total as f64 / stored as f64;
                let stored_mib = stored as f64 / MB as f64;
                let kernel_mib = size as f64 / MB as f64;

                println!(
                    "run={} {} {:<6} {:<12} {:<9.2}MiB  {:<7.2}s  {:<8.2}MiB/s  stored={:<9.2}MiB  dedup={:.4}",
                    run, group, mode.name(), version, kernel_mib, elapsed.as_secs_f64(), mbps, stored_mib, dedup
                );
                csv.push_str(&format!(
                    "{},{},{},{},{:.4},{:.4},{:.4},{:.4},{:.4}\n",
                    run,
                    group,
                    mode.name(),
                    version,
                    kernel_mib,
                    elapsed.as_secs_f64(),
                    mbps,
                    stored_mib,
                    dedup
                ));
            }
        }
    }

    if let Some(path) = out {
        std::fs::write(&path, &csv).unwrap();
        println!("CSV written to {}", path.display());
    } else {
        print!("{}", csv);
    }
}
