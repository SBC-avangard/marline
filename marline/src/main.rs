use chunkfs::chunkers::{FastChunker, SizeParams};
use chunkfs::hashers::Sha256Hasher;
use chunkfs::FileSystem;
use fastcdc::v2020::{
    AVERAGE_MAX, AVERAGE_MIN, MAXIMUM_MAX, MAXIMUM_MIN, MINIMUM_MAX, MINIMUM_MIN,
};
use marline_cli::parse_marline_cli;
use marline_online::{OnlineSBC, SpeedSketchOnline};
use marline_scrub::{clusterer, decoder, SBCMap, SBCScrubber};
use marline_sketcher::SpeedSketchConfig;
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};

fn chunk_sizes(min: usize, avg: usize, max: usize) -> io::Result<SizeParams> {
    for (flag, size, lower, upper) in [
        ("--cdc-min", min, MINIMUM_MIN, MINIMUM_MAX),
        ("--cdc-avg", avg, AVERAGE_MIN, AVERAGE_MAX),
        ("--cdc-max", max, MAXIMUM_MIN, MAXIMUM_MAX),
    ] {
        if !(lower as usize..=upper as usize).contains(&size) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{flag} must be between {lower} and {upper} bytes (got {size})"),
            ));
        }
    }

    if min > avg || avg > max {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "chunk sizes must satisfy --cdc-min <= --cdc-avg <= --cdc-max",
        ));
    }

    Ok(SizeParams::new(min, avg, max))
}

fn main() -> io::Result<()> {
    let cli = parse_marline_cli();
    let chunk_size = chunk_sizes(cli.cdc_min, cli.cdc_avg, cli.cdc_max)?;
    let sketch_config =
        SpeedSketchConfig::new(cli.feature_popcount, cli.bloom_popcount, cli.mask_seed)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
    let zstd_deltas = !cli.no_zstd;

    if cli.online {
        run_online(&cli.inputs, FastChunker::new(chunk_size), sketch_config, zstd_deltas)
    } else {
        run_batch(&cli.inputs, chunk_size, sketch_config, zstd_deltas)
    }
}

fn read_input(path: &Path) -> io::Result<Vec<u8>> {
    std::fs::read(path)
        .map_err(|error| io::Error::new(error.kind(), format!("{}: {error}", path.display())))
}

fn run_online(
    inputs: &[PathBuf],
    chunker: FastChunker,
    config: SpeedSketchConfig,
    zstd_deltas: bool,
) -> io::Result<()> {
    let mut store = SpeedSketchOnline::with_chunker(chunker, config, zstd_deltas);
    let mut input_bytes = 0;
    for path in inputs {
        let data = read_input(path)?;
        store.write(&data).map_err(io::Error::other)?;
        input_bytes += data.len();
    }

    let stored_bytes = store.bytes_stored();
    println!("SpeedSketchOnline");
    println!("  Zstd deltas: {}", if zstd_deltas { "enabled" } else { "disabled" });
    println!("  Input bytes: {input_bytes}");
    println!("  Stored bytes: {stored_bytes}");
    if stored_bytes > 0 {
        println!("  Dedup ratio: {:.6}", input_bytes as f64 / stored_bytes as f64);
    }
    Ok(())
}

fn run_batch(
    inputs: &[PathBuf],
    chunk_size: SizeParams,
    config: SpeedSketchConfig,
    zstd_deltas: bool,
) -> io::Result<()> {
    let scrubber =
        SBCScrubber::new_speedsketch(config, clusterer::EqClusterer::new(0), zstd_deltas);
    let mut fs = FileSystem::new_with_scrubber(
        HashMap::default(),
        SBCMap::new(decoder::GdeltaDecoder::new(zstd_deltas)),
        Box::new(scrubber),
        Sha256Hasher::default(),
    );
    let mut input_bytes = 0;
    for (index, path) in inputs.iter().enumerate() {
        let data = read_input(path)?;
        let mut handle = fs.create_file(index.to_string(), FastChunker::new(chunk_size))?;
        fs.write_to_file(&mut handle, &data)?;
        fs.close_file(handle)?;
        input_bytes += data.len();
    }

    let cdc_ratio = fs.cdc_dedup_ratio();
    fs.scrub()?;

    println!("SpeedSketch batch scrub");
    println!("  Input bytes: {input_bytes}");
    if input_bytes > 0 {
        println!("  CDC dedup ratio: {cdc_ratio:.6}");
        println!("  SBC dedup ratio: {:.6}", fs.total_dedup_ratio());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_chunk_sizes_accept_fastcdc_boundaries() {
        for (min, avg, max) in [
            (MINIMUM_MIN, AVERAGE_MIN, MAXIMUM_MIN),
            (MINIMUM_MAX, AVERAGE_MAX, MAXIMUM_MAX),
            (4096, 4096, 4096),
        ] {
            let (min, avg, max) = (min as usize, avg as usize, max as usize);
            assert_eq!(chunk_sizes(min, avg, max).unwrap(), SizeParams { min, avg, max });
        }
    }

    #[test]
    fn test_chunk_sizes_reject_invalid_bounds_and_order() {
        for (min, avg, max) in [
            ((MINIMUM_MIN - 1) as usize, 4096, 8192),
            (64, (AVERAGE_MIN - 1) as usize, 8192),
            (64, 256, (MAXIMUM_MIN - 1) as usize),
            (4096, 8192, (MAXIMUM_MAX + 1) as usize),
            (8192, 4096, 16384),
            (4096, 16384, 8192),
        ] {
            assert_eq!(chunk_sizes(min, avg, max).unwrap_err().kind(), io::ErrorKind::InvalidInput);
        }
    }
}
