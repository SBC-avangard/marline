//! Persistent chunk and index storage shared by the offline and online pipelines.

use crate::encoder::Encoder;
use crate::rocks_index::{self, invalid, key, Key};
use crate::sf_generator::{PalantirHasher, SuperFeatureGenerator};
use crate::types::Chunk;
use marline_index::heuristic_index::SearchConfig;
use rocksdb::statistics::Ticker;
use rocksdb::{DBCompressionType, FlushOptions, Options, WriteBatch, DB};
use sha2::{Digest, Sha256};
use std::io::{self, Read};
use std::path::Path;
use std::time::{Duration, Instant};

const OFFLINE_FORMAT: &[u8] =
    b"palantir/v1/sha256/gdelta-le/fastcdc-8192-32768-65536/tiers-432-s7/splitmix64";
const OFFLINE_ZSTD_FORMAT: &[u8] =
    b"palantir/v1/sha256/gdelta-le-zstd/fastcdc-8192-32768-65536/tiers-432-s7/splitmix64";
const ONLINE_FORMAT: &[u8] =
    b"palantir/v1/blake3/gdelta-le/fastcdc-524288-1048576-2097152/tiers-432-in-pass";
const MAX_CHUNK: usize = crate::palantir_online::CHUNK_MAX_SIZE;

pub(crate) struct DiskPolicy<'a> {
    pub search: &'a SearchConfig,
    pub alpha: Option<f64>,
    pub early: bool,
}

fn db_error(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(e.to_string())
}

/// Measurements for the current process and database handle.
#[derive(Clone, Copy, Default, Debug)]
pub struct DiskStats {
    pub unique_bytes: u64,
    pub base_bytes: u64,
    pub delta_bytes: u64,
    pub bases: u64,
    pub deltas: u64,
    pub promotions: u64,
    pub attempts: u64,
    pub encode: Duration,
    pub zstd: Duration,
    pub writes: Duration,
    pub wal_bytes: u64,
    pub flush_bytes: u64,
    pub compaction_bytes: u64,
}

/// Single writer catalog. Record and index keys share one atomic RocksDB write batch.
pub struct RocksCatalog {
    db: DB,
    options: Options,
    hasher: PalantirHasher,
    online: bool,
    zstd_delta: bool,
    offsets: Vec<u32>,
    stats: DiskStats,
}

impl RocksCatalog {
    /// Opens or creates an offline catalog with the specified feature seed.
    pub fn open(path: impl AsRef<Path>, seed: u64) -> io::Result<Self> {
        Self::open_format(path, seed, false, false)
    }

    /// Opens an offline catalog that stores accepted Gdelta payloads compressed with Zstd.
    pub fn open_offline_zstd(path: impl AsRef<Path>, seed: u64) -> io::Result<Self> {
        Self::open_format(path, seed, false, true)
    }

    /// Opens or creates a catalog for the online chunker and its BLAKE3 keys.
    pub fn open_online(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_format(path, 0, true, false)
    }

    fn open_format(
        path: impl AsRef<Path>,
        seed: u64,
        online: bool,
        zstd_delta: bool,
    ) -> io::Result<Self> {
        if !cfg!(target_endian = "little") {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Gdelta requires little endian",
            ));
        }
        let mut options = Options::default();
        options.create_if_missing(true);
        options.set_compression_type(DBCompressionType::None);
        options.set_bottommost_compression_type(DBCompressionType::None);
        options.set_write_buffer_size(64 * 1024 * 1024);
        options.set_max_background_jobs(2);
        options.enable_statistics();
        let db = DB::open(&options, path).map_err(db_error)?;
        let mut format = if online {
            ONLINE_FORMAT
        } else if zstd_delta {
            OFFLINE_ZSTD_FORMAT
        } else {
            OFFLINE_FORMAT
        }
        .to_vec();
        format.extend(seed.to_be_bytes());
        match db.get(b"format").map_err(db_error)? {
            Some(stored) if stored == format => {}
            Some(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "incompatible catalog format or feature seed",
                ))
            }
            None if db.iterator(rocksdb::IteratorMode::Start).next().is_none() => {
                db.put(b"format", format).map_err(db_error)?;
            }
            None => return Err(invalid()),
        }
        Ok(Self {
            db,
            options,
            hasher: PalantirHasher::persistent(seed),
            online,
            zstd_delta,
            offsets: Vec::new(),
            stats: DiskStats::default(),
        })
    }

    pub(crate) fn require_mode(&self, online: bool) -> io::Result<()> {
        if self.online != online {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "wrong catalog for this Palantir pipeline",
            ));
        }
        Ok(())
    }

    pub(crate) fn features(&self, data: &[u8]) -> [u32; 13] {
        let features = self.hasher.generate(&Chunk::new(data.to_vec()));
        std::array::from_fn(|i| features[i].value())
    }

    pub(crate) fn file_exists(&self, id: u64) -> io::Result<bool> {
        Ok(self.db.get_pinned(key(b'o', id.to_be_bytes())).map_err(db_error)?.is_some())
    }

    pub(crate) fn contains(&self, hash: &Key) -> io::Result<bool> {
        Ok(self.db.get_pinned(key(b'c', *hash)).map_err(db_error)?.is_some())
    }

    fn chunk(&self, hash: &Key) -> io::Result<Vec<u8>> {
        self.db.get(key(b'c', *hash)).map_err(db_error)?.ok_or_else(invalid)
    }

    fn root(&self, candidate: Key) -> io::Result<(Key, Vec<u8>)> {
        let value = self.chunk(&candidate)?;
        match value.first() {
            Some(0) => Ok((candidate, value)),
            Some(1) => {
                let root: Key =
                    value.get(5..37).ok_or_else(invalid)?.try_into().map_err(db_error)?;
                let value = self.chunk(&root)?;
                if value.first() != Some(&0) {
                    return Err(invalid());
                }
                Ok((root, value))
            }
            _ => Err(invalid()),
        }
    }

    pub(crate) fn put_chunk(
        &mut self,
        hash: Key,
        data: &[u8],
        features: &[u32; 13],
        policy: DiskPolicy<'_>,
        encoder: &crate::encoder::GdeltaEncoder,
    ) -> io::Result<()> {
        let mut batch = WriteBatch::default();
        let mut delta_record = None;
        let size = u32::try_from(data.len()).map_err(db_error)?;
        if let Some((tier, candidate)) =
            rocks_index::find(&self.db, policy.search, features).map_err(db_error)?
        {
            let (root, value) = self.root(candidate)?;
            let base = &value[1..];
            if data.len() >= 16 && base.len() >= 16 {
                let limit = policy
                    .alpha
                    .filter(|a| a.is_finite() && *a > 0.0)
                    .map(|a| (a * base.len() as f64).ceil() as usize);
                let start = Instant::now();
                let delta = match (self.online, policy.early, limit) {
                    (true, early, limit) => marline_scrub::encoder::gdelta_diff_with_scratch(
                        data,
                        base,
                        if early { limit.unwrap_or(usize::MAX) } else { usize::MAX },
                        &mut self.offsets,
                    ),
                    (false, true, Some(limit)) => {
                        encoder.encode_with_alpha(data, base, None, limit, true)
                    }
                    _ => Some(encoder.encode(data, base)),
                };
                self.stats.encode += start.elapsed();
                self.stats.attempts += 1;
                if let Some(delta) = delta.filter(|d| limit.is_none_or(|n| d.len() < n)) {
                    let (delta, success) = if self.zstd_delta {
                        let start = Instant::now();
                        let compressed_delta = zstd::encode_all(delta.as_slice(), 0)?;
                        let compressed_chunk = zstd::encode_all(data, 0)?;
                        self.stats.zstd += start.elapsed();
                        let ratio = compressed_delta.len() as f64 / compressed_chunk.len() as f64;
                        (compressed_delta, ratio < 0.9)
                    } else {
                        let success = delta.len() < data.len();
                        (delta, success)
                    };
                    if policy.search.fp_metric_threshold.is_some() {
                        rocks_index::feedback(&self.db, &mut batch, tier, &candidate, success)
                            .map_err(db_error)?;
                    }
                    // The offline control preserves its existing representation policy.
                    if success || (!self.online && !self.zstd_delta) {
                        let mut record = Vec::with_capacity(37 + delta.len());
                        record.push(1);
                        record.extend(size.to_be_bytes());
                        record.extend(root);
                        record.extend(delta);
                        delta_record = Some(record);
                    }
                } else {
                    self.stats.promotions += 1;
                }
            }
        }
        let stored = delta_record.unwrap_or_else(|| {
            let mut record = Vec::with_capacity(1 + data.len());
            record.push(0);
            record.extend(data);
            record
        });
        rocks_index::stage(&self.db, &mut batch, &hash, features).map_err(db_error)?;
        batch.put(key(b'c', hash), &stored);
        self.write(batch)?;
        self.stats.unique_bytes += data.len() as u64;
        if stored[0] == 0 {
            self.stats.bases += 1;
            self.stats.base_bytes += data.len() as u64;
        } else {
            self.stats.deltas += 1;
            self.stats.delta_bytes += (stored.len() - 37) as u64;
        }
        Ok(())
    }

    fn write(&mut self, batch: WriteBatch) -> io::Result<()> {
        let start = Instant::now();
        self.db.write(batch).map_err(db_error)?;
        self.stats.writes += start.elapsed();
        Ok(())
    }

    pub(crate) fn put_file(&mut self, id: u64, chunks: &[Key]) -> io::Result<()> {
        let record: Vec<_> = chunks.iter().flatten().copied().collect();
        let mut batch = WriteBatch::default();
        batch.put(key(b'o', id.to_be_bytes()), record);
        self.write(batch)
    }

    /// Restores a file in chunk order and validates each chunk against its SHA-256.
    pub fn restore_file(&self, id: u64) -> io::Result<Vec<u8>> {
        let row =
            self.db.get(key(b'o', id.to_be_bytes())).map_err(db_error)?.ok_or_else(invalid)?;
        if row.len() % 32 != 0 {
            return Err(invalid());
        }
        let mut file = Vec::new();
        for hash in row.chunks_exact(32) {
            let hash: Key = hash.try_into().map_err(db_error)?;
            let stored = self.chunk(&hash)?;
            let raw = match stored.first() {
                Some(0) => stored[1..].to_vec(),
                Some(1) => {
                    let size = u32::from_be_bytes(
                        stored.get(1..5).ok_or_else(invalid)?.try_into().map_err(db_error)?,
                    ) as usize;
                    let (root, base) = self.root(hash)?;
                    if root == hash {
                        return Err(invalid());
                    }
                    let payload = stored.get(37..).ok_or_else(invalid)?;
                    if self.zstd_delta {
                        decode_zstd_delta(&base[1..], payload, size)?
                    } else {
                        decode(&base[1..], payload, size)?
                    }
                }
                _ => return Err(invalid()),
            };
            let digest: Key = if self.online {
                *blake3::hash(&raw).as_bytes()
            } else {
                Sha256::digest(&raw).into()
            };
            if digest != hash {
                return Err(invalid());
            }
            file.extend(raw);
        }
        Ok(file)
    }

    /// Synchronizes the write-ahead log at an archive boundary.
    pub fn sync(&self) -> io::Result<()> {
        self.db.flush_wal(true).map_err(db_error)
    }

    /// Flushes pending memtables to SST files and waits for that flush.
    pub fn flush(&self) -> io::Result<()> {
        let mut options = FlushOptions::default();
        options.set_wait(true);
        self.db.flush_opt(&options).map_err(db_error)
    }

    /// Waits for scheduled background compaction without forcing a full compaction.
    pub fn wait_for_compaction(&self) -> io::Result<()> {
        self.db.wait_for_compact(&rocksdb::WaitForCompactOptions::default()).map_err(db_error)
    }

    /// Snapshots application counters and RocksDB write counters.
    pub fn stats(&mut self) -> &DiskStats {
        self.stats.wal_bytes = self.options.get_ticker_count(Ticker::WalFileBytes);
        self.stats.flush_bytes = self.options.get_ticker_count(Ticker::FlushWriteBytes);
        self.stats.compaction_bytes = self.options.get_ticker_count(Ticker::CompactWriteBytes);
        &self.stats
    }
}

fn decode_zstd_delta(base: &[u8], payload: &[u8], size: usize) -> io::Result<Vec<u8>> {
    if size > MAX_CHUNK {
        return Err(invalid());
    }
    // A nonempty Gdelta operation costs at most six bytes per byte restored.
    let limit = size * 6;
    let mut delta = Vec::new();
    zstd::stream::read::Decoder::new(payload)?.take((limit + 1) as u64).read_to_end(&mut delta)?;
    if delta.len() > limit {
        return Err(invalid());
    }
    decode(base, &delta, size)
}

fn decode(base: &[u8], delta: &[u8], size: usize) -> io::Result<Vec<u8>> {
    if size > MAX_CHUNK {
        return Err(invalid());
    }
    let mut output = Vec::with_capacity(size);
    let mut input = delta;
    while !input.is_empty() {
        let header = input.get(..3).ok_or_else(invalid)?;
        let len = u32::from_le_bytes([header[0], header[1], header[2] & 127, 0]) as usize;
        let insert = header[2] & 128 != 0;
        input = &input[3..];
        if len > size - output.len() {
            return Err(invalid());
        }
        if insert {
            output.extend_from_slice(input.get(..len).ok_or_else(invalid)?);
            input = &input[len..];
        } else {
            let off = input.get(..3).ok_or_else(invalid)?;
            let offset = u32::from_le_bytes([off[0], off[1], off[2], 0]) as usize;
            output.extend_from_slice(base.get(offset..offset + len).ok_or_else(invalid)?);
            input = &input[3..];
        }
    }
    if output.len() != size {
        return Err(invalid());
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::palantir_scrubber::PalantirScrubber;

    #[test]
    fn test_reopen_zstd_delta() -> io::Result<()> {
        let directory = tempfile::tempdir()?;
        let base: Vec<u8> =
            (0..8192).map(|i: u64| (i.wrapping_mul(0x517cc1b727220a95) >> 40) as u8).collect();
        let mut close = base.clone();
        close[500] ^= 0x80;
        let features = std::array::from_fn(|i| i as u32);
        {
            let mut catalog = RocksCatalog::open_offline_zstd(directory.path(), 42)?;
            for (id, data) in [&base, &close].into_iter().enumerate() {
                let hash = Sha256::digest(data).into();
                catalog.put_chunk(
                    hash,
                    data,
                    &features,
                    DiskPolicy { search: &SearchConfig::default(), alpha: Some(0.10), early: true },
                    &crate::encoder::GdeltaEncoder,
                )?;
                catalog.put_file(id as u64, &[hash])?;
            }
            assert_eq!(catalog.stats().deltas, 1);
            let stored = catalog.chunk(&Sha256::digest(&close).into())?;
            assert_eq!(stored[0], 1);
            assert_eq!(stored.get(37..41), Some([0x28, 0xb5, 0x2f, 0xfd].as_slice()));
            catalog.sync()?;
            catalog.flush()?;
        }
        assert!(RocksCatalog::open(directory.path(), 42).is_err());
        let catalog = RocksCatalog::open_offline_zstd(directory.path(), 42)?;
        assert_eq!(catalog.restore_file(0)?, base);
        assert_eq!(catalog.restore_file(1)?, close);
        Ok(())
    }

    #[test]
    fn test_reopen_restore_and_keep_using_index() -> io::Result<()> {
        let directory = tempfile::tempdir()?;
        let scrubber = PalantirScrubber::new_rocks(SearchConfig::default());
        let base: Vec<u8> =
            (0..8192).map(|i: u64| (i.wrapping_mul(0x517cc1b727220a95) >> 40) as u8).collect();
        let mut next = base.clone();
        next[4060] ^= 0x80;
        let empty = [];
        {
            let mut catalog = RocksCatalog::open(directory.path(), 42)?;
            scrubber.scrub_rocks(&mut catalog, 0, &base)?;
            scrubber.scrub_rocks(&mut catalog, 1, &empty)?;
            catalog.sync()?;
            catalog.flush()?;
        }
        {
            let mut catalog = RocksCatalog::open(directory.path(), 42)?;
            assert_eq!(catalog.restore_file(0)?, base);
            assert_eq!(catalog.restore_file(1)?, empty);
            assert!(scrubber.scrub_rocks(&mut catalog, 0, &next).is_err());
            scrubber.scrub_rocks(&mut catalog, 2, &next)?;
            scrubber.scrub_rocks(&mut catalog, 3, &base)?;
            assert_eq!(catalog.stats().attempts, 1);
            assert_eq!(catalog.stats().deltas, 1);
            catalog.sync()?;
        }
        let catalog = RocksCatalog::open(directory.path(), 42)?;
        assert_eq!(catalog.restore_file(2)?, next);
        assert_eq!(catalog.restore_file(3)?, base);
        drop(catalog);
        assert!(RocksCatalog::open(directory.path(), 43).is_err());
        Ok(())
    }

    #[test]
    fn test_gdelta_limit_does_not_change_representation() -> io::Result<()> {
        let directory = tempfile::tempdir()?;
        let base: Vec<u8> =
            (0..8192).map(|i: u64| (i.wrapping_mul(0x517cc1b727220a95) >> 40) as u8).collect();
        let mut close = base.clone();
        close[500] = b'b';
        let distant = vec![b'b'; base.len()];
        let features = std::array::from_fn(|i| i as u32);
        let mut results = Vec::new();
        for early in [false, true] {
            let mut catalog = RocksCatalog::open(directory.path().join(early.to_string()), 42)?;
            for (id, data) in [&base, &close, &distant].into_iter().enumerate() {
                let hash = Sha256::digest(data).into();
                catalog.put_chunk(
                    hash,
                    data,
                    &features,
                    DiskPolicy { search: &SearchConfig::default(), alpha: Some(0.2), early },
                    &crate::encoder::GdeltaEncoder,
                )?;
                catalog.put_file(id as u64, &[hash])?;
                assert_eq!(&catalog.restore_file(id as u64)?, data);
                results.push(catalog.chunk(&hash)?);
            }
            assert_eq!(catalog.stats().promotions, 1);
            assert_eq!(catalog.stats().deltas, 1);
        }
        assert_eq!(results[..3], results[3..]);
        Ok(())
    }
}
