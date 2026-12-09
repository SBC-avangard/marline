//! Online Palantir pipeline: deduplication and delta compression applied to a
//! backup stream while it is being written.
//!
//! Every chunk goes through these steps once:
//! 1. **Chunking.** FastCDC cuts the input into content-defined chunks and, in
//!    the same scan, samples 12 raw features of each chunk.
//! 2. **Fingerprint.** blake3 of the chunk. A fingerprint seen before means an
//!    exact duplicate, and nothing new is stored.
//! 3. **Base search.** The raw features are grouped into super-features (SFs):
//!    hashes that usually stay equal when two chunks differ only a little. SF
//!    tables are searched tier by tier, from the strictest tier (more features
//!    per SF, only very similar chunks match) to the loosest one. The first
//!    chunk found is the base.
//! 4. **Delta.** The chunk is encoded as a difference from the base, and the
//!    delta is compressed with zstd. It is kept only if it beats what zstd alone
//!    achieves on recent chunks (see `DeltaFilter`); otherwise the chunk is stored
//!    on its own.
//! 5. **Write.** Only chunks stored on their own get their SFs indexed, so a
//!    base is never a delta itself and any chunk is restored in at most one
//!    delta step.
//!
//! Data arrives in versions (one backup run each). [`OnlineSBC::finish_version`]
//! ends a version: each tier keeps SFs for a limited number of versions, and a
//! chunk that shows up again as a duplicate renews its SFs.

use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::io::Read;

use chunkfs::ChunkHash;
use marline_cdc::{collect_raw_features, FastCDC, StreamCDC, StreamError};
use marline_index::heuristic_index::SearchConfig;
use marline_utils::{KB, MB};

use crate::encoder::Encoder;
use crate::error::PalantirError;
use crate::lifecycle_manager::LifecycleTierConfig;
use crate::metadata_manager::MetadataManager;
use crate::mock_rocksdb::Entry;
use crate::sf_generator::SuperFeatureGenerator;
use crate::types::{BlockID, SuperFeature, TierConfig};

// Chunk sizes of the online pipeline. The chunker samples features only after
// the first `CHUNK_MIN_SIZE` bytes of a chunk, so chunks no longer than that get
// no features at all.
const CHUNK_MIN_SIZE: usize = 512 * KB;
const CHUNK_AVG_SIZE: usize = MB;
const CHUNK_MAX_SIZE: usize = 2 * MB;

/// zstd level for stored chunks and deltas. `0` selects zstd's default level
/// (currently 3).
const ZSTD_LEVEL: i32 = 0;

/// How many of the most recent chunks stored on their own [`DeltaFilter`] uses
/// for its average compression ratio.
const DELTA_FILTER_WINDOW: usize = 64;

/// A backup target that deduplicates and delta-compresses data as it is written.
pub trait OnlineSBC<
    S,
    H: Clone + Eq + Hash + Send + Sync + 'static + std::default::Default,
    E,
    const N: usize,
>
{
    /// Chunks `data` and stores every chunk in a single pass.
    ///
    /// Returns the recipe of `data`: the fingerprints of its chunks in order.
    /// Reading them back with [`OnlineSBC::read_chunk`] and concatenating the
    /// results restores `data`.
    ///
    /// # Errors
    ///
    /// [`PalantirError::Compression`] if zstd fails, [`PalantirError::CorruptStore`]
    /// if the index points at a block the store cannot serve as a base. The
    /// write is not atomic: the chunks before the failing one stay stored and
    /// counted in [`OnlineSBC::bytes_stored`], but their recipe is lost.
    /// Writing the same data again deduplicates against them.
    fn write(&mut self, data: &[u8]) -> Result<Vec<H>, PalantirError>;

    /// Like [`OnlineSBC::write`], but reads the input incrementally from
    /// `reader`, so it never needs the input in memory whole. Gives the same
    /// chunks and recipe as `write` on the same bytes.
    ///
    /// # Errors
    ///
    /// As [`OnlineSBC::write`], plus [`PalantirError::Read`] if `reader`
    /// fails and [`PalantirError::ChunkError`] if the chunker does.
    fn write_stream<R: Read>(&mut self, reader: R) -> Result<Vec<H>, PalantirError>;

    /// Restores the original bytes of the chunk with fingerprint `hash`.
    ///
    /// # Errors
    ///
    /// [`PalantirError::UnknownBlock`] if no chunk with this fingerprint was
    /// written, [`PalantirError::CorruptStore`] if it is a delta without an
    /// independent base, [`PalantirError::Compression`] if zstd fails.
    fn read_chunk(&self, hash: &H) -> Result<Vec<u8>, PalantirError>;

    /// Ends the current backup version. Every SF tier counts down the lifetime
    /// of its SFs; SFs whose lifetime runs out stop matching, and chunks that no
    /// tier indexes any more leave the base cache. Stored data is not touched:
    /// every chunk stays readable.
    ///
    /// # Errors
    ///
    /// [`PalantirError::Index`] if the SF index fails to drop an
    /// expired block. Blocks it did drop stay dropped.
    fn finish_version(&mut self) -> Result<(), PalantirError>;

    /// Total bytes the store holds: compressed independent blocks plus
    /// compressed deltas. Duplicates add nothing.
    fn bytes_stored(&self) -> usize;
}

/// How a unique chunk is kept in the store.
#[derive(Debug)]
enum StoredBlock<H> {
    /// The chunk on its own, compressed with zstd.
    Independent(Vec<u8>),
    /// A zstd-compressed delta from `base`. Restoring it needs the base's
    /// bytes; the base is always an `Independent` chunk.
    Delta { base: H, delta: Vec<u8> },
}

/// Decides whether a delta is worth storing.
///
/// A similar-looking base does not guarantee a small delta, and a delta only
/// pays off if it takes less space than the chunk compressed on its own.
/// Compressing every matched chunk with zstd just to compare would double the
/// compression work, so the filter compares with an estimate instead: the
/// average zstd ratio (`raw size / compressed size`) of the last
/// [`DELTA_FILTER_WINDOW`] chunks stored on their own. A delta is accepted when its own
/// ratio (`raw chunk size / compressed delta size`) is higher.
#[derive(Debug)]
struct DeltaFilter {
    ratios: VecDeque<f64>,
    sum: f64,
    window: usize,
}

impl DeltaFilter {
    /// A filter over the last `window` ratios; `window` must be positive.
    fn new(window: usize) -> Self {
        debug_assert!(window > 0, "an empty window would never evict");
        Self { ratios: VecDeque::with_capacity(window), sum: 0.0, window }
    }

    /// Adds the ratio of a chunk just stored on its own and drops the oldest one
    /// once the window is full. `sum` is kept so that `threshold` is O(1).
    fn record(&mut self, ratio: f64) {
        if self.ratios.len() == self.window {
            if let Some(old) = self.ratios.pop_front() {
                self.sum -= old;
            }
        }
        self.ratios.push_back(ratio);
        self.sum += ratio;
    }

    /// Average ratio in the window; `1.0` (no compression) while it is empty.
    fn threshold(&self) -> f64 {
        if self.ratios.is_empty() {
            1.0
        } else {
            self.sum / self.ratios.len() as f64
        }
    }

    /// Whether a delta with compression ratio `delta_ratio` beats the average.
    fn accepts(&self, delta_ratio: f64) -> bool {
        delta_ratio > self.threshold()
    }
}

/// Deduplicating, delta-compressing store that processes data as it is written.
/// See the module docs for the steps every chunk goes through.
pub struct PalantirOnline<
    S,
    H: Clone + Eq + Hash + Send + Sync + 'static + std::default::Default,
    E: Encoder,
    const N: usize,
> {
    /// Turns the raw features of a chunk into super-features.
    sf_gen: S,
    /// Fingerprint table (exact duplicates) and per-tier SF tables (similar
    /// chunks).
    metadata_manager: MetadataManager<H, N>,
    /// Delta encoder.
    encoder: E,
    /// Decides whether a delta is worth keeping.
    delta_filter: DeltaFilter,
    /// Recompute features with a second scan of each chunk instead of using the
    /// ones sampled during chunking (see [`Self::set_naive`]).
    naive: bool,
    /// Build an encoder manifest for each potential base when it is stored.
    manifests: bool,
    /// What is written: every unique chunk, on its own or as a delta.
    store: HashMap<H, StoredBlock<H>>,
    /// Raw bytes (and encoder manifest, if enabled) of every chunk that can
    /// serve as a base, i.e. that is still indexed in some SF tier. Deltas are
    /// encoded against these bytes. A chunk leaves once its SFs expired in every
    /// tier; with a tier that never expires, the cache keeps every base.
    bases: HashMap<H, Entry>,
    /// Total size of everything in `store`.
    stored_bytes: usize,
    /// Count of chunks stored as deltas.
    delta_stored: u64,
}

impl<S: SuperFeatureGenerator, E: Encoder, const N: usize> OnlineSBC<S, [u8; 32], E, N>
    for PalantirOnline<S, [u8; 32], E, N>
{
    fn write(&mut self, data: &[u8]) -> Result<Vec<[u8; 32]>, PalantirError> {
        let mut recipe = Vec::new();
        for (chunk, in_pass_features) in
            FastCDC::new(data, CHUNK_MIN_SIZE, CHUNK_AVG_SIZE, CHUNK_MAX_SIZE)
        {
            let bytes = &data[chunk.offset..chunk.offset + chunk.length];
            recipe.push(self.process_chunk(Cow::Borrowed(bytes), &in_pass_features)?);
        }
        Ok(recipe)
    }

    fn write_stream<R: Read>(&mut self, reader: R) -> Result<Vec<[u8; 32]>, PalantirError> {
        let mut recipe = Vec::new();
        for item in StreamCDC::new(reader, CHUNK_MIN_SIZE, CHUNK_AVG_SIZE, CHUNK_MAX_SIZE) {
            let (chunk, in_pass_features) = item.map_err(|e| match e {
                StreamError::IoError(e) => PalantirError::Read(e),
                other => PalantirError::ChunkError(other.to_string()),
            })?;
            recipe.push(self.process_chunk(Cow::Owned(chunk.data), &in_pass_features)?);
        }
        Ok(recipe)
    }

    fn read_chunk(&self, hash: &[u8; 32]) -> Result<Vec<u8>, PalantirError> {
        match self.store.get(hash) {
            Some(StoredBlock::Independent(compressed)) => decompress(compressed),
            Some(StoredBlock::Delta { base, delta }) => {
                // Prefer the raw cache; a base that expired from every tier
                // is only in the store.
                let base_data = match (self.bases.get(base), self.store.get(base)) {
                    (Some(entry), _) => Cow::Borrowed(entry.get_data().as_slice()),
                    (None, Some(StoredBlock::Independent(compressed))) => {
                        Cow::Owned(decompress(compressed)?)
                    }
                    _ => {
                        return Err(PalantirError::CorruptStore(format!(
                            "base {} of delta {} is not an independent block",
                            hex(base),
                            hex(hash)
                        )))
                    }
                };
                Ok(self.encoder.decode(&base_data, &decompress(delta)?))
            }
            None => Err(PalantirError::UnknownBlock(hex(hash))),
        }
    }

    fn finish_version(&mut self) -> Result<(), PalantirError> {
        let expired = self.metadata_manager.expire_version().map_err(PalantirError::Index)?;
        for block in &expired {
            self.bases.remove(block.hash());
        }
        Ok(())
    }

    fn bytes_stored(&self) -> usize {
        self.stored_bytes
    }
}

impl<S: SuperFeatureGenerator, E: Encoder, const N: usize> PalantirOnline<S, [u8; 32], E, N> {
    /// Runs one chunk through hashing → deduplication → delta or independent
    /// storage → metadata update. Returns its fingerprint.
    fn process_chunk(
        &mut self,
        bytes: Cow<'_, [u8]>,
        in_pass_features: &[u32; 12],
    ) -> Result<[u8; 32], PalantirError> {
        let hash = *blake3::hash(&bytes).as_bytes();
        if self.metadata_manager.lookup_fingerprint(&hash).is_some() {
            self.refresh_duplicate(hash, bytes, in_pass_features);
        } else {
            let sfs = self.super_features(&bytes, in_pass_features);
            let stored_as_delta = match &sfs {
                Some(sfs) => self.try_store_delta(hash, &bytes, sfs)?,
                None => false,
            };
            if !stored_as_delta {
                self.store_independent(hash, bytes, sfs)?;
            }
        }
        Ok(hash)
    }

    /// A duplicate shows that its chunk is still in use, so the chunk's SFs get
    /// a fresh lifetime in every tier. If they had already expired everywhere,
    /// the chunk is indexed and cached again from the duplicate's bytes.
    /// Duplicates of delta chunks, and of chunks without SFs, have no SFs to
    /// renew.
    fn refresh_duplicate(&mut self, hash: [u8; 32], bytes: Cow<'_, [u8]>, in_pass: &[u32; 12]) {
        if !matches!(self.store.get(&hash), Some(StoredBlock::Independent(_))) {
            return;
        }
        let Some(sfs) = self.super_features(&bytes, in_pass) else {
            return;
        };
        if !self.bases.contains_key(&hash) {
            self.cache_base(hash, bytes);
        }
        self.metadata_manager.index_super_features(&BlockID::new(hash), &sfs);
    }

    /// Super-features of a chunk, or `None` if it has no feature samples. The
    /// chunker samples only after the first `CHUNK_MIN_SIZE` bytes, so a chunk
    /// no longer than that has all 12 features at `u32::MAX`; giving such chunks
    /// SFs would make all of them match each other.
    fn super_features(&self, bytes: &[u8], in_pass: &[u32; 12]) -> Option<Vec<SuperFeature>> {
        let raw = if self.naive {
            // Baseline: recompute features with a second scan over the chunk.
            let raw = collect_raw_features(bytes, CHUNK_MIN_SIZE);
            debug_assert!(raw == *in_pass, "two-pass features must equal in-pass");
            raw
        } else {
            *in_pass
        };
        if raw.iter().all(|&f| f == u32::MAX) {
            return None;
        }
        Some(self.sf_gen.generate_from_raw(&raw))
    }

    /// Looks for a similar chunk (tier by tier, strictest first), encodes `bytes`
    /// as a delta from it and stores the delta if [`DeltaFilter`] accepts it.
    /// Returns whether the chunk was stored as a delta.
    fn try_store_delta(
        &mut self,
        hash: [u8; 32],
        bytes: &[u8],
        sfs: &[SuperFeature],
    ) -> Result<bool, PalantirError> {
        let Some((base_id, _tier)) = self.metadata_manager.lookup_super_features(sfs) else {
            return Ok(false);
        };
        let base = *base_id.hash();
        // Only chunks stored on their own are indexed, and all of them are
        // cached, so a miss here means the state is inconsistent.
        let entry = self.bases.get(&base).ok_or_else(|| {
            PalantirError::CorruptStore(format!("indexed base {} is not cached", hex(&base)))
        })?;
        let delta = match entry.get_manifest() {
            Some(manifest) => self.encoder.encode_with_manifest(bytes, entry.get_data(), manifest),
            None => self.encoder.encode(bytes, entry.get_data()),
        };
        let delta = compress(&delta)?;

        if !self.delta_filter.accepts(bytes.len() as f64 / delta.len() as f64) {
            return Ok(false);
        }
        self.stored_bytes += delta.len();
        self.store.insert(hash, StoredBlock::Delta { base, delta });
        self.metadata_manager.add_fingerprint(hash, BlockID::new(hash));
        self.delta_stored += 1;
        Ok(true)
    }

    /// Stores a chunk on its own (zstd) and records its compression ratio for
    /// [`DeltaFilter`]. A chunk with SFs can later serve as a base, so its SFs are
    /// indexed and its raw bytes cached.
    fn store_independent(
        &mut self,
        hash: [u8; 32],
        bytes: Cow<'_, [u8]>,
        sfs: Option<Vec<SuperFeature>>,
    ) -> Result<(), PalantirError> {
        let compressed = compress(&bytes)?;
        self.delta_filter.record(bytes.len() as f64 / compressed.len() as f64);
        self.stored_bytes += compressed.len();
        self.store.insert(hash, StoredBlock::Independent(compressed));

        match sfs {
            Some(sfs) => {
                self.cache_base(hash, bytes);
                self.metadata_manager.add_block(hash, &sfs, BlockID::new(hash));
            }
            None => self.metadata_manager.add_fingerprint(hash, BlockID::new(hash)),
        }
        Ok(())
    }

    /// Caches the raw bytes of a base (moved in when owned, copied when
    /// borrowed), with its manifest if manifests are on.
    fn cache_base(&mut self, hash: [u8; 32], bytes: Cow<'_, [u8]>) {
        let manifest = if self.manifests { self.encoder.generate_fp_table(&bytes) } else { None };
        self.bases.insert(hash, Entry::new(manifest, bytes.into_owned()));
    }
}

impl<S, H: ChunkHash + Clone + Eq + Hash + Send + Sync + 'static, E: Encoder, const N: usize>
    PalantirOnline<S, H, E, N>
{
    /// Creates a new `PalantirOnline`.
    ///
    /// # Arguments
    /// * `sf_gen` — The super-feature generator.
    /// * `encoder` — The delta encoder.
    /// * `tier_config` — How many raw features each tier groups into one SF.
    /// * `lifecycle_configs` — For how many versions each tier keeps SFs.
    /// * `search_config` — Search settings of the SF tables.
    ///
    /// # Defaults
    ///
    /// | Setting | Value |
    /// |---------|-------|
    /// | manifests | off ([`Self::set_manifests`]) |
    /// | naive two-pass features | off ([`Self::set_naive`]) |
    pub fn new(
        sf_gen: S,
        encoder: E,
        tier_config: TierConfig<N>,
        lifecycle_configs: [LifecycleTierConfig; N],
        search_config: SearchConfig,
    ) -> Self {
        Self {
            sf_gen,
            metadata_manager: MetadataManager::new(tier_config, lifecycle_configs, &search_config),
            encoder,
            delta_filter: DeltaFilter::new(DELTA_FILTER_WINDOW),
            naive: false,
            manifests: false,
            store: HashMap::new(),
            bases: HashMap::new(),
            stored_bytes: 0,
            delta_stored: 0,
        }
    }

    /// With `true`, the raw features of each chunk are recomputed with a second
    /// scan of its bytes instead of using the ones the chunker sampled in the
    /// same scan that found the chunk. The result is identical, only slower:
    /// this mode exists to measure what the single scan saves. Off by default.
    pub fn set_naive(&mut self, naive: bool) {
        self.naive = naive;
    }

    /// Turns encoder manifests on or off for blocks stored from now on.
    ///
    /// A manifest is the encoder's index of a base (for gdelta, word hash →
    /// offset), built once when the base is stored and reused by every delta
    /// against it. Without one the encoder rebuilds the index on each encode.
    /// A manifest costs one extra scan per base and memory: about 34× the base
    /// size for gdelta. Encoders without manifest support ignore this setting.
    /// Off by default.
    pub fn set_manifests(&mut self, manifests: bool) {
        self.manifests = manifests;
    }
}

fn hex(hash: &[u8; 32]) -> String {
    hash.iter().map(|b| format!("{b:02x}")).collect()
}

fn compress(data: &[u8]) -> Result<Vec<u8>, PalantirError> {
    zstd::bulk::compress(data, ZSTD_LEVEL).map_err(PalantirError::Compression)
}

fn decompress(data: &[u8]) -> Result<Vec<u8>, PalantirError> {
    zstd::decode_all(data).map_err(PalantirError::Compression)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encoder::GdeltaEncoder;
    use crate::lifecycle_manager::LifecycleManager;
    use crate::sf_generator::PalantirHasher;
    use marline_index::index::metrics::Metric;
    use std::cell::Cell;

    const TIERS: [u32; 3] = [4, 3, 2];

    fn online() -> PalantirOnline<PalantirHasher, [u8; 32], GdeltaEncoder, 3> {
        PalantirOnline::new(
            PalantirHasher::new(7, TIERS.to_vec()),
            GdeltaEncoder,
            TierConfig::new(TIERS),
            LifecycleManager::<3>::default_configs(),
            SearchConfig::default(),
        )
    }

    /// A tier that keeps a block for `versions` versions unless a duplicate
    /// refreshes it.
    fn lifetime(versions: Metric) -> LifecycleTierConfig {
        LifecycleTierConfig::new(versions, |x| x, |x| x - 1, |x| x == 0)
    }

    /// A tier that never drops a block.
    fn eternal() -> LifecycleTierConfig {
        LifecycleTierConfig::new(0, |_| 0, |_| 0, |_| false)
    }

    fn online_with_tiers(
        configs: [LifecycleTierConfig; 3],
    ) -> PalantirOnline<PalantirHasher, [u8; 32], GdeltaEncoder, 3> {
        PalantirOnline::new(
            PalantirHasher::new(7, TIERS.to_vec()),
            GdeltaEncoder,
            TierConfig::new(TIERS),
            configs,
            SearchConfig::default(),
        )
    }

    /// Every tier, Tier-1 included, keeps a block for `versions` versions.
    fn online_with_lifetime(
        versions: Metric,
    ) -> PalantirOnline<PalantirHasher, [u8; 32], GdeltaEncoder, 3> {
        online_with_tiers(std::array::from_fn(|_| lifetime(versions)))
    }

    /// Produces incompressible "deltas" as long as the new chunk, so every
    /// match fails the delta filter. Counts its calls.
    #[derive(Default)]
    struct NoiseEncoder {
        calls: Cell<usize>,
    }

    impl Encoder for NoiseEncoder {
        fn encode(&self, new_chunk: &[u8], _base_chunk: &[u8]) -> Vec<u8> {
            self.calls.set(self.calls.get() + 1);
            random_bytes(new_chunk.len(), 0xBAD_5EED)
        }

        // No delta survives the filter, so nothing is ever decoded; the tests
        // check that no delta was stored.
        fn decode(&self, _base_chunk: &[u8], _delta: &[u8]) -> Vec<u8> {
            Vec::new()
        }

        fn name(&self) -> &'static str {
            "noise"
        }
    }

    /// Deterministic xorshift64 noise: incompressible, and two seeds share no
    /// content, so the only similarity in a test is the one it builds on purpose.
    fn random_bytes(len: usize, mut state: u64) -> Vec<u8> {
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect()
    }

    /// `base` with one byte flipped every 256 KiB: similar, but no chunk of it
    /// past the first edit is an exact duplicate.
    fn edited(base: &[u8]) -> Vec<u8> {
        let mut data = base.to_vec();
        for i in (100..data.len()).step_by(256 * KB) {
            data[i] ^= 0xFF;
        }
        data
    }

    /// Random text over 16 letters: zstd compresses it about 2×, so a
    /// noise delta (ratio about 1) cannot beat the lossless average.
    fn compressible_bytes(len: usize, seed: u64) -> Vec<u8> {
        random_bytes(len, seed).into_iter().map(|b| b'a' + (b & 0x0F)).collect()
    }

    /// Checks that the chunks of `recipe` read back as `data`, chunk by chunk,
    /// naming the offset of the first chunk that differs.
    fn assert_restores<E: Encoder>(
        online: &PalantirOnline<PalantirHasher, [u8; 32], E, 3>,
        recipe: &[[u8; 32]],
        data: &[u8],
    ) {
        let mut offset = 0;
        for hash in recipe {
            let chunk = online.read_chunk(hash).unwrap();
            assert!(data[offset..].starts_with(&chunk), "chunk at offset {offset} differs");
            offset += chunk.len();
        }
        assert_eq!(offset, data.len());
    }

    /// Writes two similar versions and checks both restore byte for byte.
    fn check_round_trip(naive: bool, manifests: bool) {
        let mut online = online();
        online.set_naive(naive);
        online.set_manifests(manifests);
        let v1 = random_bytes(4 * MB, 0x9E37_79B9_7F4A_7C15);
        let v2 = edited(&v1);

        let r1 = online.write(&v1).unwrap();
        online.finish_version().unwrap();
        let r2 = online.write(&v2).unwrap();
        online.finish_version().unwrap();

        assert!(online.delta_stored > 0, "similar version must produce deltas");
        assert_restores(&online, &r1, &v1);
        assert_restores(&online, &r2, &v2);
        assert!(online.bytes_stored() < v1.len() + v2.len() / 2, "deltas must save space");
    }

    #[test]
    fn test_round_trip_single_pass() {
        check_round_trip(false, false);
    }

    #[test]
    fn test_round_trip_naive_two_pass() {
        check_round_trip(true, false);
    }

    #[test]
    fn test_round_trip_with_manifests() {
        check_round_trip(false, true);
    }

    /// Hands out at most `step` bytes per `read`, like a pipe or a socket.
    struct ShortReads<'a> {
        data: &'a [u8],
        step: usize,
    }

    impl Read for ShortReads<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let n = buf.len().min(self.step).min(self.data.len());
            buf[..n].copy_from_slice(&self.data[..n]);
            self.data = &self.data[n..];
            Ok(n)
        }
    }

    struct FailingReader;

    impl Read for FailingReader {
        fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
            Err(std::io::Error::other("disk gone"))
        }
    }

    #[test]
    fn test_write_stream_matches_write() {
        let v1 = random_bytes(4 * MB, 0x5EED);
        let v2 = edited(&v1);

        let mut sliced = online();
        let s1 = sliced.write(&v1).unwrap();
        sliced.finish_version().unwrap();
        let s2 = sliced.write(&v2).unwrap();

        let mut streamed = online();
        let t1 = streamed.write_stream(ShortReads { data: &v1, step: 4096 }).unwrap();
        streamed.finish_version().unwrap();
        let t2 = streamed.write_stream(ShortReads { data: &v2, step: 4096 }).unwrap();

        assert!(t1 == s1 && t2 == s2, "stream and slice must cut the same chunks");
        assert!(streamed.delta_stored > 0, "similar version must produce deltas");
        assert_restores(&streamed, &t1, &v1);
        assert_restores(&streamed, &t2, &v2);
    }

    #[test]
    fn test_write_stream_of_empty_input_stores_nothing() {
        let mut online = online();
        let recipe = online.write_stream(std::io::empty()).unwrap();

        assert!(recipe.is_empty(), "empty input has no chunks");
        assert_eq!(online.bytes_stored(), 0);
    }

    #[test]
    fn test_write_stream_reports_read_error() {
        let mut online = online();
        let err = online.write_stream(FailingReader).unwrap_err();

        assert!(matches!(err, PalantirError::Read(_)), "got {err:?}");
        assert_eq!(err.to_string(), "reading input failed");
        assert_eq!(online.bytes_stored(), 0);
    }

    #[test]
    fn test_duplicates_store_nothing() {
        let mut online = online();
        let data = random_bytes(3 * MB, 7);
        let r1 = online.write(&data).unwrap();
        let stored = online.bytes_stored();
        let r2 = online.write(&data).unwrap();

        assert!(r1 == r2, "same data must give the same recipe");
        assert_eq!(online.bytes_stored(), stored);
        assert_eq!(online.delta_stored, 0);
    }

    #[test]
    fn test_delta_base_is_always_independent() {
        let mut online = online();
        let v1 = random_bytes(4 * MB, 11);
        let v2 = edited(&v1);
        let v3 = edited(&v2);
        for v in [&v1, &v2, &v3] {
            online.write(v).unwrap();
            online.finish_version().unwrap();
        }

        assert!(online.delta_stored > 0, "similar versions must produce deltas");
        for block in online.store.values() {
            if let StoredBlock::Delta { base, .. } = block {
                assert!(
                    matches!(online.store.get(base), Some(StoredBlock::Independent(_))),
                    "delta base must be an independent block"
                );
            }
        }
    }

    #[test]
    fn test_short_chunks_are_never_matched() {
        let mut online = online();
        // Both writes fit in a single chunk below the feature window.
        let a = random_bytes(100 * KB, 1);
        let mut b = a.clone();
        b[0] ^= 1;
        let ra = online.write(&a).unwrap();
        let rb = online.write(&b).unwrap();

        assert_eq!(online.delta_stored, 0);
        assert!(online.bases.is_empty(), "short chunks cannot be bases");
        assert_restores(&online, &ra, &a);
        assert_restores(&online, &rb, &b);
    }

    #[test]
    fn test_read_unknown_chunk_fails() {
        let online = online();
        assert!(matches!(online.read_chunk(&[0; 32]), Err(PalantirError::UnknownBlock(_))));
    }

    #[test]
    fn test_read_delta_with_missing_base_is_corruption() {
        let mut online = online();
        let delta = compress(b"x").unwrap();
        online.store.insert([1; 32], StoredBlock::Delta { base: [2; 32], delta });

        assert!(matches!(online.read_chunk(&[1; 32]), Err(PalantirError::CorruptStore(_))));
    }

    #[test]
    fn test_indexed_base_missing_from_cache_is_corruption() {
        let mut online = online();
        let v1 = random_bytes(4 * MB, 31);
        online.write(&v1).unwrap();
        // The SF index still points at v1's chunks, but their bytes are gone.
        online.bases.clear();

        let result = online.write(&edited(&v1));

        assert!(matches!(result, Err(PalantirError::CorruptStore(_))), "got {result:?}");
    }

    #[test]
    fn test_read_of_damaged_block_is_compression_error() {
        let mut online = online();
        online.store.insert([3; 32], StoredBlock::Independent(b"not a zstd frame".to_vec()));

        assert!(matches!(online.read_chunk(&[3; 32]), Err(PalantirError::Compression(_))));
    }

    #[test]
    fn test_duplicate_of_delta_does_not_become_base() {
        let mut online = online();
        let v1 = random_bytes(4 * MB, 32);
        let v2 = edited(&v1);
        online.write(&v1).unwrap();
        online.write(&v2).unwrap();
        assert!(online.delta_stored > 0, "version 2 must produce deltas");

        let r2 = online.write(&v2).unwrap(); // only duplicates, some of them deltas

        for hash in &r2 {
            if matches!(online.store.get(hash), Some(StoredBlock::Delta { .. })) {
                assert!(!online.bases.contains_key(hash), "a delta must never be cached as a base");
            }
        }
        assert_restores(&online, &r2, &v2);
    }

    #[test]
    fn test_duplicate_keeps_base_alive() {
        let mut online = online_with_lifetime(2);
        let v1 = random_bytes(4 * MB, 21);
        online.write(&v1).unwrap();
        online.finish_version().unwrap(); // lifetime 2 → 1
        online.write(&v1).unwrap(); // duplicates refresh it: → 2
        online.finish_version().unwrap(); // → 1, still alive

        assert!(!online.bases.is_empty(), "refreshed bases must stay cached");
        let v2 = edited(&v1);
        let r2 = online.write(&v2).unwrap();

        assert!(online.delta_stored > 0, "refreshed base must still match");
        assert_restores(&online, &r2, &v2);
    }

    #[test]
    fn test_base_outlives_its_lower_tiers() {
        // Tier-3 lives 3 versions, Tier-1 forever.
        let mut online = online_with_tiers([eternal(), lifetime(6), lifetime(3)]);
        let v1 = random_bytes(4 * MB, 27);
        online.write(&v1).unwrap();
        for _ in 0..3 {
            online.finish_version().unwrap();
        }

        assert!(!online.bases.is_empty(), "Tier-1 still holds the bases");
        let v2 = edited(&v1);
        let r2 = online.write(&v2).unwrap();

        assert!(online.delta_stored > 0, "Tier-1 must still match");
        assert_restores(&online, &r2, &v2);
    }

    #[test]
    fn test_expired_base_is_not_matched() {
        let mut online = online_with_lifetime(2);
        let v1 = random_bytes(4 * MB, 22);
        let r1 = online.write(&v1).unwrap();
        online.finish_version().unwrap(); // v1: 2 → 1
        online.write(&random_bytes(4 * MB, 23)).unwrap();
        online.finish_version().unwrap(); // v1: 1 → 0, expired

        assert!(r1.iter().all(|h| !online.bases.contains_key(h)), "expired bases must leave");
        let v2 = edited(&v1);
        let r2 = online.write(&v2).unwrap();

        assert_eq!(online.delta_stored, 0);
        assert_restores(&online, &r1, &v1);
        assert_restores(&online, &r2, &v2);
    }

    #[test]
    fn test_delta_restores_after_its_base_expired() {
        let mut online = online_with_lifetime(1);
        let v1 = random_bytes(4 * MB, 24);
        online.write(&v1).unwrap();
        let v2 = edited(&v1);
        let r2 = online.write(&v2).unwrap();
        online.finish_version().unwrap(); // every base expires

        assert!(online.delta_stored > 0, "similar version must produce deltas");
        assert!(online.bases.is_empty(), "expired bases must leave the cache");
        assert_restores(&online, &r2, &v2);
    }

    #[test]
    fn test_duplicate_of_expired_base_is_indexed_again() {
        let mut online = online_with_lifetime(1);
        let v1 = random_bytes(4 * MB, 25);
        online.write(&v1).unwrap();
        online.finish_version().unwrap(); // every base expires
        online.write(&v1).unwrap(); // duplicates bring them back

        assert!(!online.bases.is_empty(), "duplicates must cache their bases again");
        let v2 = edited(&v1);
        let r2 = online.write(&v2).unwrap();

        assert!(online.delta_stored > 0, "re-indexed base must match");
        assert_restores(&online, &r2, &v2);
    }

    #[test]
    fn test_rejected_delta_is_stored_independently() {
        let mut online = PalantirOnline::new(
            PalantirHasher::new(7, TIERS.to_vec()),
            NoiseEncoder::default(),
            TierConfig::new(TIERS),
            LifecycleManager::<3>::default_configs(),
            SearchConfig::default(),
        );
        let v1 = compressible_bytes(4 * MB, 26);
        let v2 = edited(&v1);
        let r1 = online.write(&v1).unwrap();
        online.finish_version().unwrap();
        let r2 = online.write(&v2).unwrap();

        assert!(online.encoder.calls.get() > 0, "version 2 must match bases of version 1");
        assert_eq!(online.delta_stored, 0);
        assert!(
            online.store.values().all(|b| matches!(b, StoredBlock::Independent(_))),
            "rejected deltas must be stored as independent blocks"
        );
        // Same checks as `assert_restores`, plus base membership, reading every
        // chunk only once.
        for (recipe, data) in [(&r1, &v1), (&r2, &v2)] {
            let mut offset = 0;
            for hash in recipe {
                let chunk = online.read_chunk(hash).unwrap();
                assert!(data[offset..].starts_with(&chunk), "chunk at offset {offset} differs");
                if chunk.len() > CHUNK_MIN_SIZE {
                    assert!(online.bases.contains_key(hash), "rejected chunk must become a base");
                }
                offset += chunk.len();
            }
            assert_eq!(offset, data.len());
        }
    }

    #[test]
    fn test_delta_filter_averages_recent_ratios() {
        let mut filter = DeltaFilter::new(2);
        assert_eq!(filter.threshold(), 1.0);
        assert!(!filter.accepts(1.0), "a delta must beat raw storage");

        filter.record(2.0);
        filter.record(4.0);
        assert_eq!(filter.threshold(), 3.0);
        filter.record(6.0);
        assert_eq!(filter.threshold(), 5.0);
        assert!(filter.accepts(5.5));
        assert!(!filter.accepts(5.0));
    }
}
