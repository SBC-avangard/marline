use crate::encoder::Encoder;
use crate::error::PalantirError;
use crate::lifecycle_manager::LifecycleTierConfig;
use crate::metadata_manager::MetadataManager;
use crate::sf_generator::SuperFeatureGenerator;
use crate::types::{BlockID, TierConfig};
use chunkfs::ChunkHash;
use marline_cdc::{collect_raw_features, FastCDC};
use marline_index::heuristic_index::SearchConfig;
use marline_utils::{KB, MB};
use std::collections::HashMap;
use std::hash::Hash;

// Chunk sizes of the online pipeline. `CHUNK_MIN_SIZE` is also the start of the
// feature-collection window inside each chunk.
const CHUNK_MIN_SIZE: usize = 512 * KB;
const CHUNK_AVG_SIZE: usize = MB;
pub(crate) const CHUNK_MAX_SIZE: usize = 2 * MB;

pub trait OnlineSBC<
    S,
    H: Clone + Eq + Hash + Send + Sync + 'static + std::default::Default,
    E,
    const N: usize,
>
{
    fn write(&mut self, data: &[u8]) -> Result<(), PalantirError>;

    fn bytes_stored(&self) -> usize;
}

pub struct PalantirOnline<
    S,
    H: Clone + Eq + Hash + Send + Sync + 'static + std::default::Default,
    E: Encoder,
    const N: usize,
> {
    sf_gen: S,
    /// Multi-tier similarity index.
    metadata_manager: MetadataManager<H, N>,
    /// Delta encoder.
    encoder: E,
    delta_promote_threshold: Option<f64>,
    early_alpha: bool,
    #[cfg(feature = "rocksdb")]
    disk_search: SearchConfig,
    track_fp: bool,
    /// Compute super-features with a second scan over each chunk (baseline
    /// two-pass mode) instead of reusing raw features collected during chunking.
    naive: bool,
    /// Total chunks processed.
    chunks_processed: u64,
    /// Count of chunks stored as deltas.
    delta_stored: u64,
    /// Every stored delta points directly to its full root chunk.
    delta_bases: HashMap<H, H>,
    target_map: HashMap<H, Vec<u8>>,
}

impl<S: SuperFeatureGenerator, E: Encoder, const N: usize> OnlineSBC<S, [u8; 32], E, N>
    for PalantirOnline<S, [u8; 32], E, N>
{
    fn write(&mut self, data: &[u8]) -> Result<(), PalantirError> {
        let chunker = FastCDC::new(data, CHUNK_MIN_SIZE, CHUNK_AVG_SIZE, CHUNK_MAX_SIZE);

        for (chunk, sf_raw) in chunker {
            let chunk_data = &data[chunk.offset..chunk.offset + chunk.length];
            let hash = *blake3::hash(chunk_data).as_bytes();
            self.chunks_processed += 1;
            if self.metadata_manager.lookup_fingerprint(&hash).is_some() {
                continue;
            }

            let raw = if self.naive {
                let sf = collect_raw_features(chunk_data, CHUNK_MIN_SIZE);
                debug_assert_eq!(sf, sf_raw, "two-pass features must equal in-pass");
                sf
            } else {
                sf_raw
            };
            let features = self.sf_gen.generate_from_raw(&raw);
            let mut stored = None;
            if let Some((candidate, tier)) = self.metadata_manager.lookup_super_features(&features)
            {
                let root = *self.delta_bases.get(candidate.hash()).unwrap_or(candidate.hash());
                let base = self.target_map.get(&root).ok_or_else(|| {
                    PalantirError::MetadataError("missing online root chunk".into())
                })?;
                let delta = match self.delta_promote_threshold {
                    Some(alpha) => {
                        let limit = (alpha * base.len() as f64).ceil() as usize;
                        self.encoder.encode_with_alpha(
                            chunk_data,
                            base,
                            None,
                            limit,
                            self.early_alpha,
                        )
                    }
                    None => Some(self.encoder.encode(chunk_data, base)),
                };
                // Alpha rejection is a storage policy decision, not a failed match.
                if let Some(delta) = delta {
                    let accepted = delta.len() < chunk_data.len();
                    if self.track_fp {
                        self.metadata_manager.record_match(tier, &candidate, accepted);
                    }
                    if accepted {
                        self.delta_bases.insert(hash, root);
                        self.delta_stored += 1;
                        stored = Some(delta);
                    }
                }
            }
            self.target_map.insert(hash, stored.unwrap_or_else(|| chunk_data.to_vec()));
            self.metadata_manager.add_block(hash, &features, BlockID::new(hash));
        }
        Ok(())
    }
    fn bytes_stored(&self) -> usize {
        let mut size = 0usize;
        for val in self.target_map.values() {
            size += val.len()
        }
        size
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
    /// * `tier_config` — Tier configuration (super-feature sizes per tier).
    /// * `lifecycle_configs` — Per-tier lifecycle policies.
    ///
    /// # Defaults
    ///
    /// | Field | Value |
    /// |-------|-------|
    /// | `delta_promote_threshold` | disabled |
    /// | `chunks_processed` | `0` |
    /// | `delta_stored` | `0` | number of stored chunks by delta
    /// | `delta_bases` | empty hashmap | remember of chunk is delta of other chunk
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
            delta_promote_threshold: None,
            early_alpha: true,
            #[cfg(feature = "rocksdb")]
            disk_search: search_config.clone(),
            track_fp: search_config.fp_metric_threshold.is_some(),
            naive: false,
            chunks_processed: 0,
            delta_stored: 0,
            delta_bases: HashMap::new(),
            target_map: HashMap::new(),
        }
    }

    /// Reject raw Gdelta at or above this fraction of the root chunk size.
    /// Disabled by default, or for nonpositive and nonfinite thresholds.
    pub fn set_delta_promote_threshold(&mut self, threshold: Option<f64>) {
        self.delta_promote_threshold = threshold.filter(|a| a.is_finite() && *a > 0.0);
    }

    /// Allow Gdelta to stop at the threshold instead of building the full delta.
    pub fn set_early_alpha(&mut self, enabled: bool) {
        self.early_alpha = enabled;
    }

    /// Switches between the optimized single-pass and baseline two-pass
    /// super-feature computation.
    ///
    /// When `true`, super-features for each chunk are computed with a second
    /// full scan of the chunk data (`generate`); when `false` (default), raw
    /// features collected during chunking are reused (`generate_from_raw`).
    pub fn set_naive(&mut self, naive: bool) {
        self.naive = naive;
    }
}

#[cfg(feature = "rocksdb")]
impl
    PalantirOnline<crate::sf_generator::PalantirHasher, [u8; 32], crate::encoder::GdeltaEncoder, 3>
{
    /// Constructs the three-tier online writer for a RocksDB catalog.
    pub fn new_rocks(search: SearchConfig) -> Self {
        Self::new(
            crate::sf_generator::PalantirHasher::persistent(0),
            crate::encoder::GdeltaEncoder,
            TierConfig::new([4, 3, 2]),
            crate::lifecycle_manager::LifecycleManager::<3>::default_configs(),
            search,
        )
    }

    /// Writes one input stream and publishes its order under a caller-chosen ID.
    pub fn write_rocks(
        &self,
        catalog: &mut crate::rocks_catalog::RocksCatalog,
        id: u64,
        data: &[u8],
    ) -> std::io::Result<()> {
        use crate::rocks_catalog::DiskPolicy;
        use std::io;

        catalog.require_mode(true)?;
        if catalog.file_exists(id)? {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "stream id exists in catalog",
            ));
        }
        let mut order = Vec::new();
        for (chunk, raw) in FastCDC::new(data, CHUNK_MIN_SIZE, CHUNK_AVG_SIZE, CHUNK_MAX_SIZE) {
            let bytes = &data[chunk.offset..chunk.offset + chunk.length];
            let hash = *blake3::hash(bytes).as_bytes();
            if !catalog.contains(&hash)? {
                let raw = if self.naive {
                    let recomputed = collect_raw_features(bytes, CHUNK_MIN_SIZE);
                    debug_assert_eq!(recomputed, raw, "two-pass features must equal in-pass");
                    recomputed
                } else {
                    raw
                };
                let features = self.sf_gen.generate_from_raw(&raw);
                let features = std::array::from_fn(|i| features[i].value());
                catalog.put_chunk(
                    hash,
                    bytes,
                    &features,
                    DiskPolicy {
                        search: &self.disk_search,
                        alpha: self.delta_promote_threshold,
                        early: self.early_alpha,
                    },
                    &self.encoder,
                )?;
            }
            order.push(hash);
        }
        catalog.put_file(id, &order)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encoder::GdeltaEncoder;
    use crate::lifecycle_manager::LifecycleManager;
    use crate::types::{Chunk, SuperFeature};

    struct Fixed(u32);

    impl SuperFeatureGenerator for Fixed {
        fn generate(&self, _: &Chunk) -> Vec<SuperFeature> {
            self.generate_from_raw(&[])
        }

        fn generate_with_table(&self, chunk: &Chunk) -> (Vec<SuperFeature>, HashMap<u32, u32>) {
            (self.generate(chunk), HashMap::new())
        }

        fn generate_from_raw(&self, _: &[u32]) -> Vec<SuperFeature> {
            vec![SuperFeature::new(0, self.0)]
        }
    }

    fn writer() -> PalantirOnline<Fixed, [u8; 32], GdeltaEncoder, 1> {
        PalantirOnline::new(
            Fixed(1),
            GdeltaEncoder,
            TierConfig::new([1]),
            LifecycleManager::<1>::default_configs(),
            SearchConfig { fp_metric_threshold: Some(1), ..SearchConfig::default() },
        )
    }

    fn samples() -> (Vec<u8>, Vec<u8>) {
        let base: Vec<u8> =
            (0..4096u32).map(|i| (i.wrapping_mul(2654435761) >> 24) as u8).collect();
        let mut next = base.clone();
        next[1500] ^= 1;
        (base, next)
    }

    #[test]
    fn test_online_alpha_boundary_and_round_trip() {
        let (base, next) = samples();
        let delta = GdeltaEncoder.encode(&next, &base);
        assert!(delta.len() < next.len());
        let hash = *blake3::hash(&next).as_bytes();
        let root = *blake3::hash(&base).as_bytes();
        for early in [false, true] {
            for limit in [None, Some(delta.len()), Some(delta.len() + 1)] {
                let mut w = writer();
                w.set_early_alpha(early);
                if let Some(n) = limit {
                    w.set_delta_promote_threshold(Some(n as f64 / base.len() as f64));
                }
                w.write(&base).unwrap();
                w.write(&next).unwrap();
                w.write(&next).unwrap();
                assert_eq!(w.target_map.len(), 2);
                if limit == Some(delta.len()) {
                    assert_eq!(w.target_map[&hash], next);
                    assert!(!w.delta_bases.contains_key(&hash));
                    assert_eq!(w.delta_stored, 0);
                } else {
                    assert_eq!(w.delta_bases[&hash], root);
                    assert_eq!(w.target_map[&hash], delta);
                    assert_eq!(w.encoder.decode(&w.target_map[&root], &w.target_map[&hash]), next);
                    assert_eq!(w.delta_stored, 1);
                }
            }
        }
    }

    #[test]
    fn test_online_delta_candidate_resolves_to_full_root() {
        let (base, next) = samples();
        let mut last = next.clone();
        last[2400] ^= 1;
        let mut w = writer();
        w.write(&base).unwrap();
        w.write(&next).unwrap();
        let root = *blake3::hash(&base).as_bytes();
        let middle = *blake3::hash(&next).as_bytes();
        assert_eq!(w.delta_bases[&middle], root);
        // Force the next lookup to select the delta, not the original base.
        w.metadata_manager.record_match(0, &BlockID::new(root), false);
        let features = w.sf_gen.generate_from_raw(&[]);
        assert_eq!(*w.metadata_manager.lookup_super_features(&features).unwrap().0.hash(), middle);
        w.write(&last).unwrap();
        let key = *blake3::hash(&last).as_bytes();
        assert_eq!(w.delta_bases[&key], root);
        assert_eq!(w.encoder.decode(&base, &w.target_map[&key]), last);
    }

    #[test]
    fn test_online_fp_distinguishes_alpha_from_failed_match() {
        let (base, _) = samples();
        let root = *blake3::hash(&base).as_bytes();
        let other = vec![0; base.len()];
        assert!(GdeltaEncoder.encode(&other, &base).len() >= other.len());
        for alpha in [None, Some(0.01)] {
            let mut w = writer();
            w.write(&base).unwrap();
            w.set_delta_promote_threshold(alpha);
            w.write(&other).unwrap();
            assert_eq!(w.target_map[blake3::hash(&other).as_bytes()], other);
            let features = w.sf_gen.generate_from_raw(&[]);
            // Irrespective of tie breaking, a filtered root must never win.
            let (candidate, tier) = w.metadata_manager.lookup_super_features(&features).unwrap();
            if alpha.is_none() {
                assert_ne!(candidate.hash(), &root);
            }
            w.metadata_manager.record_match(
                tier,
                &BlockID::new(*blake3::hash(&other).as_bytes()),
                false,
            );
            let remaining = w.metadata_manager.lookup_super_features(&features);
            assert_eq!(remaining.map(|(b, _)| *b.hash()), alpha.map(|_| root));
        }
    }

    #[test]
    #[cfg(feature = "rocksdb")]
    fn test_online_rocks_reopens_and_appends() -> std::io::Result<()> {
        use crate::rocks_catalog::RocksCatalog;
        let (base, next) = samples();
        let directory = tempfile::tempdir()?;
        let writer = PalantirOnline::new_rocks(SearchConfig::default());
        {
            let mut catalog = RocksCatalog::open_online(directory.path())?;
            writer.write_rocks(&mut catalog, 0, &base)?;
            catalog.sync()?;
            catalog.flush()?;
        }
        assert!(RocksCatalog::open(directory.path(), 42).is_err());
        {
            let mut catalog = RocksCatalog::open_online(directory.path())?;
            assert_eq!(catalog.restore_file(0)?, base);
            writer.write_rocks(&mut catalog, 1, &next)?;
            assert_eq!(catalog.stats().deltas, 1);
            catalog.sync()?;
        }
        let catalog = RocksCatalog::open_online(directory.path())?;
        assert_eq!(catalog.restore_file(1)?, next);
        Ok(())
    }
}
