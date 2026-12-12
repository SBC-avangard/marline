use chunkfs::{
    ChunkHash, Data, DataContainer, Database, IterableDatabase, Scrub, ScrubMeasurements,
};
use marline_scrub::decoder::{Decoder, GdeltaDecoder};
use std::collections::HashMap;
use std::hash::Hash;
use std::io;

use crate::encoder::Encoder;
use crate::lifecycle_manager::LifecycleTierConfig;
use crate::metadata_manager::MetadataManager;
use crate::mock_rocksdb::{Entry, MockRocksDBMap};
use crate::sf_generator::SuperFeatureGenerator;
use crate::types::{BlockID, Chunk, TierConfig};
use marline_index::heuristic_index::SearchConfig;
use marline_index::index::IndexError;

/// Core scrubbing pipeline that applies the Palantir method to a storage backend.
///
/// For every chunk in the database, `PalantirScrubber`:
/// 1. Generates super-features via [`SuperFeatureGenerator`].
/// 2. Looks up similar chunks in the multi-tier [`MetadataManager`].
/// 3. If a match is found, delta-encodes the chunk; otherwise stores it raw.
///
/// The decision to store a delta uses an adaptive compression-ratio threshold
/// that tracks a running average.
///
/// [`SuperFeatureGenerator`]: crate::types::SuperFeatureGenerator
pub struct PalantirScrubber<
    S,
    H: ChunkHash + Clone + Eq + Hash + Send + Sync + 'static,
    E,
    const N: usize,
> {
    /// The super-feature generator.
    sf_gen: S,
    /// Multi-tier similarity index.
    metadata_manager: MetadataManager<H, N>,
    /// Delta encoder.
    encoder: E,
    /// False-positive threshold for delta encoding ratio.
    fp_threshold: f64,
    delta_promote_threshold: Option<f64>,
    early_alpha: bool,
    #[cfg(feature = "rocksdb")]
    disk_search: SearchConfig,
    /// Total chunks processed.
    chunks_processed: u64,
    /// Count of chunks stored as deltas.
    delta_stored: u64,
    /// Tracks chunk hash → base hash for stored deltas (chain rebuild).
    delta_bases: HashMap<H, H>,
    manifest_base: MockRocksDBMap,
}

impl<S, H: ChunkHash + Clone + Eq + Hash + Send + Sync + 'static, E, const N: usize>
    PalantirScrubber<S, H, E, N>
{
    /// Creates a new `PalantirScrubber`.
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
    /// | `fp_threshold` | `0.9` — false-positive ratio cap |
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
            fp_threshold: 0.9,
            delta_promote_threshold: None,
            early_alpha: true,
            #[cfg(feature = "rocksdb")]
            disk_search: search_config,
            chunks_processed: 0,
            delta_stored: 0,
            delta_bases: HashMap::new(),
            manifest_base: MockRocksDBMap::new(),
        }
    }

    pub fn delta_stored(&self) -> u64 {
        self.delta_stored
    }

    /// Enables promotion when raw Gdelta reaches this fraction of the base size.
    ///
    /// The threshold is evaluated before Zstd. Other codecs keep their usual behavior.
    /// Pass `None` or a nonpositive or nonfinite value to disable alpha.
    pub fn set_delta_promote_threshold(&mut self, threshold: Option<f64>) {
        self.delta_promote_threshold = threshold.filter(|alpha| alpha.is_finite() && *alpha > 0.0);
    }

    /// Selects whether the raw Gdelta threshold can stop encoding early.
    pub fn set_early_alpha(&mut self, enabled: bool) {
        self.early_alpha = enabled;
    }

    pub fn fp_table_size(&self) -> usize {
        self.metadata_manager.fp_table_size()
    }

    pub fn sf_table_size(&self) -> usize {
        self.metadata_manager.sf_table_size()
    }

    pub fn delta_bases(&self) -> &HashMap<H, H> {
        &self.delta_bases
    }

    pub fn update(&self) -> Result<(), IndexError> {
        self.metadata_manager.finish_version()
    }
}

#[cfg(feature = "rocksdb")]
impl
    PalantirScrubber<
        crate::sf_generator::PalantirHasher,
        [u8; 32],
        crate::encoder::GdeltaEncoder,
        3,
    >
{
    /// Constructs the 4/3/2 offline scrubber for a RocksDB catalog.
    pub fn new_rocks(search: SearchConfig) -> Self {
        Self::new(
            crate::sf_generator::PalantirHasher::persistent(0),
            crate::encoder::GdeltaEncoder,
            TierConfig::new([4, 3, 2]),
            crate::lifecycle_manager::LifecycleManager::<3>::default_configs(),
            search,
        )
    }

    /// Chunks and writes one file, publishing its restore order after its chunks.
    /// Feature coefficients are taken from the persistent catalog.
    pub fn scrub_rocks(
        &self,
        catalog: &mut crate::rocks_catalog::RocksCatalog,
        id: u64,
        data: &[u8],
    ) -> io::Result<()> {
        use chunkfs::chunkers::{FastChunker, SizeParams};
        use chunkfs::Chunker;
        use sha2::{Digest, Sha256};

        catalog.require_mode(false)?;
        if catalog.file_exists(id)? {
            return Err(io::Error::new(io::ErrorKind::AlreadyExists, "file id exists in catalog"));
        }
        let mut chunker = FastChunker::new(SizeParams::new(8192, 32768, 65536));
        let mut order = Vec::with_capacity(chunker.estimate_chunk_count(data));
        for chunk in chunker.chunk_data(data, Vec::new()) {
            let bytes = &data[chunk.range()];
            let hash = Sha256::digest(bytes).into();
            if !catalog.contains(&hash)? {
                let features = catalog.features(bytes);
                catalog.put_chunk(
                    hash,
                    bytes,
                    &features,
                    crate::rocks_catalog::DiskPolicy {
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

impl<B, S, E, const N: usize> Scrub<[u8; 32], B, [u8; 32], HashMap<[u8; 32], Vec<u8>>>
    for PalantirScrubber<S, [u8; 32], E, N>
where
    B: IterableDatabase<[u8; 32], DataContainer<[u8; 32]>>,
    S: SuperFeatureGenerator,
    E: Encoder,
{
    fn scrub<'a>(
        &mut self,
        database: &mut B,
        target_map: &mut HashMap<[u8; 32], Vec<u8>>,
    ) -> io::Result<ScrubMeasurements>
    where
        [u8; 32]: 'a,
    {
        let start = std::time::Instant::now();
        let mut processed_data = 0;
        let data_left = 0;

        for (hash, container) in database.iterator_mut() {
            match container.extract() {
                Data::Chunk(chunk_data) => {
                    let chunk = Chunk::new(chunk_data.clone());
                    let super_features = self.sf_gen.generate(&chunk);
                    match self.metadata_manager.lookup_fingerprint(hash) {
                        Some(_) => {}
                        None => {
                            match self.metadata_manager.lookup_super_features(&super_features) {
                                Some((base_hash, _)) => {
                                    let (base_chunk, manifest) = get_manifest(
                                        &self.manifest_base,
                                        &self.delta_bases,
                                        base_hash.hash(),
                                    );
                                    let manifest =
                                        manifest.as_ref().filter(|table| !table.is_empty());
                                    let delta = if let Some(alpha) = self.delta_promote_threshold {
                                        let limit =
                                            (alpha * base_chunk.len() as f64).ceil() as usize;
                                        self.encoder.encode_with_alpha(
                                            chunk_data,
                                            base_chunk,
                                            manifest,
                                            limit,
                                            self.early_alpha,
                                        )
                                    } else {
                                        Some(match manifest {
                                            Some(table) => self.encoder.encode_with_manifest(
                                                chunk_data, base_chunk, table,
                                            ),
                                            None => self.encoder.encode(chunk_data, base_chunk),
                                        })
                                    };

                                    let stored_delta = if let Some(delta) = delta {
                                        let compressed = zstd::encode_all(delta.as_slice(), 0)?;
                                        let compressed_chunk =
                                            zstd::encode_all(chunk_data.as_slice(), 0)?;
                                        let ratio =
                                            compressed.len() as f64 / compressed_chunk.len() as f64;
                                        (ratio < self.fp_threshold).then_some(compressed)
                                    } else {
                                        None
                                    };
                                    if let Some(delta) = stored_delta {
                                        target_map.insert(*hash, delta);
                                        self.delta_bases.insert(*hash, *base_hash.hash());
                                        self.delta_stored += 1;
                                    } else {
                                        target_map.insert(*hash, chunk_data.clone());
                                        self.manifest_base
                                            .insert(*hash, Entry::from(chunk_data.clone()))?;
                                    }
                                    processed_data += chunk_data.len();
                                }
                                None => {
                                    let fp_table = self.encoder.generate_fp_table(chunk_data);
                                    target_map.insert(*hash, chunk_data.clone());
                                    let _ = &self
                                        .manifest_base
                                        .insert(*hash, Entry::new(fp_table, chunk_data.clone()))?;
                                    processed_data += chunk_data.len();
                                }
                            }

                            self.metadata_manager.add_block(
                                *hash,
                                &super_features,
                                BlockID::new(*hash),
                            );
                        }
                    }
                    container.make_target(vec![*hash]);
                    self.chunks_processed += 1;
                }
                Data::TargetChunk(_) => {}
            }
        }

        Ok(ScrubMeasurements {
            processed_data,
            running_time: start.elapsed(),
            data_left,
            clusterization_report: None,
        })
    }
}

#[allow(dead_code)]
fn decoder(
    target_map: &MockRocksDBMap,
    delta_bases: &HashMap<[u8; 32], [u8; 32]>,
    hash: &[u8; 32],
) -> io::Result<Vec<u8>> {
    let mut chain = Vec::new();
    let mut cur = *hash;
    while let Some(&base) = delta_bases.get(&cur) {
        chain.push(cur);
        cur = base;
    }
    let mut data = target_map.get(&cur)?.get_data().clone();
    for &dh in chain.iter().rev() {
        let compressed = target_map.get_2(&dh).unwrap().get_data();
        data = GdeltaDecoder::new(true).decode_chunk(data, compressed);
    }
    Ok(data)
}

pub(crate) fn get_manifest<'a>(
    target_map: &'a MockRocksDBMap,
    delta_bases: &HashMap<[u8; 32], [u8; 32]>,
    hash: &[u8; 32],
) -> (&'a Vec<u8>, &'a Option<HashMap<u64, u32>>) {
    let mut chain = Vec::new();
    let mut cur = *hash;
    while let Some(&base) = delta_bases.get(&cur) {
        chain.push(cur);
        cur = base;
    }

    let base_chunk = target_map.get_2(&cur).unwrap().get_data();
    let manifest = target_map.get_2(&cur).unwrap().get_manifest();
    (base_chunk, manifest)
}
