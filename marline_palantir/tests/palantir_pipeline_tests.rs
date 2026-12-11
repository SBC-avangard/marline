use std::collections::HashMap;

use chunkfs::hashers::Sha256Hasher;
use chunkfs::{Data, DataContainer, Database, Hasher, IterableDatabase, Scrub};
use marline_index::heuristic_index::SearchConfig;
use marline_palantir::encoder::{
    DdeltaEncoder, Encoder, GdeltaEncoder, XdeltaEncoder, ZdeltaEncoder,
};
use marline_palantir::lifecycle_manager::LifecycleManager;
use marline_palantir::metadata_manager::MetadataManager;
use marline_palantir::palantir_scrubber::PalantirScrubber;
use marline_palantir::sf_generator::{PalantirHasher, SuperFeatureGenerator};
use marline_palantir::types::{BlockID, Chunk, SuperFeature, TierConfig};
use std::io;

fn hash_data(data: &[u8]) -> [u8; 32] {
    Sha256Hasher::default().hash(data)
}

#[test]
fn identical_chunks() {
    let sf_gen = PalantirHasher::new(7, vec![4, 3, 2]);
    let tier_config = TierConfig::new([4, 3, 2]);
    let lifecycle_configs = LifecycleManager::<3>::default_configs();
    let mut mm = MetadataManager::<[u8; 32], 3>::new(
        tier_config,
        lifecycle_configs,
        &SearchConfig::default(),
    );

    let base: Vec<u8> = b"This is a base chunk for the Palantir similarity pipeline. \
                           It has enough bytes for the gear-hash rolling hash to produce \
                           stable super-features across multiple tiers."
        .to_vec();
    let hash = hash_data(&base);

    let chunk = Chunk::new(base);
    let sfs = sf_gen.generate(&chunk);
    mm.add_block(hash, &sfs, BlockID::new(hash));

    let found = mm.lookup_fingerprint(&hash);
    assert!(found.is_some(), "Identical chunk not found via fingerprint lookup");
}

#[test]
fn similar_chunks() {
    let sf_gen = PalantirHasher::new(7, vec![4, 3, 2]);
    let encoder = GdeltaEncoder;
    let tier_config = TierConfig::new([4, 3, 2]);
    let lifecycle_configs = LifecycleManager::<3>::default_configs();
    let mut scrubber = PalantirScrubber::new(
        sf_gen,
        encoder,
        tier_config,
        lifecycle_configs,
        SearchConfig::default(),
    );

    let mut state = 0x1234_5678u32;
    let base: Vec<u8> = (0..8192)
        .map(|_| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (state >> 24) as u8
        })
        .collect();
    let mut similar = base.clone();
    for item in similar[4096..4112].iter_mut() {
        *item = item.wrapping_add(7);
    }

    let hash_base = hash_data(&base);
    let hash_similar = hash_data(&similar);

    let mut database = HashMap::new();
    let mut target_map = HashMap::new();
    database.insert(hash_base, DataContainer::from(base.clone()));
    scrubber.scrub(&mut database, &mut target_map).unwrap();
    database.clear();
    database.insert(hash_similar, DataContainer::from(similar.clone()));
    let result = scrubber.scrub(&mut database, &mut target_map).unwrap();

    assert_eq!(result.processed_data, similar.len());
    assert_eq!(target_map.len(), 2);

    let delta_count = [(&hash_base, &base), (&hash_similar, &similar)]
        .into_iter()
        .filter(|(h, data)| target_map.get(*h).unwrap().len() < data.len())
        .count();
    assert!(
        delta_count >= 1,
        "At least one chunk should be delta-encoded, got {} deltas",
        delta_count
    );

    for (hash, data) in [(&hash_base, &base), (&hash_similar, &similar)] {
        let v = target_map.get(hash).unwrap();
        if v.len() < data.len() {
            let delta_zstd = zstd::encode_all(v.as_slice(), 0).unwrap();
            let raw_zstd = zstd::encode_all(data.as_slice(), 0).unwrap();
            let ratio = delta_zstd.len() as f64 / raw_zstd.len() as f64;
            assert!(ratio < 0.9, "Filter should preserve delta, ratio={:.2}", ratio);
            break;
        }
    }

    match database.get(&hash_similar).unwrap().extract() {
        Data::TargetChunk(keys) => assert_eq!(keys.as_slice(), &[hash_similar]),
        _ => panic!("Expected TargetChunk after scrub"),
    }
}

fn encoder_round_trip<E: Encoder>(encoder: E) {
    let mut state = 0x1234_5678u32;
    let base: Vec<u8> = (0..8192)
        .map(|_| {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (state >> 24) as u8
        })
        .collect();
    let mut new = base.clone();
    new[4096..4916].fill(0x5a);
    let delta = encoder.encode(&new, &base);
    assert_eq!(encoder.decode(&base, &delta), new, "{} round-trip", encoder.name());
}

#[test]
fn encoder_implementations_round_trip() {
    encoder_round_trip(GdeltaEncoder);
    encoder_round_trip(XdeltaEncoder);
    encoder_round_trip(DdeltaEncoder);
    encoder_round_trip(ZdeltaEncoder);
}

struct OrderedDatabase(Vec<([u8; 32], DataContainer<[u8; 32]>)>);

impl Database<[u8; 32], DataContainer<[u8; 32]>> for OrderedDatabase {
    fn insert(&mut self, key: [u8; 32], value: DataContainer<[u8; 32]>) -> io::Result<()> {
        if let Some((_, existing)) = self.0.iter_mut().find(|(existing, _)| *existing == key) {
            *existing = value;
        } else {
            self.0.push((key, value));
        }
        Ok(())
    }

    fn get(&self, key: &[u8; 32]) -> io::Result<DataContainer<[u8; 32]>> {
        self.0
            .iter()
            .find(|(existing, _)| existing == key)
            .map(|(_, value)| value.clone())
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "key not found"))
    }

    fn contains(&self, key: &[u8; 32]) -> bool {
        self.0.iter().any(|(existing, _)| existing == key)
    }
}

impl IterableDatabase<[u8; 32], DataContainer<[u8; 32]>> for OrderedDatabase {
    fn iterator(&self) -> Box<dyn Iterator<Item = (&[u8; 32], &DataContainer<[u8; 32]>)> + '_> {
        Box::new(self.0.iter().map(|(key, value)| (key, value)))
    }

    fn iterator_mut(
        &mut self,
    ) -> Box<dyn Iterator<Item = (&[u8; 32], &mut DataContainer<[u8; 32]>)> + '_> {
        Box::new(self.0.iter_mut().map(|(key, value)| (&*key, value)))
    }

    fn clear(&mut self) -> io::Result<()> {
        self.0.clear();
        Ok(())
    }
}

#[derive(Clone)]
struct FixedFeatures(Vec<SuperFeature>);

impl SuperFeatureGenerator for FixedFeatures {
    fn generate(&self, _: &Chunk) -> Vec<SuperFeature> {
        self.0.clone()
    }

    fn generate_with_table(&self, chunk: &Chunk) -> (Vec<SuperFeature>, HashMap<u32, u32>) {
        (self.generate(chunk), HashMap::new())
    }

    fn generate_from_raw(&self, _: &[u32]) -> Vec<SuperFeature> {
        self.0.clone()
    }
}

struct FixedDeltaEncoder {
    delta_len: usize,
    manifest: bool,
}

impl Encoder for FixedDeltaEncoder {
    fn encode(&self, _: &[u8], _: &[u8]) -> Vec<u8> {
        vec![0; self.delta_len]
    }

    fn decode(&self, _: &[u8], _: &[u8]) -> Vec<u8> {
        unreachable!("this test checks the stored representation")
    }

    fn name(&self) -> &'static str {
        "test-gdelta"
    }

    fn generate_fp_table(&self, _: &[u8]) -> Option<HashMap<u64, u32>> {
        self.manifest.then(|| HashMap::from([(1, 16)]))
    }

    fn encode_with_alpha(
        &self,
        _: &[u8],
        _: &[u8],
        manifest: Option<&HashMap<u64, u32>>,
        limit: usize,
        _: bool,
    ) -> Option<Vec<u8>> {
        assert_eq!(manifest.is_some(), self.manifest);
        assert_eq!(limit, 10);
        (self.delta_len < limit).then(|| vec![0; self.delta_len])
    }
}

fn alpha_case(delta_len: usize, manifest: bool, early: bool, alpha: Option<f64>) -> (u64, Vec<u8>) {
    let target: Vec<u8> = (0..1000).map(|i| ((i * 73 + i / 11 + 17) % 251) as u8).collect();
    let mut scrubber = PalantirScrubber::new(
        FixedFeatures(vec![SuperFeature::new(0, 7)]),
        FixedDeltaEncoder { delta_len, manifest },
        TierConfig::new([1]),
        LifecycleManager::<1>::default_configs(),
        SearchConfig::default(),
    );
    if alpha.is_some() {
        scrubber.set_delta_promote_threshold(alpha);
    }
    scrubber.set_early_alpha(early);
    let mut database = OrderedDatabase(vec![
        ([1; 32], DataContainer::from(vec![1; 1000])),
        ([2; 32], DataContainer::from(target.clone())),
    ]);
    let mut map = HashMap::new();
    scrubber.scrub(&mut database, &mut map).unwrap();
    let stored = map.remove(&[2; 32]).unwrap();
    if scrubber.delta_stored() == 0 {
        assert_eq!(stored, target);
        (0, stored)
    } else {
        (1, zstd::decode_all(stored.as_slice()).unwrap())
    }
}

#[test]
fn alpha_boundary_is_deterministic_with_or_without_manifest() {
    for manifest in [false, true] {
        assert_eq!(alpha_case(10, manifest, true, None), (1, vec![0; 10]));
        for early in [false, true] {
            assert_eq!(alpha_case(9, manifest, early, Some(0.01)), (1, vec![0; 9]));
            assert_eq!(alpha_case(10, manifest, early, Some(0.01)).0, 0);
        }
    }
}

#[test]
fn only_gdelta_applies_alpha() {
    let base: Vec<u8> =
        (0..8192).map(|i: u64| (i.wrapping_mul(0x517cc1b727220a95) >> 40) as u8).collect();
    let mut target = base.clone();
    target[4000] ^= 128;
    let other: Box<dyn Encoder> = Box::new(XdeltaEncoder);
    assert_eq!(
        other.encode_with_alpha(&target, &base, None, 1, true),
        Some(other.encode(&target, &base))
    );

    let gdelta: Box<dyn Encoder> = Box::new(GdeltaEncoder);
    let manifest = gdelta.generate_fp_table(&base).unwrap();
    for manifest in [None, Some(&manifest)] {
        let delta = match manifest {
            Some(table) => gdelta.encode_with_manifest(&target, &base, table),
            None => gdelta.encode(&target, &base),
        };
        for early in [false, true] {
            assert_eq!(
                gdelta.encode_with_alpha(&target, &base, manifest, delta.len(), early),
                None
            );
            assert_eq!(
                gdelta.encode_with_alpha(&target, &base, manifest, delta.len() + 1, early),
                Some(delta.clone())
            );
        }
        assert_eq!(gdelta.decode(&base, &delta), target);
    }
}

#[test]
fn test_online_alpha_uses_root_size_and_strict_limit() {
    use marline_palantir::palantir_online::{OnlineSBC, PalantirOnline};

    for early in [false, true] {
        for (len, expected) in [(9, 1009), (10, 1800)] {
            let mut writer = PalantirOnline::<_, [u8; 32], _, 1>::new(
                FixedFeatures(vec![SuperFeature::new(0, 7)]),
                FixedDeltaEncoder { delta_len: len, manifest: false },
                TierConfig::new([1]),
                LifecycleManager::<1>::default_configs(),
                SearchConfig::default(),
            );
            writer.set_delta_promote_threshold(Some(0.01));
            writer.set_early_alpha(early);
            writer.write(&[1; 1000]).unwrap();
            writer.write(&[2; 800]).unwrap();
            assert_eq!(writer.bytes_stored(), expected);
        }
    }
}
