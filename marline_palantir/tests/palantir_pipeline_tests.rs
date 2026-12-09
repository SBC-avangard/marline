use std::collections::HashMap;

use chunkfs::hashers::Sha256Hasher;
use chunkfs::{Data, DataContainer, Hasher, Scrub};
use marline_index::heuristic_index::SearchConfig;
use marline_palantir::encoder::GdeltaEncoder;
use marline_palantir::encoder::{DdeltaEncoder, Encoder, XdeltaEncoder, ZdeltaEncoder};
use marline_palantir::lifecycle_manager::LifecycleManager;
use marline_palantir::metadata_manager::MetadataManager;
use marline_palantir::palantir_scrubber::PalantirScrubber;
use marline_palantir::sf_generator::{PalantirHasher, SuperFeatureGenerator};
use marline_palantir::types::{BlockID, Chunk, TierConfig};

/// Deterministic incompressible noise from a 32-bit LCG (top byte of each
/// state); the same `seed` always gives the same bytes.
fn lcg_bytes(len: usize, mut seed: u32) -> Vec<u8> {
    (0..len)
        .map(|_| {
            seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (seed >> 24) as u8
        })
        .collect()
}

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

    let base = lcg_bytes(8192, 0x1234_5678);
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

/// Produces incompressible "deltas" as long as the new chunk, so every match
/// fails the false-positive filter. Has no manifests.
struct NoiseEncoder;

impl Encoder for NoiseEncoder {
    fn encode(&self, new_chunk: &[u8], _base_chunk: &[u8]) -> Vec<u8> {
        lcg_bytes(new_chunk.len(), 0x9E37_79B9)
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

#[test]
fn rejected_delta_can_serve_as_base() {
    let mut scrubber = PalantirScrubber::new(
        PalantirHasher::new(7, vec![4, 3, 2]),
        NoiseEncoder,
        TierConfig::new([4, 3, 2]),
        LifecycleManager::<3>::default_configs(),
        SearchConfig::default(),
    );

    let base = lcg_bytes(8192, 0x1234_5678);

    // Every variant matches an earlier one, fails the filter and is stored on
    // its own; later variants then pick such rejected blocks as their base.
    let mut target_map = HashMap::new();
    for i in 0..16 {
        let mut variant = base.clone();
        variant[i * 500] ^= 0xFF;
        let hash = hash_data(&variant);
        let mut database = HashMap::new();
        database.insert(hash, DataContainer::from(variant.clone()));
        scrubber.scrub(&mut database, &mut target_map).unwrap();

        assert!(target_map[&hash] == variant, "rejected delta must be stored raw (variant {i})");
    }
    assert_eq!(scrubber.delta_stored(), 0);
}

fn encoder_round_trip<E: Encoder>(encoder: E) {
    let base = lcg_bytes(8192, 0x1234_5678);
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
