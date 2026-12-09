use marline_sketcher::odess_hasher::{IndexType, SuperFeatureConfig};
use marline_sketcher::{
    AronovichHash, AronovichHasher, OdessHash, OdessHasher, SBCHash, SBCHasher,
};

fn sample(len: usize) -> Vec<u8> {
    // A fixed nonzero seed makes the fixture reproducible. Zero would stay
    // zero under the xorshift steps below.
    const FIXTURE_SEED: u64 = 0xD1B5_4A32_D192_ED03;

    let mut v = Vec::with_capacity(len);
    let mut x = FIXTURE_SEED;
    for _ in 0..len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        v.push((x & 0xff) as u8);
    }
    v
}

#[test]
fn odess_hashers_agree_on_identical_input() {
    let h1 = OdessHasher::default();
    let h2 = OdessHasher::default();
    let data = sample(8192);
    assert_eq!(
        h1.calculate_hash(&data),
        h2.calculate_hash(&data),
        "two OdessHasher instances disagree on identical input"
    );
}

#[test]
fn aronovich_empty_chunk_must_not_panic() {
    assert_eq!(AronovichHasher.calculate_hash(&[]), AronovichHash::new_with_u32(0));
}

#[test]
fn odess_hash_default_has_fixed_length() {
    let h = OdessHash::default();
    assert_eq!(h.as_slice().len(), 6, "OdessHash::default() length is {}", h.as_slice().len());
}

#[test]
fn next_hash_preserves_vector_length() {
    let h = OdessHasher::default().calculate_hash(&sample(2048));
    let n = h.next_hash();
    assert_eq!(n.as_slice().len(), h.as_slice().len(), "next_hash changed the vector length");
}

#[test]
#[should_panic(expected = "sampling_rate must be < 64")]
fn test_odess_constructor_rejects_sampling_rate_64() {
    OdessHasher::new(64, IndexType::SuperFeatured(SuperFeatureConfig::new(2, 6)));
}
