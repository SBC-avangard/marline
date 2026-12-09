use marline_scrub::decoder::{Decoder, GdeltaDecoder};
use marline_scrub::encoder::GdeltaEncoder as ScrubGdeltaEncoder;
use std::collections::HashMap;

use super::Encoder;

/// Length of the words gdelta matches between chunks. Manifests built here are
/// read by `marline_scrub`'s encoder, so they must use its word length.
const WORD_SIZE: usize = ScrubGdeltaEncoder::WORD_SIZE;

#[derive(Clone, Copy, Debug, Default)]
pub struct GdeltaEncoder;

impl Encoder for GdeltaEncoder {
    fn encode(&self, new_chunk: &[u8], base_chunk: &[u8]) -> Vec<u8> {
        ScrubGdeltaEncoder::default().encode_data(new_chunk, base_chunk)
    }

    fn encode_with_manifest(
        &self,
        new_chunk: &[u8],
        base_chunk: &[u8],
        manifest: &HashMap<u64, u32>,
    ) -> Vec<u8> {
        ScrubGdeltaEncoder::default().encode_data_with_manifest(new_chunk, base_chunk, manifest)
    }

    fn name(&self) -> &'static str {
        "gdelta"
    }

    fn decode(&self, base_chunk: &[u8], delta: &[u8]) -> Vec<u8> {
        GdeltaDecoder::new(false).decode_chunk(base_chunk.to_vec(), delta)
    }

    /// Indexes every word of `base_chunk` by its gear hash. Returns `None` for
    /// chunks shorter than one word: they have nothing to index, and
    /// `encode` handles them without a manifest.
    fn generate_fp_table(&self, base_chunk: &[u8]) -> Option<HashMap<u64, u32>> {
        if base_chunk.len() < WORD_SIZE {
            return None;
        }
        let move_bts = 64 / WORD_SIZE;
        let mask_bts = (base_chunk.len() as f64).log2() as usize;
        let mut word_hash_offsets = HashMap::with_capacity(base_chunk.len());
        let mut fp = 0u64;

        for &byte in base_chunk.iter().take(WORD_SIZE - 1) {
            fp = (fp << move_bts).wrapping_add(marline_sketcher::gear(byte));
        }
        for i in WORD_SIZE..(base_chunk.len() - WORD_SIZE + 1) {
            fp = (fp << move_bts)
                .wrapping_add(marline_sketcher::gear(base_chunk[i + WORD_SIZE - 1]));
            word_hash_offsets.insert(fp >> (64 - mask_bts), i as u32);
        }
        Some(word_hash_offsets)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use marline_utils::KB;

    /// Bytes with a 256-byte period: every word recurs throughout the chunk,
    /// so gdelta finds a match for any unchanged region.
    fn pattern(len: usize, seed: u8) -> Vec<u8> {
        (0..len).map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed)).collect()
    }

    #[test]
    fn test_generate_fp_table_skips_chunks_shorter_than_a_word() {
        for len in 0..WORD_SIZE {
            assert!(GdeltaEncoder.generate_fp_table(&pattern(len, 1)).is_none(), "len {len}");
        }
        assert!(GdeltaEncoder.generate_fp_table(&pattern(WORD_SIZE, 1)).is_some());
    }

    #[test]
    fn test_encode_with_manifest_round_trip() {
        let base = pattern(64 * KB, 3);
        let mut new = base.clone();
        new[1000] ^= 0xFF;
        new.extend_from_slice(b"appended tail");

        let manifest = GdeltaEncoder.generate_fp_table(&base).unwrap();
        let delta = GdeltaEncoder.encode_with_manifest(&new, &base, &manifest);

        assert!(
            GdeltaEncoder.decode(&base, &delta) == new,
            "manifest delta must restore the chunk"
        );
        assert!(delta.len() < new.len() / 4, "similar chunk must give a small delta");
    }
}
