use num::integer::gcd;

pub(crate) const DEFAULT_SEED: u64 = 0x9E37_79B9_7F4A_7C15;

pub fn lcm_checked(a: u32, b: u32) -> Option<u32> {
    if a == 0 || b == 0 {
        return None;
    }
    (a / gcd(a, b)).checked_mul(b)
}

pub fn lcm_vec(nums: &[u32]) -> Option<u32> {
    let mut res: u32 = 1;
    for &i in nums {
        res = lcm_checked(res, i)?;
    }
    Some(res)
}

// SplitMix64 constants from https://prng.di.unimi.it/splitmix64.c.
const STATE_INCREMENT: u64 = 0x9E37_79B9_7F4A_7C15;
const FIRST_MIX_MULTIPLIER: u64 = 0xBF58_476D_1CE4_E5B9;
const SECOND_MIX_MULTIPLIER: u64 = 0x94D0_49BB_1331_11EB;

pub(crate) fn deterministic_coefficients(count: usize, seed: u64) -> Vec<u64> {
    let mut state = seed;
    (0..count)
        .map(|_| {
            state = state.wrapping_add(STATE_INCREMENT);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(FIRST_MIX_MULTIPLIER);
            z = (z ^ (z >> 27)).wrapping_mul(SECOND_MIX_MULTIPLIER);
            z ^ (z >> 31)
        })
        .collect()
}
