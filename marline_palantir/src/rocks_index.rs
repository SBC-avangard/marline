use marline_index::heuristic_index::{HeuristicInvertedSketchIndex, SearchConfig};
use marline_index::index::store::{CandidateVerification, InvertedStorage, Store};
use marline_index::index::IndexError;
use marline_index::sketch::U32Sketch;
use rocksdb::{Direction, IteratorMode, WriteBatch, DB};
use std::collections::HashMap;
use std::io;

pub(super) type Key = [u8; 32];
pub(super) const WIDTHS: [usize; 3] = [3, 4, 6];

fn storage(e: impl std::fmt::Display) -> IndexError {
    IndexError::StorageError(e.to_string())
}

pub(super) fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid Palantir RocksDB record")
}

pub(super) fn key<const N: usize>(tag: u8, suffix: [u8; N]) -> Vec<u8> {
    let mut out = Vec::with_capacity(N + 1);
    out.push(tag);
    out.extend(suffix);
    out
}

fn feature_key(tag: u8, tier: u8, sf: u32) -> [u8; 6] {
    let mut key = [tag, tier, 0, 0, 0, 0];
    key[2..].copy_from_slice(&sf.to_be_bytes());
    key
}

fn tier_key(tag: u8, tier: u8, block: &Key) -> [u8; 34] {
    let mut key = [0; 34];
    key[..2].copy_from_slice(&[tag, tier]);
    key[2..].copy_from_slice(block);
    key
}

fn posting_key(tier: u8, sf: u32, block: &Key) -> [u8; 38] {
    let mut key = [0; 38];
    key[..6].copy_from_slice(&feature_key(b'p', tier, sf));
    key[6..].copy_from_slice(block);
    key
}

struct Tier<'a> {
    db: &'a DB,
    tier: u8,
}

impl Tier<'_> {
    fn postings(&self, sf: u32, mut visit: impl FnMut(Key)) -> Result<usize, IndexError> {
        let prefix = feature_key(b'p', self.tier, sf);
        let mut count = 0;
        for item in self.db.iterator(IteratorMode::From(&prefix, Direction::Forward)) {
            let (key, _) = item.map_err(storage)?;
            if !key.starts_with(&prefix) {
                break;
            }
            visit(key[6..].try_into().map_err(storage)?);
            count += 1;
        }
        Ok(count)
    }

    fn fp(&self, key: &Key) -> Result<Option<u8>, IndexError> {
        self.db
            .get(tier_key(b'f', self.tier, key))
            .map_err(storage)?
            .map(|v| match v.as_slice() {
                [fp] => Ok(*fp),
                _ => Err(storage(invalid())),
            })
            .transpose()
    }
}

fn atomic_only() -> IndexError {
    storage("index mutations must be batched with their chunk")
}

impl InvertedStorage<Key, u32> for Tier<'_> {
    fn posting_list(&self, sf: u32) -> Result<Vec<Key>, IndexError> {
        let mut keys = Vec::new();
        self.postings(sf, |key| keys.push(key))?;
        Ok(keys)
    }

    fn posting_len(&self, sf: u32) -> Result<usize, IndexError> {
        self.db.get(feature_key(b'n', self.tier, sf)).map_err(storage)?.map_or(Ok(0), |bytes| {
            u64::from_be_bytes(bytes.as_slice().try_into().map_err(storage)?)
                .try_into()
                .map_err(storage)
        })
    }

    fn accumulate_posting(
        &self,
        sf: u32,
        candidates: &mut HashMap<Key, usize>,
    ) -> Result<usize, IndexError> {
        self.postings(sf, |key| *candidates.entry(key).or_default() += 1)
    }

    fn verify_candidates(
        &self,
        sf: u32,
        candidates: &mut HashMap<Key, usize>,
    ) -> Result<CandidateVerification, IndexError> {
        let mut work = CandidateVerification::default();
        if self.posting_len(sf)? < candidates.len() {
            work.posting_visits = self.postings(sf, |key| {
                if let Some(n) = candidates.get_mut(&key) {
                    *n += 1;
                    work.matches += 1;
                }
            })?;
        } else {
            for (key, n) in candidates {
                work.candidate_probes += 1;
                if self.db.get_pinned(posting_key(self.tier, sf, key)).map_err(storage)?.is_some() {
                    *n += 1;
                    work.matches += 1;
                }
            }
        }
        Ok(work)
    }

    fn insert_posting(&self, _: u32, _: Key) -> Result<(), IndexError> {
        Err(atomic_only())
    }
    fn remove_posting(&self, _: u32, _: &Key) -> Result<(), IndexError> {
        Err(atomic_only())
    }
    fn len_postings(&self) -> Result<usize, IndexError> {
        let prefix = [b'n', self.tier];
        let mut count = 0;
        for item in self.db.iterator(IteratorMode::From(&prefix, Direction::Forward)) {
            let (key, _) = item.map_err(storage)?;
            if !key.starts_with(&prefix) {
                break;
            }
            count += 1;
        }
        Ok(count)
    }
    fn clear_postings(&self) -> Result<(), IndexError> {
        Err(atomic_only())
    }
}

impl<const N: usize> Store<Key, U32Sketch<N>> for Tier<'_> {
    fn insert_entry(&self, _: Key, _: U32Sketch<N>) -> Result<(), IndexError> {
        Err(atomic_only())
    }
    fn remove_entry(&self, _: &Key) -> Result<(), IndexError> {
        Err(atomic_only())
    }
}

fn nearest<const N: usize>(
    db: &DB,
    tier: u8,
    config: &SearchConfig,
    values: [u32; N],
) -> Result<Option<Key>, IndexError> {
    let store = Tier { db, tier };
    let index = HeuristicInvertedSketchIndex::with_config(Tier { db, tier }, config.clone());
    index.get_with_metrics(&U32Sketch::new(values), |key| store.fp(key), Key::cmp)
}

pub(super) fn find(
    db: &DB,
    search: &SearchConfig,
    features: &[u32; 13],
) -> Result<Option<(u8, Key)>, IndexError> {
    if let Some(key) = nearest(db, 0, search, [features[0], features[1], features[2]])? {
        return Ok(Some((0, key)));
    }
    if let Some(key) = nearest(db, 1, search, [features[3], features[4], features[5], features[6]])?
    {
        return Ok(Some((1, key)));
    }
    Ok(nearest(
        db,
        2,
        search,
        [features[7], features[8], features[9], features[10], features[11], features[12]],
    )?
    .map(|key| (2, key)))
}

pub(super) fn stage(
    db: &DB,
    batch: &mut WriteBatch,
    block: &Key,
    features: &[u32; 13],
) -> Result<(), IndexError> {
    let mut offset = 0;
    for (tier, width) in WIDTHS.into_iter().enumerate() {
        let tier = tier as u8;
        let store = Tier { db, tier };
        let mut values = features[offset..offset + width].to_vec();
        values.sort_unstable();
        values.dedup();
        offset += width;
        let mut record = vec![[0, 6, 3][tier as usize]];
        for sf in values {
            batch.put(posting_key(tier, sf, block), []);
            let df = store.posting_len(sf)? as u64 + 1;
            batch.put(feature_key(b'n', tier, sf), df.to_be_bytes());
            record.extend(sf.to_be_bytes());
        }
        batch.put(tier_key(b'e', tier, block), record);
    }
    Ok(())
}

pub(super) fn feedback(
    db: &DB,
    batch: &mut WriteBatch,
    tier: u8,
    key: &Key,
    success: bool,
) -> Result<(), IndexError> {
    let metric = tier_key(b'f', tier, key);
    if success {
        if db.get_pinned(metric).map_err(storage)?.is_some() {
            batch.delete(metric);
        }
    } else {
        let old = Tier { db, tier }.fp(key)?.unwrap_or(0);
        batch.put(metric, [old.saturating_add(1)]);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use marline_index::index::store::IndexStorage;
    use marline_index::index::SketchIndexApi;

    #[test]
    fn test_persistent_and_memory_choose_same_candidate() -> Result<(), Box<dyn std::error::Error>>
    {
        let directory = tempfile::tempdir()?;
        let db = DB::open_default(directory.path())?;
        let sketches = [[1, 2, 3], [1, 2, 4], [1, 7, 8]];
        for (id, sketch) in sketches.into_iter().enumerate() {
            let mut batch = WriteBatch::default();
            let mut features = [0; 13];
            features[..3].copy_from_slice(&sketch);
            stage(&db, &mut batch, &[id as u8; 32], &features)?;
            db.write(batch)?;
        }
        for config in [
            SearchConfig::default(),
            SearchConfig {
                min_jaccard: Some(0.5),
                max_df: Some(3),
                rare_first: true,
                fp_metric_threshold: Some(1),
            },
        ] {
            let memory =
                HeuristicInvertedSketchIndex::with_config(IndexStorage::new(), config.clone());
            for (id, qualities) in sketches.into_iter().enumerate() {
                memory.put(&[id as u8; 32], U32Sketch::new(qualities))?;
            }
            for query in [[1, 2, 4], [1, 8, 7], [9, 10, 11], [1, 2, 9]] {
                let expected =
                    memory.get_with_metrics(&U32Sketch::new(query), |_| Ok(None), Key::cmp)?;
                assert_eq!(nearest(&db, 0, &config, query)?, expected);
            }
        }
        Ok(())
    }
}
