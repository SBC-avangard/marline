use crate::index::store::Store;
use crate::index::{IndexError, SketchIndexApi};
use crate::sketch::{SimilarityScore, Sketch};
use std::collections::HashSet;
use std::hash::Hash;
use std::marker::PhantomData;

/// Generic inverted index for similarity search over sketches.
pub struct InvertedSketchIndex<K, S, ST>
where
    K: Clone + Eq + Hash + Send + Sync,
    S: Sketch,
    ST: Store<K, S>,
{
    store: ST,
    _phantom: PhantomData<(K, S)>,
}

impl<K, S, ST> InvertedSketchIndex<K, S, ST>
where
    K: Clone + Eq + Hash + Send + Sync,
    S: Sketch,
    ST: Store<K, S>,
{
    pub fn new(store: ST) -> Self {
        Self { store, _phantom: PhantomData }
    }

    pub fn into_store(self) -> ST {
        self.store
    }
}

impl<K, S, ST> SketchIndexApi<K, S> for InvertedSketchIndex<K, S, ST>
where
    K: Clone + Eq + Hash + Send + Sync,
    S: Sketch,
    ST: Store<K, S>,
{
    type Error = IndexError;

    fn get(&self, query: &S) -> Result<Option<K>, Self::Error> {
        Ok(self.top_k(query, 1)?.into_iter().next().map(|r| r.0))
    }

    fn put(&self, key: &K, sketch: S) -> Result<(), Self::Error> {
        self.store.insert_entry(key.clone(), sketch)?;
        Ok(())
    }

    fn remove(&self, key: &K) -> Result<(), Self::Error> {
        self.store.remove_entry(key)?;
        Ok(())
    }

    fn top_k(&self, query: &S, k: usize) -> Result<Vec<(K, f64)>, Self::Error> {
        if k == 0 || query.is_empty() {
            return Ok(Vec::new());
        }

        let query: HashSet<_> = query.iter().collect();
        let mut candidates = HashSet::new();
        for &feature in &query {
            candidates.extend(self.store.posting_list(feature)?);
        }

        let mut scored = Vec::with_capacity(candidates.len());
        for key in candidates {
            let (overlap, doc_len) = self.store.matching_features(&key, &query)?;
            if overlap > 0 {
                let score = SimilarityScore::new_from_two(overlap, query.len(), doc_len);
                let order = self.store.insertion_order(&key).unwrap_or(usize::MAX);
                scored.push((key, score.jaccard(), order));
            }
        }

        scored.sort_by(|left, right| right.1.total_cmp(&left.1).then_with(|| left.2.cmp(&right.2)));
        scored.truncate(k);

        Ok(scored.into_iter().map(|(key, score, _)| (key, score)).collect())
    }

    fn clear(&self) -> Result<(), Self::Error> {
        self.store.clear()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::store::IndexStorage;
    use crate::sketch::{U32Sketch, U64Sketch};
    use std::sync::Arc;
    use std::thread;

    fn idx() -> InvertedSketchIndex<u64, U32Sketch<6>, IndexStorage<u64, u32>> {
        InvertedSketchIndex::new(IndexStorage::new())
    }

    fn mk(vals: [u32; 6]) -> U32Sketch<6> {
        U32Sketch::new(vals)
    }

    #[test]
    fn test_equal_scores_prefer_first_inserted_key() {
        let index = idx();
        let sketch = U32Sketch::new([1, 2, 3, 4, 5, 6]);
        index.put(&20, sketch).unwrap();
        index.put(&10, sketch).unwrap();
        assert_eq!(index.top_k(&sketch, 2).unwrap(), vec![(20, 1.0), (10, 1.0)]);
        assert_eq!(index.get(&sketch).unwrap(), Some(20));

        index.remove(&20).unwrap();
        index.put(&20, sketch).unwrap();
        assert_eq!(index.get(&sketch).unwrap(), Some(10));
    }

    #[test]
    fn get_returns_closest_matching_key() {
        let index = idx();
        index.put(&1, mk([1, 2, 3, 4, 5, 6])).unwrap();
        index.put(&2, mk([1, 2, 3, 7, 8, 9])).unwrap();
        assert_eq!(index.get(&mk([1, 2, 3, 4, 11, 12])).unwrap(), Some(1));
    }

    #[test]
    fn get_returns_none_on_empty_index() {
        let index = idx();
        assert_eq!(index.get(&mk([1, 2, 3, 4, 5, 6])).unwrap(), None);
    }

    #[test]
    fn top_k_self_match_has_perfect_score() {
        let index = idx();
        let sketch = mk([1, 2, 3, 4, 5, 6]);
        index.put(&1, sketch).unwrap();

        let results = index.top_k(&sketch, 5).unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, 1);
        assert!((results[0].1 - 1.0).abs() < 1e-6);
    }

    #[test]
    fn top_k_orders_by_similarity() {
        let index = idx();
        index.put(&1, mk([1, 2, 3, 4, 5, 6])).unwrap();
        index.put(&2, mk([1, 2, 3, 7, 8, 9])).unwrap();
        index.put(&3, mk([1, 2, 11, 12, 13, 14])).unwrap();

        let results = index.top_k(&mk([1, 2, 3, 4, 5, 6]), 3).unwrap();
        assert_eq!(results.len(), 3);
        assert!((results[0].1 - 1.0).abs() < 1e-6);
        assert!((results[1].1 - 3.0 / 9.0).abs() < 1e-6);
        assert!((results[2].1 - 2.0 / 10.0).abs() < 1e-6);
    }

    #[test]
    fn top_k_returns_all_when_less_than_k() {
        let index = idx();
        let sketch = mk([1, 2, 3, 4, 5, 6]);
        index.put(&42, sketch).unwrap();
        assert_eq!(index.top_k(&sketch, 100).unwrap().len(), 1);
    }

    #[test]
    fn top_k_with_zero_k_returns_empty() {
        let index = idx();
        index.put(&42, mk([1, 2, 3, 4, 5, 6])).unwrap();
        assert!(index.top_k(&mk([1, 2, 3, 4, 5, 6]), 0).unwrap().is_empty());
    }

    #[test]
    fn top_k_empty_index_returns_empty() {
        let index = idx();
        assert!(index.top_k(&mk([1, 2, 3, 4, 5, 6]), 5).unwrap().is_empty());
    }

    #[test]
    fn top_k_no_overlap_returns_only_candidates_with_overlap() {
        let index = idx();
        index.put(&1, mk([1, 2, 3, 4, 5, 6])).unwrap();
        index.put(&2, mk([7, 8, 9, 10, 11, 12])).unwrap();
        let results = index.top_k(&mk([1, 2, 3, 4, 5, 6]), 5).unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, 1);
    }

    #[test]
    fn repeated_put_same_key_does_not_duplicate_candidates() {
        let index = idx();
        let sketch = mk([1, 2, 3, 4, 5, 6]);
        index.put(&1, sketch).unwrap();
        index.put(&1, sketch).unwrap();
        let results = index.top_k(&sketch, 10).unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, 1);
    }

    #[test]
    fn remove_deletes_entry() {
        let index = idx();
        let sketch = mk([1, 2, 3, 4, 5, 6]);
        index.put(&1, sketch).unwrap();
        index.remove(&1).unwrap();
        let results = index.top_k(&mk([1, 2, 3, 4, 5, 6]), 5).unwrap();
        assert!(results.is_empty());
    }

    #[test]
    fn clear_removes_all_entries() {
        let index = idx();
        index.put(&1, mk([1, 2, 3, 4, 5, 6])).unwrap();
        index.put(&2, mk([7, 8, 9, 10, 11, 12])).unwrap();
        index.clear().unwrap();
        assert!(index.top_k(&mk([1, 2, 3, 4, 5, 6]), 5).unwrap().is_empty());
    }

    #[test]
    fn supports_u64_features() {
        let index: InvertedSketchIndex<u64, U64Sketch<3>, IndexStorage<u64, u64>> =
            InvertedSketchIndex::new(IndexStorage::new());
        let sketch = U64Sketch::<3>::new([10, 20, 30]);
        index.put(&1, sketch).unwrap();
        assert_eq!(index.get(&sketch).unwrap(), Some(1));
    }

    #[test]
    fn concurrent_gets_do_not_deadlock() {
        let index = Arc::new(idx());
        index.put(&1, mk([1, 2, 3, 4, 5, 6])).unwrap();

        let mut handles = vec![];
        for _ in 0..4 {
            let index = index.clone();
            handles.push(thread::spawn(move || {
                let _ = index.get(&mk([1, 2, 3, 4, 5, 6]));
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
    }

    #[test]
    fn remove_missing_key_is_noop() {
        let index = idx();
        index.remove(&1).unwrap();
    }
}
