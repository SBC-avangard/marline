use crate::index::error::IndexError;
use crate::index::store::InvertedStorage;
use std::collections::{hash_map::Entry, HashMap, HashSet};
use std::hash::Hash;
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

/// In-memory posting-list storage with atomic entry updates.
pub struct IndexStorage<K, F> {
    state: RwLock<IndexState<K, F>>,
}

struct IndexState<K, F> {
    postings: HashMap<F, HashSet<K>>,
    entries: HashMap<K, StoredEntry<F>>,
    next_order: usize,
}

struct StoredEntry<F> {
    features: Vec<F>,
    order: usize,
}

impl<K, F> IndexStorage<K, F> {
    pub fn new() -> Self {
        Self {
            state: RwLock::new(IndexState {
                postings: HashMap::new(),
                entries: HashMap::new(),
                next_order: 0,
            }),
        }
    }

    fn read(&self) -> RwLockReadGuard<'_, IndexState<K, F>> {
        self.state.read().expect("index lock poisoned")
    }

    fn write(&self) -> RwLockWriteGuard<'_, IndexState<K, F>> {
        self.state.write().expect("index lock poisoned")
    }
}

impl<K: Eq + Hash, F: Eq + Hash> IndexState<K, F> {
    fn remove_posting(&mut self, feature: F, key: &K) {
        if let Entry::Occupied(mut posting) = self.postings.entry(feature) {
            posting.get_mut().remove(key);
            if posting.get().is_empty() {
                posting.remove();
            }
        }
    }
}

impl<K, F> Default for IndexStorage<K, F> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K, F> InvertedStorage<K, F> for IndexStorage<K, F>
where
    K: Clone + Eq + Hash + Send + Sync,
    F: Copy + Eq + Hash + Send + Sync,
{
    fn posting_list(&self, feature: F) -> Result<Vec<K>, IndexError> {
        let state = self.read();
        Ok(state
            .postings
            .get(&feature)
            .map(|keys| keys.iter().cloned().collect())
            .unwrap_or_default())
    }

    fn insert_posting(&self, feature: F, key: K) -> Result<(), IndexError> {
        let mut state = self.write();
        let IndexState { entries, postings, next_order } = &mut *state;
        if postings.entry(feature).or_default().insert(key.clone()) {
            let entry = entries.entry(key).or_insert_with(|| {
                let order = *next_order;
                *next_order += 1;
                StoredEntry { features: Vec::new(), order }
            });
            entry.features.push(feature);
        }
        Ok(())
    }

    fn remove_posting(&self, feature: F, key: &K) -> Result<(), IndexError> {
        let mut state = self.write();
        state.remove_posting(feature, key);
        if let Entry::Occupied(mut entry) = state.entries.entry(key.clone()) {
            entry.get_mut().features.retain(|stored| *stored != feature);
            if entry.get().features.is_empty() {
                entry.remove();
            }
        }
        Ok(())
    }

    fn num_features(&self, key: &K) -> usize {
        self.read().entries.get(key).map_or(0, |entry| entry.features.len())
    }

    fn matching_features(
        &self,
        key: &K,
        query: &HashSet<F>,
    ) -> Result<(usize, usize, Option<usize>), IndexError> {
        Ok(self.read().entries.get(key).map_or((0, 0, None), |entry| {
            let overlap = entry.features.iter().filter(|feature| query.contains(feature)).count();
            (overlap, entry.features.len(), Some(entry.order))
        }))
    }

    fn len_postings(&self) -> Result<usize, IndexError> {
        Ok(self.read().postings.len())
    }

    fn clear_postings(&self) -> Result<(), IndexError> {
        let mut state = self.write();
        state.postings.clear();
        state.entries.clear();
        state.next_order = 0;
        Ok(())
    }
}

impl<K, F, S> crate::index::store::Store<K, S> for IndexStorage<K, F>
where
    K: Clone + Eq + Hash + Send + Sync,
    F: Copy + Eq + Hash + Send + Sync,
    S: crate::sketch::Sketch<Feature = F>,
{
    fn insert_entry(&self, key: K, sketch: S) -> Result<(), IndexError> {
        let mut features: Vec<F> = Vec::new();
        let mut seen = HashSet::new();
        for feature in sketch.iter() {
            if seen.insert(feature) {
                features.push(feature);
            }
        }
        let mut state = self.write();
        let IndexState { entries, postings, next_order } = &mut *state;
        if let Entry::Vacant(entry) = entries.entry(key.clone()) {
            for &feature in &features {
                postings.entry(feature).or_default().insert(key.clone());
            }
            entry.insert(StoredEntry { features, order: *next_order });
            *next_order += 1;
        }
        Ok(())
    }

    fn remove_entry(&self, key: &K) -> Result<(), IndexError> {
        let mut state = self.write();
        if let Some(entry) = state.entries.remove(key) {
            for feature in entry.features {
                state.remove_posting(feature, key);
            }
        }
        Ok(())
    }

    fn clear(&self) -> Result<(), IndexError> {
        self.clear_postings()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::store::Store;
    use crate::sketch::U32Sketch;
    use std::sync::Barrier;

    type Mock = IndexStorage<u64, u32>;

    #[test]
    fn test_parallel_insert_and_remove_keep_postings_consistent() {
        let storage = Mock::new();
        let start = Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                for key in 0..256 {
                    storage.insert_entry(key, U32Sketch::new([1, 2, 3])).unwrap();
                }
            });
            scope.spawn(|| {
                start.wait();
                for key in 0..256 {
                    <Mock as Store<u64, U32Sketch<3>>>::remove_entry(&storage, &key).unwrap();
                }
            });
        });

        for key in 0..256 {
            let has_entry = storage.num_features(&key) == 3;
            for feature in [1, 2, 3] {
                assert_eq!(storage.posting_list(feature).unwrap().contains(&key), has_entry);
            }
            <Mock as Store<u64, U32Sketch<3>>>::remove_entry(&storage, &key).unwrap();
        }
        assert_eq!(storage.len_postings().unwrap(), 0);
    }

    #[test]
    fn test_posting_changes_are_reflected_in_search_scores() {
        use crate::index::{InvertedSketchIndex, SketchIndexApi};

        let store = Mock::new();
        let query = U32Sketch::new([1, 2]);
        store.insert_entry(42, query).unwrap();
        store.remove_posting(1, &42).unwrap();
        assert_eq!(store.num_features(&42), 1);

        store.insert_posting(3, 42).unwrap();
        store.insert_posting(2, 7).unwrap();
        let index = InvertedSketchIndex::new(store);
        assert_eq!(index.top_k(&query, 2).unwrap(), vec![(7, 0.5), (42, 1.0 / 3.0)]);
    }

    #[test]
    fn insert_posting_is_idempotent() {
        let store = Mock::new();
        store.insert_posting(100, 42).unwrap();
        store.insert_posting(100, 42).unwrap();
        assert_eq!(store.posting_list(100).unwrap(), vec![42]);
    }

    #[test]
    fn posting_lists_are_independent_by_feature() {
        let store = Mock::new();
        store.insert_posting(100, 1).unwrap();
        store.insert_posting(200, 2).unwrap();
        assert_eq!(store.posting_list(100).unwrap(), vec![1]);
        assert_eq!(store.posting_list(200).unwrap(), vec![2]);
    }

    #[test]
    fn remove_posting_removes_empty_feature_bucket() {
        let store = Mock::new();
        store.insert_posting(100, 1).unwrap();
        store.remove_posting(100, &1).unwrap();
        assert!(store.posting_list(100).unwrap().is_empty());
        assert_eq!(store.len_postings().unwrap(), 0);
    }

    #[test]
    fn clear_removes_all_postings() {
        let store = Mock::new();
        store.insert_posting(1, 1).unwrap();
        store.clear_postings().unwrap();
        assert_eq!(store.len_postings().unwrap(), 0);
    }

    #[test]
    fn entry_features_are_used_for_key_only_removal() {
        let store = Mock::new();
        store.insert_entry(42, U32Sketch::new([100, 200])).unwrap();
        <Mock as Store<u64, U32Sketch<2>>>::remove_entry(&store, &42).unwrap();

        assert!(store.posting_list(100).unwrap().is_empty());
        assert!(store.posting_list(200).unwrap().is_empty());
        assert_eq!(store.num_features(&42), 0);
    }

    #[test]
    fn duplicate_entry_key_is_ignored() {
        let store = Mock::new();
        store.insert_entry(42, U32Sketch::new([100])).unwrap();
        store.insert_entry(42, U32Sketch::new([200])).unwrap();
        assert_eq!(store.posting_list(100).unwrap(), vec![42]);
        assert!(store.posting_list(200).unwrap().is_empty());
    }

    #[test]
    fn concurrent_reads_do_not_deadlock() {
        use std::thread;

        let store = Mock::new();
        store.insert_posting(100, 1).unwrap();

        let store = std::sync::Arc::new(store);
        let mut handles = vec![];

        for _ in 0..4 {
            let s = store.clone();
            handles.push(thread::spawn(move || {
                let _inv = s.posting_list(100);
            }));
        }

        for h in handles {
            h.join().unwrap();
        }
    }
}
