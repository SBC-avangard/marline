use crate::types::{BlockID, SuperFeature};
use chunkfs::ChunkHash;
use marline_index::heuristic_index::{HeuristicInvertedSketchIndex, SearchConfig};
use marline_index::index::metrics::{Metric, MetricStorage, MetricsMap};
use marline_index::index::store::{IndexStorage, InvertedStorage, Store};
use marline_index::index::IndexError;
use marline_index::index::SketchIndexApi;
use marline_index::sketch::Sketch;
use marline_index::sketch::U32Sketch;
use std::collections::HashSet;
use std::hash::Hash;
use std::sync::Arc;

struct SharedStore<K, F>(Arc<IndexStorage<K, F>>);

impl<K, F> InvertedStorage<K, F> for SharedStore<K, F>
where
    K: Clone + Eq + Hash + Send + Sync,
    F: Copy + Eq + Hash + Send + Sync,
{
    fn posting_list(&self, feature: F) -> Result<Vec<K>, IndexError> {
        self.0.posting_list(feature)
    }
    fn insert_posting(&self, feature: F, key: K) -> Result<(), IndexError> {
        self.0.insert_posting(feature, key)
    }
    fn remove_posting(&self, feature: F, key: &K) -> Result<(), IndexError> {
        self.0.remove_posting(feature, key)
    }
    fn len_postings(&self) -> Result<usize, IndexError> {
        self.0.len_postings()
    }
    fn clear_postings(&self) -> Result<(), IndexError> {
        self.0.clear_postings()
    }
}

impl<K, F, S> Store<K, S> for SharedStore<K, F>
where
    K: Clone + Eq + Hash + Send + Sync,
    F: Copy + Eq + Hash + Send + Sync,
    S: Sketch<Feature = F>,
{
    fn insert_entry(&self, key: K, sketch: S) -> Result<(), IndexError> {
        self.0.insert_entry(key, sketch)
    }

    fn remove_entry(&self, key: &K) -> Result<(), IndexError> {
        <IndexStorage<K, F> as Store<K, S>>::remove_entry(&self.0, key)
    }

    fn clear(&self) -> Result<(), IndexError> {
        <IndexStorage<K, F> as Store<K, S>>::clear(&self.0)
    }
}

/// The values of one tier's super-features as the fixed-size sketch the index
/// expects, or `None` if there are not exactly `N` of them.
fn sketch_values<const N: usize>(features: &[SuperFeature]) -> Option<[u32; N]> {
    (features.len() == N).then(|| std::array::from_fn(|i| features[i].value()))
}

pub struct SFTable<H: ChunkHash + Send + Sync, const N: usize> {
    index: HeuristicInvertedSketchIndex<BlockID<H>, U32Sketch<N>, SharedStore<BlockID<H>, u32>>,
    store: SharedStore<BlockID<H>, u32>,
    metrics: MetricsMap<BlockID<H>>,
}

impl<H: ChunkHash + Send + Sync, const N: usize> SFTable<H, N> {
    pub fn new(config: SearchConfig) -> Self {
        let store = SharedStore(Arc::new(IndexStorage::new()));
        Self {
            index: HeuristicInvertedSketchIndex::with_config(
                SharedStore(Arc::clone(&store.0)),
                config,
            ),
            store,
            metrics: MetricsMap::new(),
        }
    }

    pub fn insert(&self, block_id: &BlockID<H>, features: &[SuperFeature], metric: Metric) {
        let vals = sketch_values::<N>(features).unwrap();
        self.index.put(block_id, U32Sketch::new(vals)).expect("index put failed");
        self.metrics.set_metric(block_id, metric);
    }

    pub fn remove_block(&self, block_id: &BlockID<H>) {
        let _ = self.index.remove(block_id);
        self.metrics.remove_metric(block_id);
    }

    pub fn remove_sf(&self, sf: &SuperFeature) {
        let value = sf.value();
        let keys: Vec<BlockID<H>> = self.store.posting_list(value).unwrap_or_default();
        for key in keys {
            let _ = self.index.remove(&key);
            self.metrics.remove_metric(&key);
        }
    }

    pub fn len(&self) -> usize {
        self.store.len_postings().unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.store.len_postings().map_or(true, |n| n == 0)
    }

    pub fn nearest(&self, features: &[SuperFeature]) -> Option<BlockID<H>> {
        let vals = sketch_values::<N>(features)?;
        let query = U32Sketch::new(vals);
        self.index.get(&query).unwrap_or(None)
    }

    pub fn get_key_metric(&self, block_id: &BlockID<H>) -> Option<Metric> {
        self.metrics.get_metric(block_id)
    }

    pub fn set_key_metric(&self, block_id: &BlockID<H>, value: Metric) {
        self.metrics.set_metric(block_id, value);
    }

    /// Finds a block sharing a super-feature with `features` and applies `f`
    /// to its lifetime metric.
    ///
    /// A match without a metric is a block whose cleanup failed half-way (see
    /// [`Self::update_and_clean`]): its removal from the index is finished here
    /// and the search goes on. Each such block is tried once: if it still
    /// matches after its removal, the index cannot drop it and the search
    /// stops with `None` instead of spinning on it.
    pub fn get_with_upd_metric(
        &self,
        features: &[SuperFeature],
        f: impl FnOnce(Metric) -> Metric,
    ) -> Option<BlockID<H>> {
        let vals = sketch_values::<N>(features)?;
        let query = U32Sketch::new(vals);
        let mut removed = HashSet::new();
        loop {
            let result = self.index.get(&query).ok()??;
            if let Some(old) = self.metrics.get_metric(&result) {
                self.metrics.set_metric(&result, f(old));
                return Some(result);
            }
            self.index.remove(&result).ok()?;
            // Every pass removes a new orphan or returns, so the loop ends.
            if !removed.insert(result) {
                return None;
            }
        }
    }

    /// Applies `update_fn` to the lifetime metric of every block, then drops
    /// the blocks for which `cleanup_fn` holds: their metric and their sketch,
    /// so expired super-features no longer match. Returns the dropped blocks.
    ///
    /// Metrics go first. If removing a sketch fails, the error is returned and
    /// the remaining expired blocks keep their sketches without a metric;
    /// [`Self::get_with_upd_metric`] removes such a block when it next matches.
    pub fn update_and_clean(
        &self,
        mut update_fn: impl FnMut(Metric) -> Metric,
        cleanup_fn: impl Fn(Metric) -> bool,
    ) -> Result<Vec<BlockID<H>>, IndexError> {
        let expired =
            self.metrics.update_and_clean(&mut |m| *m = update_fn(*m), &|m| cleanup_fn(m));
        for block_id in &expired {
            self.index.remove(block_id)?;
        }
        Ok(expired)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc::{self, RecvTimeoutError};
    use std::thread;
    use std::time::Duration;

    /// How long a test that should finish at once may run before it is failed
    /// as hung.
    const HANG_TIMEOUT: Duration = Duration::from_secs(10);

    fn sfs(values: [u32; 2]) -> Vec<SuperFeature> {
        values.iter().map(|&v| SuperFeature::new(0, v)).collect()
    }

    /// Ends a version with the usual lifetime policy: every lifetime counts
    /// down by one, and blocks that reach zero expire. Returns the expired ones.
    fn next_version(table: &SFTable<[u8; 32], 2>) -> Vec<BlockID<[u8; 32]>> {
        table.update_and_clean(|m| m - 1, |m| m == 0).unwrap()
    }

    #[test]
    fn test_sketch_values_needs_exactly_n_features() {
        let three: Vec<SuperFeature> = [7, 8, 9].iter().map(|&v| SuperFeature::new(0, v)).collect();

        assert!(sketch_values::<3>(&three) == Some([7, 8, 9]), "values must keep their order");
        assert!(sketch_values::<2>(&three).is_none(), "too many features");
        assert!(sketch_values::<4>(&three).is_none(), "too few features");
    }

    #[test]
    fn test_update_and_clean_drops_expired_blocks_from_index() {
        let table = SFTable::<[u8; 32], 2>::new(SearchConfig::default());
        let short = BlockID::new([1; 32]);
        let long = BlockID::new([2; 32]);
        table.insert(&short, &sfs([10, 11]), 1);
        table.insert(&long, &sfs([20, 21]), 2);

        let expired = next_version(&table);

        assert!(expired == [short.clone()], "only the short-lived block expires");
        assert!(table.nearest(&sfs([10, 11])).is_none(), "expired block must not match");
        assert_eq!(table.get_key_metric(&short), None);
        assert!(table.nearest(&sfs([20, 21])) == Some(long.clone()), "long-lived block must match");
        assert_eq!(table.get_key_metric(&long), Some(1));

        next_version(&table);

        assert!(table.nearest(&sfs([20, 21])).is_none(), "expired block must not match");
        assert!(table.is_empty());
    }

    #[test]
    fn test_update_and_clean_keeps_blocks_that_never_expire() {
        let table = SFTable::<[u8; 32], 2>::new(SearchConfig::default());
        let block = BlockID::new([3; 32]);
        table.insert(&block, &sfs([30, 31]), 0);

        for _ in 0..10 {
            table.update_and_clean(|_| 0, |_| false).unwrap();
        }

        assert!(table.nearest(&sfs([30, 31])) == Some(block), "eternal block must match");
    }

    #[test]
    fn test_match_without_metric_is_removed() {
        let table = SFTable::<[u8; 32], 2>::new(SearchConfig::default());
        let orphan = BlockID::new([5; 32]);
        let alive = BlockID::new([6; 32]);
        table.insert(&orphan, &sfs([50, 51]), 1);
        table.insert(&alive, &sfs([50, 52]), 1);
        // State left by a cleanup that dropped the metric but not the sketch.
        table.metrics.remove_metric(&orphan);

        assert!(
            table.get_with_upd_metric(&sfs([50, 51]), |m| m) == Some(alive),
            "search must skip the orphan and find the live block"
        );
        assert!(table.get_with_upd_metric(&sfs([51, 51]), |m| m).is_none(), "orphan must be gone");
        assert!(table.nearest(&sfs([51, 51])).is_none(), "orphan sketch must be removed");
    }

    /// Runs `f` on its own thread and fails the test if it takes longer than
    /// [`HANG_TIMEOUT`], so that a hang fails CI instead of stalling it.
    fn with_timeout<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let _ = tx.send(f());
        });
        match rx.recv_timeout(HANG_TIMEOUT) {
            Ok(value) => value,
            Err(RecvTimeoutError::Timeout) => panic!("did not finish within {HANG_TIMEOUT:?}"),
            Err(RecvTimeoutError::Disconnected) => panic!("panicked, see its output above"),
        }
    }

    #[test]
    fn test_unremovable_orphan_does_not_hang() {
        let found = with_timeout(|| {
            let table = SFTable::<[u8; 32], 2>::new(SearchConfig::default());
            let orphan = BlockID::new([7; 32]);
            // Postings without an entry: what a remove_entry that failed
            // half-way leaves behind. Removing it again succeeds without
            // removing anything.
            table.store.insert_posting(60, orphan.clone()).unwrap();
            table.store.insert_posting(61, orphan).unwrap();
            table.get_with_upd_metric(&sfs([60, 61]), |m| m).is_some()
        });

        assert!(!found, "an unremovable orphan must not be returned");
    }

    #[test]
    fn test_reinsert_restarts_lifetime() {
        let table = SFTable::<[u8; 32], 2>::new(SearchConfig::default());
        let block = BlockID::new([4; 32]);
        table.insert(&block, &sfs([40, 41]), 2);
        next_version(&table);

        // A duplicate refreshes its super-features into the current version.
        table.insert(&block, &sfs([40, 41]), 2);
        next_version(&table);

        assert!(table.nearest(&sfs([40, 41])) == Some(block), "refreshed block must match");
    }
}
