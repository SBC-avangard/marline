//! Проверки семантики пересечения скетчей.
//!
//! H7: пересечение считает различные значения, а не вхождения.
//! H8: inverted и linear бэкенды дают одинаковые оценки на одной паре.

use marline_index::index::store::IndexStorage;
use marline_index::index::store::InvertedStorage;
use marline_index::index::store::Store;
use marline_index::index::InvertedSketchIndex;
use marline_index::index::SketchIndexApi;
use marline_index::simple_storage::LinearSearchIndex;
use marline_index::sketch::Sketch;
use marline_index::sketch::U32Sketch;

fn mk(vals: [u32; 6]) -> U32Sketch<6> {
    U32Sketch::new(vals)
}

fn inverted() -> InvertedSketchIndex<u64, U32Sketch<6>, IndexStorage<u64, u32>> {
    InvertedSketchIndex::new(IndexStorage::new())
}

fn linear() -> LinearSearchIndex<u64, U32Sketch<6>> {
    LinearSearchIndex::new()
}

#[test]
fn intersection_counts_distinct_values() {
    let a = mk([0, 0, 0, 1, 1, 2]);
    let b = mk([0, 0, 0, 1, 1, 3]);
    assert_eq!(a.intersection_size(&b), 2, "ожидались общие {{0, 1}}, а не вхождения");
    assert_eq!(a.distinct_len(), 3);
    assert_eq!(b.distinct_len(), 3);
}

#[test]
fn backends_agree_on_duplicated_query_features() {
    let index = inverted();
    let lin = linear();
    let doc2 = mk([1, 2, 3, 4, 50, 60]);
    index.put(&2, doc2).unwrap();
    lin.put(&2, doc2).unwrap();

    let query = mk([1, 1, 2, 3, 4, 5]);
    assert_eq!(index.get(&query).unwrap(), lin.get(&query).unwrap());

    let inv_score = index.top_k(&query, 1).unwrap()[0].1;
    let lin_score = lin.top_k(&query, 1).unwrap()[0].1;
    assert!((inv_score - lin_score).abs() < 1e-9, "inverted={inv_score} linear={lin_score}");
}

#[test]
fn exact_duplicate_pair_gets_perfect_score() {
    let index = inverted();
    let sketch = mk([1, 2, 3, 4, 5, 6]);
    index.put(&1, sketch).unwrap();
    let score = index.top_k(&sketch, 1).unwrap()[0].1;
    assert!((score - 1.0).abs() < 1e-9);
}

#[test]
fn distinct_self_intersection_is_distinct_len() {
    let s = mk([7, 7, 9, 9, 9, 12]);
    assert_eq!(s.intersection_size(&s), s.distinct_len());
    assert_eq!(s.distinct_len(), 3);
}

#[test]
fn num_features_tracks_distinct_count() {
    let store = IndexStorage::new();
    store.insert_entry(1u64, mk([1, 1, 2, 3, 3, 3])).unwrap();
    assert_eq!(store.num_features(&1), 3, "различные значения: {{1, 2, 3}}");
}
