# marline_index

`marline_index` is a Rust library for similarity search over fixed-size
sketches. It provides an in-memory inverted index and a simple linear-search
implementation for comparison and testing.

## Quick Start

```rust
use marline_index::index::store::IndexStorage;
use marline_index::index::{InvertedSketchIndex, SketchIndexApi};
use marline_index::sketch::U32Sketch;

let storage = IndexStorage::new();
let index = InvertedSketchIndex::new(storage);
let sketch = U32Sketch::<6>::new([1, 2, 3, 4, 5, 6]).unwrap();

index.put(&42_u64, sketch).unwrap();
assert_eq!(index.get(&sketch).unwrap(), Some(42));
```

`FixedSketch::new` sorts its input and returns an error for zero-sized sketches.
`SimilarityScore` values can only be created through validated constructors.

`put` inserts a new key and does not update existing entries. `remove` accepts
only the key; the in-memory storage keeps a reverse map solely to locate the
features that must be removed from posting lists.

## Main API

- `sketch::FixedSketch` stores sorted, fixed-size feature sets.
- `index::InvertedSketchIndex` provides posting-list-backed similarity search.
- `simple_storage::LinearSearchIndex` provides a linear-search baseline.

The crate currently provides in-memory storage only; persistence and recovery
are outside its scope.

## Throughput benchmark

Run `cargo bench -p marline_index --bench throughput` with `xz` on your
`PATH`. It selects 14 kernel versions by default. Use
`MARLINE_BENCH_DATASET_LIMIT` to set a different count, including the query
version. The benchmark uses local `linux-*.tar.xz` archives from
`datasets/archives` first, then fills remaining slots from the pinned
kernel.org preset. It reuses cached archives and downloads only missing
ones with `curl`, falling back to `wget`. Verified downloads are cached
under `datasets/archives/kernel.org`. The full preset is about 1.7 GiB.
The selected versions are sorted by version number and the last one is
used for queries.

Set `MARLINE_BENCH_DATASET_DIR` to use a different directory for local
archives and the download cache. From the repository root:

```sh
MARLINE_BENCH_DATASET_DIR="$PWD/datasets/archives" MARLINE_BENCH_DATASET_LIMIT=3 \
  cargo bench -p marline_index --bench throughput
```

Set `MARLINE_BENCH_INSERT_ORDER=sequential` to insert the selected chunks
one kernel version at a time, oldest first. The default `round-robin`
alternates between versions. Both modes select the same chunks when the
index entry limit applies.

Set `MARLINE_BENCH_LINEAR=1` to enable `sampled_query_scan`. The linear,
inverted, and heuristic indexes use the same entries from all selected
versions except the latest. Each index runs the same evenly spaced sample
of up to 256 chunks from the latest selected version. Throughput uses the
total size of those sampled chunks. Use `MARLINE_BENCH_DATASET_LIMIT` to
control the workload size. To compare the three indexes using two versions
in the index and a third for queries:

```sh
MARLINE_BENCH_LINEAR=1 MARLINE_BENCH_DATASET_LIMIT=3 \
  cargo bench -p marline_index --bench throughput -- '^sampled_query_scan/'
```

Criterion keys build baselines by the indexed sketches and their chunk sizes.
Lookup baselines also depend on the query version, sketches, and chunk sizes.
