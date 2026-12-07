# marline_online

`SpeedSketchOnline` implements `OnlineSBC` for in-memory deduplication. Each call to `write`
processes one complete buffer with FastCDC. The default minimum, target and maximum chunk sizes
are 4, 8 and 64 KiB. The default SpeedSketch masks use feature popcount 8, bloom popcount 5 and seed
12345. Use `SpeedSketchOnline::with_chunker` to supply the chunker, mask configuration and Zstd setting.

The store skips exact duplicates by BLAKE3 fingerprint and uses Gdelta for similar chunks.
It stores a delta only when it is smaller than the original chunk. Zstd level 3 compresses
the delta instructions by default.

```rust
use marline_online::{OnlineSBC, SpeedSketchOnline};

let mut store = SpeedSketchOnline::new();
let data = b"example input";
store.write(data).unwrap();
store.write(data).unwrap();
assert_eq!(store.bytes_stored(), data.len());
```

`bytes_stored` counts stored chunk and delta payloads. `get_chunk` reconstructs a chunk given its
32-byte BLAKE3 fingerprint.
