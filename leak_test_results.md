# FyroDB Memory-Leak Test Results

**Run:** `cargo test --release` — 7 leak binaries + memory audit, sequential
**Result:** **41/41 passed, 0 failed — koi memory leak detect nahi hua**
**Methodology:** process-wide `Zmalloc` tracked allocator → exact `used_memory()` counter →
EBR drain baseline → stress ops → 24-round settle → assert delta ≤ 4 KiB tolerance.
Positive control: `mem::forget` leak is correctly flagged (harness proven, no false negatives).
Raw log: `target/leak_tests.log`

## Pass breakdown

| Binary | Passed | Coverage |
|---|---|---|
| leak_ebr_shards | 7/7 | shard grow/delete reclaim, fill-empty stability, retired-table reclaim, compact_shard dead slots, overwrite in-place, clear(); + positive-control (`harness_flags_intentional_leaks`) |
| leak_pubsub_snapshots | 5/5 | sub/unsub churn (1 + 200 channels), publish-batch churn + snapshot rebuilds, pattern subs, dropped SubSlot refcounts |
| leak_search_and_cluster | 6/6 | FT index create/drop cycles, doc delete → postings release, index-in-place updates, mutation-log wraparound, replica mutation churn, codec buffer recycling |
| leak_small_str | 6/6 | inline→heap→shrink→drop, push_str growth, into_string/into_bytes ownership, store set/delete roundtrips |
| leak_store_lifecycle | 5/5 | mixed-type set/delete cycles, TTL expiry churn, overwrite same keys, compaction after delete storms, rename/copy orphans |
| leak_worker_slots | 3/3 | real TCP server: rapid connect/disconnect, abrupt disconnect slot release, large-value buffer recycling |
| memory_audit | 9/9 | informational report (see below) |

## memory_audit highlights (efficiency vs Redis — NOT leaks)

| Area | FyroDB measured | Redis equivalent | Note |
|---|---|---|---|
| String key+value | **308.5 B/key** | ~52 B | Entry 80B + slot 8.9B + mimalloc size-class |
| ZSet member | **319.9 B/member** | ~65 B | dual storage: Vec<ZEntry> + HashMap<SmallStr,f64> stores member twice |
| Set member | **212.0 B/member** | ~50 B | HashSet<String> slot + heap String |
| JSON key (27B val) | **176.4 B/key** | ~similar | Box<str> heap class 32B |
| TTL field | 8 B inline on every StoreValue | 0 B (separate dict) | ~16 MB waste per 2M non-TTL keys |
| Slot pre-alloc | max_keys=1M → 16.7 MB initial | — | 3M keys → 33.5 MB + 16.7 MB retired EBR tables |
| Empty store | 5.0 MB active / 3.75 MB resident | — | 1 shard × 65536 slots |

Full audit breakdown (PHASE 1–7 tables) raw log mein: `target/leak_tests.log`
