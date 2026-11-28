# FyroDB Benchmark Results

**Run:** saare 11 bench binaries (vector excluded), sequential, criterion 0.7
**Machine:** 32-core linux, load avg ~4.8–6 (background processes active — times may be ±5% noisy)
**Config:** measurement 2s / warmup 500ms / 30 samples (naye benches); 5s / 100 samples (core, cluster_perf)
**Values:** median time [low … high] — full raw log: `target/bench_all.log`, criterion HTML: `cargo bench --bench X`

## Sabse hot benchmarks (top 30, median desc)

| # | Benchmark | Median | Throughput |
|---|---|---|---|
| 1 | `hnsw/build_20k_128d` | 136.440 ms |  |
| 2 | `store_keys_ttl/keys_matching_prefix` | 17.822 ms | 55.886 elem/s |
| 3 | `cmd_keys/keys_prefix_star` | 15.384 ms |  |
| 4 | `cmd_keys/keys_prefix_narrow` | 15.186 ms |  |
| 5 | `store_keys_ttl/cleanup_expired` | 10.014 ms | 98.355 elem/s |
| 6 | `map_scan/keys_full_alloc` | 2.523 ms | 25.846 Melem/s |
| 7 | `map_write/insert_str_new` | 2.235 ms | 441.49 elem/s |
| 8 | `map_write/insert_string_new` | 2.216 ms | 446.57 elem/s |
| 9 | `map_write/try_insert_new` | 2.204 ms | 449.62 elem/s |
| 10 | `cmd_tx_ft/ft_aggregate_star` | 1.509 ms |  |
| 11 | `map_scan/for_each_full` | 1.269 ms | 51.277 Melem/s |
| 12 | `slot_scan/count_keys_in_slot` | 1.061 ms |  |
| 13 | `slot_scan/get_100_keys` | 1.047 ms |  |
| 14 | `map_write/insert_str_heap_key_new` | 952.88 µs | 1.0393 Kelem/s |
| 15 | `map_scan/for_each_shard_range_half` | 635.92 µs | 102.46 Melem/s |
| 16 | `map_scan/retain_true_scan` | 577.72 µs | 112.58 Melem/s |
| 17 | `hnsw/flat_50k_128d_k10` | 437.34 µs |  |
| 18 | `cmd_keys/scan_100` | 186.38 µs |  |
| 19 | `cmd_keys/scan_match_100` | 184.99 µs |  |
| 20 | `store_list/lrem_1` | 152.00 µs | 6.0289 Kelem/s |
| 21 | `store_list/linsert` | 129.33 µs | 6.9560 Kelem/s |
| 22 | `store_stream/xautoclaim_100` | 117.23 µs | 8.4619 Kelem/s |
| 23 | `cmd_stream/xautoclaim_100` | 101.25 µs |  |
| 24 | `hnsw/search_50k_128d_k10/256` | 100.91 µs |  |
| 25 | `store_keys_ttl/cleanup_expired_shard_0` | 69.89 µs | 14.245 Kelem/s |
| 26 | `map_scan/snapshot_shard_0` | 69.29 µs | 934.47 Melem/s |
| 27 | `cmd_zset/zunion_2x256` | 66.56 µs |  |
| 28 | `map_scan/retain_shard_0_true` | 65.00 µs | 1.0011 Gelem/s |
| 29 | `store_zset/zunion_2x256` | 62.59 µs | 15.915 Kelem/s |
| 30 | `cluster_slot_hash/hash_slot_all_10k` | 61.73 µs | 15.691 MiB/s |

## Poore results (group-wise, median desc)

### cluster_apply (2)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `cluster_apply/store_apply_replica_mutation_set` | 49.1 ns | 48.6 ns … 49.8 ns | 20.095 Melem/s |
| `cluster_apply/store_apply_replica_mutation_replace` | 41.9 ns | 41.6 ns … 42.3 ns | 23.635 Melem/s |

### cluster_failure (2)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `cluster_failure/decode_failure_report` | 23.4 ns | 23.1 ns … 23.6 ns | 42.401 Melem/s |
| `cluster_failure/encode_failure_report` | 16.9 ns | 16.8 ns … 16.9 ns | 59.126 Melem/s |

### cluster_replication_codec (13)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `cluster_replication_codec/decode_mutation_batch_100` | 4.81 µs | 4.78 µs … 4.83 µs | 20.701 Melem/s |
| `cluster_replication_codec/encode_mutation_batch_100` | 1.86 µs | 1.85 µs … 1.87 µs | 53.340 Melem/s |
| `cluster_replication_codec/decode_mutation_batch_16` | 709.6 ns | 703.2 ns … 717.0 ns | 22.316 Melem/s |
| `cluster_replication_codec/encode_mutation_batch_16` | 348.6 ns | 345.4 ns … 352.2 ns | 45.429 Melem/s |
| `cluster_replication_codec/encode_msg_entry` | 68.5 ns | 68.0 ns … 69.1 ns | 14.465 Melem/s |
| `cluster_replication_codec/decode_msg_entry` | 45.4 ns | 45.2 ns … 45.9 ns | 21.810 Melem/s |
| `cluster_replication_codec/encode_mutation_1kb_val` | 36.7 ns | 36.4 ns … 37.0 ns | 25.759 GiB/s |
| `cluster_replication_codec/encode_snapshot_512b` | 26.4 ns | 26.1 ns … 26.6 ns | 17.936 GiB/s |
| `cluster_replication_codec/decode_mutation_16b_val` | 23.4 ns | 23.1 ns … 23.6 ns | 40.424 GiB/s |
| `cluster_replication_codec/decode_snapshot_512b` | 18.7 ns | 18.5 ns … 18.8 ns | 25.335 GiB/s |
| `cluster_replication_codec/encode_mutation_16b_val` | 15.8 ns | 15.7 ns … 15.9 ns | 2.8187 GiB/s |
| `cluster_replication_codec/encode_msg_begin` | 14.6 ns | 14.5 ns … 14.6 ns | 68.278 Melem/s |
| `cluster_replication_codec/encode_msg_ack` | 14.3 ns | 14.2 ns … 14.3 ns | 69.749 Melem/s |

### cluster_replication_log (4)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `cluster_replication_log/coordinator_replay_from_1` | 39.08 µs | 38.65 µs … 39.57 µs | 25.270 Kelem/s |
| `cluster_replication_log/coordinator_append` | 6.55 µs | 6.49 µs … 6.61 µs | 151.24 Kelem/s |
| `cluster_replication_log/coordinator_record_at` | 12.4 ns | 12.4 ns … 12.5 ns | 79.862 Melem/s |
| `cluster_replication_log/coordinator_next_offset` | 0.4 ns | 0.4 ns … 0.4 ns | 2.2605 Gelem/s |

### cluster_routing (7)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `cluster_routing/routing_table_build_3nodes` | 4.32 µs | 4.27 µs … 4.37 µs | 228.92 Kelem/s |
| `cluster_routing/route_set_local` | 33.3 ns | 33.0 ns … 33.6 ns | 29.738 Melem/s |
| `cluster_routing/route_get_local` | 31.4 ns | 31.0 ns … 32.0 ns | 31.262 Melem/s |
| `cluster_routing/route_get_moved` | 18.6 ns | 18.4 ns … 18.7 ns | 53.528 Melem/s |
| `cluster_routing/routing_scope_ping` | 0.4 ns | 0.4 ns … 0.4 ns | 2.2448 Gelem/s |
| `cluster_routing/routing_scope_set` | 0.4 ns | 0.4 ns … 0.4 ns | 2.2567 Gelem/s |
| `cluster_routing/routing_scope_mget` | 0.4 ns | 0.4 ns … 0.4 ns | 2.2568 Gelem/s |

### cluster_slot_hash (4)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `cluster_slot_hash/hash_slot_all_10k` | 61.73 µs | 61.23 µs … 62.24 µs | 15.691 MiB/s |
| `cluster_slot_hash/hash_slot_1kb` | 661.4 ns | 655.8 ns … 668.0 ns | 1.4276 GiB/s |
| `cluster_slot_hash/hash_slot_13b` | 13.7 ns | 13.6 ns … 13.9 ns | 72.072 Melem/s |
| `cluster_slot_hash/hash_slot_hash_tagged` | 12.3 ns | 12.2 ns … 12.4 ns | 80.731 Melem/s |

### cmd_bitmap (9)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `cmd_bitmap/bitop_and_1k` | 1.17 µs | 1.16 µs … 1.17 µs |  |
| `cmd_bitmap/bitop_or_1k` | 1.06 µs | 1.06 µs … 1.06 µs |  |
| `cmd_bitmap/bitcount_full` | 675.7 ns | 673.7 ns … 678.4 ns |  |
| `cmd_bitmap/bitfield_set` | 237.6 ns | 235.4 ns … 239.9 ns |  |
| `cmd_bitmap/bitcount_range` | 200.6 ns | 199.3 ns … 202.0 ns |  |
| `cmd_bitmap/bitfield_get` | 112.5 ns | 111.5 ns … 113.4 ns |  |
| `cmd_bitmap/setbit` | 36.4 ns | 36.2 ns … 36.7 ns |  |
| `cmd_bitmap/bitpos_0` | 31.2 ns | 31.0 ns … 31.5 ns |  |
| `cmd_bitmap/getbit` | 31.0 ns | 30.9 ns … 31.2 ns |  |

### cmd_connection (13)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `cmd_connection/info` | 27.95 µs | 27.66 µs … 28.20 µs |  |
| `cmd_connection/time` | 69.9 ns | 69.3 ns … 70.6 ns |  |
| `cmd_connection/hello` | 37.1 ns | 36.8 ns … 37.4 ns |  |
| `cmd_connection/object_encoding` | 36.1 ns | 35.9 ns … 36.5 ns |  |
| `cmd_connection/dbsize` | 28.1 ns | 28.0 ns … 28.2 ns |  |
| `cmd_connection/type_hit` | 25.2 ns | 25.0 ns … 25.4 ns |  |
| `cmd_connection/type_miss` | 23.9 ns | 23.7 ns … 24.2 ns |  |
| `cmd_connection/echo_32b` | 21.4 ns | 21.3 ns … 21.5 ns |  |
| `cmd_connection/reset` | 21.2 ns | 21.1 ns … 21.3 ns |  |
| `cmd_connection/command_count` | 20.2 ns | 20.0 ns … 20.3 ns |  |
| `cmd_connection/select` | 19.4 ns | 19.3 ns … 19.5 ns |  |
| `cmd_connection/ping` | 19.1 ns | 19.1 ns … 19.2 ns |  |
| `cmd_connection/auth_no_acl` | 18.6 ns | 18.5 ns … 18.7 ns |  |

### cmd_geo (8)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `cmd_geo/geosearchstore` | 24.97 µs | 24.75 µs … 25.20 µs |  |
| `cmd_geo/geosearch_member_10` | 24.62 µs | 24.52 µs … 24.72 µs |  |
| `cmd_geo/geosearch_fromlonlat_10` | 24.57 µs | 24.24 µs … 25.13 µs |  |
| `cmd_geo/geopos` | 502.8 ns | 500.3 ns … 505.1 ns |  |
| `cmd_geo/geodist` | 258.2 ns | 256.5 ns … 259.8 ns |  |
| `cmd_geo/geoadd_update` | 88.4 ns | 88.1 ns … 88.8 ns |  |
| `cmd_geo/geoadd_new` | 84.4 ns | 84.0 ns … 84.8 ns |  |
| `cmd_geo/geohash` | 70.2 ns | 69.6 ns … 70.8 ns |  |

### cmd_hash (19)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `cmd_hash/hvals_64` | 1.95 µs | 1.93 µs … 1.97 µs |  |
| `cmd_hash/hkeys_64` | 1.95 µs | 1.93 µs … 1.97 µs |  |
| `cmd_hash/hscan_100` | 826.5 ns | 817.1 ns … 836.1 ns |  |
| `cmd_hash/hincrbyfloat` | 674.9 ns | 667.6 ns … 682.9 ns |  |
| `cmd_hash/hgetall_64` | 527.0 ns | 524.1 ns … 531.1 ns |  |
| `cmd_hash/hmset_8` | 351.0 ns | 349.3 ns … 352.8 ns |  |
| `cmd_hash/hrandfield_8_withvalues` | 333.6 ns | 330.2 ns … 337.7 ns |  |
| `cmd_hash/hrandfield_1` | 284.7 ns | 282.7 ns … 286.7 ns |  |
| `cmd_hash/hmget_8` | 266.4 ns | 263.6 ns … 269.4 ns |  |
| `cmd_hash/hincrby` | 100.1 ns | 99.1 ns … 101.1 ns |  |
| `cmd_hash/hget` | 84.4 ns | 83.4 ns … 85.7 ns |  |
| `cmd_hash/hsetnx_new` | 63.2 ns | 62.7 ns … 63.7 ns |  |
| `cmd_hash/hset_overwrite` | 63.1 ns | 62.6 ns … 63.5 ns |  |
| `cmd_hash/hset_new_field` | 63.0 ns | 62.3 ns … 64.0 ns |  |
| `cmd_hash/hsetnx_fail` | 60.6 ns | 60.0 ns … 61.3 ns |  |
| `cmd_hash/hdel` | 56.7 ns | 56.0 ns … 57.4 ns |  |
| `cmd_hash/hexists` | 54.2 ns | 53.7 ns … 54.8 ns |  |
| `cmd_hash/hget_miss` | 52.8 ns | 52.1 ns … 53.5 ns |  |
| `cmd_hash/hlen` | 29.8 ns | 29.6 ns … 29.9 ns |  |

### cmd_hll (5)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `cmd_hll/pfcount_4` | 40.50 µs | 39.99 µs … 41.03 µs |  |
| `cmd_hll/pfmerge` | 14.22 µs | 14.15 µs … 14.33 µs |  |
| `cmd_hll/pfcount_1` | 11.04 µs | 10.98 µs … 11.10 µs |  |
| `cmd_hll/pfadd_1` | 75.8 ns | 74.9 ns … 77.1 ns |  |
| `cmd_hll/pfadd_dup` | 34.1 ns | 33.9 ns … 34.5 ns |  |

### cmd_json (22)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `cmd_json/json_nummultby` | 1.24 µs | 1.23 µs … 1.25 µs |  |
| `cmd_json/json_numincrby` | 1.23 µs | 1.22 µs … 1.25 µs |  |
| `cmd_json/json_strappend` | 1.15 µs | 1.14 µs … 1.16 µs |  |
| `cmd_json/json_toggle` | 1.03 µs | 1.02 µs … 1.04 µs |  |
| `cmd_json/json_arrtrim` | 917.3 ns | 914.3 ns … 920.0 ns |  |
| `cmd_json/json_clear` | 831.6 ns | 827.0 ns … 836.0 ns |  |
| `cmd_json/json_get_path` | 725.5 ns | 721.7 ns … 729.9 ns |  |
| `cmd_json/json_objkeys` | 658.4 ns | 656.1 ns … 660.7 ns |  |
| `cmd_json/json_strlen` | 591.5 ns | 585.3 ns … 601.5 ns |  |
| `cmd_json/json_arrlen` | 579.1 ns | 574.8 ns … 583.5 ns |  |
| `cmd_json/json_type` | 573.2 ns | 571.1 ns … 575.5 ns |  |
| `cmd_json/json_get_array_path` | 572.3 ns | 570.6 ns … 574.4 ns |  |
| `cmd_json/json_objlen` | 566.2 ns | 565.3 ns … 567.2 ns |  |
| `cmd_json/json_arrpop` | 533.0 ns | 529.9 ns … 536.8 ns |  |
| `cmd_json/json_forget_path` | 477.5 ns | 476.1 ns … 479.4 ns |  |
| `cmd_json/json_del_path` | 475.4 ns | 473.1 ns … 477.6 ns |  |
| `cmd_json/json_set_root` | 56.9 ns | 56.8 ns … 57.1 ns |  |
| `cmd_json/json_get_root` | 39.9 ns | 39.6 ns … 40.2 ns |  |
| `cmd_json/json_arrinsert` | 37.3 ns | 37.1 ns … 37.5 ns |  |
| `cmd_json/json_resp` | 36.9 ns | 36.7 ns … 37.1 ns |  |
| `cmd_json/json_arrappend` | 35.9 ns | 35.7 ns … 36.2 ns |  |
| `cmd_json/json_arrindex` | 30.9 ns | 30.3 ns … 31.6 ns |  |

### cmd_keys (21)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `cmd_keys/keys_prefix_star` | 15.384 ms | 14.857 ms … 16.019 ms |  |
| `cmd_keys/keys_prefix_narrow` | 15.186 ms | 14.621 ms … 15.900 ms |  |
| `cmd_keys/scan_100` | 186.38 µs | 184.92 µs … 187.99 µs |  |
| `cmd_keys/scan_match_100` | 184.99 µs | 183.57 µs … 186.76 µs |  |
| `cmd_keys/randomkey` | 1.09 µs | 1.01 µs … 1.16 µs |  |
| `cmd_keys/del_10` | 163.7 ns | 161.5 ns … 166.0 ns |  |
| `cmd_keys/exists_5` | 126.6 ns | 125.1 ns … 128.2 ns |  |
| `cmd_keys/renamenx` | 110.0 ns | 105.7 ns … 116.7 ns |  |
| `cmd_keys/copy` | 69.5 ns | 68.8 ns … 70.1 ns |  |
| `cmd_keys/pexpire` | 56.0 ns | 55.3 ns … 56.8 ns |  |
| `cmd_keys/expire` | 53.9 ns | 53.5 ns … 54.4 ns |  |
| `cmd_keys/expireat` | 31.7 ns | 31.6 ns … 31.9 ns |  |
| `cmd_keys/persist` | 28.9 ns | 28.5 ns … 29.4 ns |  |
| `cmd_keys/rename` | 27.9 ns | 27.7 ns … 28.2 ns |  |
| `cmd_keys/expiretime` | 27.2 ns | 26.8 ns … 27.5 ns |  |
| `cmd_keys/pttl` | 27.0 ns | 26.8 ns … 27.3 ns |  |
| `cmd_keys/exists_1` | 26.1 ns | 25.9 ns … 26.3 ns |  |
| `cmd_keys/unlink_1` | 26.1 ns | 25.9 ns … 26.4 ns |  |
| `cmd_keys/touch_1` | 25.8 ns | 25.6 ns … 26.0 ns |  |
| `cmd_keys/ttl` | 20.4 ns | 20.3 ns … 20.6 ns |  |
| `cmd_keys/del_1` | 18.6 ns | 18.4 ns … 18.7 ns |  |

### cmd_list (17)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `cmd_list/lrange_all_1000` | 4.25 µs | 4.21 µs … 4.30 µs |  |
| `cmd_list/linsert` | 4.16 µs | 3.71 µs … 4.53 µs |  |
| `cmd_list/lset_mid` | 3.99 µs | 3.92 µs … 4.09 µs |  |
| `cmd_list/lpos` | 1.87 µs | 1.86 µs … 1.89 µs |  |
| `cmd_list/lrange_100` | 439.9 ns | 436.5 ns … 443.9 ns |  |
| `cmd_list/lpush_10` | 217.6 ns | 215.1 ns … 220.3 ns |  |
| `cmd_list/rpush_10` | 191.3 ns | 189.2 ns … 193.1 ns |  |
| `cmd_list/ltrim_500` | 51.2 ns | 48.6 ns … 55.1 ns |  |
| `cmd_list/lindex_mid` | 51.2 ns | 51.0 ns … 51.5 ns |  |
| `cmd_list/lpush_1` | 48.3 ns | 47.9 ns … 48.7 ns |  |
| `cmd_list/rpush_1` | 43.8 ns | 43.4 ns … 44.2 ns |  |
| `cmd_list/lmove` | 37.7 ns | 37.5 ns … 37.9 ns |  |
| `cmd_list/rpoplpush` | 35.9 ns | 35.4 ns … 36.3 ns |  |
| `cmd_list/lpop_1` | 33.9 ns | 33.5 ns … 34.2 ns |  |
| `cmd_list/rpop_1` | 32.6 ns | 32.4 ns … 32.9 ns |  |
| `cmd_list/lrem_1` | 31.2 ns | 30.9 ns … 31.6 ns |  |
| `cmd_list/llen_1000` | 30.9 ns | 30.8 ns … 31.2 ns |  |

### cmd_set (19)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `cmd_set/sunionstore` | 34.96 µs | 34.77 µs … 35.18 µs |  |
| `cmd_set/sunion_256` | 17.55 µs | 17.45 µs … 17.69 µs |  |
| `cmd_set/smembers_256` | 1.46 µs | 1.44 µs … 1.48 µs |  |
| `cmd_set/sadd_10` | 334.2 ns | 332.0 ns … 336.9 ns |  |
| `cmd_set/smismember_8` | 149.4 ns | 147.5 ns … 151.4 ns |  |
| `cmd_set/sdiffstore` | 88.6 ns | 88.1 ns … 89.2 ns |  |
| `cmd_set/sinterstore` | 88.3 ns | 87.5 ns … 89.0 ns |  |
| `cmd_set/sadd_1_existing` | 56.7 ns | 56.4 ns … 56.9 ns |  |
| `cmd_set/sadd_1_new` | 53.6 ns | 53.3 ns … 53.9 ns |  |
| `cmd_set/sintercard` | 43.2 ns | 43.0 ns … 43.5 ns |  |
| `cmd_set/sscan_100` | 42.8 ns | 42.4 ns … 43.2 ns |  |
| `cmd_set/sinter_256` | 40.0 ns | 39.8 ns … 40.2 ns |  |
| `cmd_set/spop_1` | 39.6 ns | 39.2 ns … 39.9 ns |  |
| `cmd_set/sismember` | 39.3 ns | 38.9 ns … 39.7 ns |  |
| `cmd_set/sdiff_256` | 37.1 ns | 36.8 ns … 37.3 ns |  |
| `cmd_set/srandmember_5` | 36.0 ns | 35.7 ns … 36.2 ns |  |
| `cmd_set/srem_1` | 34.5 ns | 34.1 ns … 35.0 ns |  |
| `cmd_set/scard` | 28.4 ns | 28.2 ns … 28.6 ns |  |
| `cmd_set/smove` | 28.3 ns | 28.2 ns … 28.5 ns |  |

### cmd_stream (16)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `cmd_stream/xautoclaim_100` | 101.25 µs | 100.62 µs … 101.97 µs |  |
| `cmd_stream/xread_4_streams` | 61.41 µs | 61.12 µs … 61.73 µs |  |
| `cmd_stream/xread_1_stream` | 15.56 µs | 15.50 µs … 15.62 µs |  |
| `cmd_stream/xrange_100` | 15.54 µs | 15.43 µs … 15.64 µs |  |
| `cmd_stream/xrevrange_100` | 15.06 µs | 14.97 µs … 15.16 µs |  |
| `cmd_stream/xpending_100` | 7.94 µs | 7.87 µs … 8.03 µs |  |
| `cmd_stream/xinfo_stream` | 1.06 µs | 1.05 µs … 1.06 µs |  |
| `cmd_stream/xreadgroup_100` | 964.2 ns | 956.0 ns … 976.7 ns |  |
| `cmd_stream/xadd_trim_maxlen` | 888.7 ns | 884.5 ns … 892.9 ns |  |
| `cmd_stream/xdel_1` | 804.7 ns | 800.9 ns … 808.0 ns |  |
| `cmd_stream/xtrim_maxlen` | 719.0 ns | 714.4 ns … 723.2 ns |  |
| `cmd_stream/xinfo_groups` | 347.9 ns | 346.5 ns … 349.7 ns |  |
| `cmd_stream/xadd_auto_id` | 165.4 ns | 164.1 ns … 167.1 ns |  |
| `cmd_stream/xgroup_create` | 58.8 ns | 58.6 ns … 59.1 ns |  |
| `cmd_stream/xadd_explicit_id` | 58.2 ns | 57.8 ns … 58.5 ns |  |
| `cmd_stream/xlen` | 29.5 ns | 29.4 ns … 29.7 ns |  |

### cmd_string (26)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `cmd_string/lcs` | 843.9 ns | 839.2 ns … 849.2 ns |  |
| `cmd_string/incrbyfloat` | 799.1 ns | 790.5 ns … 807.3 ns |  |
| `cmd_string/mset_10` | 647.6 ns | 633.0 ns … 668.2 ns |  |
| `cmd_string/append` | 541.0 ns | 479.0 ns … 584.0 ns |  |
| `cmd_string/mget_10` | 223.6 ns | 220.9 ns … 226.8 ns |  |
| `cmd_string/psetex` | 110.1 ns | 109.6 ns … 110.5 ns |  |
| `cmd_string/setex` | 109.0 ns | 108.7 ns … 109.5 ns |  |
| `cmd_string/getex` | 101.7 ns | 101.0 ns … 102.4 ns |  |
| `cmd_string/set_px` | 74.9 ns | 74.4 ns … 75.5 ns |  |
| `cmd_string/set_ex` | 73.7 ns | 73.2 ns … 74.2 ns |  |
| `cmd_string/incrby_10` | 59.8 ns | 59.4 ns … 60.2 ns |  |
| `cmd_string/setrange` | 57.1 ns | 56.7 ns … 57.6 ns |  |
| `cmd_string/incr` | 55.1 ns | 54.7 ns … 55.5 ns |  |
| `cmd_string/decr` | 55.0 ns | 54.3 ns … 56.0 ns |  |
| `cmd_string/getset` | 53.3 ns | 52.9 ns … 53.6 ns |  |
| `cmd_string/setnx_fresh` | 50.7 ns | 50.2 ns … 51.1 ns |  |
| `cmd_string/set_get_flag` | 49.2 ns | 48.8 ns … 49.8 ns |  |
| `cmd_string/set_xx_hit` | 47.2 ns | 46.6 ns … 47.9 ns |  |
| `cmd_string/set_overwrite` | 43.2 ns | 42.9 ns … 43.6 ns |  |
| `cmd_string/set_nx_fail` | 38.7 ns | 38.3 ns … 39.1 ns |  |
| `cmd_string/getrange` | 34.5 ns | 34.0 ns … 35.1 ns |  |
| `cmd_string/substr` | 34.1 ns | 33.7 ns … 34.5 ns |  |
| `cmd_string/strlen` | 29.7 ns | 29.4 ns … 30.0 ns |  |
| `cmd_string/getdel` | 28.3 ns | 27.9 ns … 28.7 ns |  |
| `cmd_string/get_hit` | 21.6 ns | 21.4 ns … 21.7 ns |  |
| `cmd_string/get_miss` | 18.8 ns | 18.7 ns … 18.9 ns |  |

### cmd_tx_ft (12)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `cmd_tx_ft/ft_aggregate_star` | 1.509 ms | 1.498 ms … 1.522 ms |  |
| `cmd_tx_ft/ft_search_text` | 25.34 µs | 25.15 µs … 25.58 µs |  |
| `cmd_tx_ft/ft_search_numeric_range` | 1.42 µs | 1.41 µs … 1.43 µs |  |
| `cmd_tx_ft/ft_search_all_limit20` | 612.4 ns | 608.6 ns … 617.0 ns |  |
| `cmd_tx_ft/ft_info` | 446.7 ns | 445.2 ns … 448.4 ns |  |
| `cmd_tx_ft/ft_search_tag_filter` | 323.6 ns | 321.9 ns … 325.9 ns |  |
| `cmd_tx_ft/ft_create_drop` | 143.6 ns | 143.2 ns … 143.9 ns |  |
| `cmd_tx_ft/watch_unwatch` | 39.0 ns | 38.9 ns … 39.1 ns |  |
| `cmd_tx_ft/ft_aliaslist` | 38.0 ns | 37.9 ns … 38.1 ns |  |
| `cmd_tx_ft/discard` | 36.2 ns | 36.0 ns … 36.3 ns |  |
| `cmd_tx_ft/ft_module_list` | 27.4 ns | 27.4 ns … 27.5 ns |  |
| `cmd_tx_ft/multi` | 18.1 ns | 18.1 ns … 18.2 ns |  |

### cmd_zset (25)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `cmd_zset/zunion_2x256` | 66.56 µs | 65.85 µs … 67.23 µs |  |
| `cmd_zset/zunionstore` | 58.47 µs | 58.21 µs … 58.76 µs |  |
| `cmd_zset/zrangestore_100` | 17.91 µs | 17.82 µs … 18.01 µs |  |
| `cmd_zset/zrangebylex_50` | 3.10 µs | 3.07 µs … 3.14 µs |  |
| `cmd_zset/zrevrange_100` | 2.79 µs | 2.76 µs … 2.81 µs |  |
| `cmd_zset/zinterstore` | 1.82 µs | 1.80 µs … 1.85 µs |  |
| `cmd_zset/zrangebyscore_50` | 1.43 µs | 1.42 µs … 1.44 µs |  |
| `cmd_zset/zinter_2x256` | 1.42 µs | 1.40 µs … 1.44 µs |  |
| `cmd_zset/zmscore_8` | 1.36 µs | 1.35 µs … 1.37 µs |  |
| `cmd_zset/zrange_100` | 484.1 ns | 482.9 ns … 485.6 ns |  |
| `cmd_zset/zincrby` | 274.0 ns | 268.6 ns … 279.1 ns |  |
| `cmd_zset/zscore` | 193.5 ns | 192.5 ns … 194.6 ns |  |
| `cmd_zset/zdiffstore` | 86.0 ns | 85.5 ns … 86.5 ns |  |
| `cmd_zset/zcount` | 84.1 ns | 83.7 ns … 84.4 ns |  |
| `cmd_zset/zrevrank` | 69.0 ns | 68.5 ns … 69.7 ns |  |
| `cmd_zset/zadd_update` | 68.8 ns | 68.4 ns … 69.3 ns |  |
| `cmd_zset/zadd_new` | 68.5 ns | 67.6 ns … 69.8 ns |  |
| `cmd_zset/zrank` | 67.0 ns | 66.7 ns … 67.3 ns |  |
| `cmd_zset/zdiff_2x256` | 49.6 ns | 49.1 ns … 49.9 ns |  |
| `cmd_zset/zpopmin_1` | 42.3 ns | 41.9 ns … 42.8 ns |  |
| `cmd_zset/zpopmax_1` | 41.7 ns | 41.3 ns … 42.2 ns |  |
| `cmd_zset/zscan_100` | 40.4 ns | 40.1 ns … 40.7 ns |  |
| `cmd_zset/zrandmember_5` | 37.1 ns | 36.9 ns … 37.4 ns |  |
| `cmd_zset/zrem` | 35.9 ns | 35.7 ns … 36.1 ns |  |
| `cmd_zset/zcard` | 28.1 ns | 27.9 ns … 28.2 ns |  |

### distance (6)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `distance/l2_f32/1536` | 64.3 ns | 64.0 ns … 64.6 ns | 177.13 GiB/s |
| `distance/dot_f32/1536` | 64.0 ns | 63.9 ns … 64.2 ns | 178.37 GiB/s |
| `distance/l2_f32/768` | 35.9 ns | 35.8 ns … 36.1 ns | 158.48 GiB/s |
| `distance/dot_f32/768` | 33.9 ns | 33.8 ns … 34.1 ns | 168.04 GiB/s |
| `distance/l2_f32/128` | 9.6 ns | 9.6 ns … 9.7 ns | 98.774 GiB/s |
| `distance/dot_f32/128` | 9.3 ns | 9.2 ns … 9.3 ns | 102.52 GiB/s |

### frame_codec (6)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `frame_codec/decode/65536` | 28.56 µs | 28.46 µs … 28.68 µs | 2.1285 GiB/s |
| `frame_codec/encode/65536` | 28.13 µs | 28.06 µs … 28.19 µs | 2.1649 GiB/s |
| `frame_codec/decode/4096` | 1.77 µs | 1.76 µs … 1.77 µs | 2.1518 GiB/s |
| `frame_codec/encode/4096` | 1.74 µs | 1.73 µs … 1.75 µs | 2.1809 GiB/s |
| `frame_codec/encode/64` | 33.8 ns | 33.6 ns … 33.9 ns | 1.7574 GiB/s |
| `frame_codec/decode/64` | 28.9 ns | 28.8 ns … 29.1 ns | 2.0518 GiB/s |

### hash_set_inner (14)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `hash_set_inner/set_from_strings_256` | 18.03 µs | 17.84 µs … 18.24 µs | 54.832 Kelem/s |
| `hash_set_inner/hash_insert_new_grow` | 6.24 µs | 6.19 µs … 6.29 µs | 159.02 Kelem/s |
| `hash_set_inner/set_insert_existing` | 756.7 ns | 671.1 ns … 845.9 ns | 1.1822 Melem/s |
| `hash_set_inner/set_remove` | 605.2 ns | 564.2 ns … 645.0 ns | 1.5503 Melem/s |
| `hash_set_inner/set_iter_256` | 395.0 ns | 392.1 ns … 398.8 ns | 2.5073 Melem/s |
| `hash_set_inner/hash_remove` | 327.5 ns | 304.0 ns … 351.8 ns | 2.8429 Melem/s |
| `hash_set_inner/hash_insert_existing` | 220.7 ns | 219.5 ns … 222.1 ns | 4.5025 Melem/s |
| `hash_set_inner/hash_insert_small_existing` | 215.8 ns | 185.8 ns … 244.0 ns | 4.0988 Melem/s |
| `hash_set_inner/hash_iter_64` | 63.2 ns | 62.9 ns … 63.5 ns | 15.758 Melem/s |
| `hash_set_inner/set_contains` | 53.8 ns | 53.4 ns … 54.2 ns | 18.434 Melem/s |
| `hash_set_inner/hash_get` | 48.1 ns | 47.7 ns … 48.7 ns | 20.550 Melem/s |
| `hash_set_inner/hash_contains` | 20.9 ns | 20.8 ns … 21.0 ns | 47.687 Melem/s |
| `hash_set_inner/hash_keys_alloc` | 20.6 ns | 20.5 ns … 20.8 ns | 48.108 Melem/s |
| `hash_set_inner/hash_len` | 0.4 ns | 0.4 ns … 0.4 ns | 2.3000 Gelem/s |

### hnsw (5)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `hnsw/build_20k_128d` | 136.440 ms | 134.300 ms … 138.160 ms |  |
| `hnsw/flat_50k_128d_k10` | 437.34 µs | 429.76 µs … 449.41 µs |  |
| `hnsw/search_50k_128d_k10/256` | 100.91 µs | 100.09 µs … 102.01 µs |  |
| `hnsw/search_50k_128d_k10/64` | 39.38 µs | 38.24 µs … 40.16 µs |  |
| `hnsw/search_50k_128d_k10/10` | 10.94 µs | 10.65 µs … 11.22 µs |  |

### json_value (10)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `json_value/parse_1kb_doc` | 528.2 ns | 525.7 ns … 530.7 ns | 242.58 MiB/s |
| `json_value/to_resp_string_root` | 374.3 ns | 373.4 ns … 375.4 ns | 2.6640 Melem/s |
| `json_value/del_path` | 153.7 ns | 139.1 ns … 168.8 ns | 5.9243 Melem/s |
| `json_value/set_path_scalar` | 139.6 ns | 135.1 ns … 143.2 ns | 6.9841 Melem/s |
| `json_value/to_resp_string_obj` | 129.3 ns | 128.5 ns … 130.4 ns | 7.6659 Melem/s |
| `json_value/get_path_mut` | 111.3 ns | 106.3 ns … 115.6 ns | 8.6526 Melem/s |
| `json_value/get_path_deep` | 21.6 ns | 21.5 ns … 21.8 ns | 45.976 Melem/s |
| `json_value/get_path_array` | 6.3 ns | 6.2 ns … 6.3 ns | 157.97 Melem/s |
| `json_value/get_path_user` | 6.1 ns | 6.0 ns … 6.1 ns | 163.27 Melem/s |
| `json_value/type_name` | 4.5 ns | 4.5 ns … 4.5 ns | 219.90 Melem/s |

### keyspace (2)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `keyspace/get_hit_200k` | 89.8 ns | 87.5 ns … 92.3 ns |  |
| `keyspace/set_overwrite_200k` | 85.5 ns | 82.2 ns … 89.3 ns |  |

### list_value (18)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `list_value/from_strs_1000` | 11.57 µs | 11.52 µs … 11.63 µs | 85.973 Melem/s |
| `list_value/remove_matching_1` | 5.66 µs | 5.31 µs … 5.95 µs | 168.18 Kelem/s |
| `list_value/insert_mid` | 4.93 µs | 4.74 µs … 5.12 µs | 195.39 Kelem/s |
| `list_value/set_mid` | 4.50 µs | 4.34 µs … 4.67 µs | 213.99 Kelem/s |
| `list_value/iter_full_1000` | 2.33 µs | 2.32 µs … 2.34 µs | 426.48 Melem/s |
| `list_value/pop_back_10` | 1.31 µs | 1.05 µs … 1.53 µs | 652.38 Kelem/s |
| `list_value/pop_front_10` | 1.11 µs | 939.7 ns … 1.28 µs | 780.75 Kelem/s |
| `list_value/pop_front_with_10` | 995.7 ns | 892.4 ns … 1.08 µs | 924.36 Kelem/s |
| `list_value/shrink_to_fit_1000` | 876.2 ns | 779.2 ns … 961.6 ns | 1.0400 Melem/s |
| `list_value/push_front` | 810.2 ns | 724.5 ns … 893.0 ns | 1.1199 Melem/s |
| `list_value/push_back` | 809.6 ns | 696.5 ns … 914.9 ns | 1.0931 Melem/s |
| `list_value/trim_to_500` | 805.0 ns | 716.9 ns … 887.2 ns | 1.1272 Melem/s |
| `list_value/position` | 594.1 ns | 590.0 ns … 598.6 ns | 1.6705 Gelem/s |
| `list_value/clone_1000` | 227.5 ns | 226.1 ns … 229.5 ns | 4.3574 Gelem/s |
| `list_value/range_100` | 186.8 ns | 185.2 ns … 189.2 ns | 5.2845 Gelem/s |
| `list_value/get_mid` | 9.2 ns | 9.1 ns … 9.2 ns | 108.79 Gelem/s |
| `list_value/memory_bytes_1000` | 2.8 ns | 2.8 ns … 2.8 ns | 354.63 Gelem/s |
| `list_value/len` | 0.4 ns | 0.4 ns … 0.4 ns | 2299.1 Gelem/s |

### map_key_ebr (10)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `map_key_ebr/ebr_force_collect_quiescent` | 37.76 µs | 37.61 µs … 37.91 µs | 26.375 Kelem/s |
| `map_key_ebr/compact_key_from_str_heap` | 14.7 ns | 14.6 ns … 14.7 ns | 67.915 Melem/s |
| `map_key_ebr/compact_key_from_str_inline` | 2.3 ns | 2.3 ns … 2.3 ns | 440.05 Melem/s |
| `map_key_ebr/ebr_nested_pin` | 1.9 ns | 1.8 ns … 1.9 ns | 533.67 Melem/s |
| `map_key_ebr/ebr_pin_drop` | 1.6 ns | 1.6 ns … 1.6 ns | 622.68 Melem/s |
| `map_key_ebr/compact_key_eq_str_heap` | 1.4 ns | 1.4 ns … 1.4 ns | 722.43 Melem/s |
| `map_key_ebr/compact_key_eq_bytes_inline` | 1.1 ns | 1.1 ns … 1.1 ns | 913.96 Melem/s |
| `map_key_ebr/compact_key_eq_str_inline` | 1.1 ns | 1.1 ns … 1.1 ns | 922.39 Melem/s |
| `map_key_ebr/compact_key_as_str_heap` | 0.9 ns | 0.9 ns … 0.9 ns | 1.1433 Gelem/s |
| `map_key_ebr/compact_key_as_str_inline` | 0.9 ns | 0.9 ns … 0.9 ns | 1.1534 Gelem/s |

### map_read (9)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `map_read/contains_key_hit` | 32.6 ns | 32.0 ns … 33.2 ns | 30.102 Melem/s |
| `map_read/update_with_hint_inplace` | 32.1 ns | 31.3 ns … 33.1 ns | 30.189 Melem/s |
| `map_read/get_hit_u64` | 31.7 ns | 31.2 ns … 32.3 ns | 30.974 Melem/s |
| `map_read/with_entry_hit` | 27.6 ns | 26.1 ns … 29.4 ns | 34.029 Melem/s |
| `map_read/get_ref_hit` | 26.1 ns | 25.5 ns … 26.6 ns | 37.552 Melem/s |
| `map_read/probe_entry_fast_hit` | 15.6 ns | 15.4 ns … 15.8 ns | 63.354 Melem/s |
| `map_read/get_miss` | 7.1 ns | 7.1 ns … 7.2 ns | 139.86 Melem/s |
| `map_read/locate_key` | 5.8 ns | 5.8 ns … 5.9 ns | 170.81 Melem/s |
| `map_read/contains_key_miss` | 5.0 ns | 4.9 ns … 5.0 ns | 199.64 Melem/s |

### map_scan (12)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `map_scan/keys_full_alloc` | 2.523 ms | 2.512 ms … 2.536 ms | 25.846 Melem/s |
| `map_scan/for_each_full` | 1.269 ms | 1.261 ms … 1.278 ms | 51.277 Melem/s |
| `map_scan/for_each_shard_range_half` | 635.92 µs | 633.45 µs … 639.62 µs | 102.46 Melem/s |
| `map_scan/retain_true_scan` | 577.72 µs | 572.91 µs … 582.15 µs | 112.58 Melem/s |
| `map_scan/snapshot_shard_0` | 69.29 µs | 68.71 µs … 70.13 µs | 934.47 Melem/s |
| `map_scan/retain_shard_0_true` | 65.00 µs | 64.57 µs … 65.47 µs | 1.0011 Gelem/s |
| `map_scan/expire_shard_0_none` | 58.38 µs | 57.99 µs … 58.76 µs | 1.1153 Gelem/s |
| `map_scan/compact_shard_0` | 12.03 µs | 11.92 µs … 12.16 µs | 5.3882 Gelem/s |
| `map_scan/defragment_shard_0_budget_1024` | 5.74 µs | 5.72 µs … 5.78 µs | 11.347 Gelem/s |
| `map_scan/shard_layout_check` | 5.4 ns | 5.3 ns … 5.4 ns | 12180 Gelem/s |
| `map_scan/peek_slot_0` | 2.6 ns | 2.6 ns … 2.7 ns | 24664 Gelem/s |
| `map_scan/peek_slot_with_0` | 2.4 ns | 2.4 ns … 2.4 ns | 27490 Gelem/s |

### map_write (12)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `map_write/insert_str_new` | 2.235 ms | 2.203 ms … 2.265 ms | 441.49 elem/s |
| `map_write/insert_string_new` | 2.216 ms | 2.195 ms … 2.239 ms | 446.57 elem/s |
| `map_write/try_insert_new` | 2.204 ms | 2.184 ms … 2.224 ms | 449.62 elem/s |
| `map_write/insert_str_heap_key_new` | 952.88 µs | 945.76 µs … 962.17 µs | 1.0393 Kelem/s |
| `map_write/prefetch_batch_64` | 136.3 ns | 135.8 ns … 137.0 ns | 116.82 Melem/s |
| `map_write/pipeline_prefetch_write_16` | 112.2 ns | 111.6 ns … 112.7 ns | 141.93 Melem/s |
| `map_write/pipeline_prefetch_read_16` | 98.8 ns | 98.5 ns … 99.2 ns | 161.29 Melem/s |
| `map_write/insert_slot_fast_new` | 54.1 ns | 53.6 ns … 55.0 ns | 18.190 Melem/s |
| `map_write/set_str_hinted_overwrite` | 49.2 ns | 48.1 ns … 50.5 ns | 19.800 Melem/s |
| `map_write/set_str_overwrite_u64` | 45.8 ns | 44.4 ns … 47.6 ns | 21.007 Melem/s |
| `map_write/set_str_hinted_pinned_overwrite` | 39.6 ns | 38.5 ns … 41.3 ns | 24.191 Melem/s |
| `map_write/set_with_hint_overwrite` | 31.1 ns | 30.5 ns … 31.9 ns | 31.359 Melem/s |

### mutation_log_record_at (2)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `mutation_log_record_at/head` | 2.9 ns | 2.8 ns … 2.9 ns |  |
| `mutation_log_record_at/tail` | 2.8 ns | 2.8 ns … 2.8 ns |  |

### pubsub_frame (5)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `pubsub_frame/encode_message_1kb` | 104.6 ns | 104.3 ns … 104.8 ns | 9.0956 GiB/s |
| `pubsub_frame/encode_pmessage` | 74.5 ns | 74.0 ns … 75.1 ns | 213.14 Melem/s |
| `pubsub_frame/encode_message_16b` | 56.7 ns | 56.4 ns … 56.9 ns | 536.08 MiB/s |
| `pubsub_frame/encode_sub_reply` | 16.7 ns | 16.6 ns … 16.7 ns | 956.79 Melem/s |
| `pubsub_frame/encode_batch_16x16b` | 15.9 ns | 15.8 ns … 16.0 ns | 1.0019 Gelem/s |

### pubsub_registry (7)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `pubsub_registry/subscribe_unsubscribe_cycle` | 5.60 µs | 5.55 µs … 5.66 µs | 1.4146 Melem/s |
| `pubsub_registry/psubscribe_unsubscribe_cycle` | 5.19 µs | 5.15 µs … 5.23 µs | 1.5289 Melem/s |
| `pubsub_registry/publish_batch_8` | 904.9 ns | 900.6 ns … 909.3 ns | 8.7984 Melem/s |
| `pubsub_registry/publish_pmatch` | 134.1 ns | 131.7 ns … 136.3 ns | 58.672 Melem/s |
| `pubsub_registry/publish_2_subs` | 114.9 ns | 113.9 ns … 116.0 ns | 8.6222 Melem/s |
| `pubsub_registry/publish_1_sub` | 87.7 ns | 73.5 ns … 99.0 ns | 10.106 Melem/s |
| `pubsub_registry/publish_miss_channel` | 9.7 ns | 9.7 ns … 9.7 ns | 102.88 Melem/s |

### pubsub_slot (8)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `pubsub_slot/notifier_notify_drain` | 638.3 ns | 538.7 ns … 792.7 ns | 1.2616 Melem/s |
| `pubsub_slot/notifier_fanout_drain` | 414.9 ns | 413.0 ns … 416.9 ns | 2.3986 Melem/s |
| `pubsub_slot/slot_push_drain_1` | 107.3 ns | 41.7 ns … 210.7 ns | 4.7468 Melem/s |
| `pubsub_slot/notifier_local_sub_ops` | 89.5 ns | 89.1 ns … 90.0 ns | 11.117 Melem/s |
| `pubsub_slot/slot_push_drain_limit_1` | 21.8 ns | 21.7 ns … 22.0 ns | 45.533 Melem/s |
| `pubsub_slot/slot_push_16b` | 17.4 ns | 17.2 ns … 17.5 ns | 57.102 Melem/s |
| `pubsub_slot/slot_queue_len` | 1.3 ns | 1.3 ns … 1.3 ns | 747.95 Melem/s |
| `pubsub_slot/slot_has_pending` | 0.5 ns | 0.5 ns … 0.6 ns | 1.8176 Gelem/s |

### quicklist (14)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `quicklist/from_strs_1000` | 9.21 µs | 9.16 µs … 9.28 µs | 107.81 Melem/s |
| `quicklist/remove_matching_1` | 5.17 µs | 5.00 µs … 5.33 µs | 187.58 Kelem/s |
| `quicklist/insert_mid` | 4.97 µs | 4.80 µs … 5.16 µs | 193.85 Kelem/s |
| `quicklist/set_mid` | 4.34 µs | 4.25 µs … 4.42 µs | 226.30 Kelem/s |
| `quicklist/iter_full_1000` | 2.23 µs | 2.22 µs … 2.24 µs | 445.81 Melem/s |
| `quicklist/position` | 1.40 µs | 1.39 µs … 1.41 µs | 709.32 Melem/s |
| `quicklist/shrink_to_fit_1000` | 932.3 ns | 798.3 ns … 1.04 µs | 964.50 Kelem/s |
| `quicklist/push_back` | 913.0 ns | 786.8 ns … 1.01 µs | 991.35 Kelem/s |
| `quicklist/pop_back_10` | 889.5 ns | 778.0 ns … 994.1 ns | 1.0059 Melem/s |
| `quicklist/pop_front_10` | 854.4 ns | 734.3 ns … 985.2 ns | 1.0151 Melem/s |
| `quicklist/trim_to_500` | 794.1 ns | 684.8 ns … 883.6 ns | 1.1317 Melem/s |
| `quicklist/clone_1000` | 238.1 ns | 237.3 ns … 238.9 ns | 4.1853 Gelem/s |
| `quicklist/get_mid` | 9.2 ns | 9.2 ns … 9.3 ns | 107.90 Gelem/s |
| `quicklist/memory_bytes_1000` | 2.6 ns | 2.6 ns … 2.7 ns | 376.19 Gelem/s |

### resp3_encode (11)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `resp3_encode/write_double` | 51.9 ns | 51.3 ns … 52.5 ns | 19.045 Melem/s |
| `resp3_encode/write_hello_resp3` | 19.6 ns | 19.5 ns … 19.7 ns | 50.813 Melem/s |
| `resp3_encode/write_verbatim_string` | 9.9 ns | 9.9 ns … 10.0 ns | 100.28 Melem/s |
| `resp3_encode/write_push_header` | 3.2 ns | 3.2 ns … 3.3 ns | 306.67 Melem/s |
| `resp3_encode/write_set_header` | 3.2 ns | 3.2 ns … 3.2 ns | 308.48 Melem/s |
| `resp3_encode/write_map_header` | 3.2 ns | 3.2 ns … 3.2 ns | 308.36 Melem/s |
| `resp3_encode/write_attribute_header` | 3.2 ns | 3.2 ns … 3.2 ns | 308.81 Melem/s |
| `resp3_encode/write_big_number` | 2.8 ns | 2.8 ns … 2.8 ns | 356.21 Melem/s |
| `resp3_encode/write_integer_r3` | 1.1 ns | 1.1 ns … 1.1 ns | 916.73 Melem/s |
| `resp3_encode/write_null` | 1.1 ns | 1.1 ns … 1.1 ns | 918.86 Melem/s |
| `resp3_encode/write_boolean_r3` | 0.5 ns | 0.5 ns … 0.5 ns | 2.1283 Gelem/s |

### resp_encode (17)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `resp_encode/write_array_100x16b` | 281.3 ns | 279.1 ns … 283.9 ns | 352.26 Melem/s |
| `resp_encode/write_opt_array_100` | 224.8 ns | 221.1 ns … 230.0 ns | 434.76 Melem/s |
| `resp_encode/write_bulk_1kb` | 18.5 ns | 18.4 ns … 18.6 ns | 51.193 GiB/s |
| `resp_encode/write_bulk_bytes_1kb` | 18.4 ns | 18.3 ns … 18.5 ns | 51.643 GiB/s |
| `resp_encode/write_opt_bulk_some` | 10.0 ns | 10.0 ns … 10.1 ns | 99.257 Melem/s |
| `resp_encode/fast_parse_f64` | 7.7 ns | 7.7 ns … 7.8 ns | 128.95 Melem/s |
| `resp_encode/fast_parse_f64_bytes` | 7.6 ns | 7.5 ns … 7.6 ns | 131.22 Melem/s |
| `resp_encode/write_bulk_16b` | 2.7 ns | 2.7 ns … 2.7 ns | 5.5329 GiB/s |
| `resp_encode/write_opt_bulk_none` | 2.6 ns | 2.6 ns … 2.7 ns | 377.12 Melem/s |
| `resp_encode/write_err_32b` | 2.6 ns | 2.6 ns … 2.6 ns | 383.57 Melem/s |
| `resp_encode/write_array_header` | 2.6 ns | 2.6 ns … 2.6 ns | 38.407 Gelem/s |
| `resp_encode/write_wrong_args` | 2.2 ns | 2.2 ns … 2.2 ns | 45.813 Gelem/s |
| `resp_encode/write_i64` | 2.2 ns | 2.2 ns … 2.2 ns | 462.89 Melem/s |
| `resp_encode/write_usize` | 1.1 ns | 1.1 ns … 1.1 ns | 914.13 Melem/s |
| `resp_encode/write_ok` | 1.1 ns | 1.1 ns … 1.1 ns | 920.14 Melem/s |
| `resp_encode/write_integer` | 1.1 ns | 1.1 ns … 1.1 ns | 925.65 Melem/s |
| `resp_encode/write_boolean` | 0.5 ns | 0.5 ns … 0.5 ns | 2.1690 Gelem/s |

### resp_parse (8)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `resp_parse/pipeline_128_chunked_16b` | 5.66 µs | 5.63 µs … 5.69 µs | 1.0093 GiB/s |
| `resp_parse/single_set` | 3.71 µs | 3.61 µs … 3.79 µs | 263.84 Kelem/s |
| `resp_parse/hset_64_fields` | 2.87 µs | 2.59 µs … 3.10 µs | 322.06 Kelem/s |
| `resp_parse/pipeline_128_set` | 879.2 ns | 861.7 ns … 896.0 ns | 142.85 Melem/s |
| `resp_parse/pipeline_128_set` | 864.4 ns | 837.0 ns … 892.7 ns | 6.4288 GiB/s |
| `resp_parse/pipeline_128_get` | 614.2 ns | 604.9 ns … 627.5 ns | 4.7760 GiB/s |
| `resp_parse/pipeline_64_set` | 434.5 ns | 431.7 ns … 436.8 ns | 6.5293 GiB/s |
| `resp_parse/pipeline_8_value_1kb` | 142.0 ns | 140.4 ns … 143.3 ns | 54.938 GiB/s |

### resp_util (1)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `resp_util/format_float` | 1.35 µs | 1.34 µs … 1.36 µs |  |

### routing_scope (5)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `routing_scope/ZRANGE` | 4.1 ns | 4.1 ns … 4.2 ns |  |
| `routing_scope/MSET` | 3.8 ns | 3.8 ns … 3.8 ns |  |
| `routing_scope/SET` | 3.0 ns | 3.0 ns … 3.0 ns |  |
| `routing_scope/GET` | 3.0 ns | 3.0 ns … 3.0 ns |  |
| `routing_scope/PING` | 2.7 ns | 2.7 ns … 2.8 ns |  |

### search_numeric (3)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `search_numeric/range_matches_method` | 2.7 ns | 2.7 ns … 2.7 ns | 366.37 Melem/s |
| `search_numeric/numeric_match_closed` | 2.7 ns | 2.7 ns … 2.7 ns | 367.97 Melem/s |
| `search_numeric/numeric_match_min_only` | 2.4 ns | 2.4 ns … 2.4 ns | 417.57 Melem/s |

### search_parse_query (8)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `search_parse_query/parse_conjunction` | 298.1 ns | 295.9 ns … 300.7 ns |  |
| `search_parse_query/parse_tag_multi` | 284.0 ns | 281.4 ns … 287.0 ns |  |
| `search_parse_query/parse_knn_placeholder` | 221.7 ns | 220.9 ns … 222.7 ns |  |
| `search_parse_query/parse_tag` | 166.8 ns | 164.8 ns … 169.1 ns |  |
| `search_parse_query/parse_text` | 150.6 ns | 149.3 ns … 152.1 ns |  |
| `search_parse_query/parse_numeric` | 125.6 ns | 124.9 ns … 126.2 ns |  |
| `search_parse_query/parse_numeric_open` | 122.0 ns | 120.7 ns … 124.0 ns |  |
| `search_parse_query/parse_all` | 9.2 ns | 9.2 ns … 9.3 ns |  |

### search_schema (6)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `search_schema/parse_field_defs_6` | 227.6 ns | 226.5 ns … 228.8 ns | 26.230 Melem/s |
| `search_schema/parse_field_defs_2` | 38.3 ns | 38.1 ns … 38.5 ns | 51.941 Melem/s |
| `search_schema/canonical_dtype` | 14.0 ns | 13.9 ns … 14.0 ns | 71.299 Melem/s |
| `search_schema/index_matches_key_miss` | 2.7 ns | 2.6 ns … 2.7 ns | 374.10 Melem/s |
| `search_schema/index_matches_key_hit` | 2.6 ns | 2.6 ns … 2.7 ns | 375.81 Melem/s |
| `search_schema/index_field_lookup` | 0.9 ns | 0.9 ns … 0.9 ns | 1.1182 Gelem/s |

### search_state_hooks (13)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `search_state_hooks/dirty_mark` | 8.06 µs | 8.02 µs … 8.10 µs | 123.50 Kelem/s |
| `search_state_hooks/dirty_drain_empty` | 241.7 ns | 240.8 ns … 242.9 ns | 4.1173 Melem/s |
| `search_state_hooks/dirty_mark_all` | 174.8 ns | 174.4 ns … 175.3 ns | 5.7041 Melem/s |
| `search_state_hooks/state_create_index` | 79.6 ns | 79.3 ns … 79.9 ns | 12.511 Melem/s |
| `search_state_hooks/cursor_create_put_read_del` | 58.1 ns | 57.7 ns … 58.5 ns | 17.084 Melem/s |
| `search_state_hooks/state_alias_add_del` | 49.4 ns | 49.2 ns … 49.6 ns | 20.173 Melem/s |
| `search_state_hooks/state_list_names` | 23.7 ns | 23.4 ns … 24.1 ns | 41.552 Melem/s |
| `search_state_hooks/state_with_def` | 10.9 ns | 10.9 ns … 10.9 ns | 91.438 Melem/s |
| `search_state_hooks/state_def_arc` | 8.2 ns | 8.1 ns … 8.2 ns | 121.54 Melem/s |
| `search_state_hooks/state_alias_list` | 8.1 ns | 8.1 ns … 8.1 ns | 122.71 Melem/s |
| `search_state_hooks/state_exists` | 5.9 ns | 5.8 ns … 5.9 ns | 170.01 Melem/s |
| `search_state_hooks/dirty_is_clean` | 0.5 ns | 0.5 ns … 0.5 ns | 1.9626 Gelem/s |
| `search_state_hooks/state_version` | 0.4 ns | 0.4 ns … 0.4 ns | 2.2820 Gelem/s |

### search_tokens (4)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `search_tokens/tokens_long_1kb` | 8.08 µs | 7.99 µs … 8.17 µs | 979.33 Kelem/s |
| `search_tokens/tokens_8_words` | 337.2 ns | 334.6 ns … 339.9 ns | 23.538 Melem/s |
| `search_tokens/query_term` | 19.3 ns | 19.1 ns … 19.7 ns | 407.09 Melem/s |
| `search_tokens/is_stopword` | 10.5 ns | 10.3 ns … 10.6 ns | 754.41 Melem/s |

### slot_scan (2)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `slot_scan/count_keys_in_slot` | 1.061 ms | 1.043 ms … 1.081 ms |  |
| `slot_scan/get_100_keys` | 1.047 ms | 1.032 ms … 1.063 ms |  |

### small_str (19)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `small_str/ensure_len_1kb` | 993.8 ns | 989.1 ns … 999.7 ns | 1.0003 Melem/s |
| `small_str/clone_heap` | 26.2 ns | 26.1 ns … 26.3 ns | 38.006 Melem/s |
| `small_str/from_slice_1kb` | 22.8 ns | 22.7 ns … 22.9 ns | 43.698 Melem/s |
| `small_str/from_string_heap` | 14.1 ns | 14.0 ns … 14.1 ns | 70.924 Melem/s |
| `small_str/new_inline` | 13.3 ns | 13.2 ns … 13.3 ns | 75.157 Melem/s |
| `small_str/new_16b_boundary` | 9.9 ns | 9.8 ns … 9.9 ns | 100.98 Melem/s |
| `small_str/new_heap` | 9.8 ns | 9.8 ns … 9.8 ns | 101.94 Melem/s |
| `small_str/from_int` | 7.5 ns | 7.4 ns … 7.5 ns | 133.59 Melem/s |
| `small_str/from_bytes_1kb` | 6.3 ns | 6.3 ns … 6.4 ns | 155.69 Melem/s |
| `small_str/into_string_heap` | 5.8 ns | 5.3 ns … 6.8 ns | 147.07 Melem/s |
| `small_str/write_resp_16b` | 2.5 ns | 2.5 ns … 2.6 ns | 391.53 Melem/s |
| `small_str/push_str_inline` | 1.4 ns | 1.3 ns … 1.5 ns | 670.91 Melem/s |
| `small_str/overwrite_str_grow_to_heap` | 0.9 ns | 0.8 ns … 1.1 ns | 943.60 Melem/s |
| `small_str/clone_inline` | 0.9 ns | 0.9 ns … 0.9 ns | 1.1157 Gelem/s |
| `small_str/as_str_heap` | 0.9 ns | 0.9 ns … 0.9 ns | 1.1529 Gelem/s |
| `small_str/as_bytes_heap` | 0.9 ns | 0.9 ns … 0.9 ns | 1.1512 Gelem/s |
| `small_str/as_str_inline` | 0.9 ns | 0.9 ns … 0.9 ns | 1.1535 Gelem/s |
| `small_str/overwrite_str_inline` | 0.8 ns | 0.7 ns … 0.8 ns | 1.2070 Gelem/s |
| `small_str/len` | 0.4 ns | 0.4 ns … 0.4 ns | 2.3165 Gelem/s |

### store_bitmap_hll (15)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `store_bitmap_hll/hll_data_add_1k` | 58.47 µs | 58.23 µs … 58.85 µs | 16.992 Kelem/s |
| `store_bitmap_hll/pfcount_4` | 33.59 µs | 33.47 µs … 33.70 µs | 29.671 Kelem/s |
| `store_bitmap_hll/hll_data_merge` | 18.29 µs | 18.23 µs … 18.36 µs | 54.470 Kelem/s |
| `store_bitmap_hll/pfmerge` | 14.04 µs | 13.97 µs … 14.11 µs | 70.852 Kelem/s |
| `store_bitmap_hll/pfcount_1` | 10.91 µs | 10.85 µs … 10.97 µs | 91.170 Kelem/s |
| `store_bitmap_hll/hll_data_count` | 10.58 µs | 10.54 µs … 10.62 µs | 94.126 Kelem/s |
| `store_bitmap_hll/bitop_or` | 1.03 µs | 1.03 µs … 1.04 µs | 961.03 Kelem/s |
| `store_bitmap_hll/bitop_and` | 1.02 µs | 1.02 µs … 1.03 µs | 970.83 Kelem/s |
| `store_bitmap_hll/bitcount_full` | 664.3 ns | 661.9 ns … 666.9 ns | 1.4994 Melem/s |
| `store_bitmap_hll/bitcount_range_byte` | 179.8 ns | 178.8 ns … 181.0 ns | 5.5239 Melem/s |
| `store_bitmap_hll/bitcount_range_bit` | 37.7 ns | 37.5 ns … 37.8 ns | 26.448 Melem/s |
| `store_bitmap_hll/pfadd_1` | 20.8 ns | 20.6 ns … 20.9 ns | 47.835 Melem/s |
| `store_bitmap_hll/setbit` | 19.5 ns | 19.4 ns … 19.8 ns | 50.495 Melem/s |
| `store_bitmap_hll/bitpos_0` | 13.4 ns | 13.3 ns … 13.5 ns | 74.110 Melem/s |
| `store_bitmap_hll/getbit` | 11.5 ns | 11.4 ns … 11.5 ns | 86.613 Melem/s |

### store_geo_json (23)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `store_geo_json/geosearch_member_10` | 24.67 µs | 24.53 µs … 24.80 µs |  |
| `store_geo_json/geosearchstore` | 24.61 µs | 24.37 µs … 24.93 µs |  |
| `store_geo_json/geosearch_radius_asc_10` | 24.49 µs | 24.33 µs … 24.67 µs |  |
| `store_geo_json/geoadd_256` | 4.30 µs | 4.27 µs … 4.33 µs |  |
| `store_geo_json/json_toggle` | 1.01 µs | 1.00 µs … 1.02 µs |  |
| `store_geo_json/json_numincrby` | 990.2 ns | 985.3 ns … 996.5 ns |  |
| `store_geo_json/json_clear` | 777.9 ns | 774.8 ns … 781.8 ns |  |
| `store_geo_json/json_get_to_buf_path` | 719.2 ns | 714.2 ns … 723.7 ns |  |
| `store_geo_json/json_objkeys` | 625.8 ns | 623.6 ns … 627.9 ns |  |
| `store_geo_json/json_type` | 570.0 ns | 566.5 ns … 574.3 ns |  |
| `store_geo_json/json_strlen` | 569.1 ns | 567.3 ns … 570.8 ns |  |
| `store_geo_json/json_arrlen` | 565.0 ns | 563.4 ns … 566.8 ns |  |
| `store_geo_json/json_objlen` | 563.9 ns | 560.8 ns … 567.6 ns |  |
| `store_geo_json/json_arrpop` | 516.2 ns | 512.2 ns … 520.8 ns |  |
| `store_geo_json/json_del_path` | 419.0 ns | 416.7 ns … 421.2 ns |  |
| `store_geo_json/geodist` | 132.6 ns | 131.7 ns … 133.5 ns |  |
| `store_geo_json/json_get_root` | 131.7 ns | 131.0 ns … 132.6 ns |  |
| `store_geo_json/geopos_1` | 81.4 ns | 80.5 ns … 82.3 ns |  |
| `store_geo_json/geohash_1` | 59.4 ns | 59.1 ns … 59.7 ns |  |
| `store_geo_json/json_set_root` | 41.3 ns | 41.2 ns … 41.4 ns |  |
| `store_geo_json/geoadd_update` | 39.3 ns | 39.2 ns … 39.5 ns |  |
| `store_geo_json/json_arrappend` | 14.7 ns | 14.6 ns … 14.8 ns |  |
| `store_geo_json/json_arrindex` | 7.1 ns | 7.1 ns … 7.2 ns |  |

### store_hash (16)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `store_hash/hgetall_64` | 3.53 µs | 3.50 µs … 3.59 µs | 278.88 Kelem/s |
| `store_hash/hvals_64` | 1.43 µs | 1.41 µs … 1.44 µs | 695.83 Kelem/s |
| `store_hash/hkeys_64` | 1.42 µs | 1.41 µs … 1.43 µs | 701.31 Kelem/s |
| `store_hash/hgetall_to_buf_64` | 471.3 ns | 468.4 ns … 474.5 ns | 2.1073 Melem/s |
| `store_hash/hincrbyfloat` | 390.5 ns | 386.6 ns … 393.7 ns | 2.5402 Melem/s |
| `store_hash/hmget_8` | 212.3 ns | 210.6 ns … 214.8 ns | 4.6550 Melem/s |
| `store_hash/hmget_to_buf_8` | 205.8 ns | 204.0 ns … 207.8 ns | 4.8118 Melem/s |
| `store_hash/hincrby` | 86.5 ns | 86.1 ns … 87.1 ns | 11.484 Melem/s |
| `store_hash/hget` | 56.0 ns | 55.8 ns … 56.2 ns | 17.788 Melem/s |
| `store_hash/hget_to_buf` | 49.1 ns | 48.8 ns … 49.4 ns | 20.250 Melem/s |
| `store_hash/hset_overwrite` | 48.0 ns | 47.7 ns … 48.2 ns | 20.753 Melem/s |
| `store_hash/hset_new_field` | 46.7 ns | 46.4 ns … 47.0 ns | 21.272 Melem/s |
| `store_hash/hset_bytes_overwrite` | 45.9 ns | 45.7 ns … 46.1 ns | 21.701 Melem/s |
| `store_hash/hexists` | 45.1 ns | 44.9 ns … 45.3 ns | 22.073 Melem/s |
| `store_hash/hdel` | 44.2 ns | 43.9 ns … 44.5 ns | 22.478 Melem/s |
| `store_hash/hlen` | 9.9 ns | 9.9 ns … 9.9 ns | 100.74 Melem/s |

### store_keys_ttl (21)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `store_keys_ttl/keys_matching_prefix` | 17.822 ms | 17.752 ms … 17.894 ms | 55.886 elem/s |
| `store_keys_ttl/cleanup_expired` | 10.014 ms | 9.872 ms … 10.167 ms | 98.355 elem/s |
| `store_keys_ttl/cleanup_expired_shard_0` | 69.89 µs | 69.65 µs … 70.20 µs | 14.245 Kelem/s |
| `store_keys_ttl/info` | 27.70 µs | 27.57 µs … 27.86 µs | 35.895 Kelem/s |
| `store_keys_ttl/scan_100_match` | 27.32 µs | 27.06 µs … 27.58 µs | 36.258 Kelem/s |
| `store_keys_ttl/scan_100` | 24.19 µs | 24.13 µs … 24.27 µs | 41.208 Kelem/s |
| `store_keys_ttl/randomkey` | 574.5 ns | 526.9 ns … 621.6 ns | 1.6087 Melem/s |
| `store_keys_ttl/renamenx` | 93.2 ns | 90.7 ns … 96.2 ns | 10.395 Melem/s |
| `store_keys_ttl/copy` | 47.6 ns | 47.2 ns … 47.9 ns | 20.857 Melem/s |
| `store_keys_ttl/expire_ms` | 12.5 ns | 12.3 ns … 12.7 ns | 78.872 Melem/s |
| `store_keys_ttl/persist` | 11.5 ns | 11.4 ns … 11.5 ns | 86.849 Melem/s |
| `store_keys_ttl/expire` | 11.0 ns | 10.9 ns … 11.1 ns | 89.896 Melem/s |
| `store_keys_ttl/type_of` | 8.8 ns | 8.8 ns … 8.8 ns | 113.69 Melem/s |
| `store_keys_ttl/rename` | 7.7 ns | 7.6 ns … 7.7 ns | 129.52 Melem/s |
| `store_keys_ttl/ttl` | 7.4 ns | 7.3 ns … 7.5 ns | 133.67 Melem/s |
| `store_keys_ttl/del` | 7.4 ns | 7.3 ns … 7.5 ns | 133.74 Melem/s |
| `store_keys_ttl/pttl` | 7.3 ns | 7.3 ns … 7.3 ns | 137.09 Melem/s |
| `store_keys_ttl/exists` | 7.0 ns | 7.0 ns … 7.1 ns | 140.63 Melem/s |
| `store_keys_ttl/ttl_value_ms` | 7.0 ns | 7.0 ns … 7.1 ns | 141.55 Melem/s |
| `store_keys_ttl/begin_write_ticket` | 3.1 ns | 3.1 ns … 3.1 ns | 320.12 Melem/s |
| `store_keys_ttl/dbsize` | 1.7 ns | 1.7 ns … 1.7 ns | 581.24 Melem/s |

### store_list (16)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `store_list/lrem_1` | 152.00 µs | 133.34 µs … 165.87 µs | 6.0289 Kelem/s |
| `store_list/linsert` | 129.33 µs | 110.32 µs … 143.76 µs | 6.9560 Kelem/s |
| `store_list/lset_mid` | 3.65 µs | 3.63 µs … 3.67 µs | 272.29 Kelem/s |
| `store_list/lrange_100` | 2.25 µs | 2.24 µs … 2.27 µs | 441.48 Kelem/s |
| `store_list/lpos` | 849.4 ns | 846.1 ns … 852.6 ns | 1.1728 Melem/s |
| `store_list/lrange_to_buf_100` | 445.9 ns | 441.6 ns … 451.9 ns | 2.2126 Melem/s |
| `store_list/pop_many_to_buf_10` | 70.8 ns | 69.8 ns … 71.8 ns | 13.931 Melem/s |
| `store_list/lpop_1` | 60.6 ns | 59.6 ns … 61.5 ns | 16.251 Melem/s |
| `store_list/rpop_1` | 57.2 ns | 56.0 ns … 58.7 ns | 17.023 Melem/s |
| `store_list/lpush_10_existing` | 37.9 ns | 37.3 ns … 38.7 ns | 25.836 Melem/s |
| `store_list/lindex_mid` | 36.4 ns | 36.3 ns … 36.6 ns | 27.297 Melem/s |
| `store_list/ltrim_500` | 33.7 ns | 32.4 ns … 35.6 ns | 28.065 Melem/s |
| `store_list/lpush_1` | 33.0 ns | 32.7 ns … 33.3 ns | 30.056 Melem/s |
| `store_list/rpush_1` | 28.6 ns | 28.3 ns … 28.8 ns | 34.730 Melem/s |
| `store_list/lmove` | 17.5 ns | 17.5 ns … 17.6 ns | 56.852 Melem/s |
| `store_list/llen_1000` | 10.8 ns | 10.8 ns … 10.9 ns | 91.645 Melem/s |

### store_set (20)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `store_set/sunionstore` | 34.31 µs | 34.09 µs … 34.53 µs | 28.963 Kelem/s |
| `store_set/sunion_2x256` | 16.80 µs | 16.68 µs … 16.94 µs | 59.041 Kelem/s |
| `store_set/smembers_256` | 7.99 µs | 7.94 µs … 8.05 µs | 124.24 Kelem/s |
| `store_set/smembers_to_buf_256` | 1.45 µs | 1.44 µs … 1.45 µs | 687.62 Kelem/s |
| `store_set/sadd_10` | 278.4 ns | 278.0 ns … 278.9 ns | 3.5851 Melem/s |
| `store_set/smismember_to_buf_8` | 94.7 ns | 94.3 ns … 95.0 ns | 10.525 Melem/s |
| `store_set/smismember_8` | 93.7 ns | 93.3 ns … 94.1 ns | 10.625 Melem/s |
| `store_set/sinterstore` | 74.9 ns | 74.4 ns … 75.3 ns | 13.274 Melem/s |
| `store_set/sdiffstore` | 69.0 ns | 68.7 ns … 69.4 ns | 14.418 Melem/s |
| `store_set/sadd_1_new` | 40.9 ns | 40.8 ns … 41.1 ns | 24.351 Melem/s |
| `store_set/sadd_1_existing` | 40.7 ns | 40.6 ns … 40.9 ns | 24.422 Melem/s |
| `store_set/sismember` | 24.2 ns | 24.0 ns … 24.5 ns | 40.899 Melem/s |
| `store_set/srem_1` | 22.2 ns | 22.1 ns … 22.3 ns | 44.820 Melem/s |
| `store_set/sinter_2x256` | 20.6 ns | 20.6 ns … 20.7 ns | 48.294 Melem/s |
| `store_set/sdiff_2x256` | 20.5 ns | 20.3 ns … 20.7 ns | 48.233 Melem/s |
| `store_set/sintercard_2x256` | 19.8 ns | 19.6 ns … 20.0 ns | 49.953 Melem/s |
| `store_set/spop_1` | 19.5 ns | 19.3 ns … 19.7 ns | 50.867 Melem/s |
| `store_set/smove` | 17.0 ns | 16.9 ns … 17.1 ns | 58.632 Melem/s |
| `store_set/srandmember_5` | 12.1 ns | 12.1 ns … 12.2 ns | 81.880 Melem/s |
| `store_set/scard` | 10.5 ns | 10.5 ns … 10.6 ns | 94.326 Melem/s |

### store_stream (18)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `store_stream/xautoclaim_100` | 117.23 µs | 116.57 µs … 118.18 µs | 8.4619 Kelem/s |
| `store_stream/xrevrange_100` | 19.19 µs | 18.94 µs … 19.61 µs | 50.996 Kelem/s |
| `store_stream/xread_after_100` | 18.10 µs | 18.01 µs … 18.19 µs | 54.988 Kelem/s |
| `store_stream/xrange_100` | 18.06 µs | 17.91 µs … 18.23 µs | 54.853 Kelem/s |
| `store_stream/xack_100` | 5.56 µs | 5.54 µs … 5.59 µs | 178.99 Kelem/s |
| `store_stream/xadd_batch_100` | 1.98 µs | 1.97 µs … 1.99 µs | 501.92 Kelem/s |
| `store_stream/xadd_trim_maxlen` | 1.16 µs | 1.15 µs … 1.17 µs | 856.17 Kelem/s |
| `store_stream/xtrim_maxlen` | 1.04 µs | 1.04 µs … 1.05 µs | 955.68 Kelem/s |
| `store_stream/xinfo_stream` | 1.00 µs | 995.6 ns … 1.01 µs | 992.11 Kelem/s |
| `store_stream/xreadgroup_new_100` | 837.7 ns | 833.9 ns … 843.4 ns | 1.1858 Melem/s |
| `store_stream/xdel_1` | 793.8 ns | 785.6 ns … 803.3 ns | 1.2449 Melem/s |
| `store_stream/xadd_auto` | 137.9 ns | 136.6 ns … 139.3 ns | 7.1772 Melem/s |
| `store_stream/xpending_summary` | 70.9 ns | 67.5 ns … 73.8 ns | 13.551 Melem/s |
| `store_stream/xinfo_groups` | 59.5 ns | 59.3 ns … 59.8 ns | 16.727 Melem/s |
| `store_stream/xgroup_create` | 28.4 ns | 28.2 ns … 28.6 ns | 34.959 Melem/s |
| `store_stream/xgroup_setid` | 27.6 ns | 27.5 ns … 27.8 ns | 35.972 Melem/s |
| `store_stream/xadd_explicit_id` | 17.4 ns | 17.3 ns … 17.6 ns | 56.906 Melem/s |
| `store_stream/xlen` | 9.0 ns | 9.0 ns … 9.1 ns | 110.15 Melem/s |

### store_string (20)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `store_string/append` | 1.07 µs | 949.0 ns … 1.14 µs | 875.65 Kelem/s |
| `store_string/incrbyfloat` | 432.1 ns | 428.5 ns … 435.3 ns | 2.2974 Melem/s |
| `store_string/prefetch_batch_plus_reads_16` | 212.9 ns | 211.8 ns … 214.0 ns | 74.773 Melem/s |
| `store_string/set_store_value_overwrite` | 37.4 ns | 37.3 ns … 37.6 ns | 26.629 Melem/s |
| `store_string/getex_ms` | 34.1 ns | 34.0 ns … 34.2 ns | 29.264 Melem/s |
| `store_string/lcs_len` | 33.2 ns | 33.0 ns … 33.3 ns | 30.023 Melem/s |
| `store_string/incrby_10` | 32.6 ns | 32.4 ns … 32.8 ns | 30.451 Melem/s |
| `store_string/decrby_10` | 32.2 ns | 32.0 ns … 32.5 ns | 30.803 Melem/s |
| `store_string/incr_shared` | 30.5 ns | 30.4 ns … 30.7 ns | 32.530 Melem/s |
| `store_string/setnx_fresh` | 29.8 ns | 29.7 ns … 29.9 ns | 33.496 Melem/s |
| `store_string/getrange` | 28.5 ns | 28.3 ns … 28.6 ns | 34.995 Melem/s |
| `store_string/strlen` | 28.2 ns | 28.1 ns … 28.3 ns | 35.355 Melem/s |
| `store_string/set_string_overwrite` | 26.9 ns | 26.9 ns … 27.0 ns | 36.971 Melem/s |
| `store_string/set_string_hinted_overwrite` | 26.9 ns | 26.8 ns … 26.9 ns | 37.118 Melem/s |
| `store_string/getset` | 26.2 ns | 26.1 ns … 26.3 ns | 37.983 Melem/s |
| `store_string/get_hit` | 22.9 ns | 22.7 ns … 23.1 ns | 43.315 Melem/s |
| `store_string/get_to_buf` | 12.7 ns | 12.6 ns … 12.8 ns | 77.890 Melem/s |
| `store_string/get_to_buf_hinted` | 12.5 ns | 12.4 ns … 12.6 ns | 79.385 Melem/s |
| `store_string/get_miss` | 10.2 ns | 10.2 ns … 10.2 ns | 97.614 Melem/s |
| `store_string/getdel` | 10.0 ns | 9.9 ns … 10.1 ns | 98.966 Melem/s |

### store_value (4)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `store_value/string_with_expiry` | 88.8 ns | 88.6 ns … 89.1 ns | 11.219 Melem/s |
| `store_value/is_expired_check` | 24.0 ns | 23.9 ns … 24.1 ns | 41.487 Melem/s |
| `store_value/construct_string` | 21.0 ns | 20.9 ns … 21.1 ns | 47.336 Melem/s |
| `store_value/compact_allocations_string` | 4.0 ns | 3.9 ns … 4.0 ns | 246.93 Melem/s |

### store_zset (26)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `store_zset/zunion_2x256` | 62.59 µs | 62.34 µs … 62.84 µs | 15.915 Kelem/s |
| `store_zset/zunionstore` | 57.86 µs | 57.62 µs … 58.14 µs | 17.201 Kelem/s |
| `store_zset/zrangebylex_50` | 2.69 µs | 2.68 µs … 2.69 µs | 371.25 Kelem/s |
| `store_zset/zrevrange_100` | 2.38 µs | 2.37 µs … 2.40 µs | 417.37 Kelem/s |
| `store_zset/zrange_100` | 2.36 µs | 2.33 µs … 2.40 µs | 416.73 Kelem/s |
| `store_zset/zinterstore` | 1.83 µs | 1.82 µs … 1.83 µs | 545.07 Kelem/s |
| `store_zset/zlexcount` | 1.55 µs | 1.54 µs … 1.58 µs | 634.85 Kelem/s |
| `store_zset/zinter_2x256` | 1.29 µs | 1.28 µs … 1.30 µs | 771.62 Kelem/s |
| `store_zset/zrangebyscore_50` | 1.17 µs | 1.16 µs … 1.17 µs | 851.12 Kelem/s |
| `store_zset/zrevrangebyscore_50` | 1.11 µs | 1.11 µs … 1.12 µs | 890.98 Kelem/s |
| `store_zset/zmscore_8` | 96.8 ns | 95.9 ns … 97.7 ns | 10.234 Melem/s |
| `store_zset/zincrby` | 67.0 ns | 66.7 ns … 67.4 ns | 14.846 Melem/s |
| `store_zset/zdiffstore` | 66.1 ns | 65.8 ns … 66.5 ns | 15.026 Melem/s |
| `store_zset/zrevrank` | 58.1 ns | 57.9 ns … 58.4 ns | 17.123 Melem/s |
| `store_zset/zrank` | 58.0 ns | 57.7 ns … 58.3 ns | 17.149 Melem/s |
| `store_zset/zcount` | 41.7 ns | 41.2 ns … 42.2 ns | 23.699 Melem/s |
| `store_zset/zadd_added_flags_update` | 30.4 ns | 30.2 ns … 30.7 ns | 32.564 Melem/s |
| `store_zset/zadd_update` | 27.5 ns | 27.2 ns … 27.8 ns | 35.935 Melem/s |
| `store_zset/zdiff_2x256` | 27.2 ns | 27.1 ns … 27.3 ns | 36.632 Melem/s |
| `store_zset/zadd_new` | 27.2 ns | 27.0 ns … 27.4 ns | 36.528 Melem/s |
| `store_zset/zrem` | 23.4 ns | 23.3 ns … 23.5 ns | 42.493 Melem/s |
| `store_zset/zscore` | 22.8 ns | 22.4 ns … 23.2 ns | 43.097 Melem/s |
| `store_zset/zpopmin_1` | 21.6 ns | 21.3 ns … 21.9 ns | 45.709 Melem/s |
| `store_zset/zpopmax_1` | 20.9 ns | 20.8 ns … 21.0 ns | 47.548 Melem/s |
| `store_zset/zrandmember_5` | 12.8 ns | 12.8 ns … 12.9 ns | 77.757 Melem/s |
| `store_zset/zcard` | 10.3 ns | 10.3 ns … 10.4 ns | 96.274 Melem/s |

### write_fence (1)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `write_fence/begin_write` | 3.4 ns | 3.4 ns … 3.4 ns |  |

### zset_data (24)

| Benchmark | Median | Low … High | Throughput |
|---|---|---|---|
| `zset_data/with_capacity_insert_256` | 50.76 µs | 50.57 µs … 50.98 µs | 5.0215 Melem/s |
| `zset_data/remove_range_by_rank_100` | 3.92 µs | 3.47 µs … 4.35 µs | 229.65 Kelem/s |
| `zset_data/remove_range_by_score_50` | 2.82 µs | 2.47 µs … 3.19 µs | 313.51 Kelem/s |
| `zset_data/clone_256` | 2.07 µs | 2.06 µs … 2.08 µs | 123.14 Melem/s |
| `zset_data/remove` | 1.84 µs | 1.50 µs … 2.20 µs | 455.21 Kelem/s |
| `zset_data/insert_existing` | 1.62 µs | 1.36 µs … 1.91 µs | 133.82 Melem/s |
| `zset_data/incr` | 1.60 µs | 1.40 µs … 1.76 µs | 569.76 Kelem/s |
| `zset_data/pop_min` | 1.47 µs | 1.23 µs … 1.71 µs | 586.14 Kelem/s |
| `zset_data/shrink_to_fit_256` | 1.46 µs | 1.32 µs … 1.57 µs | 638.58 Kelem/s |
| `zset_data/lex_range_50` | 1.46 µs | 1.45 µs … 1.46 µs | 683.10 Kelem/s |
| `zset_data/count_lex_range` | 1.38 µs | 1.37 µs … 1.39 µs | 721.25 Kelem/s |
| `zset_data/pop_max` | 1.36 µs | 1.22 µs … 1.49 µs | 670.73 Kelem/s |
| `zset_data/members_iter` | 194.4 ns | 193.4 ns … 195.2 ns | 5.1232 Melem/s |
| `zset_data/iter_full_256` | 139.4 ns | 138.3 ns … 140.9 ns | 1.8171 Gelem/s |
| `zset_data/rev_range_by_score_50` | 72.4 ns | 71.8 ns … 72.9 ns | 13.711 Melem/s |
| `zset_data/random_members_5` | 71.0 ns | 70.6 ns … 71.4 ns | 14.014 Melem/s |
| `zset_data/range_by_rank_100` | 57.2 ns | 56.5 ns … 57.8 ns | 17.307 Melem/s |
| `zset_data/range_by_score_50` | 47.5 ns | 47.2 ns … 47.8 ns | 20.929 Melem/s |
| `zset_data/rev_rank` | 22.7 ns | 22.6 ns … 22.8 ns | 43.884 Melem/s |
| `zset_data/rank` | 22.1 ns | 22.0 ns … 22.2 ns | 45.049 Melem/s |
| `zset_data/count_in_score_range` | 20.4 ns | 20.3 ns … 20.5 ns | 48.840 Melem/s |
| `zset_data/contains` | 5.7 ns | 5.7 ns … 5.7 ns | 174.42 Melem/s |
| `zset_data/get_score` | 3.0 ns | 3.0 ns … 3.0 ns | 330.46 Melem/s |
| `zset_data/get_by_rank` | 1.6 ns | 1.6 ns … 1.6 ns | 614.25 Melem/s |
