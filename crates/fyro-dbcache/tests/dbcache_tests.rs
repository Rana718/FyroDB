use fyro_dbcache::protocol::{
   FrameReader, FrontendMessage, encode_bind, put_message, read_frontend_message, write_result_set,
};
use fyro_dbcache::query::{QueryKind, compute_fingerprint_with_params, make_cache_key, parse_sql};
use fyro_dbcache::row::{ColumnInfo, DbResultSet, DbRow, DbValue};
use fyro_dbcache::{
   CacheLimits, CatalogSnapshot, DbCacheManager, DbCacheStorage, MemoryStorage, ParsedQueryCache,
   SessionChange, TableCounters,
};
use std::io::Cursor;
use std::sync::Arc;

#[test]
fn test_sql_parsing_and_tables() {
   let select = parse_sql("SELECT id, name FROM users WHERE id = 42;");
   assert_eq!(select.kind, QueryKind::Select);
   assert_eq!(select.tables, vec!["users".to_string()]);
   assert!(select.is_cacheable);

   let insert = parse_sql("INSERT INTO orders (id, total) VALUES (1, 99.5);");
   assert_eq!(insert.kind, QueryKind::Insert);
   assert_eq!(insert.tables, vec!["orders".to_string()]);
   assert!(!insert.is_cacheable);

   let update = parse_sql("UPDATE users SET name = 'bob' WHERE id = 1;");
   assert_eq!(update.kind, QueryKind::Update);
   assert_eq!(update.tables, vec!["users".to_string()]);

   let delete = parse_sql("DELETE FROM sessions WHERE expired = true;");
   assert_eq!(delete.kind, QueryKind::Delete);
   assert_eq!(delete.tables, vec!["sessions".to_string()]);
}

#[test]
fn test_complex_joins_and_multi_table_invalidation() {
   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::new(storage);

   let join_sql = "SELECT u.name, o.total, p.title \
                   FROM users u \
                   JOIN orders o ON u.id = o.user_id \
                   JOIN products p ON o.product_id = p.id \
                   WHERE u.id = 10;";
   let parsed = parse_sql(join_sql);

   assert_eq!(parsed.kind, QueryKind::Select);
   assert_eq!(parsed.tables.len(), 3);
   assert!(parsed.tables.contains(&"users".to_string()));
   assert!(parsed.tables.contains(&"orders".to_string()));
   assert!(parsed.tables.contains(&"products".to_string()));
   assert!(parsed.is_cacheable);

   let rs = DbResultSet {
      columns: vec![ColumnInfo {
         name: "title".to_string(),
         type_oid: 25,
      }],
      rows: vec![DbRow {
         values: vec![DbValue::Text("Book".to_string())],
      }],
      rows_affected: 1,
   };

   manager.store_cached_query("db:", &parsed.tables, parsed.fingerprint, &rs, 60_000);
   assert!(
      manager
         .get_cached_query("db:", "users", parsed.fingerprint)
         .is_some()
   );

   // Updating any joined table (e.g. products) must invalidate the cached JOIN query
   let write_sql = "UPDATE products SET price = 20 WHERE id = 1;";
   let write_parsed = parse_sql(write_sql);
   let evicted = manager.invalidate_tables(&write_parsed.tables);
   assert_eq!(evicted, 1);

   assert!(
      manager
         .get_cached_query("db:", "users", parsed.fingerprint)
         .is_none()
   );
}

#[test]
fn test_ctes_and_nested_subqueries() {
   let cte_sql = "WITH active_users AS ( \
                     SELECT id, name FROM users WHERE active = true \
                  ) \
                  SELECT a.name, o.total \
                  FROM active_users a \
                  JOIN orders o ON a.id = o.user_id \
                  WHERE o.amount > (SELECT AVG(amount) FROM benchmarks);";
   let parsed = parse_sql(cte_sql);

   assert_eq!(parsed.kind, QueryKind::Select);
   // CTE name 'active_users' must be excluded; real underlying tables extracted
   assert!(!parsed.tables.contains(&"active_users".to_string()));
   assert!(parsed.tables.contains(&"users".to_string()));
   assert!(parsed.tables.contains(&"orders".to_string()));
   assert!(parsed.tables.contains(&"benchmarks".to_string()));
   assert!(parsed.is_cacheable);
}

#[test]
fn test_volatile_functions_bypass_cache() {
   let sql_now = "SELECT * FROM events WHERE created_at < NOW();";
   let parsed_now = parse_sql(sql_now);
   assert!(!parsed_now.is_cacheable);

   let sql_rand = "SELECT * FROM ads ORDER BY RANDOM() LIMIT 1;";
   let parsed_rand = parse_sql(sql_rand);
   assert!(!parsed_rand.is_cacheable);

   let sql_uuid = "SELECT gen_random_uuid(), name FROM users;";
   let parsed_uuid = parse_sql(sql_uuid);
   assert!(!parsed_uuid.is_cacheable);
}

#[test]
fn test_set_operations_union() {
   let union_sql = "SELECT id FROM orders UNION ALL SELECT id FROM archived_orders;";
   let parsed = parse_sql(union_sql);

   assert_eq!(parsed.kind, QueryKind::Select);
   assert!(parsed.tables.contains(&"orders".to_string()));
   assert!(parsed.tables.contains(&"archived_orders".to_string()));
}

#[test]
fn test_complex_multi_table_updates() {
   let update_from_sql = "UPDATE users SET active = false \
                          FROM accounts \
                          WHERE users.account_id = accounts.id AND accounts.suspended = true;";
   let parsed = parse_sql(update_from_sql);

   assert_eq!(parsed.kind, QueryKind::Update);
   assert!(parsed.tables.contains(&"users".to_string()));
   assert!(parsed.tables.contains(&"accounts".to_string()));
}

#[test]
fn test_sql_fingerprint_normalization() {
   let q1 = parse_sql("SELECT * FROM users WHERE id = 1;");
   let q2 = parse_sql("select * from users where id = 999;");
   assert_eq!(q1.normalized, "select * from users where id = 1;");
   assert_eq!(q2.normalized, "select * from users where id = 999;");
   assert_ne!(q1.fingerprint, q2.fingerprint);

   let q_alice = parse_sql("SELECT * FROM users WHERE name = 'alice';");
   let q_bob = parse_sql("SELECT * FROM users WHERE name = 'bob';");
   let q_alice_spaces = parse_sql("select   *   from   users   where   name = 'alice';");
   assert_ne!(q_alice.fingerprint, q_bob.fingerprint);
   assert_eq!(q_alice.fingerprint, q_alice_spaces.fingerprint);
}

#[test]
fn test_rowset_json_serialization_for_redis() {
   let rs = DbResultSet {
      columns: vec![
         ColumnInfo {
            name: "id".to_string(),
            type_oid: 23,
         },
         ColumnInfo {
            name: "name".to_string(),
            type_oid: 25,
         },
      ],
      rows: vec![
         DbRow {
            values: vec![DbValue::Int(1), DbValue::Text("alice".to_string())],
         },
         DbRow {
            values: vec![DbValue::Int(2), DbValue::Text("bob".to_string())],
         },
      ],
      rows_affected: 2,
   };

   let json = rs.to_json();
   assert_eq!(json, r#"[{"id":1,"name":"alice"},{"id":2,"name":"bob"}]"#);

   let decoded = DbResultSet::from_json(&json).expect("must parse json");
   assert_eq!(decoded.rows.len(), 2);
   assert_eq!(decoded.columns[0].name, "id");
   assert_eq!(decoded.columns[1].name, "name");
}

#[test]
fn test_cache_storage_and_table_invalidation() {
   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::new(storage);

   let parsed = parse_sql("SELECT * FROM accounts WHERE id = 10;");
   let rs = DbResultSet {
      columns: vec![ColumnInfo {
         name: "id".to_string(),
         type_oid: 23,
      }],
      rows: vec![DbRow {
         values: vec![DbValue::Int(10)],
      }],
      rows_affected: 1,
   };

   manager.store_cached_query("db:", &parsed.tables, parsed.fingerprint, &rs, 10_000);

   let cached = manager
      .get_cached_query("db:", "accounts", parsed.fingerprint)
      .expect("must be cached");
   assert_eq!(cached.rows.len(), 1);

   let write = parse_sql("UPDATE accounts SET balance = 0 WHERE id = 10;");
   let evicted = manager.invalidate_tables(&write.tables);
   assert_eq!(evicted, 1);

   assert!(
      manager
         .get_cached_query("db:", "accounts", parsed.fingerprint)
         .is_none()
   );
}

#[test]
fn test_protocol_wire_encoding() {
   let mut buf = Vec::new();
   let rs = DbResultSet {
      columns: vec![ColumnInfo {
         name: "val".to_string(),
         type_oid: 25,
      }],
      rows: vec![DbRow {
         values: vec![DbValue::Text("hello".to_string())],
      }],
      rows_affected: 1,
   };

   write_result_set(&mut buf, &rs, "SELECT 1").expect("must write wire");
   assert_eq!(buf[0], b'T');
}

#[test]
fn test_protocol_startup_reading() {
   let mut packet = Vec::new();
   let payload = b"\x00\x03\x00\x00user\0postgres\0database\0testdb\0\0";
   let len = (payload.len() + 4) as i32;
   packet.extend_from_slice(&len.to_be_bytes());
   packet.extend_from_slice(payload);

   let mut cursor = Cursor::new(packet);
   let msg = read_frontend_message(&mut cursor, true).expect("must parse startup");
   assert_eq!(
      msg,
      FrontendMessage::Startup {
         user: "postgres".to_string(),
         database: "testdb".to_string(),
         params: vec![
            ("user".to_string(), "postgres".to_string()),
            ("database".to_string(), "testdb".to_string()),
         ],
      }
   );
}

#[test]
fn test_encoded_cache_hit_and_invalidation() {
   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::new(storage);
   let parsed = parse_sql("SELECT id, name FROM users WHERE id = 3;");
   let rs = DbResultSet {
      columns: vec![
         ColumnInfo {
            name: "id".to_string(),
            type_oid: 23,
         },
         ColumnInfo {
            name: "name".to_string(),
            type_oid: 25,
         },
      ],
      rows: vec![DbRow {
         values: vec![DbValue::Int(3), DbValue::Text("carol".to_string())],
      }],
      rows_affected: 1,
   };

   manager.store_cached_query("db:", &parsed.tables, parsed.fingerprint, &rs, 60_000);
   let encoded = manager
      .get_encoded("db:", "users", parsed.fingerprint)
      .expect("encoded hit");
   assert_eq!(encoded.row_count, 1);
   assert_eq!(encoded.columns.len(), 2);

   // Invalidation must drop the wire cache as well as the JSON entry.
   manager.invalidate_tables(&parsed.tables);
   assert!(
      manager
         .get_encoded("db:", "users", parsed.fingerprint)
         .is_none()
   );
   assert!(
      manager
         .get_cached_query("db:", "users", parsed.fingerprint)
         .is_none()
   );
}

#[test]
fn test_analyze_is_parsed_once() {
   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::new(storage);
   let sql = "SELECT u.name FROM users u JOIN orders o ON u.id = o.user_id;";
   let first = manager.analyze(sql);
   let second = manager.analyze(sql);
   assert!(Arc::ptr_eq(&first, &second));
   assert_eq!(manager.parsed_cache_len(), 1);
}

#[test]
fn test_non_cacheable_statement_shapes() {
   let multi = parse_sql("SELECT * FROM users; SELECT * FROM orders;");
   assert!(!multi.is_cacheable);
   assert!(multi.tables.contains(&"users".to_string()));
   assert!(multi.tables.contains(&"orders".to_string()));

   assert!(!parse_sql("SELECT * FROM users FOR UPDATE;").is_cacheable);
   assert!(!parse_sql("SELECT * FROM users FOR SHARE;").is_cacheable);
   assert!(!parse_sql("UPDATE users SET active = true;").is_cacheable);
}

#[test]
fn test_multi_statement_writes_invalidate() {
   let mixed = parse_sql("SELECT * FROM users; UPDATE users SET active = false;");
   assert!(!mixed.is_cacheable);
   assert!(mixed.writes);
   assert!(mixed.tables.contains(&"users".to_string()));

   let read_only = parse_sql("SELECT * FROM users WHERE name = 'update';");
   assert!(read_only.is_cacheable);
   assert!(!read_only.writes);

   let cte = parse_sql("WITH gone AS (DELETE FROM users RETURNING id) SELECT * FROM gone;");
   assert!(!cte.is_cacheable);
   assert!(cte.writes);
   assert!(cte.tables.contains(&"users".to_string()));
}

#[test]
fn test_parameterized_fingerprints() {
   let parsed = parse_sql("SELECT * FROM users WHERE id = $1;");
   assert!(parsed.is_cacheable);

   let first = compute_fingerprint_with_params(&parsed.normalized, &[Some(b"1".to_vec())], &[0]);
   let second = compute_fingerprint_with_params(&parsed.normalized, &[Some(b"2".to_vec())], &[0]);
   assert_ne!(first, second);

   let binary = compute_fingerprint_with_params(&parsed.normalized, &[Some(b"1".to_vec())], &[1]);
   assert_ne!(first, binary);
}

#[test]
fn test_stale_fill_is_dropped_after_invalidation() {
   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::new(storage);
   let parsed = parse_sql("SELECT id FROM users WHERE id = 11;");
   let rs = DbResultSet {
      columns: vec![ColumnInfo {
         name: "id".to_string(),
         type_oid: 23,
      }],
      rows: vec![DbRow {
         values: vec![DbValue::Int(11)],
      }],
      rows_affected: 1,
   };

   // Snapshot before the write lands, then invalidate while the SELECT is in
   // flight: the fill must be discarded instead of resurrecting stale rows.
   let versions = manager.table_versions(&parsed.tables);
   manager.invalidate_tables(&parsed.tables);
   assert!(!manager.store_cached_query_versioned(
      "db:",
      &parsed.tables,
      parsed.fingerprint,
      &rs,
      60_000,
      &versions,
   ));
   assert!(
      manager
         .get_encoded("db:", "users", parsed.fingerprint)
         .is_none()
   );
   assert!(
      manager
         .get_cached_query("db:", "users", parsed.fingerprint)
         .is_none()
   );

   // A snapshot taken after the invalidation still stores normally.
   let versions = manager.table_versions(&parsed.tables);
   assert!(manager.store_cached_query_versioned(
      "db:",
      &parsed.tables,
      parsed.fingerprint,
      &rs,
      60_000,
      &versions,
   ));
   assert!(
      manager
         .get_encoded("db:", "users", parsed.fingerprint)
         .is_some()
   );
}

#[test]
fn test_index_rebuild_restores_invalidation() {
   let storage = Arc::new(MemoryStorage::default());
   let parsed = parse_sql("SELECT id FROM users WHERE id = 7;");
   let rs = DbResultSet {
      columns: vec![ColumnInfo {
         name: "id".to_string(),
         type_oid: 23,
      }],
      rows: vec![DbRow {
         values: vec![DbValue::Int(7)],
      }],
      rows_affected: 1,
   };

   {
      let manager = DbCacheManager::new(storage.clone());
      manager.store_cached_query("db:", &parsed.tables, parsed.fingerprint, &rs, 60_000);
      assert!(
         manager
            .get_cached_query("db:", "users", parsed.fingerprint)
            .is_some()
      );
   }

   // Fresh manager over the same backing store simulates a process restart.
   let manager = DbCacheManager::new(storage.clone());
   assert_eq!(manager.tracked_key_count(), 0);
   assert_eq!(manager.rebuild_tracker("db:"), 1);
   assert_eq!(manager.tracked_key_count(), 1);

   let evicted = manager.invalidate_tables(&["users".to_string()]);
   assert_eq!(evicted, 1);
   assert!(
      manager
         .get_cached_query("db:", "users", parsed.fingerprint)
         .is_none()
   );
   assert!(
      storage
         .get(&make_cache_key("db:", "users", parsed.fingerprint))
         .is_none()
   );
   // The persisted index marker is dropped along with the result.
   assert!(
      storage
         .get(&format!("db:idx:users:{:016x}", parsed.fingerprint))
         .is_none()
   );
}

#[test]
fn test_flush_all_clears_results_and_index() {
   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::new(storage.clone());
   let parsed = parse_sql("SELECT id FROM users WHERE id = 9;");
   let rs = DbResultSet {
      columns: vec![ColumnInfo {
         name: "id".to_string(),
         type_oid: 23,
      }],
      rows: vec![DbRow {
         values: vec![DbValue::Int(9)],
      }],
      rows_affected: 1,
   };

   manager.store_cached_query("db:", &parsed.tables, parsed.fingerprint, &rs, 60_000);
   assert!(manager.flush_all("db:") >= 2); // result + index marker
   assert_eq!(manager.tracked_key_count(), 0);
   assert!(
      manager
         .get_cached_query("db:", "users", parsed.fingerprint)
         .is_none()
   );
   assert!(
      storage
         .get(&make_cache_key("db:", "users", parsed.fingerprint))
         .is_none()
   );
}

#[test]
fn test_extended_protocol_message_parsing() {
   let mut buf = Vec::new();

   let mut parse_body = Vec::new();
   parse_body.extend_from_slice(b"stmt1\0");
   parse_body.extend_from_slice(b"SELECT * FROM users WHERE id = $1\0");
   parse_body.extend_from_slice(&1i16.to_be_bytes());
   parse_body.extend_from_slice(&23u32.to_be_bytes());
   put_message(&mut buf, b'P', &parse_body);

   buf.extend_from_slice(&encode_bind(
      "p1",
      "stmt1",
      &[0],
      &[Some(b"42".to_vec())],
      &[0],
   ));

   let mut describe_body = Vec::new();
   describe_body.push(b'P');
   describe_body.extend_from_slice(b"p1\0");
   put_message(&mut buf, b'D', &describe_body);

   let mut execute_body = Vec::new();
   execute_body.extend_from_slice(b"p1\0");
   execute_body.extend_from_slice(&10i32.to_be_bytes());
   put_message(&mut buf, b'E', &execute_body);

   put_message(&mut buf, b'S', &[]);
   put_message(&mut buf, b'H', &[]);
   put_message(&mut buf, b'X', &[]);

   let mut reader = FrameReader::new(Cursor::new(buf));
   assert_eq!(
      reader.read_frontend(false).unwrap(),
      FrontendMessage::Parse {
         name: "stmt1".to_string(),
         sql: "SELECT * FROM users WHERE id = $1".to_string(),
         param_oids: vec![23],
      }
   );
   assert_eq!(
      reader.read_frontend(false).unwrap(),
      FrontendMessage::Bind {
         portal: "p1".to_string(),
         statement: "stmt1".to_string(),
         param_formats: vec![0],
         params: vec![Some(b"42".to_vec())],
         result_formats: vec![0],
      }
   );
   assert_eq!(
      reader.read_frontend(false).unwrap(),
      FrontendMessage::Describe {
         kind: b'P',
         name: "p1".to_string(),
      }
   );
   assert_eq!(
      reader.read_frontend(false).unwrap(),
      FrontendMessage::Execute {
         portal: "p1".to_string(),
         max_rows: 10,
      }
   );
   assert_eq!(reader.read_frontend(false).unwrap(), FrontendMessage::Sync);
   assert_eq!(reader.read_frontend(false).unwrap(), FrontendMessage::Flush);
   assert_eq!(
      reader.read_frontend(false).unwrap(),
      FrontendMessage::Terminate
   );
}

#[test]
fn test_copy_merge_and_savepoint_classification() {
   let copy_from = parse_sql("COPY users (id, name) FROM STDIN");
   assert!(copy_from.writes);
   assert_eq!(copy_from.tables, vec!["users".to_string()]);

   let copy_query = parse_sql("COPY (SELECT id FROM users) TO STDOUT");
   assert!(!copy_query.writes);
   assert!(!copy_query.is_cacheable);

   let merge = parse_sql(
      "MERGE INTO users u USING staged s ON u.id = s.id \
       WHEN MATCHED THEN UPDATE SET name = s.name",
   );
   assert!(merge.writes);
   assert!(merge.tables.contains(&"users".to_string()));

   assert_eq!(parse_sql("ROLLBACK").kind, QueryKind::Rollback);
   // ROLLBACK TO SAVEPOINT keeps the transaction (and earlier writes) open.
   assert_eq!(
      parse_sql("ROLLBACK TO SAVEPOINT before_write").kind,
      QueryKind::Other
   );
}

/// Comments are not part of a command, in the forms the parser reads and in
/// those left to the fallback scanner (`DEFERRABLE` is one).
#[test]
fn test_opening_a_transaction_is_recognized_around_comments() {
   for sql in [
      "BEGIN",
      "/* trace */ BEGIN",
      "-- trace\nBEGIN DEFERRABLE",
      "START /* trace */ TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ ONLY, DEFERRABLE",
   ] {
      assert_eq!(parse_sql(sql).kind, QueryKind::Begin, "{sql}");
   }
   for sql in [
      "SAVEPOINT here",
      "-- trace\nSAVEPOINT/* of /* the */ request */here",
      "/* of /* the */ request */ SAVEPOINT -- here\n here",
   ] {
      assert_eq!(parse_sql(sql).kind, QueryKind::Savepoint, "{sql}");
   }
   for sql in [
      "-- BEGIN\nSET work_mem = '8MB'",
      "/* SAVEPOINT */ SET work_mem = '8MB'",
      "RELEASE SAVEPOINT here",
   ] {
      let kind = parse_sql(sql).kind;
      assert!(
         !matches!(kind, QueryKind::Begin | QueryKind::Savepoint),
         "{sql}: {kind:?}"
      );
   }
}

fn text_row(values: &[&str]) -> DbRow {
   DbRow {
      values: values
         .iter()
         .map(|value| DbValue::Text(value.to_string()))
         .collect(),
   }
}

fn probe_result() -> DbResultSet {
   DbResultSet {
      columns: vec![ColumnInfo {
         name: "name".to_string(),
         type_oid: 25,
      }],
      rows: vec![DbRow {
         values: vec![DbValue::Text("alpha".to_string())],
      }],
      rows_affected: 1,
   }
}

#[test]
fn test_session_changes_and_catalog_metadata_are_extracted() {
   let set = parse_sql("SET search_path TO app, public");
   assert_eq!(set.kind, QueryKind::Set);
   assert_eq!(set.session_changes.len(), 1);
   assert!(matches!(
      set.session_changes[0],
      SessionChange::Set { local: false, .. }
   ));
   assert!(!set.is_cacheable);

   let local = parse_sql("SET LOCAL statement_timeout = '5s'");
   assert!(matches!(
      local.session_changes[0],
      SessionChange::Set { local: true, .. }
   ));

   let reset = parse_sql("RESET search_path");
   assert!(matches!(reset.session_changes[0], SessionChange::Reset));

   let discard = parse_sql("DISCARD ALL");
   assert!(matches!(
      discard.session_changes[0],
      SessionChange::DiscardAll
   ));

   // set_config(name, value, false) mutates the session through a function.
   let set_config = parse_sql("SELECT set_config('work_mem', '64MB', false)");
   assert!(set_config.mutates_session);

   let functional = parse_sql("SELECT my_stable_fn(), public.other_fn(id) FROM users");
   assert_eq!(
      functional.functions,
      vec!["my_stable_fn".to_string(), "public.other_fn".to_string()]
   );
   // The AST blocklist still rejects volatile functions without catalog data.
   assert!(!parse_sql("SELECT random() FROM users").is_cacheable);

   assert!(parse_sql("CREATE VIEW v AS SELECT id FROM users").schema_change);
   assert!(parse_sql("DROP TABLE users").schema_change);
   assert!(!parse_sql("SELECT id FROM users").schema_change);

   // Catalog relations are never shared between sessions.
   assert!(!parse_sql("SELECT * FROM pg_class").is_cacheable);
   assert!(!parse_sql("SELECT * FROM information_schema.tables").is_cacheable);
   assert!(parse_sql("SELECT * FROM public.users").is_cacheable);
}

#[test]
fn test_catalog_snapshot_marks_functions_and_expands_views() {
   let function_rows = vec![
      text_row(&["pg_catalog", "my_stable_fn"]),
      text_row(&["pg_catalog", "random"]),
   ];
   let view_rows = vec![
      text_row(&["user_view", "SELECT users.id FROM users", "public.users"]),
      text_row(&[
         "volatile_view",
         "SELECT random() AS r FROM users",
         "public.users",
      ]),
   ];
   let snapshot = CatalogSnapshot::from_rows(&function_rows, &view_rows);

   assert!(snapshot.is_volatile("my_stable_fn"));
   assert!(snapshot.is_volatile("pg_catalog.my_stable_fn"));
   assert!(!snapshot.is_volatile("lower"));
   assert!(snapshot.references_volatile_view(&["volatile_view".to_string()]));
   assert!(!snapshot.references_volatile_view(&["user_view".to_string()]));

   let expanded = snapshot.expand(&["user_view".to_string()]);
   assert!(expanded.contains(&"user_view".to_string()));
   assert!(expanded.contains(&"public.users".to_string()));
   assert!(expanded.contains(&"users".to_string()));

   let manager = DbCacheManager::new(Arc::new(MemoryStorage::default()));
   manager.install_catalog(snapshot);
   assert!(manager.catalog_ready());
   assert!(!manager.is_cacheable(&parse_sql(
      "SELECT id FROM users WHERE my_stable_fn(id) = 1"
   )));
   assert!(!manager.is_cacheable(&parse_sql("SELECT id FROM volatile_view")));
   assert!(manager.is_cacheable(&parse_sql("SELECT id FROM users WHERE id = 1")));
}

#[test]
fn test_external_write_detection_invalidates_changed_tables() {
   use std::sync::atomic::Ordering;

   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::new(storage);
   let parsed = parse_sql("SELECT id, name FROM users");
   let result = probe_result();
   manager.store_cached_query("db:", &parsed.tables, parsed.fingerprint, &result, 60_000);
   assert!(
      manager
         .get_cached_query("db:", "users", parsed.fingerprint)
         .is_some()
   );

   // The first observation only records a baseline.
   let baseline = vec![(
      "users".to_string(),
      TableCounters {
         inserts: 7,
         updates: 0,
         deletes: 0,
         schema: 1,
      },
   )];
   assert!(manager.apply_external_counters(baseline).is_empty());
   assert!(
      manager
         .get_cached_query("db:", "users", parsed.fingerprint)
         .is_some()
   );

   // A counter change means another backend wrote to the table.
   let changed = vec![(
      "users".to_string(),
      TableCounters {
         inserts: 7,
         updates: 1,
         deletes: 0,
         schema: 1,
      },
   )];
   let changed_tables = manager.apply_external_counters(changed);
   assert_eq!(changed_tables, vec!["users".to_string()]);
   assert!(
      manager
         .get_cached_query("db:", "users", parsed.fingerprint)
         .is_none()
   );
   assert_eq!(
      manager
         .metrics()
         .external_invalidations
         .load(Ordering::Relaxed),
      1
   );
}

#[test]
fn test_external_ddl_and_vanished_tables_invalidate() {
   let manager = DbCacheManager::new(Arc::new(MemoryStorage::default()));
   let result = probe_result();
   let queries = ["users", "orders", "items"].map(|table| {
      let parsed = parse_sql(&format!("SELECT id FROM {table}"));
      manager.store_cached_query("db:", &parsed.tables, parsed.fingerprint, &result, 60_000);
      (table, parsed.fingerprint)
   });
   let rows = |tables: &[(&str, u64)]| {
      tables
         .iter()
         .map(|&(table, schema)| {
            let counters = TableCounters {
               schema,
               ..TableCounters::default()
            };
            (table.to_string(), counters)
         })
         .collect::<Vec<_>>()
   };
   manager.apply_external_counters(rows(&[("users", 1), ("orders", 1), ("items", 1)]));

   // `users` was truncated or altered, `orders` dropped, `audit` created.
   let mut changed =
      manager.apply_external_counters(rows(&[("users", 2), ("items", 1), ("audit", 1)]));
   changed.sort();
   assert_eq!(changed, ["audit", "orders", "users"]);
   for (table, fingerprint) in queries {
      assert_eq!(
         manager
            .get_cached_query("db:", table, fingerprint)
            .is_some(),
         table == "items",
         "{table}"
      );
   }
}

/// `(view, base relation)` rows as `CATALOG_VIEWS_SQL` returns them; `regclass`
/// keeps the quotes of a mixed-case name.
fn views(rows: &[(&str, &str)]) -> CatalogSnapshot {
   let rows: Vec<DbRow> = rows
      .iter()
      .map(|(view, base)| DbRow {
         values: [view, &"select 1", base]
            .map(|text| DbValue::Text(text.to_string()))
            .to_vec(),
      })
      .collect();
   CatalogSnapshot::from_rows(&[], &rows)
}

/// Starts a fill of `sql` and returns what finishes it, as a session does.
fn begin_fill<'a>(manager: &'a DbCacheManager, sql: &str) -> impl FnOnce() -> bool + 'a {
   let parsed = parse_sql(sql);
   let tables = manager.expanded_tables(&parsed);
   let versions = manager.table_versions(&tables);
   move || {
      manager.store_cached_query_versioned(
         "db:",
         &tables,
         parsed.fingerprint,
         &probe_result(),
         60_000,
         &versions,
      )
   }
}

fn is_cached(manager: &DbCacheManager, sql: &str) -> bool {
   let parsed = parse_sql(sql);
   manager
      .get_encoded("db:", &parsed.tables[0], parsed.fingerprint)
      .is_some()
}

fn counters(rows: &[(&str, u64)]) -> Vec<(String, TableCounters)> {
   rows
      .iter()
      .map(|&(table, schema)| {
         let counters = TableCounters {
            schema,
            ..TableCounters::default()
         };
         (table.to_string(), counters)
      })
      .collect()
}

#[test]
fn test_a_poll_rejects_fills_whatever_the_spelling_of_the_table() {
   let manager = DbCacheManager::new(Arc::new(MemoryStorage::default()));
   manager.install_catalog(views(&[("v", "\"Users\"")]));
   for (write, read) in [
      (
         "UPDATE public.users SET id = 1",
         "SELECT id FROM public.users",
      ),
      ("UPDATE v SET id = 1", "SELECT id FROM v"),
   ] {
      // An earlier write through the proxy has versioned every spelling.
      manager.invalidate_tables(&manager.expanded_tables(&parse_sql(write)));
      let finish = begin_fill(&manager, read);
      manager.invalidate_tables(&["users".to_string()]);
      assert!(!finish(), "stale fill stored: {read}");
   }
}

#[test]
fn test_a_flush_rejects_fills_in_flight() {
   let manager = DbCacheManager::new(Arc::new(MemoryStorage::default()));
   let finish = begin_fill(&manager, "SELECT id FROM users");
   // A schema change through the proxy flushes while the query still runs.
   manager.flush_all("db:");
   assert!(!finish());
}

#[test]
fn test_nothing_is_cached_against_a_view_definition_that_changed() {
   let manager = DbCacheManager::new(Arc::new(MemoryStorage::default()));
   let read = "SELECT id FROM v";
   manager.install_catalog(views(&[("v", "a")]));
   manager.apply_external_counters(counters(&[("v", 1), ("a", 1), ("b", 1)]));
   assert!(begin_fill(&manager, read)());

   // `v` was redefined directly to read `b`; the catalog is not reloaded yet.
   manager.apply_external_counters(counters(&[("v", 2), ("a", 1), ("b", 1)]));
   assert!(!is_cached(&manager, read));
   assert!(!begin_fill(&manager, read)(), "registered against `a`");

   // Nor does a fill started before the reload slip in after it.
   let finish = begin_fill(&manager, read);
   manager.install_catalog(views(&[("v", "b")]));
   assert!(!finish());

   assert!(begin_fill(&manager, read)());
   manager.invalidate_tables(&["b".to_string()]);
   assert!(!is_cached(&manager, read));
}

#[test]
fn test_a_catalog_refresh_overtaken_by_a_change_stays_stale() {
   let manager = DbCacheManager::new(Arc::new(MemoryStorage::default()));
   assert!(manager.try_begin_catalog_refresh());
   // The definitions change while the refresh is reading them.
   manager.mark_catalog_stale();
   manager.install_catalog(views(&[("v", "a")]));
   assert!(!begin_fill(&manager, "SELECT id FROM v")());
}

#[test]
fn test_results_filled_without_a_view_dependency_are_dropped_when_it_loads() {
   let manager = DbCacheManager::new(Arc::new(MemoryStorage::default()));
   let read = "SELECT id FROM v";
   assert!(begin_fill(&manager, read)());
   manager.install_catalog(views(&[("v", "a"), ("v", "b")]));
   assert!(!is_cached(&manager, read), "registered without `a` and `b`");

   // Reloading the same definitions keeps the cache, in any row order and
   // however another `search_path` makes `regclass` spell the bases.
   assert!(begin_fill(&manager, read)());
   manager.install_catalog(views(&[("v", "b"), ("v", "a")]));
   manager.install_catalog(views(&[("v", "public.a"), ("v", "b")]));
   assert!(is_cached(&manager, read));
}

#[test]
fn test_a_list_expanded_under_a_replaced_catalog_is_not_cached() {
   let manager = DbCacheManager::new(Arc::new(MemoryStorage::default()));
   manager.install_catalog(views(&[("v", "a")]));
   manager.mark_catalog_stale();
   let parsed = parse_sql("SELECT id FROM v");
   let tables = manager.expanded_tables(&parsed);

   // Another session reloads between this one's expansion and its capture.
   manager.install_catalog(views(&[("v", "b")]));
   let versions = manager.table_versions(&tables);
   assert!(!manager.store_cached_query_versioned(
      "db:",
      &tables,
      parsed.fingerprint,
      &probe_result(),
      60_000,
      &versions,
   ));
   assert!(begin_fill(&manager, "SELECT id FROM v")());
}

/// Expansion stops after eight views, and a result whose tables are not all
/// known is not cached.
#[test]
fn test_views_are_cached_up_to_eight_deep() {
   for (depth, cached) in [(8, true), (9, false)] {
      let manager = DbCacheManager::new(Arc::new(MemoryStorage::default()));
      let names: Vec<String> = (1..=depth).map(|level| format!("v{level}")).collect();
      let chain: Vec<(&str, &str)> = names
         .iter()
         .enumerate()
         .map(|(level, view)| {
            let base = names.get(level + 1).map_or("t", String::as_str);
            (view.as_str(), base)
         })
         .collect();
      manager.install_catalog(views(&chain));
      assert_eq!(
         begin_fill(&manager, "SELECT id FROM v1")(),
         cached,
         "{depth}"
      );
   }
}

#[test]
fn test_every_table_a_select_reads_is_a_dependency() {
   for (sql, expected) in [
      ("SELECT id FROM ONLY parent", &["parent"][..]),
      ("SELECT id FROM a, ONLY b", &["a", "b"]),
      (
         "WITH t AS (SELECT id FROM public.t) SELECT id FROM t",
         &["public.t", "t"],
      ),
      (
         "WITH u AS (SELECT id FROM u) SELECT id FROM u, o",
         &["u", "o"],
      ),
      (
         "SELECT id FROM (WITH u AS (SELECT 1) SELECT * FROM u) x, u",
         &["u"],
      ),
      ("SELECT id FROM a UNION TABLE b", &["a", "b"]),
      (
         "SELECT id FROM a WHERE id IN (TABLE s.b)",
         &["a", "s.b", "b"],
      ),
   ] {
      let parsed = parse_sql(sql);
      assert!(parsed.is_cacheable, "{sql}");
      let mut tables = parsed.tables.clone();
      let mut expected = expected.to_vec();
      tables.sort();
      expected.sort();
      assert_eq!(tables, expected, "{sql}");
   }
   for (sql, table) in [
      ("UPDATE ONLY users SET a = 1", "users"),
      ("DELETE FROM ONLY users", "users"),
      ("TRUNCATE ONLY users", "users"),
   ] {
      let parsed = parse_sql(sql);
      assert!(parsed.writes, "{sql}");
      assert_eq!(parsed.tables, [table], "{sql}");
   }
   assert!(parse_sql("REFRESH MATERIALIZED VIEW CONCURRENTLY public.mv").schema_change);
   // Where the names cannot be known, nothing is cached.
   for sql in [
      "SELECT * FROM ROWS FROM (generate_series(1, 2)), a",
      "SELECT id FROM U&\"d\\0061ta\"",
   ] {
      assert!(!parse_sql(sql).is_cacheable, "{sql}");
   }
}

#[test]
fn test_volatile_functions_are_found_whatever_their_spelling() {
   let text = |values: &[&str]| DbRow {
      values: values
         .iter()
         .map(|v| DbValue::Text(v.to_string()))
         .collect(),
   };
   let manager = DbCacheManager::new(Arc::new(MemoryStorage::default()));
   manager.install_catalog(CatalogSnapshot::from_rows(
      &[text(&["app", "MyFn"])],
      &[
         // Two schemas each have a view `same`; only the second is volatile.
         text(&["same", "select 1", "a"]),
         text(&["same", "select app.\"MyFn\"()", "b"]),
         text(&["calls", "select \"MyFn\"() from a", "a"]),
      ],
   ));
   for sql in [
      "SELECT MyFn() FROM t",
      "SELECT \"MyFn\"() FROM t",
      "SELECT app.\"MyFn\"() FROM t",
      "SELECT id FROM same",
      "SELECT id FROM calls",
   ] {
      assert!(!manager.is_cacheable(&parse_sql(sql)), "{sql}");
   }
   assert!(manager.is_cacheable(&parse_sql("SELECT id FROM t")));
}

#[test]
fn test_tracked_table_names_reflects_active_cache() {
   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::new(storage);
   assert!(manager.tracked_table_names().is_empty());

   let parsed = parse_sql("SELECT u.id, o.total FROM users u JOIN orders o ON u.id = o.user_id");
   let result = probe_result();
   manager.store_cached_query("db:", &parsed.tables, parsed.fingerprint, &result, 60_000);

   let tables = manager.tracked_table_names();
   assert_eq!(tables, vec!["orders".to_string(), "users".to_string()]);

   manager.invalidate_tables(&["users".to_string()]);
   assert!(manager.tracked_table_names().is_empty());
}

#[test]
fn test_capacity_limit_evicts_tracked_entries() {
   use std::sync::atomic::Ordering;

   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::with_limits(
      storage,
      CacheLimits {
         max_keys: 2,
         ttl_jitter_pct: 0,
         sync_interval_ms: 0,
      },
   );
   let result = probe_result();
   for index in 0..3 {
      let parsed = parse_sql(&format!("SELECT id FROM t{index}"));
      manager.store_cached_query("db:", &parsed.tables, parsed.fingerprint, &result, 60_000);
   }

   assert_eq!(manager.tracked_key_count(), 2);
   assert_eq!(
      manager.metrics().capacity_evictions.load(Ordering::Relaxed),
      1
   );
}

#[test]
fn test_single_flight_coalesces_fillers() {
   let manager = Arc::new(DbCacheManager::new(Arc::new(MemoryStorage::default())));
   let guard = manager.begin_fill("db:users:abc").expect("first loader");

   // A second loader must not start while the first is in flight.
   assert!(manager.begin_fill("db:users:abc").is_none());

   let waiter = Arc::clone(&manager);
   let handle = std::thread::spawn(move || waiter.wait_for_fill("db:users:abc"));
   std::thread::sleep(std::time::Duration::from_millis(20));
   drop(guard);
   assert!(handle.join().expect("waiter thread"));

   // Once the leader finishes, the slot is reusable.
   assert!(manager.begin_fill("db:users:abc").is_some());
}

#[test]
fn test_stats_report_counters_and_gauges() {
   use std::collections::HashMap;

   let manager = DbCacheManager::new(Arc::new(MemoryStorage::default()));
   let parsed = parse_sql("SELECT id, name FROM users");
   let result = probe_result();
   manager.store_cached_query("db:", &parsed.tables, parsed.fingerprint, &result, 60_000);
   assert!(
      manager
         .get_encoded("db:", "users", parsed.fingerprint)
         .is_some()
   );

   let stats: HashMap<&str, u64> = manager.stats().into_iter().collect();
   assert_eq!(stats["fills"], 1);
   assert_eq!(stats["hits"], 1);
   assert_eq!(stats["tracked_keys"], 1);
   assert_eq!(stats["encoded_entries"], 1);
   assert_eq!(stats["max_keys"], 100_000);
}

#[cfg(unix)]
fn wait_until(timeout: std::time::Duration, mut condition: impl FnMut() -> bool) -> bool {
   let deadline = std::time::Instant::now() + timeout;
   while std::time::Instant::now() < deadline {
      if condition() {
         return true;
      }
      std::thread::sleep(std::time::Duration::from_millis(20));
   }
   condition()
}

#[cfg(unix)]
#[test]
fn test_bus_propagates_invalidations_between_managers() {
   use std::sync::atomic::Ordering;
   use std::time::{Duration, SystemTime, UNIX_EPOCH};

   let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap()
      .as_nanos();
   let path = std::env::temp_dir().join(format!("fyrodb-bus-{}-{nanos}.sock", std::process::id()));
   let path = path.to_string_lossy().to_string();

   let manager_a = Arc::new(DbCacheManager::new(Arc::new(MemoryStorage::default())));
   let manager_b = Arc::new(DbCacheManager::new(Arc::new(MemoryStorage::default())));
   let bus_a = fyro_dbcache::bus::start(&path, Arc::clone(&manager_a), "db:".to_string())
      .expect("start bus a");
   let bus_b = fyro_dbcache::bus::start(&path, Arc::clone(&manager_b), "db:".to_string())
      .expect("start bus b");
   assert!(wait_until(Duration::from_secs(5), || {
      manager_a.metrics().bus_connected.load(Ordering::Relaxed)
         && manager_b.metrics().bus_connected.load(Ordering::Relaxed)
   }));

   // Entries stored after both peers joined are invalidated across processes.
   let parsed = parse_sql("SELECT id, name FROM users");
   manager_b.store_cached_query(
      "db:",
      &parsed.tables,
      parsed.fingerprint,
      &probe_result(),
      60_000,
   );
   assert!(
      manager_b
         .get_cached_query("db:", "users", parsed.fingerprint)
         .is_some()
   );

   bus_a.invalidate(&["users".to_string()]);
   assert!(wait_until(Duration::from_secs(5), || {
      manager_b
         .get_cached_query("db:", "users", parsed.fingerprint)
         .is_none()
   }));

   // A flush broadcast clears unrelated local entries too.
   let orders = parse_sql("SELECT id FROM orders");
   manager_b.store_cached_query(
      "db:",
      &orders.tables,
      orders.fingerprint,
      &probe_result(),
      60_000,
   );
   bus_a.flush();
   assert!(wait_until(Duration::from_secs(5), || {
      manager_b
         .get_cached_query("db:", "orders", orders.fingerprint)
         .is_none()
   }));
   assert!(
      manager_b
         .metrics()
         .bus_messages_received
         .load(Ordering::Relaxed)
         >= 2
   );

   // A manager that joins with persisted keys flushes them: the broker may
   // have relayed invalidations while this process was not listening.
   let late = Arc::new(DbCacheManager::new(Arc::new(MemoryStorage::default())));
   let late_parsed = parse_sql("SELECT id FROM accounts");
   late.store_cached_query(
      "db:",
      &late_parsed.tables,
      late_parsed.fingerprint,
      &probe_result(),
      60_000,
   );
   let _late_bus = fyro_dbcache::bus::start(&path, Arc::clone(&late), "db:".to_string())
      .expect("start late bus");
   assert!(wait_until(Duration::from_secs(5), || {
      late
         .get_cached_query("db:", "accounts", late_parsed.fingerprint)
         .is_none()
   }));

   // Keep the publishers alive until the assertions complete.
   drop((bus_a, bus_b));
}

/// Sessions and pooled connections may predate a change that a broker relayed
/// before this process could join it, whether or not anything is cached.
#[cfg(unix)]
#[test]
fn test_a_first_join_of_the_bus_moves_the_context_epoch() {
   use std::os::unix::net::UnixListener;
   use std::time::Duration;

   let directory = std::env::temp_dir().join(format!("fyrodb-late-{}", std::process::id()));
   let staging = directory.with_extension("staging");
   let _ = std::fs::remove_dir_all(&directory);
   let _ = std::fs::remove_dir_all(&staging);
   let manager = Arc::new(DbCacheManager::new(Arc::new(MemoryStorage::default())));
   let epoch = manager.context_epoch();
   // Nothing can be reached or bound until the directory exists.
   let path = directory.join("bus.sock");
   let _bus = fyro_dbcache::bus::start(
      path.to_str().unwrap(),
      Arc::clone(&manager),
      "db:".to_string(),
   )
   .expect("start bus");

   std::fs::create_dir(&staging).unwrap();
   let _broker = UnixListener::bind(staging.join("bus.sock")).unwrap();
   std::fs::rename(&staging, &directory).unwrap();
   assert!(wait_until(Duration::from_secs(5), || {
      manager.context_epoch() != epoch
   }));
   std::fs::remove_dir_all(&directory).unwrap();
}

#[test]
fn test_parse_cache_same_arc_on_repeated_calls() {
   let cache = ParsedQueryCache::default();
   let sql = "SELECT id, name FROM customers WHERE id = 1;";
   let first = cache.get_or_parse(sql);
   let second = cache.get_or_parse(sql);
   // Repeated calls must return the same Arc (no extra parse).
   assert!(Arc::ptr_eq(&first, &second));
   assert_eq!(cache.len(), 1);
}

#[test]
fn test_parse_cache_distinct_sqls_produce_distinct_arcs() {
   let cache = ParsedQueryCache::default();
   let a = cache.get_or_parse("SELECT 1;");
   let b = cache.get_or_parse("SELECT 2;");
   assert!(!Arc::ptr_eq(&a, &b));
   assert_eq!(cache.len(), 2);
}

#[test]
fn test_parse_cache_concurrent_hits_return_consistent_result() {
   use std::thread;
   let cache = Arc::new(ParsedQueryCache::default());
   let sql = "SELECT id, email FROM accounts WHERE id = $1;";
   // Pre-seed so the first writer wins; all concurrent readers see the same Arc.
   let expected = cache.get_or_parse(sql);

   let mut handles = Vec::new();
   for _ in 0..16 {
      let c = Arc::clone(&cache);
      handles.push(thread::spawn(move || c.get_or_parse(sql)));
   }
   for h in handles {
      let got = h.join().unwrap();
      assert_eq!(got.fingerprint, expected.fingerprint);
      assert_eq!(got.tables, expected.tables);
   }
}

#[test]
fn test_parse_cache_manager_analyze_caches_across_calls() {
   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::new(storage);
   let sql = "SELECT u.id, o.total FROM users u JOIN orders o ON u.id = o.user_id WHERE u.id = 5;";

   assert_eq!(manager.parsed_cache_len(), 0);
   let a = manager.analyze(sql);
   assert_eq!(manager.parsed_cache_len(), 1);
   let b = manager.analyze(sql);
   // Same entry reused — cache length does not grow.
   assert_eq!(manager.parsed_cache_len(), 1);
   assert!(Arc::ptr_eq(&a, &b));
}

#[test]
fn test_parse_cache_fingerprint_is_stable() {
   let cache = ParsedQueryCache::default();
   let sql = "SELECT id FROM widgets WHERE active = true;";
   let fp1 = cache.get_or_parse(sql).fingerprint;
   let fp2 = cache.get_or_parse(sql).fingerprint;
   let fp3 = ParsedQueryCache::default().get_or_parse(sql).fingerprint;
   assert_eq!(fp1, fp2);
   assert_eq!(fp1, fp3);
}

#[test]
fn test_analyze_bound_empty_params_equals_base_fingerprint() {
   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::new(storage);
   let sql = "SELECT id FROM widgets WHERE id = 1;";
   let (parsed, fp) = manager.analyze_bound(sql, &[], &[]);
   assert_eq!(fp, parsed.fingerprint);
}

#[test]
fn test_analyze_bound_different_params_produce_different_fingerprints() {
   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::new(storage);
   let sql = "SELECT id FROM users WHERE id = $1;";
   let p42 = Some(b"42".to_vec());
   let p99 = Some(b"99".to_vec());
   let (_, fp42) = manager.analyze_bound(sql, &[p42], &[]);
   let (_, fp99) = manager.analyze_bound(sql, &[p99], &[]);
   assert_ne!(fp42, fp99);
}

#[test]
fn test_get_encoded_returns_none_on_miss() {
   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::new(storage);
   let result = manager.get_encoded("db:", "users", 0xdeadbeef_u64);
   assert!(result.is_none());
}

#[test]
fn test_get_encoded_returns_wire_bytes_after_store() {
   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::new(storage);
   let sql = "SELECT id, username FROM users WHERE id = 1;";
   let parsed = parse_sql(sql);
   let rs = make_one_row_result();
   manager.store_cached_query("db:", &parsed.tables, parsed.fingerprint, &rs, 60_000);

   let entry = manager
      .get_encoded("db:", "users", parsed.fingerprint)
      .expect("expected encoded entry");
   let mut buf = Vec::new();
   entry.write_simple_response(&mut buf);
   // A valid response must start with RowDescription ('T').
   assert_eq!(buf[0], b'T', "response must start with RowDescription");
   // ReadyForQuery message is [b'Z', 0, 0, 0, 5, status]; find it in the tail.
   // The last byte is the transaction-status byte ('I', 'T', or 'E'), not 'Z'.
   assert!(
      buf.len() >= 6 && buf[buf.len() - 6] == b'Z',
      "response must contain ReadyForQuery ('Z') message; last 6 bytes: {:?}",
      &buf[buf.len().saturating_sub(6)..]
   );
}

#[test]
fn test_store_overwrite_replaces_entry() {
   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::new(storage);
   let sql = "SELECT id FROM widgets WHERE id = 1;";
   let parsed = parse_sql(sql);

   let rs1 = DbResultSet {
      columns: vec![ColumnInfo {
         name: "id".to_string(),
         type_oid: 23,
      }],
      rows: vec![DbRow {
         values: vec![DbValue::Int(1)],
      }],
      rows_affected: 1,
   };
   let rs2 = DbResultSet {
      columns: vec![ColumnInfo {
         name: "id".to_string(),
         type_oid: 23,
      }],
      rows: vec![DbRow {
         values: vec![DbValue::Int(999)],
      }],
      rows_affected: 1,
   };

   manager.store_cached_query("db:", &parsed.tables, parsed.fingerprint, &rs1, 60_000);
   manager.store_cached_query("db:", &parsed.tables, parsed.fingerprint, &rs2, 60_000);

   // Should return the second (overwritten) entry.
   let entry = manager
      .get_encoded("db:", "widgets", parsed.fingerprint)
      .expect("entry should exist");
   let mut buf = Vec::new();
   entry.write_simple_response(&mut buf);
   // DataRow body should contain "999".
   let response_str = String::from_utf8_lossy(&buf);
   assert!(response_str.contains("999"));
}

#[test]
fn test_encoded_cache_concurrent_readers() {
   use std::thread;
   let storage = Arc::new(MemoryStorage::default());
   let manager = Arc::new(DbCacheManager::new(storage));
   let sql = "SELECT id, status FROM orders WHERE id = 7;";
   let parsed = parse_sql(sql);
   manager.store_cached_query(
      "db:",
      &parsed.tables,
      parsed.fingerprint,
      &make_one_row_result(),
      60_000,
   );

   let mut handles = Vec::new();
   for _ in 0..16 {
      let mgr = Arc::clone(&manager);
      let fp = parsed.fingerprint;
      handles.push(thread::spawn(move || {
         for _ in 0..1_000 {
            let r = mgr.get_encoded("db:", "orders", fp);
            assert!(r.is_some());
         }
      }));
   }
   for h in handles {
      h.join().unwrap();
   }
}

#[test]
fn test_invalidate_single_table_leaves_others_intact() {
   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::new(storage);

   let users_sql = "SELECT id FROM users WHERE id = 1;";
   let orders_sql = "SELECT id FROM orders WHERE id = 1;";
   let up = parse_sql(users_sql);
   let op = parse_sql(orders_sql);
   let rs = make_one_row_result();
   manager.store_cached_query("db:", &up.tables, up.fingerprint, &rs, 60_000);
   manager.store_cached_query("db:", &op.tables, op.fingerprint, &rs, 60_000);

   let evicted = manager.invalidate_tables(&["users".to_string()]);
   assert_eq!(evicted, 1);
   assert!(
      manager
         .get_cached_query("db:", "users", up.fingerprint)
         .is_none()
   );
   assert!(
      manager
         .get_cached_query("db:", "orders", op.fingerprint)
         .is_some()
   );
}

#[test]
fn test_invalidate_joined_query_when_any_constituent_table_is_written() {
   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::new(storage);

   let join_sql = "SELECT u.id, p.title FROM users u JOIN posts p ON u.id = p.author_id;";
   let parsed = parse_sql(join_sql);
   assert!(parsed.tables.contains(&"users".to_string()));
   assert!(parsed.tables.contains(&"posts".to_string()));

   manager.store_cached_query(
      "db:",
      &parsed.tables,
      parsed.fingerprint,
      &make_one_row_result(),
      60_000,
   );

   // Write to 'posts' → should invalidate the JOIN entry.
   let evicted = manager.invalidate_tables(&["posts".to_string()]);
   assert_eq!(evicted, 1);
   assert!(
      manager
         .get_cached_query("db:", "users", parsed.fingerprint)
         .is_none()
   );
}

#[test]
fn test_flush_all_clears_encoded_and_json_caches() {
   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::new(storage);

   for i in 0..10u64 {
      let rs = make_one_row_result();
      manager.store_cached_query("db:", &["t1".to_string()], i, &rs, 60_000);
   }
   assert!(manager.get_encoded("db:", "t1", 0).is_some());

   manager.flush_all("db:");
   for i in 0..10u64 {
      assert!(manager.get_encoded("db:", "t1", i).is_none());
   }
}

#[test]
fn test_fingerprint_normalizes_whitespace() {
   // Normalizer collapses multiple spaces between tokens and lowercases keywords.
   let a = parse_sql("SELECT id FROM users WHERE id = 1;");
   let b = parse_sql("  SELECT   id  FROM  users  WHERE  id  =  1;  ");
   assert_eq!(a.fingerprint, b.fingerprint, "normalized forms must match");
}

#[test]
fn test_fingerprint_normalizes_keyword_case() {
   let a = parse_sql("SELECT id FROM users WHERE id = 1;");
   let b = parse_sql("select id from users where id = 1;");
   assert_eq!(a.fingerprint, b.fingerprint);
}

#[test]
fn fingerprint_preserves_postgres_literal_and_line_comment_semantics() {
   for (left, right) in [
      (
         "SELECT $$Mixed Case$$ FROM users",
         "SELECT $$mixed  case$$ FROM users",
      ),
      (
         "SELECT $tag$Mixed Case$tag$ FROM users",
         "SELECT $tag$mixed  case$tag$ FROM users",
      ),
      (
         "SELECT E'It\\'s A' FROM users",
         "SELECT E'It\\'s a' FROM users",
      ),
      (
         "SELECT 1 -- note\nFROM users",
         "SELECT 1 -- note FROM users",
      ),
   ] {
      assert_ne!(parse_sql(left).fingerprint, parse_sql(right).fingerprint);
   }
}

#[test]
fn test_fingerprint_distinguishes_different_tables() {
   let a = parse_sql("SELECT id FROM users WHERE id = 1;");
   let b = parse_sql("SELECT id FROM orders WHERE id = 1;");
   assert_ne!(a.fingerprint, b.fingerprint);
}

#[test]
fn test_parameterized_fingerprint_varies_with_param_value() {
   let sql = "SELECT id FROM users WHERE id = $1;";
   let parsed = parse_sql(sql);
   let p42 = Some(b"42".to_vec());
   let p43 = Some(b"43".to_vec());
   let fp42 = compute_fingerprint_with_params(&parsed.normalized, std::slice::from_ref(&p42), &[]);
   let fp43 = compute_fingerprint_with_params(&parsed.normalized, std::slice::from_ref(&p43), &[]);
   assert_ne!(fp42, fp43);
}

#[test]
fn test_parameterized_fingerprint_stable_across_calls() {
   let sql = "SELECT id FROM users WHERE id = $1;";
   let parsed = parse_sql(sql);
   let param = Some(b"42".to_vec());
   let fp1 = compute_fingerprint_with_params(&parsed.normalized, std::slice::from_ref(&param), &[]);
   let fp2 = compute_fingerprint_with_params(&parsed.normalized, std::slice::from_ref(&param), &[]);
   assert_eq!(fp1, fp2);
}

#[test]
fn test_analyze_cache_hot_path_completes_quickly() {
   // 500k analyze() calls on the same SQL should complete in well under 2s
   // even on slow CI — this guards against accidental lock contention regressions.
   use std::time::Instant;
   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::new(storage);
   let sql = "SELECT id, username, email FROM users WHERE id = 42;";
   manager.analyze(sql); // warm the cache

   let start = Instant::now();
   for _ in 0..500_000 {
      std::hint::black_box(manager.analyze(sql));
   }
   let elapsed = start.elapsed();
   assert!(
      elapsed.as_secs() < 2,
      "analyze() cache hit took {}ms for 500k calls — too slow",
      elapsed.as_millis()
   );
}

#[test]
fn test_encoded_cache_hot_path_completes_quickly() {
   use std::time::Instant;
   let storage = Arc::new(MemoryStorage::default());
   let manager = DbCacheManager::new(storage);
   let sql = "SELECT id, username FROM users WHERE id = 1;";
   let parsed = parse_sql(sql);
   manager.store_cached_query(
      "db:",
      &parsed.tables,
      parsed.fingerprint,
      &make_one_row_result(),
      60_000,
   );
   let fp = parsed.fingerprint;

   let start = Instant::now();
   for _ in 0..500_000 {
      std::hint::black_box(manager.get_encoded("db:", "users", fp));
   }
   let elapsed = start.elapsed();
   assert!(
      elapsed.as_secs() < 2,
      "get_encoded() cache hit took {}ms for 500k calls — too slow",
      elapsed.as_millis()
   );
}

fn make_one_row_result() -> DbResultSet {
   DbResultSet {
      columns: vec![
         ColumnInfo {
            name: "id".to_string(),
            type_oid: 23,
         },
         ColumnInfo {
            name: "name".to_string(),
            type_oid: 25,
         },
      ],
      rows: vec![DbRow {
         values: vec![DbValue::Int(42), DbValue::Text("test".to_string())],
      }],
      rows_affected: 1,
   }
}

// Storage that runs a hook right after a value is read, to land an
// invalidation exactly between the read and the in-memory promotion.
struct RacingStorage {
   inner: MemoryStorage,
   after_read: parking_lot::Mutex<Option<Box<dyn FnOnce() + Send>>>,
   on_del: parking_lot::Mutex<Option<Box<dyn Fn() + Send>>>,
}

impl DbCacheStorage for RacingStorage {
   fn get(&self, key: &str) -> Option<String> {
      self.inner.get(key)
   }
   fn get_with_expiry(&self, key: &str) -> Option<(String, u64)> {
      let value = self.inner.get_with_expiry(key);
      if let Some(hook) = self.after_read.lock().take() {
         hook();
      }
      value
   }
   fn set(&self, key: &str, value: &str, ttl_ms: u64) {
      self.inner.set(key, value, ttl_ms)
   }
   fn del(&self, key: &str) -> bool {
      if let Some(hook) = self.on_del.lock().as_ref() {
         hook();
      }
      self.inner.del(key)
   }
   fn scan_prefix(&self, prefix: &str) -> Vec<(String, Option<String>)> {
      self.inner.scan_prefix(prefix)
   }
   fn is_local(&self) -> bool {
      true
   }
}

fn one_row(text: &str) -> DbResultSet {
   DbResultSet {
      columns: vec![ColumnInfo {
         name: "name".to_string(),
         type_oid: 25,
      }],
      rows: vec![DbRow {
         values: vec![DbValue::Text(text.to_string())],
      }],
      rows_affected: 1,
   }
}

#[test]
fn test_stored_result_invalidated_mid_promotion_is_not_resurrected() {
   let storage = Arc::new(RacingStorage {
      inner: MemoryStorage::default(),
      after_read: parking_lot::Mutex::new(None),
      on_del: parking_lot::Mutex::new(None),
   });
   let parsed = parse_sql("SELECT name FROM users WHERE id = 1");
   let tables = vec!["users".to_string()];
   {
      // A previous process filled the cache; only the persisted JSON survives.
      let before = DbCacheManager::new(storage.clone());
      before.store_cached_query("db:", &tables, parsed.fingerprint, &one_row("old"), 60_000);
   }
   let manager = Arc::new(DbCacheManager::new(storage.clone()));
   assert_eq!(manager.rebuild_tracker("db:"), 1);
   assert!(
      manager
         .get_encoded("db:", "users", parsed.fingerprint)
         .is_none()
   );

   // A write to users is invalidated right after the stored row was read.
   let writer = Arc::clone(&manager);
   *storage.after_read.lock() = Some(Box::new(move || {
      writer.invalidate_tables(&["users".to_string()]);
   }));
   let served = manager.load_stored("db:", &parsed.tables, &tables, parsed.fingerprint);
   assert!(
      served.is_none(),
      "a result invalidated during the read must be a miss"
   );
   assert!(
      manager
         .get_encoded("db:", "users", parsed.fingerprint)
         .is_none(),
      "the stale result must not come back into the in-memory cache"
   );

   // A later fill is cached normally and invalidated by the next write.
   let versions = manager.table_versions(&tables);
   assert!(manager.store_cached_query_versioned(
      "db:",
      &tables,
      parsed.fingerprint,
      &one_row("new"),
      60_000,
      &versions
   ));
   manager.invalidate_tables(&tables);
   assert!(
      manager
         .get_encoded("db:", "users", parsed.fingerprint)
         .is_none()
   );
}

#[test]
fn test_promoted_result_keeps_the_stored_deadline() {
   let storage = Arc::new(MemoryStorage::default());
   let parsed = parse_sql("SELECT name FROM users WHERE id = 2");
   let tables = vec!["users".to_string()];
   DbCacheManager::new(storage.clone()).store_cached_query(
      "db:",
      &tables,
      parsed.fingerprint,
      &one_row("x"),
      2_000,
   );
   let key = make_cache_key("db:", "users", parsed.fingerprint);
   let (_, stored_deadline) = storage.get_with_expiry(&key).unwrap();
   std::thread::sleep(std::time::Duration::from_millis(300));

   let manager = DbCacheManager::new(storage);
   manager.rebuild_tracker("db:");
   assert!(
      manager
         .load_stored("db:", &parsed.tables, &tables, parsed.fingerprint)
         .is_some()
   );
   let encoded = manager
      .get_encoded("db:", "users", parsed.fingerprint)
      .unwrap();
   assert_eq!(
      encoded.expires_at_ms, stored_deadline,
      "promotion must not grant a fresh full TTL"
   );
}

#[cfg(unix)]
#[test]
fn test_a_stuck_bus_peer_cannot_stall_other_processes() {
   use std::sync::atomic::Ordering;
   use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

   let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap()
      .as_nanos();
   let path = std::env::temp_dir().join(format!(
      "fyrodb-bus-stuck-{}-{nanos}.sock",
      std::process::id()
   ));
   let path = path.to_string_lossy().to_string();

   let manager_a = Arc::new(DbCacheManager::new(Arc::new(MemoryStorage::default())));
   let manager_b = Arc::new(DbCacheManager::new(Arc::new(MemoryStorage::default())));
   let bus_a = fyro_dbcache::bus::start(&path, Arc::clone(&manager_a), "db:".to_string())
      .expect("start bus a");
   assert!(wait_until(Duration::from_secs(5), || {
      manager_a.metrics().bus_connected.load(Ordering::Relaxed)
   }));
   let _bus_b = fyro_dbcache::bus::start(&path, Arc::clone(&manager_b), "db:".to_string())
      .expect("start bus b");
   assert!(wait_until(Duration::from_secs(5), || {
      manager_b.metrics().bus_connected.load(Ordering::Relaxed)
   }));
   // A process that joined the bus and then froze: it never reads again.
   let _stuck = std::os::unix::net::UnixStream::connect(&path).expect("stuck peer");
   std::thread::sleep(Duration::from_millis(100));

   // Far more invalidation traffic than the stuck peer's socket buffers hold.
   let tables: Vec<String> = (0..4_000).map(|i| format!("table_{i:06}")).collect();
   let (done_tx, done_rx) = std::sync::mpsc::channel();
   let publisher = Arc::clone(&bus_a);
   let publishing = tables.clone();
   std::thread::spawn(move || {
      let started = Instant::now();
      for _ in 0..200 {
         publisher.invalidate(&publishing);
      }
      let _ = done_tx.send(started.elapsed());
   });
   let elapsed = done_rx
      .recv_timeout(Duration::from_secs(30))
      .expect("publishing stalled behind a peer that stopped reading");
   assert!(
      elapsed < Duration::from_secs(15),
      "publishing took {elapsed:?}"
   );

   // The healthy peer still receives new invalidations afterwards.
   let parsed = parse_sql("SELECT id, name FROM users");
   assert!(wait_until(Duration::from_secs(10), || {
      manager_b.metrics().bus_connected.load(Ordering::Relaxed)
   }));
   manager_b.store_cached_query(
      "db:",
      &parsed.tables,
      parsed.fingerprint,
      &probe_result(),
      60_000,
   );
   assert!(wait_until(Duration::from_secs(10), || {
      bus_a.invalidate(&["users".to_string()]);
      manager_b
         .get_cached_query("db:", "users", parsed.fingerprint)
         .is_none()
   }));
}

#[test]
fn test_invalidation_retires_connection_copies_before_deleting() {
   let storage = Arc::new(RacingStorage {
      inner: MemoryStorage::default(),
      after_read: parking_lot::Mutex::new(None),
      on_del: parking_lot::Mutex::new(None),
   });
   let manager = Arc::new(DbCacheManager::new(storage.clone()));
   let tables = vec!["users".to_string()];
   for id in 0..20 {
      let parsed = parse_sql(&format!("SELECT name FROM users WHERE id = {id}"));
      manager.store_cached_query("db:", &tables, parsed.fingerprint, &one_row("x"), 60_000);
   }
   // A connection-local copy is valid while the generation it saw holds.
   let seen = manager.generation();
   let observer = Arc::clone(&manager);
   let stale_during_delete = Arc::new(std::sync::atomic::AtomicBool::new(false));
   let flag = Arc::clone(&stale_during_delete);
   *storage.on_del.lock() = Some(Box::new(move || {
      if observer.generation() == seen {
         flag.store(true, std::sync::atomic::Ordering::SeqCst);
      }
   }));
   assert!(manager.invalidate_tables(&tables) > 0);
   assert!(
      !stale_during_delete.load(std::sync::atomic::Ordering::SeqCst),
      "a copy taken before the invalidation still validated while entries were being deleted"
   );
}

/// What can switch the role or session authorization is probed again, however it
/// is written; other statements are not.
#[test]
fn every_spelling_of_a_role_switch_is_probed_again() {
   for sql in [
      "SET ROLE reader",
      "set role 'reader'",
      "SET ROLE NONE",
      "SET SESSION ROLE reader",
      "SET LOCAL ROLE reader",
      "SET role = reader",
      "SET role TO DEFAULT",
      "SET \"role\" TO DEFAULT",
      "SET \"ROLE\" = 'reader'",
      "/* a */ SeT /* b /* c */ */ -- d\n RoLe reader",
      "SET SESSION AUTHORIZATION reader",
      "SET SESSION AUTHORIZATION DEFAULT",
      "SET LOCAL SESSION AUTHORIZATION reader",
      "SET SESSION SESSION AUTHORIZATION reader",
      "SET session_authorization = 'reader'",
      "SET U&\"r\\006Fle\" = 'reader'",
      "RESET ROLE",
      "RESET \"Role\"",
      "RESET SESSION AUTHORIZATION",
      "RESET session_authorization",
      "BEGIN; SET ROLE reader; COMMIT",
      "SELECT 1; SET ROLE reader",
      "DO $$ BEGIN SET ROLE reader; END $$",
      "CALL switch_roles()",
      "SELECT \"set_config\" ('role', 'reader', false)",
      "SELECT U&\"set\\005Fconfig\"('role', 'reader', false)",
   ] {
      let parsed = parse_sql(sql);
      assert!(
         parsed.session_changes.contains(&SessionChange::Identity),
         "{sql}"
      );
   }

   // A switch alone leaves the history alone: the probe shows what it did.
   for sql in ["SET ROLE reader", "RESET SESSION AUTHORIZATION"] {
      assert_eq!(
         parse_sql(sql).session_changes,
         [SessionChange::Identity],
         "{sql}"
      );
   }
   let both = parse_sql("SET ROLE reader; SET app.tenant = 'a'");
   assert!(matches!(both.session_changes[0], SessionChange::Set { .. }));
   assert_eq!(both.session_changes.last(), Some(&SessionChange::Identity));

   for sql in [
      "SET search_path = role",
      "SET timezone = 'UTC'",
      "SET role.name = 'custom'",
      "SET app.role = 'x'",
      "RESET ALL",
      "RESET search_path",
      "SELECT role FROM users",
      "UPDATE users SET role = 'reader'",
      "SELECT body FROM docs WHERE body = 'SET ROLE reader'",
      "DISCARD ALL",
   ] {
      let parsed = parse_sql(sql);
      assert!(
         !parsed.session_changes.contains(&SessionChange::Identity),
         "{sql}"
      );
   }

   for sql in [
      "EXECUTE p",
      "CREATE TABLE t AS EXECUTE p",
      "EXPLAIN ANALYZE EXECUTE p",
   ] {
      let parsed = parse_sql(sql);
      assert!(
         parsed.session_changes.contains(&SessionChange::Execute),
         "{sql}"
      );
   }
}

#[test]
fn statements_that_may_create_a_relation_cost_the_session_its_caching() {
   let marked = |sql: &str| {
      parse_sql(sql)
         .session_changes
         .contains(&SessionChange::Temporary)
   };
   for sql in [
      "CREATE TEMP TABLE t (a int)",
      "CREATE TABLE t (a int)",
      "-- note\nCREATE TEMPORARY VIEW v AS SELECT 1",
      "SELECT 1 INTO TEMP t",
      "SELECT 1 INTO \"pg_temp\".t",
      "SELECT 1 INTO t UNION ALL SELECT 2",
      "(SELECT 1 INTO t) ORDER BY 1",
      "WITH x AS (SELECT 1) SELECT * INTO t FROM x",
      "BEGIN; CREATE TEMP TABLE t (a int); COMMIT; SELECT 1/0",
      "EXPLAIN ANALYZE CREATE TABLE t AS SELECT 1",
      "DO $$ BEGIN CREATE TEMP TABLE t (a int); END $$",
      "CALL prepare_work()",
      "IMPORT FOREIGN SCHEMA s FROM SERVER r INTO pg_temp",
      // `insert` and `merge` also name columns.
      "SELECT 'x' insert INTO TEMP t",
      "SELECT a, merge INTO TEMP t FROM u",
      "SELECT count(*) merge INTO TEMP t FROM u",
      "WITH q AS (SELECT 1) SELECT max(a) insert INTO TEMP t FROM q",
      "WITH q AS (SELECT 1) (SELECT max(a) insert INTO TEMP t FROM q)",
      "PREPARE p AS SELECT 1 INTO TEMP t",
      // Each of these `INTO`s follows something that only looks like a name's
      // place.
      "SELECT t.as INTO TEMP u FROM t",
      "SELECT 1 AS as INTO TEMP u",
      "SELECT 1 AS into INTO TEMP u",
      "SELECT 1. INTO TEMP u",
   ] {
      assert!(marked(sql), "{sql}");
   }
   for sql in [
      "SELECT created, done, called FROM t",
      "SELECT a FROM t WHERE note = 'copied into temp'",
      "SELECT \"into\" FROM t",
      "INSERT INTO t VALUES (1)",
      "WITH x AS (INSERT INTO t VALUES (1) RETURNING a) SELECT a FROM x",
      "EXPLAIN INSERT INTO t VALUES (1)",
      "UPDATE t SET docs = 1",
      "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DO NOTHING",
      "WITH s AS (SELECT 1 AS a) INSERT INTO t SELECT a FROM s",
      "WITH s AS (MERGE INTO t USING u ON true WHEN MATCHED THEN DO NOTHING RETURNING a) SELECT a FROM s",
      "EXPLAIN (ANALYZE) INSERT INTO t VALUES (1)",
      "PREPARE p AS INSERT INTO t VALUES (1)",
   ] {
      assert!(!marked(sql), "{sql}");
   }
}

#[test]
fn a_column_named_into_creates_nothing() {
   for sql in [
      "SELECT id AS into FROM public.items",
      "SELECT t.into FROM t",
      "SELECT (t).into, \"t\".into FROM t",
      "WITH q AS (SELECT 1 AS into) SELECT q.into AS into FROM q",
      "EXPLAIN SELECT a AS into FROM t",
   ] {
      let changes = parse_sql(sql).session_changes;
      assert!(!changes.contains(&SessionChange::Temporary), "{sql}");
   }
}

#[test]
fn a_column_named_create_creates_nothing() {
   for sql in [
      "EXPLAIN SELECT body AS create FROM public.items",
      "EXPLAIN SELECT t.create FROM t",
      "EXPLAIN (VERBOSE) SELECT 1 AS create",
   ] {
      let changes = parse_sql(sql).session_changes;
      assert!(!changes.contains(&SessionChange::Temporary), "{sql}");
   }
}

#[test]
fn a_merge_after_a_with_list_creates_nothing() {
   let sql =
      "WITH s AS (SELECT 1 AS a) MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DO NOTHING";
   let changes = parse_sql(sql).session_changes;
   assert!(!changes.contains(&SessionChange::Temporary), "{changes:?}");
}

#[test]
fn only_a_bare_discard_all_says_temporary_state_is_gone() {
   let discarded = |sql: &str| {
      parse_sql(sql)
         .session_changes
         .contains(&SessionChange::DiscardedTemporary)
   };
   for sql in [
      "DISCARD ALL",
      "discard  all ;",
      "-- bye\nDISCARD ALL",
      "/* bye */ DISCARD /* all of it */ ALL; -- done",
   ] {
      assert!(discarded(sql), "{sql}");
   }
   for sql in [
      "DISCARD TEMP",
      "DISCARD ALL; SELECT 1",
      "SELECT 1; DISCARD ALL",
      "; DISCARD ALL",
      "DO $$ BEGIN /* ; DISCARD ALL; */ END $$",
      "SELECT ';DISCARD ALL;'",
      "\"discard\" all",
   ] {
      assert!(!discarded(sql), "{sql}");
   }
}
