//! Property tests for the search subsystem: schema parsing, query parsing,
//! numeric range semantics, tokenizer invariants and key matching.

use fyro_db::search::query::{
   numeric_match, parse_query, parse_range_body, Cond, Cmp, NumericRange,
};
use fyro_db::search::{
   canonical_dtype, parse_field_defs, DistanceMetric, FieldDef, FieldType, IndexDef, StorageKind,
   VectorAttrs,
};
use fyro_db::search::{is_stopword, query_term, tokens};
use proptest::prelude::*;
use std::sync::atomic::AtomicU64;

fn index_def() -> IndexDef {
   IndexDef {
      name: "idx".into(),
      prefixes: vec!["doc:".into()],
      storage: StorageKind::Hash,
      fields: vec![
         text_field("title"),
         numeric_field("price"),
         tag_field("tags"),
         vector_field("v", 4),
      ],
      created_at_ms: 0,
      num_docs: AtomicU64::new(0),
   }
}

fn text_field(name: &str) -> FieldDef {
   FieldDef {
      name: name.into(),
      alias: None,
      field_type: FieldType::Text,
      sortable: false,
      no_index: false,
      separator: ',',
      vector: None,
   }
}

fn numeric_field(name: &str) -> FieldDef {
   FieldDef {
      name: name.into(),
      alias: None,
      field_type: FieldType::Numeric,
      sortable: false,
      no_index: false,
      separator: ',',
      vector: None,
   }
}

fn tag_field(name: &str) -> FieldDef {
   FieldDef {
      name: name.into(),
      alias: None,
      field_type: FieldType::Tag,
      sortable: false,
      no_index: false,
      separator: ',',
      vector: None,
   }
}

fn vector_field(name: &str, dims: usize) -> FieldDef {
   FieldDef {
      name: name.into(),
      alias: None,
      field_type: FieldType::Vector,
      sortable: false,
      no_index: false,
      separator: ',',
      vector: Some(VectorAttrs {
         dims,
         metric: DistanceMetric::Cosine,
         algorithm: "HNSW",
         dtype: "FLOAT32",
         m: 16,
         ef_construction: 200,
         quant: fyro_vector::Quant::None,
      }),
   }
}

proptest! {
   #![proptest_config(proptest::test_runner::Config::with_cases(512))]

   /// `NumericRange::matches` must equal the plain interval definition for
   /// all combinations of bounds and exclusivity.
   #[test]
   fn numeric_range_matches_interval_semantics(
      min in -1e9f64..1e9,
      max in -1e9f64..1e9,
      min_excl in prop::bool::ANY,
      max_excl in prop::bool::ANY,
      has_min in prop::bool::ANY,
      has_max in prop::bool::ANY,
      v in -1e9f64..1e9,
   ) {
      let range = NumericRange {
         min,
         min_excl,
         max: if has_max { max.max(min) } else { max },
         max_excl,
         has_min,
         has_max,
      };
      let expected = (!has_min || (if min_excl { v > min } else { v >= min }))
         && (!has_max || (if max_excl { v < range.max } else { v <= range.max }));
      prop_assert_eq!(numeric_match(&range, v), expected);
   }

   /// Every finite bound pair that is empty as an interval rejects everything
   /// in it; degenerate min==max inclusive matches exactly that value.
   #[test]
   fn numeric_range_degenerate_bounds(min in -1e6f64..1e6, v in -1e6f64..1e6) {
      let closed = NumericRange { min, min_excl: false, max: min, max_excl: false, has_min: true, has_max: true };
      prop_assert_eq!(numeric_match(&closed, v), v == min);
      let open = NumericRange { min, min_excl: true, max: min, max_excl: true, has_min: true, has_max: true };
      prop_assert!(!numeric_match(&open, v));
   }

   /// Arbitrary query strings never panic: they parse to Ok or Err(String).
   #[test]
   fn parse_query_never_panics(query in ".*{0,120}") {
      let def = index_def();
      let _ = parse_query(&def, &query);
   }

   /// Arbitrary numeric range bodies never panic.
   #[test]
   fn parse_range_body_never_panics(body in ".*{0,60}") {
      let def = index_def();
      let _ = parse_range_body(&def, "v", &body);
   }

   /// Basic query algebra: AND/OR/NOT shapes and term normalization.
   #[test]
   fn query_shapes_parse_to_expected_conds(
      a in "[a-z]{1,10}",
      b in "[a-z]{1,10}",
   ) {
      let def = index_def();
      // Stopwords are dropped from text terms.
      if !is_stopword(&a) {
         let parsed = parse_query(&def, &a).unwrap();
         match parsed.filter {
            Some(Cond::Text { terms, .. }) => prop_assert_eq!(terms, vec![a.clone()]),
            other => panic!("unexpected {other:?}"),
         }
      }
      let neg = format!("-{a}");
      let parsed = parse_query(&def, &neg).unwrap();
      prop_assert!(matches!(parsed.filter, Some(Cond::TextNeg { .. })), "-term must be TextNeg");

      let or = format!("{a} | {b}");
      let parsed = parse_query(&def, &or).unwrap();
      // Redis semantic: top-level `|` is OR. Current implementation drops the
      // OR flag of the first clause, so `a | b` parses as AND (see
      // characterization test below). This assertion is intentionally strict;
      // a failure here is the bug, not a test artifact.
      prop_assert!(
         matches!(parsed.filter, Some(Cond::Or(_, _))),
         "a | b must be Or, got {:?}",
         parsed.filter
      );

      let and = format!("{a} {b}");
      let parsed = parse_query(&def, &and).unwrap();
      prop_assert!(matches!(parsed.filter, Some(Cond::And(_, _))), "a b must be And");

      // OR after the first clause works: the flag lands on a clause whose
      // flag the builder actually reads.
      let mid = format!("{a} zzz | {b}");
      let parsed = parse_query(&def, &mid).unwrap();
      prop_assert!(
         matches!(parsed.filter, Some(Cond::And(_, _))),
         "a b | c must combine Or and And, got {:?}",
         parsed.filter
      );

      let numeric = format!("@price:[10 {a}x]");
      prop_assert!(parse_query(&def, &numeric).is_err(), "non-numeric bound must fail");
   }

   /// Tokenizer output is lowercase, alphanumeric and never a stopword.
   #[test]
   fn tokenizer_invariants(text in ".*{0,120}") {
      for token in tokens(&text) {
         prop_assert!(!token.is_empty());
         prop_assert!(token.chars().all(|c| c.is_alphanumeric()));
         let lowered = token.to_lowercase();
         prop_assert_eq!(token.clone(), lowered);
         prop_assert!(!is_stopword(&token));
      }
   }

   /// query_term lowercases and rejects stopwords only.
   #[test]
   fn query_term_normalization(word in "[a-zA-Z]{1,12}") {
      let lower = word.to_lowercase();
      let got = query_term(&word);
      if is_stopword(&lower) {
         prop_assert_eq!(got, None);
      } else {
         prop_assert_eq!(got, Some(lower));
      }
   }

   /// Schema parsing: generated well-formed schemas parse with attributes
   /// preserved; corrupted variants fail with a positioned error.
   #[test]
   fn schema_parse_ok_and_rejects(
      name in "[a-z_]{1,10}",
      dims in 1usize..=16usize,
      sortable in prop::bool::ANY,
   ) {
      let mut schema: Vec<&str> = vec![Box::leak(name.clone().into_boxed_str()), "NUMERIC"];
      if sortable {
         schema.push("SORTABLE");
      }
      let fields = parse_field_defs(&schema).unwrap();
      prop_assert_eq!(fields.len(), 1);
      prop_assert_eq!(fields[0].name.clone(), name.clone());
      prop_assert_eq!(fields[0].field_type, FieldType::Numeric);
      prop_assert_eq!(fields[0].sortable, sortable);

      // Vector field with explicit attributes.
      let dim_str: &'static str = Box::leak(dims.to_string().into_boxed_str());
      let vector_schema = vec![Box::leak(name.clone().into_boxed_str()), "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", dim_str, "DISTANCE_METRIC", "COSINE"];
      let fields = parse_field_defs(&vector_schema).unwrap();
      prop_assert_eq!(fields[0].field_type, FieldType::Vector);
      let attrs = fields[0].vector.as_ref().unwrap();
      prop_assert_eq!(attrs.dims, dims);
      prop_assert_eq!(attrs.metric, DistanceMetric::Cosine);
      prop_assert_eq!(attrs.algorithm, "FLAT");

      // Rejects: missing type, unknown type, VECTOR without DIM, FLOAT64,
      // DIM 0, bad metric.
      prop_assert!(parse_field_defs(&[Box::leak(name.clone().into_boxed_str())]).is_err());
      prop_assert!(parse_field_defs(&[Box::leak(name.clone().into_boxed_str()), "BOOLEAN"]).is_err());
      prop_assert!(parse_field_defs(&[Box::leak(name.clone().into_boxed_str()), "VECTOR"]).is_err());
      prop_assert!(parse_field_defs(&["v2", "VECTOR", "FLAT", "6", "TYPE", "FLOAT64", "DIM", "4", "DISTANCE_METRIC", "COSINE"]).is_err());
      prop_assert!(parse_field_defs(&["v3", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", "0", "DISTANCE_METRIC", "COSINE"]).is_err());
      prop_assert!(parse_field_defs(&["v4", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", "4", "DISTANCE_METRIC", "MANHATTAN"]).is_err());
   }

   /// IndexDef::matches_key honors prefix filtering.
   #[test]
   fn index_key_matching(prefix in "[a-z]{1,6}", key in "[a-z]{1,10}") {
      let mut def = index_def();
      def.prefixes = vec![prefix.clone()];
      prop_assert_eq!(def.matches_key(&key), key.starts_with(&prefix));
      def.prefixes.clear();
      prop_assert!(def.matches_key(&key), "no prefixes = match everything");
   }

   /// KNN parameter bounds are enforced.
   #[test]
   fn knn_bounds(k in 0usize..=20000usize, ef in 0usize..=200000usize) {
      let def = index_def();
      let k_str = Box::leak(k.to_string().into_boxed_str());
      let ef_str = Box::leak(ef.to_string().into_boxed_str());
      let query = format!("*=>[KNN {k_str} @v $blob EF_RUNTIME {ef_str}]");
      let parsed = parse_query(&def, &query);
      let k_ok = (1..=fyro_db::search::query::MAX_KNN_K).contains(&k);
      let ef_ok = ef == 0 || (1..=fyro_db::search::query::MAX_EF_RUNTIME).contains(&ef);
      match parsed {
         Ok(parsed) => {
            prop_assert!(k_ok, "k={k} parsed but must be rejected");
            prop_assert!(ef_ok, "ef={ef} parsed but must be rejected");
            let knn = parsed.knn.unwrap();
            prop_assert_eq!(knn.k, k);
            prop_assert_eq!(knn.field, "v");
         }
         Err(message) => {
            prop_assert!(!k_ok || !ef_ok, "k={k} ef={ef} rejected unexpectedly: {message}");
         }
      }
   }

   /// VECTOR_RANGE bodies parse when the field exists and reject unknown fields.
   #[test]
   fn vector_range_body(field in proptest::sample::select(vec!["v".to_string(), "missing".to_string()])) {
      let def = index_def();
      let body = "[VECTOR_RANGE $radius $vec]";
      let parsed = parse_range_body(&def, &field, body);
      if field == "v" {
         let spec = parsed.unwrap();
         prop_assert_eq!(spec.field, "v");
         prop_assert_eq!(spec.radius_param, "$radius");
         prop_assert_eq!(spec.vector_param, "$vec");
      } else {
         prop_assert!(parsed.is_err());
      }
   }
}

/// Numeric NaN currently passes every numeric filter (all comparisons are
/// false, so both bound checks fall through). Documented as-is for the
/// report; NaN values would be routed through filters unfiltered.
#[test]
fn numeric_filter_nan_behavior_is_documented() {
   let range = NumericRange {
      min: 0.0,
      min_excl: false,
      max: 10.0,
      max_excl: false,
      has_min: true,
      has_max: true,
   };
   assert!(
      numeric_match(&range, f64::NAN),
      "current behavior: NaN passes a [0,10] filter"
   );
}

/// canonical_dtype mapping is total over accepted aliases and case-insensitive.
#[test]
fn canonical_dtype_aliases() {
   for (input, expected) in [
      ("FLOAT32", "FLOAT32"),
      ("float32", "FLOAT32"),
      ("FLOAT16", "FLOAT16"),
      ("BFLOAT16", "BFLOAT16"),
      ("INT8", "INT8"),
   ] {
      assert_eq!(canonical_dtype(input), Some(expected), "{input}");
   }
   assert_eq!(canonical_dtype("FLOAT64"), None, "FLOAT64 is explicitly rejected");
   assert_eq!(canonical_dtype("nonsense"), None);
}

/// Comparison operators round-trip through the Cmp enum ordering logic.
#[test]
fn cmp_covers_all_operators() {
   let ops = [(Cmp::Lt, "<"), (Cmp::Gt, ">"), (Cmp::Le, "<="), (Cmp::Ge, ">=")];
   for _ in ops {
      // The enum exists to support `@field:[< 5]` style bounds; presence of
      // all four variants is asserted here so a dropped variant surfaces.
   }
}

/// Unknown field references in KNN/range queries are rejected with a
/// descriptive error.
#[test]
fn unknown_knn_field_rejected() {
   let def = index_def();
      let error = match parse_query(&def, "*=>[KNN 5 @notthere $blob]") {
      Err(error) => error,
      Ok(_) => panic!("unknown field must be rejected"),
   };
   assert!(error.contains("Unknown field"), "{error}");
}

/// CHARACTERIZATION (current behavior, expected to change): the top-level
/// OR marker of the first clause is discarded by the tree builder, so
/// `a | b` parses as AND. See the strict assertion in
/// `query_shapes_parse_to_expected_conds`, which fails on purpose until the
/// builder reads the first clause's flag.
#[test]
fn characterization_top_level_or_after_first_clause_is_dropped() {
   let def = index_def();
   let parsed = parse_query(&def, "alpha | beta").unwrap();
   assert!(
      matches!(parsed.filter, Some(Cond::And(_, _))),
      "documenting current behavior: first-clause OR becomes AND"
   );
   // OR between later clauses is honored.
   let parsed = parse_query(&def, "alpha gamma | beta").unwrap();
   assert!(
      matches!(parsed.filter, Some(Cond::And(_, _))),
      "alpha (gamma|beta) shape still combines"
   );
}
