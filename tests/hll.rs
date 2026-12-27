mod common;
use common::*;

#[test]
fn pfadd_creates_key() {
   let s = store();
   assert_eq!(s.pfadd("k", &["a", "b", "c"]), Ok(true));
}

#[test]
fn pfadd_duplicate_returns_false() {
   let s = store();
   s.pfadd("k", &["a", "b"]).unwrap();
   assert_eq!(s.pfadd("k", &["a", "b"]), Ok(false));
}

#[test]
fn pfadd_new_element_returns_true() {
   let s = store();
   s.pfadd("k", &["a"]).unwrap();
   assert_eq!(s.pfadd("k", &["b"]), Ok(true));
}

#[test]
fn pfcount_empty() {
   let s = store();
   assert_eq!(s.pfcount(&["k"]), Ok(0));
}

#[test]
fn pfcount_basic() {
   let s = store();
   s.pfadd("k", &["a", "b", "c", "d", "e"]).unwrap();
   let count = s.pfcount(&["k"]).unwrap();
   assert!((4..=6).contains(&count));
}

#[test]
fn pfcount_large_cardinality() {
   let s = store();
   let elements: Vec<String> = (0..1000).map(|i| format!("elem{i}")).collect();
   let refs: Vec<&str> = elements.iter().map(std::string::String::as_str).collect();
   s.pfadd("k", &refs).unwrap();
   let count = s.pfcount(&["k"]).unwrap();
   assert!((900..=1100).contains(&count));
}

#[test]
fn pfcount_multiple_keys() {
   let s = store();
   s.pfadd("a", &["1", "2", "3"]).unwrap();
   s.pfadd("b", &["3", "4", "5"]).unwrap();
   let count = s.pfcount(&["a", "b"]).unwrap();
   assert!((4..=6).contains(&count));
}

#[test]
fn pfmerge_combines() {
   let s = store();
   s.pfadd("a", &["1", "2", "3"]).unwrap();
   s.pfadd("b", &["4", "5", "6"]).unwrap();
   s.pfmerge("dst", &["a", "b"]).unwrap();
   let count = s.pfcount(&["dst"]).unwrap();
   assert!((5..=7).contains(&count));
}

#[test]
fn pfmerge_with_overlap() {
   let s = store();
   s.pfadd("a", &["1", "2", "3"]).unwrap();
   s.pfadd("b", &["2", "3", "4"]).unwrap();
   s.pfmerge("dst", &["a", "b"]).unwrap();
   let count = s.pfcount(&["dst"]).unwrap();
   assert!((3..=5).contains(&count));
}

#[test]
fn pfadd_wrong_type() {
   let s = store();
   s.sadd("k", &["member"]).unwrap();
   assert_eq!(s.pfadd("k", &["a"]), Err("WRONGTYPE"));
}

#[test]
fn pfcount_wrong_type() {
   let s = store();
   s.sadd("k", &["member"]).unwrap();
   assert_eq!(s.pfcount(&["k"]), Err("WRONGTYPE"));
}

#[test]
fn pfmerge_keeps_what_the_destination_already_counted() {
   let s = store();
   s.pfadd("dest", &["a", "b", "c"]).unwrap();
   s.pfadd("src", &["d", "e"]).unwrap();
   s.pfmerge("dest", &["src"]).unwrap();
   assert_eq!(s.pfcount(&["dest"]), Ok(5));
}

#[test]
fn plain_strings_are_not_overwritten_by_pfadd() {
   let s = store();
   set_str(&s, "k", "important");
   assert!(s.pfadd("k", &["x"]).is_err());
   assert!(s.pfcount(&["k"]).is_err());
   assert!(s.pfmerge("k", &[]).is_err());
   assert!(s.pfmerge("other", &["k"]).is_err());
   assert_eq!(s.get("k").as_deref(), Some("important"));
}

#[test]
fn pfadd_without_elements_creates_an_empty_hll_once() {
   let s = store();
   assert_eq!(s.pfadd("k", &[]), Ok(true));
   assert_eq!(s.pfadd("k", &[]), Ok(false));
   assert_eq!(s.pfcount(&["k"]), Ok(0));
}

#[test]
fn concurrent_pfadds_to_a_new_key_lose_nothing() {
   for _ in 0..100 {
      let s = std::sync::Arc::new(store());
      std::thread::scope(|scope| {
         for t in 0..4 {
            let s = &s;
            scope.spawn(move || s.pfadd("k", &[&format!("m{t}")]).unwrap());
         }
      });
      assert_eq!(s.pfcount(&["k"]), Ok(4));
   }
}
