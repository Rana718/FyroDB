mod common;
use common::*;
use fyro_db::storage::geo::{GeoCenter, GeoSearchQuery, GeoShape, GeoUnit};

#[test]
fn geoadd_creates_key() {
   let s = store();
   let items = vec![
      (13.361389, 38.115556, "Palermo"),
      (15.087269, 37.502669, "Catania"),
   ];
   assert_eq!(s.geoadd("k", &items, false, false, false), Ok(2));
}

#[test]
fn geoadd_updates_existing() {
   let s = store();
   let items = vec![(13.361389, 38.115556, "Palermo")];
   s.geoadd("k", &items, false, false, false).unwrap();
   let items2 = vec![(13.5, 38.2, "Palermo")];
   assert_eq!(s.geoadd("k", &items2, false, false, false), Ok(0));
}

#[test]
fn geopos_existing_members() {
   let s = store();
   let items = vec![
      (13.361389, 38.115556, "Palermo"),
      (15.087269, 37.502669, "Catania"),
   ];
   s.geoadd("k", &items, false, false, false).unwrap();
   let positions = s.geopos("k", &["Palermo", "Catania"]).unwrap();
   assert!(positions[0].is_some());
   assert!(positions[1].is_some());
   let (lon, lat) = positions[0].unwrap();
   assert!((lon - 13.361389).abs() < 0.01);
   assert!((lat - 38.115556).abs() < 0.01);
}

#[test]
fn geopos_missing_member() {
   let s = store();
   let items = vec![(13.361389, 38.115556, "Palermo")];
   s.geoadd("k", &items, false, false, false).unwrap();
   let positions = s.geopos("k", &["missing"]).unwrap();
   assert_eq!(positions[0], None);
}

#[test]
fn geopos_missing_key() {
   let s = store();
   let positions = s.geopos("k", &["any"]).unwrap();
   assert_eq!(positions[0], None);
}

#[test]
fn geodist_between_members() {
   let s = store();
   let items = vec![
      (13.361389, 38.115556, "Palermo"),
      (15.087269, 37.502669, "Catania"),
   ];
   s.geoadd("k", &items, false, false, false).unwrap();
   let dist = s
      .geodist("k", "Palermo", "Catania", GeoUnit::Km)
      .unwrap()
      .unwrap();
   assert!(dist > 150.0 && dist < 170.0);
}

#[test]
fn geodist_missing_member() {
   let s = store();
   let items = vec![(13.361389, 38.115556, "Palermo")];
   s.geoadd("k", &items, false, false, false).unwrap();
   assert_eq!(s.geodist("k", "Palermo", "missing", GeoUnit::M), Ok(None));
}

#[test]
fn geodist_units() {
   let s = store();
   let items = vec![(0.0, 0.0, "a"), (1.0, 0.0, "b")];
   s.geoadd("k", &items, false, false, false).unwrap();
   let dist_m = s.geodist("k", "a", "b", GeoUnit::M).unwrap().unwrap();
   let dist_km = s.geodist("k", "a", "b", GeoUnit::Km).unwrap().unwrap();
   assert!((dist_m / 1000.0 - dist_km).abs() < 1.0);
}

#[test]
fn geohash_returns_string() {
   let s = store();
   let items = vec![(13.361389, 38.115556, "Palermo")];
   s.geoadd("k", &items, false, false, false).unwrap();
   let hashes = s.geohash("k", &["Palermo"]).unwrap();
   assert!(hashes[0].is_some());
   assert_eq!(hashes[0].as_ref().unwrap().len(), 11);
}

#[test]
fn geohash_missing_member() {
   let s = store();
   let items = vec![(13.361389, 38.115556, "Palermo")];
   s.geoadd("k", &items, false, false, false).unwrap();
   let hashes = s.geohash("k", &["missing"]).unwrap();
   assert_eq!(hashes[0], None);
}

#[test]
fn geosearch_by_radius() {
   let s = store();
   let items = vec![
      (13.361389, 38.115556, "Palermo"),
      (15.087269, 37.502669, "Catania"),
      (2.349014, 48.864716, "Paris"),
   ];
   s.geoadd("k", &items, false, false, false).unwrap();
   let results = s
      .geosearch(
         "k",
         GeoSearchQuery {
            center: GeoCenter::LonLat(15.0, 37.0),
            shape: GeoShape::Radius(200.0, GeoUnit::Km),
            asc: true,
            count: 0,
         },
      )
      .unwrap();
   let members: Vec<&str> = results.iter().map(|r| r.member.as_str()).collect();
   assert!(members.contains(&"Palermo"));
   assert!(members.contains(&"Catania"));
   assert!(!members.contains(&"Paris"));
}

#[test]
fn geosearch_by_radius_with_count() {
   let s = store();
   let items = vec![
      (13.361389, 38.115556, "Palermo"),
      (15.087269, 37.502669, "Catania"),
      (14.0, 37.8, "Middle"),
   ];
   s.geoadd("k", &items, false, false, false).unwrap();
   let results = s
      .geosearch(
         "k",
         GeoSearchQuery {
            center: GeoCenter::LonLat(14.0, 37.8),
            shape: GeoShape::Radius(500.0, GeoUnit::Km),
            asc: true,
            count: 1,
         },
      )
      .unwrap();
   assert_eq!(results.len(), 1);
}

#[test]
fn geosearch_from_member() {
   let s = store();
   let items = vec![
      (13.361389, 38.115556, "Palermo"),
      (15.087269, 37.502669, "Catania"),
   ];
   s.geoadd("k", &items, false, false, false).unwrap();
   let results = s
      .geosearch(
         "k",
         GeoSearchQuery {
            center: GeoCenter::Member("Palermo".to_string()),
            shape: GeoShape::Radius(200.0, GeoUnit::Km),
            asc: true,
            count: 0,
         },
      )
      .unwrap();
   assert!(!results.is_empty());
}

#[test]
fn geosearchstore_stores_results() {
   let s = store();
   let items = vec![
      (13.361389, 38.115556, "Palermo"),
      (15.087269, 37.502669, "Catania"),
   ];
   s.geoadd("k", &items, false, false, false).unwrap();
   let count = s
      .geosearchstore(
         "dst",
         "k",
         GeoSearchQuery {
            center: GeoCenter::LonLat(15.0, 37.5),
            shape: GeoShape::Radius(200.0, GeoUnit::Km),
            asc: true,
            count: 0,
         },
         false,
      )
      .unwrap();
   assert!(count >= 1);
   assert_eq!(s.zcard("dst"), Ok(count));
}

#[test]
fn geoadd_wrong_type() {
   let s = store();
   set_str(&s, "k", "val");
   let items = vec![(1.0, 1.0, "a")];
   assert_eq!(s.geoadd("k", &items, false, false, false), Err("WRONGTYPE"));
}

// GEOSEARCH against a plain scan

#[test]
fn geosearch_agrees_with_a_full_scan_everywhere() {
   use fyro_db::storage::geo::*;
   let s = store();
   let mut seed = 99u64;
   let mut next = |lo: f64, hi: f64| {
      seed = seed
         .wrapping_mul(6364136223846793005)
         .wrapping_add(1442695040888963407);
      lo + (seed >> 33) as f64 / (1u64 << 31) as f64 * (hi - lo)
   };
   let names: Vec<String> = (0..3000).map(|i| format!("p{i}")).collect();
   let points: Vec<(f64, f64, &str)> = names
      .iter()
      .enumerate()
      .map(|(i, n)| match i % 4 {
         0 => (next(179.0, 180.0), next(-85.0, 85.0), n.as_str()),
         1 => (next(-180.0, -179.0), next(-85.0, 85.0), n.as_str()),
         2 => (next(-180.0, 180.0), next(80.0, 85.0), n.as_str()),
         _ => (next(-180.0, 180.0), next(-85.0, 85.0), n.as_str()),
      })
      .collect();
   s.geoadd("geo", &points, false, false, false).unwrap();
   let names: Vec<&str> = names.iter().map(String::as_str).collect();
   let stored: Vec<(f64, f64)> = s
      .geopos("geo", &names)
      .unwrap()
      .into_iter()
      .map(Option::unwrap)
      .collect();
   let radians = |d: f64| d.to_radians();
   let meters = |a: (f64, f64), b: (f64, f64)| {
      let u = ((radians(b.1) - radians(a.1)) / 2.0).sin();
      let v = ((radians(b.0) - radians(a.0)) / 2.0).sin();
      2.0 * 6372797.560856
         * (u * u + radians(a.1).cos() * radians(b.1).cos() * v * v)
            .sqrt()
            .asin()
   };
   for round in 0..400 {
      let center = match round % 4 {
         0 => (next(179.5, 180.0), next(-85.0, 85.0)),
         1 => (next(-180.0, 180.0), next(83.0, 85.0)),
         2 => (next(-180.0, -179.5), next(-85.0, 85.0)),
         _ => (next(-180.0, 180.0), next(-85.0, 85.0)),
      };
      let radius = 10f64.powf(next(3.0, 7.2));
      let query = GeoSearchQuery {
         center: GeoCenter::LonLat(center.0, center.1),
         shape: GeoShape::Radius(radius, GeoUnit::M),
         asc: true,
         count: 0,
      };
      let mut got: Vec<String> = s
         .geosearch("geo", query)
         .unwrap()
         .into_iter()
         .map(|r| r.member)
         .collect();
      got.sort();
      let near = |r: f64| {
         let hits = names
            .iter()
            .zip(&stored)
            .filter(move |(_, p)| meters(center, **p) <= r);
         let mut hits: Vec<String> = hits.map(|(n, _)| n.to_string()).collect();
         hits.sort();
         hits
      };
      // Rounding may move points within a millimetre of the edge.
      for must in near(radius - 0.001) {
         assert!(
            got.binary_search(&must).is_ok(),
            "{must} missing, center {center:?} radius {radius}"
         );
      }
      let may = near(radius + 0.001);
      assert!(got.iter().all(|g| may.binary_search(g).is_ok()));
   }
}
