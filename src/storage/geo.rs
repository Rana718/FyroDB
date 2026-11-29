use crate::storage::store::Store;
use crate::storage::value::{StoreValue, ZSetData};
use std::f64::consts::PI;

impl Store {
   pub fn geoadd(
      &self,
      key: &str,
      items: &[(f64, f64, &str)],
      nx: bool,
      xx: bool,
      ch: bool,
   ) -> Result<usize, &'static str> {
      const STACK_MEMBERS: usize = 16;
      if items.len() <= STACK_MEMBERS {
         let mut stack_members = [(0.0f64, ""); STACK_MEMBERS];
         for (idx, (lon, lat, member)) in items.iter().enumerate() {
            let hash = geohash_encode(*lon, *lat);
            stack_members[idx] = (f64::from_bits(hash), *member);
         }
         self.zadd(
            key,
            &stack_members[..items.len()],
            crate::storage::zset::ZAddOptions {
               nx,
               xx,
               ch,
               ..Default::default()
            },
         )
      } else {
         let members: Vec<(f64, &str)> = items
            .iter()
            .map(|(lon, lat, member)| {
               let hash = geohash_encode(*lon, *lat);
               (f64::from_bits(hash), *member)
            })
            .collect();
         self.zadd(
            key,
            &members,
            crate::storage::zset::ZAddOptions {
               nx,
               xx,
               ch,
               ..Default::default()
            },
         )
      }
   }

   pub fn geopos(
      &self,
      key: &str,
      members: &[&str],
   ) -> Result<Vec<Option<(f64, f64)>>, &'static str> {
      self.with_zset_ref(key, vec![None; members.len()], |z| {
         members
            .iter()
            .map(|m| {
               z.get_score(m).map(|score| {
                  let bits = score.to_bits();
                  geohash_decode(bits)
               })
            })
            .collect()
      })
   }

   pub fn geodist(
      &self,
      key: &str,
      member1: &str,
      member2: &str,
      unit: GeoUnit,
   ) -> Result<Option<f64>, &'static str> {
      self.with_zset_ref(key, None, |z| {
         let s1 = match z.get_score(member1) {
            Some(s) => s,
            None => return None,
         };
         let s2 = match z.get_score(member2) {
            Some(s) => s,
            None => return None,
         };
         let (lon1, lat1) = geohash_decode(s1.to_bits());
         let (lon2, lat2) = geohash_decode(s2.to_bits());
         let dist = haversine(lat1, lon1, lat2, lon2);
         Some(unit.from_meters(dist))
      })
   }

   pub fn geohash(&self, key: &str, members: &[&str]) -> Result<Vec<Option<String>>, &'static str> {
      self.with_zset_ref(key, vec![None; members.len()], |z| {
         members
            .iter()
            .map(|m| {
               z.get_score(m).map(|score| {
                  let bits = score.to_bits();
                  encode_geohash_string(bits)
               })
            })
            .collect()
      })
   }

   pub fn geosearch(
      &self,
      key: &str,
      query: GeoSearchQuery,
   ) -> Result<Vec<GeoResult>, &'static str> {
      let (clon, clat) = match &query.center {
         GeoCenter::LonLat(lon, lat) => (*lon, *lat),
         GeoCenter::Member(m) => {
            let positions = self.geopos(key, &[m])?;
            match positions.into_iter().next().flatten() {
               Some(pos) => pos,
               None => return Ok(vec![]),
            }
         }
      };

      self.with_zset_ref(key, vec![], |z| {
         if z.is_empty() {
            return Vec::new();
         }
         let mut candidates: Vec<(&str, f64, f64, f64, u64)> = Vec::new();
         let ranges = geohash_search_ranges(clon, clat, &query.shape);
         match ranges {
            Some((ranges, len)) => {
               for &(lo, hi) in &ranges[..len] {
                  for entry in z.range_by_score(f64::from_bits(lo), f64::from_bits(hi)) {
                     eval_geo_entry(entry, clon, clat, &query.shape, &mut candidates);
                  }
               }
            }
            None => {
               for entry in z.iter() {
                  eval_geo_entry(entry, clon, clat, &query.shape, &mut candidates);
               }
            }
         }
         let cmp_asc = |a: &(&str, f64, f64, f64, u64), b: &(&str, f64, f64, f64, u64)| {
            a.1.total_cmp(&b.1)
         };
         let cmp_desc = |a: &(&str, f64, f64, f64, u64), b: &(&str, f64, f64, f64, u64)| {
            b.1.total_cmp(&a.1)
         };
         if query.count > 0 && candidates.len() > query.count {
            if query.asc {
               candidates.select_nth_unstable_by(query.count, cmp_asc);
            } else {
               candidates.select_nth_unstable_by(query.count, cmp_desc);
            }
            candidates.truncate(query.count);
         }
         if query.asc {
            candidates.sort_unstable_by(cmp_asc);
         } else {
            candidates.sort_unstable_by(cmp_desc);
         }
         candidates
            .into_iter()
            .map(|(member, dist, lon, lat, hash)| GeoResult {
               member: member.to_string(),
               dist,
               lon,
               lat,
               hash,
            })
            .collect()
      })
   }

   pub fn geosearchstore(
      &self,
      dst: &str,
      src: &str,
      query: GeoSearchQuery,
      storedist: bool,
   ) -> Result<usize, &'static str> {
      let results = self.geosearch(src, query)?;
      let mut z = ZSetData::new();
      for r in &results {
         let score = if storedist {
            r.dist
         } else {
            f64::from_bits(r.hash)
         };
         z.insert(score, r.member.as_str());
      }
      let n = z.len();
      self.store_collection(dst, StoreValue::zset(z));
      Ok(n)
   }
}

#[derive(Clone)]
pub enum GeoCenter {
   LonLat(f64, f64),
   Member(String),
}

#[derive(Clone)]
pub enum GeoShape {
   Radius(f64, GeoUnit),
   Box(f64, f64, GeoUnit),
}

/// Center + shape + order/limit; reply flags belong to the command layer.
#[derive(Clone)]
pub struct GeoSearchQuery {
   pub center: GeoCenter,
   pub shape: GeoShape,
   pub asc: bool,
   pub count: usize,
}

#[derive(Clone, Copy)]
pub enum GeoUnit {
   M,
   Km,
   Ft,
   Mi,
}

impl GeoUnit {
   pub fn parse_str(s: &str) -> Option<Self> {
      if s.eq_ignore_ascii_case("m") {
         Some(Self::M)
      } else if s.eq_ignore_ascii_case("km") {
         Some(Self::Km)
      } else if s.eq_ignore_ascii_case("ft") {
         Some(Self::Ft)
      } else if s.eq_ignore_ascii_case("mi") {
         Some(Self::Mi)
      } else {
         None
      }
   }

   pub fn to_meters(self, val: f64) -> f64 {
      match self {
         Self::M => val,
         Self::Km => val * 1000.0,
         Self::Ft => val * 0.3048,
         Self::Mi => val * 1609.344,
      }
   }

   pub fn from_meters(self, meters: f64) -> f64 {
      match self {
         Self::M => meters,
         Self::Km => meters / 1000.0,
         Self::Ft => meters / 0.3048,
         Self::Mi => meters / 1609.344,
      }
   }
}

pub struct GeoResult {
   pub member: String,
   pub dist: f64,
   pub lon: f64,
   pub lat: f64,
   pub hash: u64,
}

#[inline(always)]
fn spread26(x: u64) -> u64 {
   #[cfg(all(target_arch = "x86_64", target_feature = "bmi2"))]
   unsafe {
      core::arch::x86_64::_pdep_u64(x, 0x5555_5555_5555_5555)
   }
   #[cfg(not(all(target_arch = "x86_64", target_feature = "bmi2")))]
   {
      let mut x = x;
      x = (x | (x << 16)) & 0x0000_FFFF_0000_FFFF;
      x = (x | (x << 8)) & 0x00FF_00FF_00FF_00FF;
      x = (x | (x << 4)) & 0x0F0F_0F0F_0F0F_0F0F;
      x = (x | (x << 2)) & 0x3333_3333_3333_3333;
      x = (x | (x << 1)) & 0x5555_5555_5555_5555;
      x
   }
}

pub(crate) fn geohash_encode(lon: f64, lat: f64) -> u64 {
   const LAT_MIN: f64 = -85.05112878;
   const LAT_RANGE: f64 = 85.05112878 * 2.0;
   const LON_MIN: f64 = -180.0;
   const LON_RANGE: f64 = 360.0;
   const SCALE: f64 = (1u64 << 26) as f64;

   let lon_norm = ((lon - LON_MIN) / LON_RANGE) * SCALE;
   let lat_norm = ((lat - LAT_MIN) / LAT_RANGE) * SCALE;

   let ilon = (lon_norm as i64).clamp(0, (1i64 << 26) - 1) as u64;
   let ilat = (lat_norm as i64).clamp(0, (1i64 << 26) - 1) as u64;

   (spread26(ilon) << 1) | spread26(ilat)
}

#[inline(always)]
fn geohash_decode(bits: u64) -> (f64, f64) {
   const LAT_MIN: f64 = -85.05112878;
   const LAT_RANGE: f64 = 85.05112878 * 2.0;
   const LON_MIN: f64 = -180.0;
   const LON_RANGE: f64 = 360.0;
   const SCALE: f64 = (1u64 << 26) as f64;

   #[cfg(all(target_arch = "x86_64", target_feature = "bmi2"))]
   let (ilon, ilat) = unsafe {
      (
         core::arch::x86_64::_pext_u64(bits >> 1, 0x5555_5555_5555_5555),
         core::arch::x86_64::_pext_u64(bits, 0x5555_5555_5555_5555),
      )
   };
   #[cfg(not(all(target_arch = "x86_64", target_feature = "bmi2")))]
   let (ilon, ilat) = {
      let mut ilon = 0u64;
      let mut ilat = 0u64;
      for i in 0..26 {
         ilon |= ((bits >> (2 * i + 1)) & 1) << i;
         ilat |= ((bits >> (2 * i)) & 1) << i;
      }
      (ilon, ilat)
   };

   let lon = LON_MIN + (ilon as f64 + 0.5) * (LON_RANGE / SCALE);
   let lat = LAT_MIN + (ilat as f64 + 0.5) * (LAT_RANGE / SCALE);
   (lon, lat)
}

fn encode_geohash_string(bits: u64) -> String {
   const ALPHABET: &[u8; 32] = b"0123456789bcdefghjkmnpqrstuvwxyz";
   let mut result = String::with_capacity(11);
   let mut hash = bits;
   for _ in 0..11 {
      let idx = ((hash >> 47) & 0x1F) as usize;
      result.push(ALPHABET[idx] as char);
      hash <<= 5;
   }
   result
}

#[inline]
fn eval_geo_entry<'a>(
   entry: &'a crate::storage::value::ZEntry,
   clon: f64,
   clat: f64,
   shape: &GeoShape,
   out: &mut Vec<(&'a str, f64, f64, f64, u64)>,
) {
   let bits = entry.score.to_bits();
   let (lon, lat) = geohash_decode(bits);
   let dist = haversine(clat, clon, lat, lon);
   let in_range = match shape {
      GeoShape::Radius(r, unit) => dist <= unit.to_meters(*r),
      GeoShape::Box(w, h, unit) => {
         let half_w = unit.to_meters(*w) / 2.0;
         let half_h = unit.to_meters(*h) / 2.0;
         haversine(clat, clon, clat, lon) <= half_w && haversine(clat, clon, lat, clon) <= half_h
      }
   };
   if in_range {
      out.push((entry.member.as_str(), dist, lon, lat, bits));
   }
}

/// Returns merged 52-bit geohash ranges covering the 3x3 neighbor grid around `shape`.
fn geohash_search_ranges(clon: f64, clat: f64, shape: &GeoShape) -> Option<([(u64, u64); 9], usize)> {
   const EARTH_RADIUS: f64 = 6372797.560856;
   const LAT_MIN: f64 = -85.05112878;
   const LAT_RANGE: f64 = 85.05112878 * 2.0;
   const LON_RANGE: f64 = 360.0;
   let (need_w, need_h) = match shape {
      GeoShape::Radius(r, u) => {
         let m = u.to_meters(*r);
         (m, m)
      }
      GeoShape::Box(w, h, u) => (u.to_meters(*w) * 0.5, u.to_meters(*h) * 0.5),
   };
   let dlat_deg = (need_h / EARTH_RADIUS) * (180.0 / PI) + 0.05;
   let max_abs_lat = (clat.abs() + dlat_deg).min(85.0);
   let req_w = need_w * 1.02 + 1.0;
   let req_h = need_h * 1.02 + 1.0;
   let mut step = None;
   for s in (4..=26u32).rev() {
      let cells = (1u64 << s) as f64;
      let cell_lat_deg = LAT_RANGE / cells;
      let cell_lon_deg = LON_RANGE / cells;
      let cell_h_m = (cell_lat_deg * (PI / 180.0)) * EARTH_RADIUS;
      let cell_w_m = haversine(max_abs_lat, 0.0, max_abs_lat, cell_lon_deg);
      if cell_h_m >= req_h && cell_w_m >= req_w {
         step = Some(s);
         break;
      }
   }
   let s = step?;
   let grid = 1i64 << s;
   let shift = 52 - 2 * s;
   let box_span = 1u64 << shift;
   let scale = (1u64 << 26) as f64;
   let ilon = (((clon + 180.0) / LON_RANGE * scale) as i64).clamp(0, (1i64 << 26) - 1) as u64;
   let ilat = (((clat - LAT_MIN) / LAT_RANGE * scale) as i64).clamp(0, (1i64 << 26) - 1) as u64;
   let cx = (ilon >> (26 - s)) as i64;
   let cy = (ilat >> (26 - s)) as i64;
   let mut boxes = [(0u64, 0u64); 9];
   let mut n = 0usize;
   for dy in -1..=1 {
      let ny = cy + dy;
      if ny < 0 || ny >= grid {
         continue;
      }
      for dx in -1..=1 {
         let nx = (cx + dx).rem_euclid(grid) as u64;
         let min_bits = (spread26(nx << (26 - s)) << 1) | spread26((ny as u64) << (26 - s));
         boxes[n] = (min_bits, min_bits + box_span - 1);
         n += 1;
      }
   }
   boxes[..n].sort_unstable_by_key(|r| r.0);
   let mut merged = 0usize;
   for i in 0..n {
      let (lo, hi) = boxes[i];
      if merged > 0 && boxes[merged - 1].1.saturating_add(1) >= lo {
         boxes[merged - 1].1 = boxes[merged - 1].1.max(hi);
      } else {
         boxes[merged] = (lo, hi);
         merged += 1;
      }
   }
   Some((boxes, merged))
}

#[inline(always)]
fn haversine(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
   if (lat1 - lat2).abs() < 1e-12 && (lon1 - lon2).abs() < 1e-12 {
      return 0.0;
   }
   const EARTH_RADIUS: f64 = 6372797.560856;
   const DEG_TO_RAD: f64 = PI / 180.0;
   let lat1_r = lat1 * DEG_TO_RAD;
   let lat2_r = lat2 * DEG_TO_RAD;
   let dlat = (lat2 - lat1) * DEG_TO_RAD;
   let dlon = (lon2 - lon1) * DEG_TO_RAD;

   let sin_half_dlat = (dlat * 0.5).sin();
   let sin_half_dlon = (dlon * 0.5).sin();
   let a =
      sin_half_dlat * sin_half_dlat + lat1_r.cos() * lat2_r.cos() * sin_half_dlon * sin_half_dlon;
   let c = 2.0 * a.sqrt().asin();
   EARTH_RADIUS * c
}
