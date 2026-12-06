//! Redis 8 Vector Set commands (`VADD VREM VSIM VCARD VDIM VEMB VGETATTR VSETATTR VISMEMBER VRANDMEMBER VINFO`) plus `VQUERY`.

use super::args::{self, eq, tri};
use crate::storage::store::Store;
use crate::storage::vset::{DEFAULT_EF_SEARCH, Filter, QueryShape, QuerySource, VsetParams};
use crate::utils::resp;
use fyro_vector::DistanceMetric;
use fyro_vector::hnsw::Quant;

fn parse_attrs(raw: &str) -> Result<Option<serde_json::Value>, String> {
   if raw.is_empty() {
      return Ok(None);
   }
   match serde_json::from_str::<serde_json::Value>(raw) {
      Ok(v @ serde_json::Value::Object(_)) => Ok(Some(v)),
      Ok(_) => Err("ERR attributes must be a JSON object".into()),
      Err(e) => Err(format!("ERR invalid JSON attributes: {e}")),
   }
}

/// Tenant isolation: ANDs `.tenant == t` into query filters when configured.
fn scoped_filter(
   user: Option<&str>,
   tenant: Option<&str>,
) -> Result<Option<std::sync::Arc<Filter>>, String> {
   Filter::cached_scoped(user, tenant)
      .map_err(|e| format!("ERR syntax error in FILTER expression: {e}"))
}

pub fn vadd(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "vadd");
   };
   if rest.first().is_some_and(|a| eq(a, "REDUCE")) {
      return resp::write_err(out, "REDUCE is not supported");
   }
   let (vector, used) = tri!(out, args::vector(rest).map_err(String::from));
   let Some(&element) = rest.get(used) else {
      return resp::write_wrong_args(out, "vadd");
   };
   let mut params = VsetParams::default();
   let mut attrs: Option<Option<serde_json::Value>> = None;
   let mut tenant: Option<&str> = None;
   let opts = &rest[used + 1..];
   let mut i = 0;
   while i < opts.len() {
      let o = opts[i];
      let next = opts.get(i + 1).copied();
      if eq(o, "CAS") {
      } else if eq(o, "NOQUANT") {
         params.quant = Quant::None;
      } else if eq(o, "Q8") {
         params.quant = Quant::Int8;
      } else if eq(o, "BIN") {
         params.quant = Quant::RaBitQ;
      } else if eq(o, "EF") {
         params.ef_construction = tri!(
            out,
            args::usize_arg(next.unwrap_or("")).map_err(String::from)
         );
         i += 1;
      } else if eq(o, "M") {
         params.m = tri!(
            out,
            args::usize_arg(next.unwrap_or("")).map_err(String::from)
         );
         i += 1;
      } else if eq(o, "METRIC") {
         params.metric = match next {
            Some(m) if eq(m, "COSINE") => DistanceMetric::Cosine,
            Some(m) if eq(m, "L2") => DistanceMetric::L2,
            Some(m) if eq(m, "IP") => DistanceMetric::Ip,
            _ => return resp::write_err(out, "METRIC must be COSINE, L2 or IP"),
         };
         i += 1;
      } else if eq(o, "SETATTR") {
         let Some(raw) = next else {
            return resp::write_err(out, "syntax error");
         };
         attrs = Some(tri!(out, parse_attrs(raw)));
         i += 1;
      } else if eq(o, "TENANT") {
         let Some(t) = next else {
            return resp::write_err(out, "syntax error");
         };
         tenant = Some(t);
         i += 1;
      } else {
         return resp::write_err(out, "syntax error");
      }
      i += 1;
   }
   if let Some(t) = tenant {
      let mut obj = match attrs.take().flatten() {
         Some(serde_json::Value::Object(m)) => m,
         _ => serde_json::Map::new(),
      };
      obj.insert("tenant".into(), serde_json::Value::String(t.to_string()));
      attrs = Some(Some(serde_json::Value::Object(obj)));
   }
   let added = tri!(out, store.vadd(key, element, &vector, attrs, params));
   resp::write_integer(out, added as i64);
}

pub fn vrem(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, names @ ..] = parts else {
      return resp::write_wrong_args(out, "vrem");
   };
   if names.is_empty() {
      return resp::write_wrong_args(out, "vrem");
   }
   resp::write_integer(out, tri!(out, store.vrem(key, names)) as i64);
}

#[derive(Default)]
struct ReplyShape {
   scores: bool,
   attrs: bool,
}

struct Hit {
   name: String,
   score: f64,
   attrs: Option<String>,
}

fn write_hits(out: &mut Vec<u8>, hits: &[Hit], shape: &ReplyShape) {
   let per = 1 + shape.scores as usize + shape.attrs as usize;
   resp::write_array_header(out, hits.len() * per);
   for hit in hits {
      resp::write_bulk(out, &hit.name);
      if shape.scores {
         resp::write_float(out, hit.score);
      }
      if shape.attrs {
         resp::write_opt_bulk_ref(out, hit.attrs.as_deref());
      }
   }
}

pub fn vsim(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "vsim");
   };
   let owned_vec;
   let (source, used) = if rest.first().is_some_and(|a| eq(a, "ELE")) {
      let Some(&name) = rest.get(1) else {
         return resp::write_err(out, "syntax error");
      };
      (QuerySource::Element(name), 2)
   } else {
      let (v, used) = tri!(out, args::vector(rest).map_err(String::from));
      owned_vec = v;
      (QuerySource::Vector(&owned_vec), used)
   };
   let mut shape = ReplyShape::default();
   let mut count = 10usize;
   let mut ef = DEFAULT_EF_SEARCH;
   let mut filter_src: Option<&str> = None;
   let mut tenant: Option<&str> = None;
   let mut epsilon: Option<f64> = None;
   let mut radius: Option<f32> = None;
   let opts = &rest[used..];
   let mut i = 0;
   while i < opts.len() {
      let o = opts[i];
      let next = opts.get(i + 1).copied().unwrap_or("");
      if eq(o, "WITHSCORES") {
         shape.scores = true;
      } else if eq(o, "WITHATTRIBS") {
         shape.attrs = true;
      } else if eq(o, "TRUTH") || eq(o, "NOTHREAD") {
      } else if eq(o, "COUNT") {
         count = tri!(out, args::usize_arg(next).map_err(String::from));
         i += 1;
      } else if eq(o, "EF") || eq(o, "FILTER-EF") {
         ef = tri!(out, args::usize_arg(next).map_err(String::from)).max(ef);
         i += 1;
      } else if eq(o, "FILTER") {
         filter_src = Some(next);
         i += 1;
      } else if eq(o, "TENANT") {
         tenant = Some(next);
         i += 1;
      } else if eq(o, "EPSILON") {
         epsilon = Some(tri!(out, args::float(next).map_err(String::from)));
         i += 1;
      } else if eq(o, "RANGE") {
         radius = Some(tri!(out, args::float(next).map_err(String::from)) as f32);
         i += 1;
      } else {
         return resp::write_err(out, "syntax error");
      }
      i += 1;
   }
   let filter = tri!(out, scoped_filter(filter_src, tenant));
   let query_shape = match radius {
      Some(radius) => QueryShape::Range {
         radius,
         limit: count.max(1),
      },
      None => QueryShape::Knn { k: count.max(1) },
   };
   let floor = epsilon.map_or(f64::NEG_INFINITY, |eps| 1.0 - eps);
   let hit = |name: &str, attrs: Option<&serde_json::Value>, _, similarity: f64| {
      (similarity >= floor).then(|| Hit {
         name: name.to_string(),
         score: similarity,
         attrs: attrs.filter(|_| shape.attrs).map(|a| a.to_string()),
      })
   };
   let hits = tri!(
      out,
      store.vquery(key, source, &query_shape, ef, filter.as_deref(), hit)
   );
   write_hits(out, &hits, &shape);
}

pub fn vquery(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, mode, param, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "vquery");
   };
   let knn = if eq(mode, "KNN") {
      true
   } else if eq(mode, "RANGE") {
      false
   } else {
      return resp::write_err(out, "VQUERY mode must be KNN or RANGE");
   };
   let (vector, used) = tri!(out, args::vector(rest).map_err(String::from));
   let mut ef = DEFAULT_EF_SEARCH;
   let mut limit = 1000usize;
   let mut filter_src: Option<&str> = None;
   let mut tenant: Option<&str> = None;
   let mut shape = ReplyShape {
      scores: true,
      attrs: false,
   };
   let opts = &rest[used..];
   let mut i = 0;
   while i < opts.len() {
      let o = opts[i];
      let next = opts.get(i + 1).copied().unwrap_or("");
      if eq(o, "EF") {
         ef = tri!(out, args::usize_arg(next).map_err(String::from));
         i += 1;
      } else if !knn && eq(o, "LIMIT") {
         limit = tri!(out, args::usize_arg(next).map_err(String::from));
         i += 1;
      } else if eq(o, "FILTER") {
         filter_src = Some(next);
         i += 1;
      } else if eq(o, "TENANT") {
         tenant = Some(next);
         i += 1;
      } else if eq(o, "WITHATTRIBS") {
         shape.attrs = true;
      } else if eq(o, "WITHSCORES") {
      } else {
         return resp::write_err(out, "syntax error");
      }
      i += 1;
   }
   let filter = tri!(out, scoped_filter(filter_src, tenant));
   let query_shape = if knn {
      let k = tri!(out, args::usize_arg(param).map_err(String::from));
      ef = ef.max(k);
      QueryShape::Knn { k: k.max(1) }
   } else {
      QueryShape::Range {
         radius: tri!(out, args::float(param).map_err(String::from)) as f32,
         limit,
      }
   };
   let hit = |name: &str, attrs: Option<&serde_json::Value>, distance: f32, _| {
      Some(Hit {
         name: name.to_string(),
         score: distance as f64,
         attrs: attrs.filter(|_| shape.attrs).map(|a| a.to_string()),
      })
   };
   let source = QuerySource::Vector(&vector);
   let hits = tri!(
      out,
      store.vquery(key, source, &query_shape, ef, filter.as_deref(), hit)
   );
   write_hits(out, &hits, &shape);
}

pub fn vcard(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key] = parts else {
      return resp::write_wrong_args(out, "vcard");
   };
   resp::write_integer(out, tri!(out, store.vcard(key)) as i64);
}

pub fn vdim(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key] = parts else {
      return resp::write_wrong_args(out, "vdim");
   };
   match tri!(out, store.vdim(key)) {
      Some(d) => resp::write_integer(out, d as i64),
      None => resp::write_err(out, "key does not exist"),
   }
}

pub fn vemb(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let (key, name) = match parts {
      [_, key, name] => (*key, *name),
      [_, key, name, raw] if eq(raw, "RAW") => (*key, *name),
      _ => return resp::write_wrong_args(out, "vemb"),
   };
   match tri!(out, store.vemb(key, name)) {
      Some(v) => {
         resp::write_array_header(out, v.len());
         for f in v {
            resp::write_float(out, f as f64);
         }
      }
      None => out.extend_from_slice(b"*-1\r\n"),
   }
}

pub fn vgetattr(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, name] = parts else {
      return resp::write_wrong_args(out, "vgetattr");
   };
   resp::write_opt_bulk(out, tri!(out, store.vgetattr(key, name)));
}

pub fn vsetattr(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, name, raw] = parts else {
      return resp::write_wrong_args(out, "vsetattr");
   };
   let attrs = tri!(out, parse_attrs(raw));
   resp::write_integer(out, tri!(out, store.vsetattr(key, name, attrs)) as i64);
}

pub fn vismember(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, name] = parts else {
      return resp::write_wrong_args(out, "vismember");
   };
   resp::write_integer(out, tri!(out, store.vismember(key, name)) as i64);
}

pub fn vrandmember(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key] => {
         let names = tri!(out, store.vrandmember(key, 1));
         resp::write_opt_bulk_ref(out, names.first().map(String::as_str));
      }
      [_, key, count] => {
         let n = tri!(out, args::int(count).map_err(String::from));
         let names = tri!(out, store.vrandmember(key, n.unsigned_abs() as usize));
         resp::write_array(out, &names);
      }
      _ => resp::write_wrong_args(out, "vrandmember"),
   }
}

pub fn vinfo(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key] = parts else {
      return resp::write_wrong_args(out, "vinfo");
   };
   let Some(info) = tri!(out, store.vinfo(key)) else {
      return resp::write_nil(out);
   };
   resp::write_array_header(out, 14);
   resp::write_bulk(out, "quant-type");
   resp::write_bulk(out, info.quant);
   resp::write_bulk(out, "metric");
   resp::write_bulk(out, info.metric);
   resp::write_bulk(out, "vector-dim");
   resp::write_integer(out, info.dims as i64);
   resp::write_bulk(out, "size");
   resp::write_integer(out, info.len as i64);
   resp::write_bulk(out, "hnsw-m");
   resp::write_integer(out, info.m as i64);
   resp::write_bulk(out, "ef-construction");
   resp::write_integer(out, info.ef_construction as i64);
   resp::write_bulk(out, "memory-bytes");
   resp::write_integer(out, info.memory_bytes as i64);
}

#[cfg(test)]
mod tests {
   use super::*;

   fn run(f: fn(&[&str], &Store, &mut Vec<u8>), parts: &[&str], store: &Store) -> String {
      let mut out = Vec::new();
      f(parts, store, &mut out);
      String::from_utf8_lossy(&out).into_owned()
   }

   #[test]
   fn add_query_and_filter() {
      let store = Store::new();
      assert_eq!(
         run(
            vadd,
            &[
               "VADD",
               "v",
               "VALUES",
               "2",
               "1",
               "0",
               "a",
               "SETATTR",
               r#"{"t":"x"}"#
            ],
            &store
         ),
         ":1\r\n"
      );
      assert_eq!(run(vadd, &["VADD", "v", "0,1", "b"], &store), ":1\r\n");
      assert_eq!(run(vcard, &["VCARD", "v"], &store), ":2\r\n");
      let r = run(vquery, &["VQUERY", "v", "KNN", "1", "[1, 0]"], &store);
      assert!(r.starts_with("*2\r\n$1\r\na\r\n"));
      let r = run(
         vsim,
         &["VSIM", "v", "ELE", "b", "FILTER", ".t == 'x'"],
         &store,
      );
      assert_eq!(r, "*1\r\n$1\r\na\r\n");
      let r = run(vquery, &["VQUERY", "v", "RANGE", "0.01", "1,0"], &store);
      assert!(r.starts_with("*2\r\n"));
      assert_eq!(
         run(vgetattr, &["VGETATTR", "v", "a"], &store),
         "$9\r\n{\"t\":\"x\"}\r\n"
      );
      assert!(run(vsim, &["VSIM", "v", "1,0", "FILTER", ".t =="], &store).starts_with('-'));
      run(vadd, &["VADD", "v", "1,0.1", "c", "TENANT", "acme"], &store);
      let r = run(
         vquery,
         &["VQUERY", "v", "KNN", "5", "1,0", "TENANT", "acme"],
         &store,
      );
      assert!(r.starts_with("*2\r\n$1\r\nc\r\n"), "{r}");
   }
}
