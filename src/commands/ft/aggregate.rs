use super::doc::{SearchOpts, cond_matches, doc_fields, doc_storage_matches};
use crate::search::query::parse_query;
use crate::search::{IndexDef, Resolved};
use crate::storage::store::Store;
use crate::storage::value::StoreValue;
use crate::utils::resp;
use foldhash::{HashMap, HashMapExt, HashSet, HashSetExt};
use std::cmp::Ordering;

type Row = Vec<(String, Option<Vec<u8>>)>;
type ListMap = HashMap<usize, Vec<(String, Vec<Vec<u8>>)>>;
type ListSlice<'a> = Option<&'a [(String, Vec<Vec<u8>>)]>;

#[derive(Clone, Copy, PartialEq)]
enum Func {
   Count,
   CountDistinct,
   Sum,
   Avg,
   Min,
   Max,
   ToList,
}

struct Reducer {
   func: Func,
   arg: Option<String>,
   alias: String,
}

enum Acc {
   Count(u64),
   Distinct(HashSet<Vec<u8>>),
   Sum(f64),
   Avg(f64, u64),
   Min(Option<f64>),
   Max(Option<f64>),
   List(Vec<Vec<u8>>, HashSet<Vec<u8>>),
}

impl Reducer {
   fn init(&self) -> Acc {
      match self.func {
         Func::Count => Acc::Count(0),
         Func::CountDistinct => Acc::Distinct(HashSet::new()),
         Func::Sum => Acc::Sum(0.0),
         Func::Avg => Acc::Avg(0.0, 0),
         Func::Min => Acc::Min(None),
         Func::Max => Acc::Max(None),
         Func::ToList => Acc::List(Vec::new(), HashSet::new()),
      }
   }
}

impl Acc {
   fn add(&mut self, v: Option<&[u8]>) {
      let num = || {
         v.and_then(|b| std::str::from_utf8(b).ok())
            .and_then(|s| s.parse::<f64>().ok())
      };
      match self {
         Acc::Count(n) => *n += 1,
         Acc::Distinct(set) => {
            if let Some(b) = v {
               set.insert(b.to_vec());
            }
         }
         Acc::Sum(s) => *s += num().unwrap_or(0.0),
         Acc::Avg(s, n) => {
            if let Some(x) = num() {
               *s += x;
               *n += 1;
            }
         }
         Acc::Min(m) => {
            if let Some(x) = num() {
               *m = Some(m.map_or(x, |c| c.min(x)));
            }
         }
         Acc::Max(m) => {
            if let Some(x) = num() {
               *m = Some(m.map_or(x, |c| c.max(x)));
            }
         }
         Acc::List(items, seen) => {
            if let Some(b) = v
               && seen.insert(b.to_vec())
            {
               items.push(b.to_vec());
            }
         }
      }
   }

   fn finish(&self) -> Value {
      let f = |x: f64| {
         let text = crate::storage::value::SmallStr::from_float(x);
         Value::Bulk(text.as_bytes().to_vec())
      };
      match self {
         Acc::Count(n) => f(*n as f64),
         Acc::Distinct(s) => f(s.len() as f64),
         Acc::Sum(s) => f(*s),
         Acc::Avg(s, n) => f(if *n == 0 { 0.0 } else { s / *n as f64 }),
         Acc::Min(m) => m.map_or(Value::Nil, f),
         Acc::Max(m) => m.map_or(Value::Nil, f),
         Acc::List(items, _) => Value::List(items.clone()),
      }
   }
}

enum Value {
   Nil,
   Bulk(Vec<u8>),
   List(Vec<Vec<u8>>),
}

struct Plan {
   load: Vec<String>,
   load_all: bool,
   group: Option<(Vec<String>, Vec<Reducer>)>,
   sort: Vec<(String, bool)>,
   sort_max: Option<usize>,
   limit: Option<(usize, usize)>,
   cursor: Option<usize>,
   cursor_max_idle_ms: u64,
}

fn parse_plan(args: &[&str]) -> Result<Plan, String> {
   let mut plan = Plan {
      load: Vec::new(),
      load_all: true,
      group: None,
      sort: Vec::new(),
      sort_max: None,
      limit: None,
      cursor: None,
      cursor_max_idle_ms: crate::search::DEFAULT_CURSOR_IDLE_MS,
   };
   let count = |i: usize| -> Result<usize, String> {
      args
         .get(i)
         .and_then(|v| v.parse::<usize>().ok())
         .ok_or_else(|| format!("bad count after {}", args[i - 1]))
   };
   // Argument counts past the end mean "the rest", so indexes cannot wrap.
   let span = |i: usize| count(i).map(|n| n.min(args.len()));
   let prop = |s: &str| s.trim_start_matches('@').to_string();
   let mut i = 0;
   while i < args.len() {
      match args[i].to_ascii_uppercase().as_str() {
         "LOAD" => {
            if args.get(i + 1) == Some(&"*") {
               i += 2;
               continue;
            }
            let n = span(i + 1)?;
            plan.load_all = n == 0;
            plan
               .load
               .extend(args.iter().skip(i + 2).take(n).map(|s| prop(s)));
            i += 2 + n;
         }
         "GROUPBY" => {
            let n = span(i + 1)?;
            let keys: Vec<String> = args.iter().skip(i + 2).take(n).map(|s| prop(s)).collect();
            i += 2 + n;
            let mut reducers = Vec::new();
            while args
               .get(i)
               .is_some_and(|s| s.eq_ignore_ascii_case("REDUCE"))
            {
               let name = args
                  .get(i + 1)
                  .ok_or("REDUCE needs a function")?
                  .to_ascii_uppercase();
               let func = match name.as_str() {
                  "COUNT" => Func::Count,
                  "COUNT_DISTINCT" | "COUNT_DISTINCTISH" => Func::CountDistinct,
                  "SUM" => Func::Sum,
                  "AVG" => Func::Avg,
                  "MIN" => Func::Min,
                  "MAX" => Func::Max,
                  "TOLIST" => Func::ToList,
                  other => return Err(format!("unsupported reducer {other}")),
               };
               let nargs = span(i + 2)?;
               let arg = (nargs > 0)
                  .then(|| args.get(i + 3).map(|s| prop(s)))
                  .flatten();
               i += 3 + nargs;
               let mut alias = format!(
                  "__generated_alias{}{}",
                  name.to_lowercase(),
                  arg.as_deref().unwrap_or("")
               );
               if args.get(i).is_some_and(|s| s.eq_ignore_ascii_case("AS")) {
                  alias = args.get(i + 1).ok_or("AS needs a name")?.to_string();
                  i += 2;
               }
               if func != Func::Count && arg.is_none() {
                  return Err(format!("{name} needs a property"));
               }
               reducers.push(Reducer { func, arg, alias });
            }
            plan.group = Some((keys, reducers));
         }
         "SORTBY" => {
            let n = span(i + 1)?;
            let mut j = i + 2;
            while j < i + 2 + n {
               let field = prop(args.get(j).ok_or("bad SORTBY")?);
               let desc = args
                  .get(j + 1)
                  .is_some_and(|s| s.eq_ignore_ascii_case("DESC"));
               let has_dir = args
                  .get(j + 1)
                  .is_some_and(|s| s.eq_ignore_ascii_case("DESC") || s.eq_ignore_ascii_case("ASC"));
               plan.sort.push((field, desc));
               j += if has_dir { 2 } else { 1 };
            }
            i = j;
            if args.get(i).is_some_and(|s| s.eq_ignore_ascii_case("MAX")) {
               plan.sort_max = Some(count(i + 1)?);
               i += 2;
            }
         }
         "LIMIT" => {
            plan.limit = Some((count(i + 1)?, count(i + 2)?));
            i += 3;
         }
         "WITHCURSOR" => {
            plan.cursor = Some(10);
            i += 1;
         }
         "COUNT" if plan.cursor.is_some() => {
            plan.cursor = Some(count(i + 1)?.max(1));
            i += 2;
         }
         "APPLY" | "FILTER" => {
            return Err(format!("{} is not supported", args[i].to_ascii_uppercase()));
         }
         "MAXIDLE" if plan.cursor.is_some() => {
            plan.cursor_max_idle_ms = match count(i + 1)? as u64 {
               0 => crate::search::DEFAULT_CURSOR_IDLE_MS,
               ms => ms,
            };
            i += 2;
         }
         "MAXIDLE" | "DIALECT" | "TIMEOUT" => i += 2,
         "PARAMS" => i += 2 + span(i + 1)?,
         _ => i += 1,
      }
   }
   Ok(plan)
}

fn for_each_match(
   store: &Store,
   def: &std::sync::Arc<IndexDef>,
   cond: Option<&crate::search::query::Cond>,
   mut f: impl FnMut(&str, &StoreValue),
) {
   // Copied out so no index lock is held while documents are read.
   let resolved = Some(cond).and_then(|c| {
      let fi = store.search_state().filter_index(store, def)?;
      let ids = match c.map_or(Some(Resolved::All), |c| fi.resolve(def, c))? {
         // Looking every key up pays off once most of the keyspace is foreign.
         Resolved::All if fi.doc_count() * 2 > store.dbsize() => return Some(None),
         Resolved::All => fi.live_ids().collect(),
         Resolved::Ids(ids) => ids,
      };
      let (mut keys, mut ends) = (String::new(), Vec::with_capacity(ids.len()));
      for key in ids.into_iter().filter_map(|d| fi.key(d)) {
         keys.push_str(key);
         ends.push(keys.len());
      }
      Some(Some((keys, ends)))
   });
   match resolved {
      Some(Some((keys, ends))) => {
         let mut start = 0;
         for end in ends {
            let key = &keys[start..end];
            start = end;
            if let Some(val) = store.data.get_ref(key)
               && !val.is_expired()
            {
               f(key, &val);
            }
         }
      }
      _ => store.data.for_each(|key, val| {
         if val.is_expired() || !def.matches_key(key) || !doc_storage_matches(val, def) {
            return;
         }
         if let Some(c) = cond
            && !cond_matches(c, val, def)
         {
            return;
         }
         f(key, val);
      }),
   }
}

/// A sort value: numbers first, then text, then missing.
enum SortKey<'a> {
   Number(f64),
   Text(&'a [u8]),
   Missing,
}

impl<'a> SortKey<'a> {
   fn of(row: &'a Row, field: &str) -> Self {
      let value = row.iter().find(|(name, _)| name == field);
      let Some(bytes) = value.and_then(|(_, v)| v.as_deref()) else {
         return Self::Missing;
      };
      match std::str::from_utf8(bytes).ok().and_then(|s| s.parse().ok()) {
         Some(n) => Self::Number(n),
         None => Self::Text(bytes),
      }
   }

   fn rank(&self) -> u8 {
      match self {
         Self::Number(_) => 0,
         Self::Text(_) => 1,
         Self::Missing => 2,
      }
   }

   fn order(&self, other: &Self) -> Ordering {
      match (self, other) {
         (Self::Number(a), Self::Number(b)) => a.total_cmp(b),
         (Self::Text(a), Self::Text(b)) => a.cmp(b),
         _ => self.rank().cmp(&other.rank()),
      }
   }
}

/// Row indexes in `sort` order, ties in row order, cut to the first `keep`.
fn sorted_order(rows: &[Row], sort: &[(String, bool)], keep: usize) -> Vec<usize> {
   let width = sort.len();
   let keys: Vec<SortKey<'_>> = rows
      .iter()
      .flat_map(|row| sort.iter().map(move |(field, _)| SortKey::of(row, field)))
      .collect();
   let cmp = |&a: &usize, &b: &usize| {
      for (i, (_, desc)) in sort.iter().enumerate() {
         let o = keys[a * width + i].order(&keys[b * width + i]);
         if o != Ordering::Equal {
            return if *desc { o.reverse() } else { o };
         }
      }
      a.cmp(&b)
   };
   let mut order: Vec<usize> = (0..rows.len()).collect();
   if keep < order.len() {
      order.select_nth_unstable_by(keep, cmp);
      order.truncate(keep);
   }
   order.sort_unstable_by(cmp);
   order
}

#[cfg(test)]
thread_local! {
   /// Runs on this thread right after a WITHCURSOR query is admitted, before it collects rows.
   static ADMITTED_HOOK: std::cell::RefCell<Option<std::sync::Arc<dyn Fn()>>> =
      const { std::cell::RefCell::new(None) };
}

pub(super) fn ft_aggregate(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   if parts.len() < 3 {
      return resp::write_store_err(out, "ERR wrong number of arguments for 'ft.aggregate'");
   }
   let Some(def) = store.search_state().def_arc(parts[1]) else {
      return resp::write_store_err(out, "ERR Unknown index name");
   };
   let plan = match parse_plan(&parts[3..]) {
      Ok(p) => p,
      Err(e) => return resp::write_store_err(out, &format!("ERR {e}")),
   };
   let Ok(pq) = parse_query(&def, parts[2]) else {
      return resp::write_store_err(out, "ERR syntax error");
   };

   // The slot is held until the cursor is stored or this function returns by any path.
   let reservation = if plan.cursor.is_some() {
      match store.search_state().cursor_reserve() {
         Some(r) => Some(r),
         None => return resp::write_store_err(out, "ERR Too many cursors allocated"),
      }
   } else {
      None
   };

   #[cfg(test)]
   if let Some(hook) = ADMITTED_HOOK.with_borrow(Clone::clone) {
      hook();
   }

   let mut rows: Vec<Row> = Vec::new();
   let mut lists: ListMap = HashMap::new();
   if let Some((keys, reducers)) = &plan.group {
      let mut fields: Vec<String> = keys.clone();
      fields.extend(reducers.iter().filter_map(|r| r.arg.clone()));
      let opts = SearchOpts {
         return_fields: fields,
         return_all: false,
         ..SearchOpts::default()
      };
      let mut groups: HashMap<Vec<Option<Vec<u8>>>, Vec<Acc>> = HashMap::new();
      let mut group_key: Vec<Option<Vec<u8>>> = Vec::with_capacity(keys.len());
      for_each_match(store, &def, pq.filter.as_ref(), |_, val| {
         let hash = val.value.as_hash();
         // JSON documents are parsed once; hash fields are read in place.
         let doc = match hash {
            Some(_) => Vec::new(),
            None => doc_fields(val, &def, &opts),
         };
         let field = |name: &str| match hash {
            Some(h) => h.get(name).map(|v| v.as_bytes()),
            None => {
               let hit = doc.iter().rev().find(|(k, _)| k == name);
               hit.map(|(_, v)| v.as_slice())
            }
         };
         group_key.clear();
         group_key.extend(keys.iter().map(|k| field(k).map(<[u8]>::to_vec)));
         if !groups.contains_key(&group_key) {
            let fresh = reducers.iter().map(Reducer::init).collect();
            groups.insert(group_key.clone(), fresh);
         }
         let accs = groups.get_mut(&group_key).expect("inserted above");
         for (acc, r) in accs.iter_mut().zip(reducers) {
            acc.add(r.arg.as_deref().and_then(field));
         }
      });
      for (gk, accs) in groups {
         let mut row: Row = keys.iter().cloned().zip(gk).collect();
         for (acc, r) in accs.iter().zip(reducers) {
            match acc.finish() {
               Value::Nil => row.push((r.alias.clone(), None)),
               Value::Bulk(b) => row.push((r.alias.clone(), Some(b))),
               Value::List(items) => {
                  lists
                     .entry(rows.len())
                     .or_default()
                     .push((r.alias.clone(), items));
                  row.push((r.alias.clone(), Some(Vec::new())));
               }
            }
         }
         rows.push(row);
      }
   } else {
      let opts = SearchOpts {
         return_fields: plan.load.clone(),
         return_all: plan.load_all,
         ..SearchOpts::default()
      };
      for_each_match(store, &def, pq.filter.as_ref(), |key, val| {
         let mut row: Row = doc_fields(val, &def, &opts)
            .into_iter()
            .map(|(k, v)| (k, Some(v)))
            .collect();
         row.push(("__key".to_string(), Some(key.as_bytes().to_vec())));
         rows.push(row);
      });
   }

   let (skip, take) = plan.limit.unwrap_or((0, usize::MAX));
   let mut order: Vec<usize> = if plan.sort.is_empty() {
      (0..rows.len()).collect()
   } else {
      let max = plan.sort_max.unwrap_or(usize::MAX);
      sorted_order(&rows, &plan.sort, max.min(skip.saturating_add(take)))
   };
   if plan.limit.is_some() {
      order = order.into_iter().skip(skip).take(take).collect();
   }
   let total = order.len();
   let rendered: Vec<Vec<u8>> = order
      .iter()
      .map(|&i| render_row(&rows[i], lists.get(&i).map(Vec::as_slice)))
      .collect();

   match plan.cursor {
      Some(count) => {
         let id = store.search_state().cursor_create();
         let page: Vec<Vec<u8>> = rendered.iter().take(count).cloned().collect();
         let rest: Vec<Vec<(String, Vec<u8>)>> = rendered[page.len()..]
            .iter()
            .map(|r| vec![(String::new(), r.clone())])
            .collect();
         let next = match reservation {
            Some(slot) if !rest.is_empty() => {
               slot.put(id, rest, plan.cursor_max_idle_ms);
               id
            }
            _ => 0,
         };
         resp::write_array_header(out, 2);
         write_rendered(total, &page, out);
         resp::write_integer(out, next as i64);
      }
      None => write_rendered(total, &rendered, out),
   }
}

fn render_row(row: &Row, lists: ListSlice<'_>) -> Vec<u8> {
   let mut out = Vec::new();
   resp::write_array_header(&mut out, row.len() * 2);
   for (k, v) in row {
      resp::write_bulk_bytes(&mut out, k.as_bytes());
      if let Some((_, items)) = lists.and_then(|l| l.iter().find(|(a, _)| a == k)) {
         resp::write_array_header(&mut out, items.len());
         for it in items {
            resp::write_bulk_bytes(&mut out, it);
         }
         continue;
      }
      match v {
         Some(b) => resp::write_bulk_bytes(&mut out, b),
         None => resp::write_nil(&mut out),
      }
   }
   out
}

fn write_rendered(total: usize, rows: &[Vec<u8>], out: &mut Vec<u8>) {
   resp::write_array_header(out, 1 + rows.len());
   resp::write_integer(out, total as i64);
   for r in rows {
      out.extend_from_slice(r);
   }
}

pub(super) fn ft_cursor(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let Some(action) = parts.get(1) else {
      return resp::write_store_err(out, "ERR wrong number of arguments");
   };
   let Some(name) = parts.get(2) else {
      return resp::write_store_err(out, "ERR wrong number of arguments");
   };
   let Some(cid) = parts.get(3).and_then(|v| v.parse::<u64>().ok()) else {
      return resp::write_store_err(out, "ERR bad cursor id");
   };
   match action.to_ascii_uppercase().as_str() {
      "READ" => {
         if !store.search_state().exists(name) {
            return resp::write_store_err(out, "ERR Unknown index name");
         }
         let count = parts
            .iter()
            .position(|p| p.eq_ignore_ascii_case("COUNT"))
            .and_then(|i| parts.get(i + 1))
            .and_then(|v| v.parse().ok())
            .unwrap_or(10);
         match store.search_state().cursor_read(cid, count) {
            Some((page, next)) => {
               let rendered: Vec<Vec<u8>> = page
                  .into_iter()
                  .filter_map(|r| r.into_iter().next().map(|(_, b)| b))
                  .collect();
               resp::write_array_header(out, 2);
               write_rendered(rendered.len(), &rendered, out);
               resp::write_integer(out, next as i64);
            }
            None => resp::write_store_err(out, "ERR Unknown cursor"),
         }
      }
      "DEL" => {
         if store.search_state().cursor_del(cid) {
            resp::write_ok(out)
         } else {
            resp::write_store_err(out, "ERR Unknown cursor")
         }
      }
      _ => resp::write_store_err(out, "ERR unknown cursor action"),
   }
}

#[cfg(test)]
mod tests {
   use super::*;
   use std::sync::Arc;
   use std::time::Duration;

   #[test]
   fn maxidle_sets_the_cursor_lifetime() {
      let plan = parse_plan(&["WITHCURSOR", "COUNT", "2", "MAXIDLE", "1500"]).unwrap();
      assert_eq!((plan.cursor, plan.cursor_max_idle_ms), (Some(2), 1500));
      let plan = parse_plan(&["WITHCURSOR"]).unwrap();
      assert_eq!(
         plan.cursor_max_idle_ms,
         crate::search::DEFAULT_CURSOR_IDLE_MS
      );
   }

   fn run(store: &Arc<Store>, parts: &[&str]) -> String {
      let mut out = Vec::new();
      crate::commands::execute(parts, store, &mut out);
      String::from_utf8(out).unwrap()
   }

   /// Queries racing for the last cursor slots. Each admitted query is held between its
   /// admission and its row collection until every query has either been admitted or refused,
   /// so admissions overlap no matter how the threads are scheduled. Only the free slots may
   /// be admitted; a check that does not reserve would let all of them through to build rows.
   #[test]
   fn only_the_free_cursor_slots_are_admitted_while_queries_overlap() {
      use std::sync::{Condvar, Mutex};
      const FREE: usize = 2;
      const THREADS: usize = 6;
      let store = Arc::new(Store::with_config(2, usize::MAX));
      run(
         &store,
         &[
            "FT.CREATE",
            "i",
            "ON",
            "HASH",
            "PREFIX",
            "1",
            "d:",
            "SCHEMA",
            "n",
            "NUMERIC",
         ],
      );
      for i in 0..50 {
         run(&store, &["HSET", &format!("d:{i}"), "n", &i.to_string()]);
      }
      let query = [
         "FT.AGGREGATE",
         "i",
         "*",
         "LOAD",
         "1",
         "@n",
         "WITHCURSOR",
         "COUNT",
         "1",
      ];
      for _ in 0..(1024 - FREE) {
         assert!(run(&store, &query).starts_with("*2\r\n"));
      }
      // (admitted, refused) counts, and the gate that holds admitted queries.
      let gate = Arc::new((Mutex::new((0usize, 0usize)), Condvar::new()));
      let start = Arc::new(std::sync::Barrier::new(THREADS));
      let handles: Vec<_> = (0..THREADS)
         .map(|_| {
            let (store, gate, start) = (Arc::clone(&store), Arc::clone(&gate), Arc::clone(&start));
            std::thread::spawn(move || {
               let hook_gate = Arc::clone(&gate);
               ADMITTED_HOOK.with_borrow_mut(|h| {
                  *h = Some(Arc::new(move || {
                     let (state, cv) = &*hook_gate;
                     let mut counts = state.lock().unwrap();
                     counts.0 += 1;
                     cv.notify_all();
                     let deadline = Duration::from_secs(20);
                     let (counts, timeout) = cv
                        .wait_timeout_while(counts, deadline, |c| c.0 + c.1 < THREADS)
                        .unwrap();
                     assert!(
                        !timeout.timed_out(),
                        "queries never all settled: {counts:?}"
                     );
                  }));
               });
               start.wait();
               let reply = run(&store, &query);
               if reply.starts_with("-ERR Too many cursors") {
                  let (state, cv) = &*gate;
                  state.lock().unwrap().1 += 1;
                  cv.notify_all();
               }
               reply
            })
         })
         .collect();
      let replies: Vec<String> = handles.into_iter().map(|h| h.join().unwrap()).collect();
      let granted = replies.iter().filter(|r| r.starts_with("*2\r\n")).count();
      let admitted = gate.0.lock().unwrap().0;
      assert_eq!(
         admitted, FREE,
         "queries admitted to collect rows: {replies:?}"
      );
      assert_eq!(granted, FREE, "{replies:?}");
      let refused = replies
         .iter()
         .filter(|r| r.starts_with("-ERR Too many cursors"))
         .count();
      assert_eq!(refused, THREADS - FREE, "{replies:?}");
      assert!(run(&store, &query).starts_with("-ERR Too many cursors"));
   }
}
