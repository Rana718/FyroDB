//! Attribute filter expressions evaluated inline during graph traversal (hybrid pre-filtering).
//! Grammar: `or := and (("or"|"||") and)*`, comparisons `== != > >= < <= in`, JSON `.path`.

use foldhash::HashMap;
use parking_lot::RwLock;
use serde_json::Value;
use std::sync::{Arc, OnceLock};

#[derive(Debug, Clone, PartialEq)]
enum Tok {
   Path(Vec<String>),
   Num(f64),
   Str(String),
   Bool(bool),
   Null,
   Op(&'static str),
   And,
   Or,
   Not,
   In,
   LParen,
   RParen,
   LBracket,
   RBracket,
   Comma,
}

#[derive(Debug, Clone)]
enum Node {
   Path(Vec<String>),
   Lit(Value),
   EqFieldStr(Box<str>, Box<str>, Option<f64>),
   List(Vec<Node>),
   Cmp(Box<Node>, &'static str, Box<Node>),
   In(Box<Node>, Box<Node>),
   And(Box<Node>, Box<Node>),
   Or(Box<Node>, Box<Node>),
   Not(Box<Node>),
}

/// A compiled filter; cheap to evaluate many times.
#[derive(Debug, Clone)]
pub struct Filter {
   root: Node,
}

fn tokenize(src: &str) -> Result<Vec<Tok>, String> {
   let b = src.as_bytes();
   let mut i = 0;
   let mut out = Vec::new();
   while i < b.len() {
      let c = b[i];
      match c {
         b' ' | b'\t' | b'\n' | b'\r' => i += 1,
         b'(' => {
            out.push(Tok::LParen);
            i += 1;
         }
         b')' => {
            out.push(Tok::RParen);
            i += 1;
         }
         b'[' => {
            out.push(Tok::LBracket);
            i += 1;
         }
         b']' => {
            out.push(Tok::RBracket);
            i += 1;
         }
         b',' => {
            out.push(Tok::Comma);
            i += 1;
         }
         b'"' | b'\'' => {
            let quote = c;
            let mut s: Vec<u8> = Vec::new();
            i += 1;
            loop {
               let Some(&ch) = b.get(i) else {
                  return Err("unterminated string in filter".into());
               };
               i += 1;
               if ch == quote {
                  break;
               }
               if ch == b'\\'
                  && let Some(&next) = b.get(i)
               {
                  s.push(next);
                  i += 1;
                  continue;
               }
               s.push(ch);
            }
            out.push(Tok::Str(String::from_utf8_lossy(&s).into_owned()));
         }
         b'.' => {
            i += 1;
            let mut segs = Vec::new();
            loop {
               let start = i;
               while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_' || b[i] == b'-') {
                  i += 1;
               }
               if start == i {
                  return Err("expected attribute name after '.'".into());
               }
               segs.push(src[start..i].to_string());
               if i < b.len() && b[i] == b'.' {
                  i += 1;
                  continue;
               }
               break;
            }
            out.push(Tok::Path(segs));
         }
         b'=' | b'!' | b'>' | b'<' | b'&' | b'|' => {
            let two = b.get(i + 1).copied();
            let (tok, len) = match (c, two) {
               (b'=', Some(b'=')) => (Tok::Op("=="), 2),
               (b'!', Some(b'=')) => (Tok::Op("!="), 2),
               (b'>', Some(b'=')) => (Tok::Op(">="), 2),
               (b'<', Some(b'=')) => (Tok::Op("<="), 2),
               (b'&', Some(b'&')) => (Tok::And, 2),
               (b'|', Some(b'|')) => (Tok::Or, 2),
               (b'>', _) => (Tok::Op(">"), 1),
               (b'<', _) => (Tok::Op("<"), 1),
               (b'!', _) => (Tok::Not, 1),
               (b'=', _) => (Tok::Op("=="), 1),
               _ => return Err(format!("unexpected '{}' in filter", c as char)),
            };
            out.push(tok);
            i += len;
         }
         b'-' | b'0'..=b'9' => {
            let start = i;
            i += 1;
            while i < b.len()
               && (b[i].is_ascii_digit() || matches!(b[i], b'.' | b'e' | b'E' | b'+' | b'-'))
            {
               i += 1;
            }
            let n: f64 = src[start..i]
               .parse()
               .map_err(|_| format!("bad number '{}' in filter", &src[start..i]))?;
            out.push(Tok::Num(n));
         }
         _ if c.is_ascii_alphabetic() => {
            let start = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
               i += 1;
            }
            let word = &src[start..i];
            let tok = if word.eq_ignore_ascii_case("and") {
               Tok::And
            } else if word.eq_ignore_ascii_case("or") {
               Tok::Or
            } else if word.eq_ignore_ascii_case("not") {
               Tok::Not
            } else if word.eq_ignore_ascii_case("in") {
               Tok::In
            } else if word.eq_ignore_ascii_case("true") {
               Tok::Bool(true)
            } else if word.eq_ignore_ascii_case("false") {
               Tok::Bool(false)
            } else if word.eq_ignore_ascii_case("null") {
               Tok::Null
            } else {
               return Err(format!("unknown word '{word}' in filter"));
            };
            out.push(tok);
         }
         _ => return Err(format!("unexpected '{}' in filter", c as char)),
      }
   }
   Ok(out)
}

const MAX_FILTER_DEPTH: usize = 64;

struct Parser {
   toks: Vec<Tok>,
   pos: usize,
   depth: usize,
}

impl Parser {
   fn enter<R>(&mut self, f: impl FnOnce(&mut Self) -> Result<R, String>) -> Result<R, String> {
      self.depth += 1;
      if self.depth > MAX_FILTER_DEPTH {
         return Err("filter expression nested too deep".into());
      }
      let out = f(self);
      self.depth -= 1;
      out
   }

   fn peek(&self) -> Option<&Tok> {
      self.toks.get(self.pos)
   }

   fn next(&mut self) -> Option<Tok> {
      let t = self.toks.get(self.pos).cloned();
      self.pos += 1;
      t
   }

   fn expect(&mut self, want: Tok) -> Result<(), String> {
      match self.next() {
         Some(t) if t == want => Ok(()),
         other => Err(format!("expected {want:?}, found {other:?}")),
      }
   }

   fn or(&mut self) -> Result<Node, String> {
      let mut lhs = self.and()?;
      while self.peek() == Some(&Tok::Or) {
         self.pos += 1;
         lhs = Node::Or(Box::new(lhs), Box::new(self.and()?));
      }
      Ok(lhs)
   }

   fn and(&mut self) -> Result<Node, String> {
      let mut lhs = self.not()?;
      while self.peek() == Some(&Tok::And) {
         self.pos += 1;
         lhs = Node::And(Box::new(lhs), Box::new(self.not()?));
      }
      Ok(lhs)
   }

   fn not(&mut self) -> Result<Node, String> {
      if self.peek() == Some(&Tok::Not) {
         self.pos += 1;
         return self.enter(|p| Ok(Node::Not(Box::new(p.not()?))));
      }
      self.cmp()
   }

   fn cmp(&mut self) -> Result<Node, String> {
      let lhs = self.value()?;
      match self.peek() {
         Some(Tok::Op(op)) => {
            let op = *op;
            self.pos += 1;
            Ok(Node::Cmp(Box::new(lhs), op, Box::new(self.value()?)))
         }
         Some(Tok::In) => {
            self.pos += 1;
            Ok(Node::In(Box::new(lhs), Box::new(self.value()?)))
         }
         _ => Ok(lhs),
      }
   }

   fn value(&mut self) -> Result<Node, String> {
      match self.next() {
         Some(Tok::Path(p)) => Ok(Node::Path(p)),
         Some(Tok::Num(n)) => Ok(Node::Lit(serde_json::json!(n))),
         Some(Tok::Str(s)) => Ok(Node::Lit(Value::String(s))),
         Some(Tok::Bool(b)) => Ok(Node::Lit(Value::Bool(b))),
         Some(Tok::Null) => Ok(Node::Lit(Value::Null)),
         Some(Tok::LParen) => self.enter(|p| {
            let inner = p.or()?;
            p.expect(Tok::RParen)?;
            Ok(inner)
         }),
         Some(Tok::LBracket) => self.enter(|p| {
            let mut items = Vec::new();
            if p.peek() == Some(&Tok::RBracket) {
               p.pos += 1;
               return Ok(Node::List(items));
            }
            loop {
               items.push(p.value()?);
               match p.next() {
                  Some(Tok::Comma) => continue,
                  Some(Tok::RBracket) => break,
                  other => return Err(format!("expected ',' or ']', found {other:?}")),
               }
            }
            Ok(Node::List(items))
         }),
         other => Err(format!("unexpected token {other:?} in filter")),
      }
   }
}

fn lookup<'a>(attrs: &'a Value, path: &[String]) -> Option<&'a Value> {
   let mut cur = attrs;
   for seg in path {
      cur = match cur {
         Value::Object(m) => m.get(seg)?,
         Value::Array(a) => a.get(seg.parse::<usize>().ok()?)?,
         _ => return None,
      };
   }
   Some(cur)
}

fn truthy(v: &Value) -> bool {
   match v {
      Value::Null => false,
      Value::Bool(b) => *b,
      Value::Number(n) => n.as_f64().is_some_and(|f| f != 0.0),
      Value::String(s) => !s.is_empty(),
      Value::Array(a) => !a.is_empty(),
      Value::Object(o) => !o.is_empty(),
   }
}

fn loose_eq(a: &Value, b: &Value) -> bool {
   match (a, b) {
      (Value::Number(x), Value::Number(y)) => x.as_f64() == y.as_f64(),
      (Value::Number(x), Value::String(s)) | (Value::String(s), Value::Number(x)) => {
         s.parse::<f64>().ok() == x.as_f64()
      }
      _ => a == b,
   }
}

fn order(a: &Value, b: &Value) -> Option<std::cmp::Ordering> {
   match (a, b) {
      (Value::Number(x), Value::Number(y)) => x.as_f64()?.partial_cmp(&y.as_f64()?),
      (Value::String(x), Value::String(y)) => Some(x.cmp(y)),
      (Value::Number(x), Value::String(s)) => x.as_f64()?.partial_cmp(&s.parse::<f64>().ok()?),
      (Value::String(s), Value::Number(y)) => s.parse::<f64>().ok()?.partial_cmp(&y.as_f64()?),
      _ => None,
   }
}

const MAX_CACHED_FILTERS: usize = 512;
const MAX_CACHEABLE_LEN: usize = 1024;

type ScopedEntry = (Arc<Filter>, HashMap<Box<str>, Arc<Filter>>);

#[derive(Default)]
struct FilterCache {
   plain: HashMap<Box<str>, Arc<Filter>>,
   scoped: HashMap<Box<str>, ScopedEntry>,
   total: usize,
}

static FILTER_CACHE: OnceLock<RwLock<FilterCache>> = OnceLock::new();

fn tenant_node(tenant: &str) -> Node {
   Node::EqFieldStr(
      Box::from("tenant"),
      Box::from(tenant),
      tenant.parse::<f64>().ok(),
   )
}

impl Node {
   fn eval_ref<'a>(&'a self, attrs: &'a Value) -> Option<&'a Value> {
      match self {
         Node::Path(p) => lookup(attrs, p),
         Node::Lit(v) => Some(v),
         _ => None,
      }
   }

   fn with_eval<R>(&self, attrs: &Value, f: impl FnOnce(&Value) -> R) -> R {
      match self.eval_ref(attrs) {
         Some(v) => f(v),
         None => match self {
            Node::Path(_) => f(&Value::Null),
            _ => f(&self.eval_value(attrs)),
         },
      }
   }

   fn eval_value(&self, attrs: &Value) -> Value {
      match self {
         Node::Path(p) => lookup(attrs, p).cloned().unwrap_or(Value::Null),
         Node::Lit(v) => v.clone(),
         Node::List(items) => Value::Array(items.iter().map(|n| n.eval_value(attrs)).collect()),
         other => Value::Bool(other.eval(attrs)),
      }
   }

   fn eval(&self, attrs: &Value) -> bool {
      match self {
         Node::EqFieldStr(field, expected, num) => match attrs.get(field.as_ref()) {
            Some(Value::String(s)) => s == expected.as_ref(),
            Some(Value::Number(n)) => num.is_some() && n.as_f64() == *num,
            _ => false,
         },
         Node::And(a, b) => a.eval(attrs) && b.eval(attrs),
         Node::Or(a, b) => a.eval(attrs) || b.eval(attrs),
         Node::Not(a) => !a.eval(attrs),
         Node::Cmp(a, op, b) => a.with_eval(attrs, |x| {
            b.with_eval(attrs, |y| match *op {
               "==" => loose_eq(x, y),
               "!=" => !loose_eq(x, y),
               ">" => order(x, y) == Some(std::cmp::Ordering::Greater),
               ">=" => matches!(
                  order(x, y),
                  Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
               ),
               "<" => order(x, y) == Some(std::cmp::Ordering::Less),
               "<=" => matches!(
                  order(x, y),
                  Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
               ),
               _ => false,
            })
         }),
         Node::In(a, b) => a.with_eval(attrs, |needle| {
            b.with_eval(attrs, |hay| match hay {
               Value::Array(items) => items.iter().any(|v| loose_eq(needle, v)),
               Value::String(s) => needle.as_str().is_some_and(|n| s.contains(n)),
               _ => false,
            })
         }),
         other => other.with_eval(attrs, truthy),
      }
   }
}

impl Filter {
   pub fn parse(src: &str) -> Result<Self, String> {
      let toks = tokenize(src)?;
      if toks.is_empty() {
         return Err("empty filter expression".into());
      }
      let mut p = Parser {
         toks,
         pos: 0,
         depth: 0,
      };
      let root = p.or()?;
      if p.pos != p.toks.len() {
         return Err("trailing tokens in filter expression".into());
      }
      Ok(Self { root })
   }

   /// Returns a cached compiled filter optionally scoped to `tenant`, avoiding re-parsing.
   pub fn cached_scoped(
      user: Option<&str>,
      tenant: Option<&str>,
   ) -> Result<Option<Arc<Self>>, String> {
      if user.is_none() && tenant.is_none() {
         return Ok(None);
      }
      let cacheable =
         user.is_none_or(|u| u.len() <= MAX_CACHEABLE_LEN) && tenant.is_none_or(|t| t.len() <= 256);
      let cache = FILTER_CACHE.get_or_init(|| RwLock::new(FilterCache::default()));
      if cacheable {
         let guard = cache.read();
         let hit = match (user, tenant) {
            (Some(u), None) => guard.plain.get(u).cloned(),
            (None, Some(t)) => guard.scoped.get(t).map(|(solo, _)| Arc::clone(solo)),
            (Some(u), Some(t)) => guard.scoped.get(t).and_then(|(_, map)| map.get(u)).cloned(),
            (None, None) => None,
         };
         if let Some(f) = hit {
            return Ok(Some(f));
         }
      }

      let parsed_user = user.map(Self::parse).transpose()?;
      let built = Arc::new(match (parsed_user, tenant) {
         (Some(u), None) => u,
         (None, Some(t)) => Self {
            root: tenant_node(t),
         },
         (Some(u), Some(t)) => Self {
            root: Node::And(Box::new(tenant_node(t)), Box::new(u.root)),
         },
         (None, None) => unreachable!(),
      });
      if !cacheable {
         return Ok(Some(built));
      }

      let mut guard = cache.write();
      if guard.total >= MAX_CACHED_FILTERS {
         guard.plain.clear();
         guard.scoped.clear();
         guard.total = 0;
      }
      match (user, tenant) {
         (Some(u), None) => {
            if !guard.plain.contains_key(u) {
               guard.plain.insert(Box::from(u), Arc::clone(&built));
               guard.total += 1;
            }
         }
         (None, Some(t)) => {
            if !guard.scoped.contains_key(t) {
               guard
                  .scoped
                  .insert(Box::from(t), (Arc::clone(&built), HashMap::default()));
               guard.total += 1;
            }
         }
         (Some(u), Some(t)) => {
            let need_solo = !guard.scoped.contains_key(t);
            let solo = if need_solo {
               guard.total += 1;
               Some(Arc::new(Self {
                  root: tenant_node(t),
               }))
            } else {
               None
            };
            let entry = guard
               .scoped
               .entry(Box::from(t))
               .or_insert_with(|| (solo.unwrap(), HashMap::default()));
            if !entry.1.contains_key(u) {
               entry.1.insert(Box::from(u), Arc::clone(&built));
               guard.total += 1;
            }
         }
         (None, None) => {}
      }
      Ok(Some(built))
   }

   /// Evaluates against raw JSON attributes (`#[cfg(test)]` convenience helper).
   #[cfg(test)]
   pub fn matches_json(&self, attrs: Option<&str>) -> bool {
      let Some(raw) = attrs else {
         return false;
      };
      match serde_json::from_str::<Value>(raw) {
         Ok(v) => self.root.eval(&v),
         Err(_) => false,
      }
   }

   pub fn matches(&self, attrs: &Value) -> bool {
      self.root.eval(attrs)
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn evaluates_comparisons_logic_and_membership() {
      let attrs = r#"{"year":1984,"genre":"scifi","tenant":"acme","tags":["a","b"]}"#;
      let ok = |src: &str| Filter::parse(src).unwrap().matches_json(Some(attrs));
      assert!(ok(".year > 1950 and .genre == \"scifi\""));
      assert!(!ok(".year < 1950 || .genre == 'drama'"));
      assert!(ok("not (.tenant != 'acme')"));
      assert!(ok(".genre in [\"scifi\", \"drama\"]"));
      assert!(ok("\"a\" in .tags"));
      assert!(ok(".year >= 1984 && .year <= 1984"));
      assert!(!Filter::parse(".x == 1").unwrap().matches_json(None));
      assert!(Filter::parse(".x ==").is_err());
   }
}
