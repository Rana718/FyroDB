//! JSON Schema guardrail compiler and validator for structured agent outputs.
//! Rejects unenforceable keywords (`pattern`, remote `$ref`) at compile time.

use foldhash::{HashMap, HashSet};
use serde_json::Value;
use std::hash::{BuildHasher, Hash, Hasher};

const MAX_DEPTH: usize = 64;
const MAX_ERRORS: usize = 32;
const MAX_STEPS: usize = 16_384;

const UNSUPPORTED: &[&str] = &[
   "pattern",
   "patternProperties",
   "$dynamicRef",
   "unevaluatedProperties",
   "unevaluatedItems",
];

const TY_NULL: u8 = 1 << 0;
const TY_BOOL: u8 = 1 << 1;
const TY_OBJECT: u8 = 1 << 2;
const TY_ARRAY: u8 = 1 << 3;
const TY_NUMBER: u8 = 1 << 4;
const TY_INTEGER: u8 = 1 << 5;
const TY_STRING: u8 = 1 << 6;

fn is_schema_value(v: &Value) -> bool {
   v.is_object() || v.is_boolean()
}

fn type_bit(s: &str) -> Option<u8> {
   Some(match s {
      "null" => TY_NULL,
      "boolean" => TY_BOOL,
      "object" => TY_OBJECT,
      "array" => TY_ARRAY,
      "number" => TY_NUMBER,
      "integer" => TY_INTEGER,
      "string" => TY_STRING,
      _ => return None,
   })
}

fn value_type_bits(v: &Value) -> u8 {
   match v {
      Value::Null => TY_NULL,
      Value::Bool(_) => TY_BOOL,
      Value::Object(_) => TY_OBJECT,
      Value::Array(_) => TY_ARRAY,
      Value::String(_) => TY_STRING,
      Value::Number(n) => {
         if n.as_f64().is_some_and(|f| f.fract() == 0.0) || n.is_i64() || n.is_u64() {
            TY_NUMBER | TY_INTEGER
         } else {
            TY_NUMBER
         }
      }
   }
}

fn resolve_ptr<'a>(root: &'a Value, r: &str) -> Option<&'a Value> {
   let pointer = r.strip_prefix('#')?;
   if pointer.is_empty() {
      Some(root)
   } else {
      root.pointer(pointer)
   }
}

#[derive(Debug, Clone)]
enum RefTarget {
   Node(usize),
   Unresolved(Box<str>),
}

#[derive(Debug, Clone)]
struct StrRule {
   min_len: Option<u64>,
   max_len: Option<u64>,
}

#[derive(Debug, Clone)]
struct NumRule {
   min: Option<f64>,
   max: Option<f64>,
   excl_min: Option<f64>,
   excl_max: Option<f64>,
   multiple_of: Option<f64>,
}

#[derive(Debug, Clone)]
enum ItemsRule {
   None,
   Single(usize),
   Tuple(Box<[usize]>),
}

#[derive(Debug, Clone)]
struct ArrRule {
   min_items: Option<u64>,
   max_items: Option<u64>,
   unique_items: bool,
   prefix_items: Box<[usize]>,
   items: ItemsRule,
}

#[derive(Debug, Clone)]
enum PropLookup {
   Empty,
   Linear(Box<[(Box<str>, usize)]>),
   Map(HashMap<Box<str>, usize>),
}

impl PropLookup {
   fn get(&self, key: &str) -> Option<usize> {
      match self {
         Self::Empty => None,
         Self::Linear(items) => items
            .iter()
            .find(|(k, _)| k.as_ref() == key)
            .map(|(_, id)| *id),
         Self::Map(m) => m.get(key).copied(),
      }
   }
}

#[derive(Debug, Clone)]
enum AdditionalProps {
   Any,
   False,
   Schema(usize),
}

#[derive(Debug, Clone)]
struct ObjRule {
   min_props: Option<u64>,
   max_props: Option<u64>,
   required: Box<[Box<str>]>,
   props: PropLookup,
   additional: AdditionalProps,
}

#[derive(Debug, Clone)]
struct LogicRule {
   all_of: Box<[usize]>,
   any_of: Box<[usize]>,
   one_of: Box<[usize]>,
   not: Option<usize>,
   cond: Option<(usize, Option<usize>, Option<usize>)>,
}

#[derive(Debug, Clone)]
struct RuleNode {
   ref_target: Option<RefTarget>,
   type_check: Option<(u8, Box<str>)>,
   enum_vals: Option<Box<[Value]>>,
   const_val: Option<Box<Value>>,
   str_rule: Option<StrRule>,
   num_rule: Option<NumRule>,
   arr_rule: Option<Box<ArrRule>>,
   obj_rule: Option<Box<ObjRule>>,
   logic: Option<Box<LogicRule>>,
}

#[derive(Debug, Clone)]
enum CompiledNode {
   Bool(bool),
   Rule(Box<RuleNode>),
}

/// Lowered JSON Schema IR with pre-resolved `$ref` nodes and bitmask types.
#[derive(Debug, Clone)]
pub struct CompiledSchema {
   nodes: Vec<CompiledNode>,
   root: usize,
}

fn validate_schema_tree(schema: &Value) -> Result<(), String> {
   fn check_unguarded_ref<'a>(root: &'a Value, mut ptr: &'a str) -> Result<(), String> {
      let mut seen = HashSet::default();
      for _ in 0..=MAX_DEPTH {
         if !seen.insert(ptr) {
            return Err(format!("unguarded cyclic $ref '{ptr}'"));
         }
         let Some(target) = resolve_ptr(root, ptr) else {
            return Ok(());
         };
         match target
            .as_object()
            .and_then(|m| m.get("$ref"))
            .and_then(Value::as_str)
         {
            Some(next) if next.starts_with('#') => ptr = next,
            _ => return Ok(()),
         }
      }
      Err("unguarded $ref chain exceeds MAX_DEPTH".into())
   }

   fn walk(root: &Value, v: &Value, path: &str, depth: usize) -> Result<(), String> {
      if depth > MAX_DEPTH {
         return Err("schema nesting too deep".into());
      }
      match v {
         Value::Object(m) => {
            for kw in UNSUPPORTED {
               if m.contains_key(*kw) {
                  return Err(format!("{path}: keyword '{kw}' is not supported"));
               }
            }
            if let Some(Value::String(r)) = m.get("$ref") {
               if !r.starts_with('#') {
                  return Err(format!("{path}: only local $ref (#/...) is supported"));
               }
               check_unguarded_ref(root, r)?;
            }
            if let Some(t) = m.get("type") {
               let ok = match t {
                  Value::String(s) => type_bit(s).is_some(),
                  Value::Array(a) => a.iter().all(|x| x.as_str().and_then(type_bit).is_some()),
                  _ => false,
               };
               if !ok {
                  return Err(format!("{path}: invalid 'type'"));
               }
            }
            if let Some(req) = m.get("required")
               && !req
                  .as_array()
                  .is_some_and(|a| a.iter().all(Value::is_string))
            {
               return Err(format!("{path}: 'required' must be an array of strings"));
            }
            if let Some(props) = m.get("properties")
               && !props.is_object()
            {
               return Err(format!("{path}: 'properties' must be an object"));
            }
            if let Some(ap) = m.get("additionalProperties")
               && !is_schema_value(ap)
            {
               return Err(format!(
                  "{path}: 'additionalProperties' must be boolean or schema"
               ));
            }
            for kw in ["not", "if", "then", "else"] {
               if let Some(s) = m.get(kw)
                  && !is_schema_value(s)
               {
                  return Err(format!("{path}: '{kw}' must be boolean or schema"));
               }
            }
            for kw in ["allOf", "anyOf", "oneOf", "prefixItems"] {
               if let Some(s) = m.get(kw)
                  && !s.as_array().is_some_and(|a| a.iter().all(is_schema_value))
               {
                  return Err(format!("{path}: '{kw}' must be an array of schemas"));
               }
            }
            for (k, child) in m {
               if matches!(
                  k.as_str(),
                  "enum" | "const" | "default" | "examples" | "description" | "title" | "required"
               ) {
                  continue;
               }
               walk(root, child, &format!("{path}/{k}"), depth + 1)?;
            }
            Ok(())
         }
         Value::Array(a) => {
            for (i, child) in a.iter().enumerate() {
               walk(root, child, &format!("{path}/{i}"), depth + 1)?;
            }
            Ok(())
         }
         _ => Ok(()),
      }
   }
   match schema {
      Value::Object(_) | Value::Bool(_) => walk(schema, schema, "#", 0),
      _ => Err("schema must be an object or boolean".into()),
   }
}

struct Compiler<'a> {
   root: &'a Value,
   nodes: Vec<CompiledNode>,
   seen: HashMap<usize, usize>,
}

impl<'a> Compiler<'a> {
   fn compile_list(&mut self, arr: Option<&'a Value>) -> Box<[usize]> {
      let Some(Value::Array(items)) = arr else {
         return Box::default();
      };
      items.iter().map(|s| self.compile_node(s)).collect()
   }

   fn compile_node(&mut self, v: &'a Value) -> usize {
      let key = v as *const Value as usize;
      if let Some(&id) = self.seen.get(&key) {
         return id;
      }
      let id = self.nodes.len();
      self.nodes.push(CompiledNode::Bool(true));
      self.seen.insert(key, id);

      let compiled = match v {
         Value::Bool(b) => CompiledNode::Bool(*b),
         Value::Object(m) => {
            let ref_target =
               m.get("$ref")
                  .and_then(Value::as_str)
                  .map(|r| match resolve_ptr(self.root, r) {
                     Some(target) => RefTarget::Node(self.compile_node(target)),
                     None => RefTarget::Unresolved(Box::from(r)),
                  });
            let type_check = m.get("type").map(|t| {
               let mask = match t {
                  Value::String(s) => type_bit(s).unwrap_or(0),
                  Value::Array(a) => a
                     .iter()
                     .filter_map(Value::as_str)
                     .filter_map(type_bit)
                     .fold(0, |acc, b| acc | b),
                  _ => 0,
               };
               let desc = Box::from(t.to_string().replace('"', ""));
               (mask, desc)
            });
            let enum_vals = m
               .get("enum")
               .and_then(Value::as_array)
               .map(|a| a.clone().into_boxed_slice());
            let const_val = m.get("const").map(|c| Box::new(c.clone()));

            let min_len = m.get("minLength").and_then(Value::as_u64);
            let max_len = m.get("maxLength").and_then(Value::as_u64);
            let str_rule =
               (min_len.is_some() || max_len.is_some()).then_some(StrRule { min_len, max_len });

            let min = m.get("minimum").and_then(Value::as_f64);
            let max = m.get("maximum").and_then(Value::as_f64);
            let excl_min = m.get("exclusiveMinimum").and_then(Value::as_f64);
            let excl_max = m.get("exclusiveMaximum").and_then(Value::as_f64);
            let multiple_of = m
               .get("multipleOf")
               .and_then(Value::as_f64)
               .filter(|&n| n > 0.0);
            let num_rule = (min.is_some()
               || max.is_some()
               || excl_min.is_some()
               || excl_max.is_some()
               || multiple_of.is_some())
            .then_some(NumRule {
               min,
               max,
               excl_min,
               excl_max,
               multiple_of,
            });

            let min_items = m.get("minItems").and_then(Value::as_u64);
            let max_items = m.get("maxItems").and_then(Value::as_u64);
            let unique_items = m.get("uniqueItems").and_then(Value::as_bool) == Some(true);
            let prefix_items = self.compile_list(m.get("prefixItems"));
            let items = match m.get("items") {
               Some(Value::Array(tuple)) => {
                  ItemsRule::Tuple(tuple.iter().map(|s| self.compile_node(s)).collect())
               }
               Some(s) => ItemsRule::Single(self.compile_node(s)),
               None => ItemsRule::None,
            };
            let arr_rule = (min_items.is_some()
               || max_items.is_some()
               || unique_items
               || !prefix_items.is_empty()
               || !matches!(items, ItemsRule::None))
            .then(|| {
               Box::new(ArrRule {
                  min_items,
                  max_items,
                  unique_items,
                  prefix_items,
                  items,
               })
            });

            let min_props = m.get("minProperties").and_then(Value::as_u64);
            let max_props = m.get("maxProperties").and_then(Value::as_u64);
            let required: Box<[Box<str>]> = m
               .get("required")
               .and_then(Value::as_array)
               .map(|a| a.iter().filter_map(Value::as_str).map(Box::from).collect())
               .unwrap_or_default();
            let props = match m.get("properties").and_then(Value::as_object) {
               Some(pm) if pm.is_empty() => PropLookup::Empty,
               Some(pm) if pm.len() <= 16 => PropLookup::Linear(
                  pm.iter()
                     .map(|(k, s)| (Box::from(k.as_str()), self.compile_node(s)))
                     .collect(),
               ),
               Some(pm) => PropLookup::Map(
                  pm.iter()
                     .map(|(k, s)| (Box::from(k.as_str()), self.compile_node(s)))
                     .collect(),
               ),
               None => PropLookup::Empty,
            };
            let additional = match m.get("additionalProperties") {
               Some(Value::Bool(false)) => AdditionalProps::False,
               Some(s @ Value::Object(_)) => AdditionalProps::Schema(self.compile_node(s)),
               _ => AdditionalProps::Any,
            };
            let obj_rule = (min_props.is_some()
               || max_props.is_some()
               || !required.is_empty()
               || !matches!(props, PropLookup::Empty)
               || !matches!(additional, AdditionalProps::Any))
            .then(|| {
               Box::new(ObjRule {
                  min_props,
                  max_props,
                  required,
                  props,
                  additional,
               })
            });

            let all_of = self.compile_list(m.get("allOf"));
            let any_of = self.compile_list(m.get("anyOf"));
            let one_of = self.compile_list(m.get("oneOf"));
            let not = m.get("not").map(|s| self.compile_node(s));
            let cond = m.get("if").map(|c| {
               let c_id = self.compile_node(c);
               let then_id = m.get("then").map(|s| self.compile_node(s));
               let else_id = m.get("else").map(|s| self.compile_node(s));
               (c_id, then_id, else_id)
            });
            let logic = (!all_of.is_empty()
               || !any_of.is_empty()
               || !one_of.is_empty()
               || not.is_some()
               || cond.is_some())
            .then(|| {
               Box::new(LogicRule {
                  all_of,
                  any_of,
                  one_of,
                  not,
                  cond,
               })
            });

            CompiledNode::Rule(Box::new(RuleNode {
               ref_target,
               type_check,
               enum_vals,
               const_val,
               str_rule,
               num_rule,
               arr_rule,
               obj_rule,
               logic,
            }))
         }
         _ => CompiledNode::Bool(true),
      };
      self.nodes[id] = compiled;
      id
   }
}

/// Validates and lowers `schema` into a reusable IR for fast validation.
pub fn compile(schema: &Value) -> Result<CompiledSchema, String> {
   validate_schema_tree(schema)?;
   let mut compiler = Compiler {
      root: schema,
      nodes: Vec::with_capacity(16),
      seen: HashMap::default(),
   };
   let root = compiler.compile_node(schema);
   Ok(CompiledSchema {
      nodes: compiler.nodes,
      root,
   })
}

#[derive(Clone, Copy)]
struct CanonicalJson<'a>(&'a Value);

impl PartialEq for CanonicalJson<'_> {
   fn eq(&self, other: &Self) -> bool {
      json_eq(self.0, other.0)
   }
}

impl Eq for CanonicalJson<'_> {}

impl Hash for CanonicalJson<'_> {
   fn hash<H: Hasher>(&self, state: &mut H) {
      match self.0 {
         Value::Null => 0u8.hash(state),
         Value::Bool(b) => {
            1u8.hash(state);
            b.hash(state);
         }
         Value::Number(n) => {
            2u8.hash(state);
            let f = n.as_f64().unwrap_or(0.0);
            let norm = if f == 0.0 { 0.0f64 } else { f };
            norm.to_bits().hash(state);
         }
         Value::String(s) => {
            3u8.hash(state);
            s.hash(state);
         }
         Value::Array(a) => {
            4u8.hash(state);
            a.len().hash(state);
            for item in a {
               CanonicalJson(item).hash(state);
            }
         }
         Value::Object(m) => {
            5u8.hash(state);
            m.len().hash(state);
            let mut acc = 0u64;
            for (k, v) in m {
               let mut h = foldhash::fast::FixedState::default().build_hasher();
               k.hash(&mut h);
               CanonicalJson(v).hash(&mut h);
               acc ^= h.finish();
            }
            acc.hash(state);
         }
      }
   }
}

fn items_unique(items: &[Value]) -> bool {
   if items.len() <= 1 {
      return true;
   }
   if items.len() < 8 {
      for (i, a) in items.iter().enumerate() {
         if items[i + 1..].iter().any(|b| json_eq(a, b)) {
            return false;
         }
      }
      return true;
   }
   let mut seen = HashSet::with_capacity_and_hasher(items.len(), Default::default());
   items.iter().all(|v| seen.insert(CanonicalJson(v)))
}

fn kind(v: &Value) -> &'static str {
   match v {
      Value::Null => "null",
      Value::Bool(_) => "boolean",
      Value::Number(_) => "number",
      Value::String(_) => "string",
      Value::Array(_) => "array",
      Value::Object(_) => "object",
   }
}

/// JSON equality with numeric normalization (1 == 1.0).
fn json_eq(a: &Value, b: &Value) -> bool {
   match (a, b) {
      (Value::Number(x), Value::Number(y)) => x.as_f64() == y.as_f64(),
      (Value::Array(x), Value::Array(y)) => {
         x.len() == y.len() && x.iter().zip(y).all(|(p, q)| json_eq(p, q))
      }
      (Value::Object(x), Value::Object(y)) => {
         x.len() == y.len()
            && x
               .iter()
               .all(|(k, v)| y.get(k).is_some_and(|w| json_eq(v, w)))
      }
      _ => a == b,
   }
}

struct Ctx<'a> {
   schema: &'a CompiledSchema,
   errors: Vec<String>,
   steps: usize,
}

impl<'a> Ctx<'a> {
   fn fail(&mut self, path: &str, msg: String) {
      if self.errors.len() < MAX_ERRORS {
         self.errors.push(format!(
            "{}: {msg}",
            if path.is_empty() { "/" } else { path }
         ));
      }
   }

   /// True when valid; errors are collected only when `record`.
   fn check(&mut self, node_id: usize, v: &Value, path: &str, depth: usize, record: bool) -> bool {
      self.steps += 1;
      if self.steps > MAX_STEPS {
         if record {
            self.fail(path, "validation step budget exceeded".into());
         }
         return false;
      }
      if depth > MAX_DEPTH {
         if record {
            self.fail(path, "validation nesting too deep".into());
         }
         return false;
      }
      let rule = match &self.schema.nodes[node_id] {
         CompiledNode::Bool(true) => return true,
         CompiledNode::Bool(false) => {
            if record {
               self.fail(path, "no value is allowed here".into());
            }
            return false;
         }
         CompiledNode::Rule(r) => r,
      };
      let mut ok = true;
      // Own-level violations, flushed into `self.errors` on the way out.
      let mut errs: Vec<String> = Vec::new();
      macro_rules! bad {
         ($($arg:tt)*) => {{
            ok = false;
            if record {
               errs.push(format!($($arg)*));
            }
         }};
      }

      match &rule.ref_target {
         Some(RefTarget::Node(target)) => {
            if !self.check(*target, v, path, depth + 1, record) {
               ok = false;
            }
         }
         Some(RefTarget::Unresolved(r)) => bad!("unresolvable $ref '{r}'"),
         None => {}
      }

      if let Some((mask, desc)) = &rule.type_check
         && (value_type_bits(v) & *mask) == 0
      {
         if record {
            self.fail(path, format!("expected {desc}, got {}", kind(v)));
         }
         return false;
      }
      if let Some(options) = &rule.enum_vals
         && !options.iter().any(|o| json_eq(o, v))
      {
         bad!("value is not one of the allowed enum values");
      }
      if let Some(c) = &rule.const_val
         && !json_eq(c, v)
      {
         bad!("value does not equal const {c}");
      }

      match v {
         Value::String(s) => {
            if let Some(sr) = &rule.str_rule {
               let len = s.chars().count() as u64;
               if let Some(n) = sr.min_len
                  && len < n
               {
                  bad!("string shorter than {n}");
               }
               if let Some(n) = sr.max_len
                  && len > n
               {
                  bad!("string longer than {n}");
               }
            }
         }
         Value::Number(num) => {
            if let Some(nr) = &rule.num_rule {
               let x = num.as_f64().unwrap_or(f64::NAN);
               if let Some(n) = nr.min
                  && x < n
               {
                  bad!("{x} is less than minimum {n}");
               }
               if let Some(n) = nr.max
                  && x > n
               {
                  bad!("{x} is greater than maximum {n}");
               }
               if let Some(n) = nr.excl_min
                  && x <= n
               {
                  bad!("{x} must be greater than {n}");
               }
               if let Some(n) = nr.excl_max
                  && x >= n
               {
                  bad!("{x} must be less than {n}");
               }
               if let Some(n) = nr.multiple_of {
                  let q = x / n;
                  if (q - q.round()).abs() > 1e-9 {
                     bad!("{x} is not a multiple of {n}");
                  }
               }
            }
         }
         Value::Array(items) => {
            if let Some(ar) = &rule.arr_rule {
               let len = items.len() as u64;
               if let Some(n) = ar.min_items
                  && len < n
               {
                  bad!("array has fewer than {n} items");
               }
               if let Some(n) = ar.max_items
                  && len > n
               {
                  bad!("array has more than {n} items");
               }
               if ar.unique_items && !items_unique(items) {
                  bad!("array items are not unique");
               }
               let skip = ar.prefix_items.len();
               for (i, (&sid, item)) in ar.prefix_items.iter().zip(items).enumerate() {
                  let child_path = if record {
                     format!("{path}/{i}")
                  } else {
                     String::new()
                  };
                  if !self.check(
                     sid,
                     item,
                     if record { &child_path } else { path },
                     depth + 1,
                     record,
                  ) {
                     ok = false;
                  }
               }
               match &ar.items {
                  ItemsRule::Tuple(tuple) => {
                     for (i, (&sid, item)) in tuple.iter().zip(items).enumerate() {
                        let child_path = if record {
                           format!("{path}/{i}")
                        } else {
                           String::new()
                        };
                        if !self.check(
                           sid,
                           item,
                           if record { &child_path } else { path },
                           depth + 1,
                           record,
                        ) {
                           ok = false;
                        }
                     }
                  }
                  ItemsRule::Single(sid) => {
                     for (i, item) in items.iter().enumerate().skip(skip) {
                        let child_path = if record {
                           format!("{path}/{i}")
                        } else {
                           String::new()
                        };
                        if !self.check(
                           *sid,
                           item,
                           if record { &child_path } else { path },
                           depth + 1,
                           record,
                        ) {
                           ok = false;
                        }
                     }
                  }
                  ItemsRule::None => {}
               }
            }
         }
         Value::Object(obj) => {
            if let Some(or) = &rule.obj_rule {
               let len = obj.len() as u64;
               if let Some(n) = or.min_props
                  && len < n
               {
                  bad!("object has fewer than {n} properties");
               }
               if let Some(n) = or.max_props
                  && len > n
               {
                  bad!("object has more than {n} properties");
               }
               for r in &or.required {
                  if !obj.contains_key(r.as_ref()) {
                     bad!("missing required property '{r}'");
                  }
               }
               for (k, child) in obj {
                  match or.props.get(k) {
                     Some(sid) => {
                        let child_path = if record {
                           format!("{path}/{k}")
                        } else {
                           String::new()
                        };
                        if !self.check(
                           sid,
                           child,
                           if record { &child_path } else { path },
                           depth + 1,
                           record,
                        ) {
                           ok = false;
                        }
                     }
                     None => match or.additional {
                        AdditionalProps::False => bad!("unexpected property '{k}'"),
                        AdditionalProps::Schema(sid) => {
                           let child_path = if record {
                              format!("{path}/{k}")
                           } else {
                              String::new()
                           };
                           if !self.check(
                              sid,
                              child,
                              if record { &child_path } else { path },
                              depth + 1,
                              record,
                           ) {
                              ok = false;
                           }
                        }
                        AdditionalProps::Any => {}
                     },
                  }
               }
            }
         }
         _ => {}
      }

      if let Some(logic) = &rule.logic {
         for &sid in &logic.all_of {
            if !self.check(sid, v, path, depth + 1, record) {
               ok = false;
            }
         }
         if !logic.any_of.is_empty()
            && !logic
               .any_of
               .iter()
               .any(|&sid| self.check(sid, v, path, depth + 1, false))
         {
            bad!("value matches none of anyOf");
         }
         if !logic.one_of.is_empty() {
            let mut matches = 0usize;
            for &sid in &logic.one_of {
               if self.check(sid, v, path, depth + 1, false) {
                  matches += 1;
                  if matches > 1 {
                     break;
                  }
               }
            }
            if matches != 1 {
               bad!("value matches {matches} of oneOf (exactly 1 required)");
            }
         }
         if let Some(not_id) = logic.not
            && self.check(not_id, v, path, depth + 1, false)
         {
            bad!("value must not match 'not' schema");
         }
         if let Some((cond_id, then_id, else_id)) = logic.cond {
            let branch = if self.check(cond_id, v, path, depth + 1, false) {
               then_id
            } else {
               else_id
            };
            if let Some(bid) = branch
               && !self.check(bid, v, path, depth + 1, record)
            {
               ok = false;
            }
         }
      }
      for e in errs {
         self.fail(path, e);
      }
      ok
   }
}

/// Validates `value` against a pre-compiled `CompiledSchema`.
pub fn validate_compiled(schema: &CompiledSchema, value: &Value) -> Result<(), Vec<String>> {
   let mut ctx = Ctx {
      schema,
      errors: Vec::new(),
      steps: 0,
   };
   if ctx.check(schema.root, value, "", 0, false) {
      Ok(())
   } else {
      // Only a rejected document pays for error paths.
      ctx.steps = 0;
      ctx.check(schema.root, value, "", 0, true);
      if ctx.errors.is_empty() {
         ctx.errors.push("/: value does not match schema".into());
      }
      Err(ctx.errors)
   }
}

/// Validates `value`; `Err` lists the violations by JSON pointer.
pub fn validate(schema: &Value, value: &Value) -> Result<(), Vec<String>> {
   let compiled = compile(schema).map_err(|e| vec![format!("/: {e}")])?;
   validate_compiled(&compiled, value)
}

#[cfg(test)]
mod tests {
   use super::*;
   use serde_json::json;

   #[test]
   fn validates_tool_output_shapes() {
      let schema = json!({
         "type": "object",
         "required": ["city", "temp"],
         "additionalProperties": false,
         "properties": {
            "city": {"type": "string", "minLength": 1},
            "temp": {"type": "number", "minimum": -100, "maximum": 100},
            "unit": {"enum": ["C", "F"]},
            "tags": {"type": "array", "items": {"type": "string"}, "uniqueItems": true},
            "loc": {"$ref": "#/$defs/point"}
         },
         "$defs": {"point": {"type": "array", "prefixItems": [{"type": "number"}, {"type": "number"}], "maxItems": 2}}
      });
      compile(&schema).unwrap();
      assert!(
         validate(
            &schema,
            &json!({"city": "Paris", "temp": 21.5, "unit": "C", "loc": [1, 2]})
         )
         .is_ok()
      );
      let errs = validate(
         &schema,
         &json!({"city": "", "temp": 500, "extra": 1, "tags": ["a", "a"]}),
      )
      .unwrap_err();
      assert!(errs.iter().any(|e| e.contains("/city")));
      assert!(errs.iter().any(|e| e.contains("maximum")));
      assert!(
         errs
            .iter()
            .any(|e| e.contains("unexpected property 'extra'"))
      );
      assert!(errs.iter().any(|e| e.contains("unique")));
      assert!(validate(&schema, &json!({"temp": 1})).unwrap_err()[0].contains("city"));
   }

   #[test]
   fn combinators_and_unsupported_keywords() {
      let s = json!({"oneOf": [{"type": "integer"}, {"type": "string"}], "not": {"const": 13}});
      assert!(validate(&s, &json!(7)).is_ok());
      assert!(validate(&s, &json!(13)).is_err());
      assert!(validate(&s, &json!(true)).is_err());
      assert!(compile(&json!({"type": "string", "pattern": "^a"})).is_err());
      assert!(compile(&json!({"$ref": "http://x/s.json"})).is_err());
      assert!(compile(&json!({"type": "strng"})).is_err());
   }
}
