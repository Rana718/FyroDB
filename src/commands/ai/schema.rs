//! Schema guardrail handlers (`AI.SCHEMA.{SET,GET,DEL,LIST,VALIDATE}`, `AI.TOOLRESULT.SET`).

use super::tri;
use crate::ai::schema::Verdict;
use crate::commands::args::TimeUnit;
use crate::storage::store::Store;
use crate::utils::resp;

pub fn set(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, name, schema] = parts else {
      return resp::write_wrong_args(out, "ai.schema.set");
   };
   tri!(out, store.schema_set(name, schema));
   resp::write_ok(out);
}

pub fn get(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, name] = parts else {
      return resp::write_wrong_args(out, "ai.schema.get");
   };
   resp::write_opt_bulk(out, store.schema_get(name));
}

pub fn del(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, name] = parts else {
      return resp::write_wrong_args(out, "ai.schema.del");
   };
   resp::write_integer(out, store.schema_del(name) as i64);
}

pub fn list(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   if parts.len() != 1 {
      return resp::write_wrong_args(out, "ai.schema.list");
   }
   resp::write_array(out, &store.schema_names());
}

fn write_verdict(out: &mut Vec<u8>, v: &Verdict) {
   match v {
      Verdict::Valid => {
         resp::write_array_header(out, 1);
         resp::write_integer(out, 1);
      }
      Verdict::Invalid(errors) => {
         resp::write_array_header(out, 1 + errors.len());
         resp::write_integer(out, 0);
         for e in errors {
            resp::write_bulk(out, e);
         }
      }
   }
}

pub fn validate(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, name, doc] = parts else {
      return resp::write_wrong_args(out, "ai.schema.validate");
   };
   let v = tri!(out, store.schema_validate(name, doc));
   write_verdict(out, &v);
}

pub fn toolresult_set(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let (key, schema, doc, expires_ms) = match parts {
      [_, key, schema, doc] => (*key, *schema, *doc, 0),
      [_, key, schema, doc, opt, raw] => match TimeUnit::from_option(opt) {
         Some(unit) => (*key, *schema, *doc, tri!(out, unit.positive_deadline(raw))),
         None => return resp::write_err(out, "syntax error"),
      },
      _ => return resp::write_wrong_args(out, "ai.toolresult.set"),
   };
   match tri!(out, store.toolresult_set(key, schema, doc, expires_ms)) {
      Verdict::Valid => resp::write_ok(out),
      Verdict::Invalid(errors) => {
         let more = errors.len().saturating_sub(1);
         let first = errors
            .first()
            .map(String::as_str)
            .unwrap_or("invalid document");
         let msg = if more > 0 {
            format!("SCHEMAVIOLATION {first} (and {more} more)")
         } else {
            format!("SCHEMAVIOLATION {first}")
         };
         resp::write_store_err(out, &msg);
      }
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn violations_are_reported_and_not_stored() {
      let store = Store::new();
      let mut out = Vec::new();
      set(
         &[
            "AI.SCHEMA.SET",
            "s",
            r#"{"type":"object","required":["a"]}"#,
         ],
         &store,
         &mut out,
      );
      assert_eq!(out, b"+OK\r\n");
      out.clear();
      toolresult_set(&["AI.TOOLRESULT.SET", "k", "s", "{}"], &store, &mut out);
      assert!(out.starts_with(b"-SCHEMAVIOLATION"));
      out.clear();
      toolresult_set(
         &["AI.TOOLRESULT.SET", "k", "s", r#"{"a":1}"#, "EX", "60"],
         &store,
         &mut out,
      );
      assert_eq!(out, b"+OK\r\n");
      out.clear();
      validate(&["AI.SCHEMA.VALIDATE", "s", "[]"], &store, &mut out);
      assert!(out.starts_with(b"*2\r\n:0\r\n"));
   }
}
