use foldhash::fast::FixedState;
use parking_lot::RwLock;
use sqlparser::ast::{
   ContextModifier, CopySource, DiscardObject, Expr, ObjectName, ObjectNamePart, Query, Set,
   SetExpr, Statement, Visit, Visitor,
};
use sqlparser::dialect::{Dialect, GenericDialect, PostgreSqlDialect};
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Token, Tokenizer, Whitespace};
use std::collections::{HashMap, HashSet};
use std::hash::Hasher;
use std::ops::ControlFlow;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryKind {
   Select,
   Insert,
   Update,
   Delete,
   Begin,
   Commit,
   Rollback,
   Savepoint,
   Set,
   Ddl,
   Other,
}

// A statement that changes per-session state which can affect query results.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionChange {
   // Hashes the normalized statement into the session context fingerprint.
   Set { statement: String, local: bool },
   // The previous state cannot be reconstructed, so the proxy re-probes the
   // upstream connection before caching again.
   Reset,
   // DISCARD ALL drops prepared statements and resets every setting.
   DiscardAll,
   // May switch the role or session authorization, which PostgreSQL alone can
   // say the outcome of, so the session is probed again.
   Identity,
   // Runs a prepared statement, which may be one that switches.
   Execute,
   // The session may now hold temporary relations, which hide permanent ones
   // of their names from it alone.
   Temporary,
   // The query was nothing but `DISCARD ALL`, so it holds none. A `DiscardAll`
   // found inside a longer text does not say that: it may never have run.
   DiscardedTemporary,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedQuery {
   pub kind: QueryKind,
   pub tables: Vec<String>,
   pub normalized: String,
   pub fingerprint: u64,
   pub is_cacheable: bool,
   // True when any statement in the text can modify data or schema. A
   // multi-statement simple query may start with a SELECT and still write.
   pub writes: bool,
   // Function names referenced by the text, lowercased and deduplicated.
   pub functions: Vec<String>,
   // Any statement in the text changes session-resolved settings.
   pub session_changes: Vec<SessionChange>,
   // A statement in the text can change schema or function volatility, so the
   // catalog snapshot must be refreshed before the next fill.
   pub schema_change: bool,
   // A function call can alter session state (set_config); the context must be
   // re-probed after the statement runs.
   pub mutates_session: bool,
   // True when is_cacheable && functions.is_empty(): the catalog snapshot
   // cannot affect this query's cacheability, so the RwLock read is skipped.
   pub catalog_independent: bool,
}

// AST visitor collecting table references, CTE scopes, and volatile functions.
struct AstTableExtractor {
   tables: Vec<String>,
   functions: Vec<String>,
   seen_tables: HashSet<String, FixedState>,
   seen_functions: HashSet<String, FixedState>,
   // CTE names visible in each enclosing query, innermost last.
   cte_scopes: Vec<Vec<String>>,
   // What a CTE body will see, by the address of its query.
   cte_bodies: Vec<(usize, Vec<String>)>,
   has_volatile_functions: bool,
   has_writes: bool,
   schema_change: bool,
   mutates_session: bool,
}

impl Default for AstTableExtractor {
   fn default() -> Self {
      Self {
         tables: Vec::new(),
         functions: Vec::new(),
         seen_tables: HashSet::with_hasher(FixedState::with_seed(crate::keyed::table_seed())),
         seen_functions: HashSet::with_hasher(FixedState::with_seed(crate::keyed::table_seed())),
         cte_scopes: Vec::new(),
         cte_bodies: Vec::new(),
         has_volatile_functions: false,
         has_writes: false,
         schema_change: false,
         mutates_session: false,
      }
   }
}

impl Visitor for AstTableExtractor {
   type Break = ();

   fn pre_visit_statement(&mut self, statement: &Statement) -> ControlFlow<Self::Break> {
      if is_write_statement(statement) {
         self.has_writes = true;
      }
      if is_schema_change(statement) {
         self.schema_change = true;
      }
      ControlFlow::Continue(())
   }

   fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<Self::Break> {
      let address = std::ptr::from_ref(query) as usize;
      let mut visible = match self.cte_bodies.iter().position(|(at, _)| *at == address) {
         Some(index) => self.cte_bodies.swap_remove(index).1,
         None => self.cte_scopes.last().cloned().unwrap_or_default(),
      };
      if let Some(with) = &query.with {
         let names: Vec<String> = with
            .cte_tables
            .iter()
            .map(|cte| cte.alias.name.value.to_ascii_lowercase())
            .collect();
         for (index, cte) in with.cte_tables.iter().enumerate() {
            // A body sees the CTEs declared before it, and all of them only
            // when recursive. Otherwise a name there is the real table.
            let declared = if with.recursive { names.len() } else { index };
            let mut body = visible.clone();
            body.extend_from_slice(&names[..declared]);
            let at = std::ptr::from_ref::<Query>(&cte.query) as usize;
            self.cte_bodies.push((at, body));
         }
         visible.extend(names);
      }
      self.cte_scopes.push(visible);
      self.table_commands(&query.body);
      ControlFlow::Continue(())
   }

   fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<Self::Break> {
      self.cte_scopes.pop();
      ControlFlow::Continue(())
   }

   fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<Self::Break> {
      let parts: Vec<String> = relation
         .0
         .iter()
         .map(|part| match part {
            ObjectNamePart::Identifier(ident) => ident.value.to_ascii_lowercase(),
            other => other.to_string().to_ascii_lowercase(),
         })
         .collect();
      self.reference(&parts);
      ControlFlow::Continue(())
   }

   fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
      if let Expr::Function(func) = expr {
         let parts: Vec<String> = func
            .name
            .0
            .iter()
            .map(|part| match part {
               ObjectNamePart::Identifier(ident) => ident.value.to_ascii_lowercase(),
               other => other.to_string().to_ascii_lowercase(),
            })
            .collect();
         let Some(bare) = parts.last() else {
            return ControlFlow::Continue(());
         };
         if is_volatile_func(bare) {
            self.has_volatile_functions = true;
         }
         if bare == "set_config" {
            self.mutates_session = true;
         }
         let name = if parts.len() > 1 {
            parts.join(".")
         } else {
            bare.clone()
         };
         if self.seen_functions.insert(name.clone()) {
            self.functions.push(name);
         }
      }
      ControlFlow::Continue(())
   }
}

impl AstTableExtractor {
   // A schema-qualified name is never a CTE.
   fn reference(&mut self, parts: &[String]) {
      if let [name] = parts
         && self
            .cte_scopes
            .last()
            .is_some_and(|visible| visible.contains(name))
      {
         return;
      }
      push_relation(&mut self.tables, &mut self.seen_tables, parts);
   }

   // `TABLE x` names its relation as plain text, which the visitor skips.
   fn table_commands(&mut self, body: &SetExpr) {
      match body {
         SetExpr::Table(table) => {
            let parts: Vec<String> = table
               .schema_name
               .iter()
               .chain(&table.table_name)
               .map(|part| part.to_ascii_lowercase())
               .collect();
            self.reference(&parts);
         }
         SetExpr::SetOperation { left, right, .. } => {
            self.table_commands(left);
            self.table_commands(right);
         }
         _ => {}
      }
   }
}

// `ONLY` before a relation limits a statement to that table. The parser would
// read it as the table's name, so it is blanked first.
fn parse_statements(dialect: &dyn Dialect, sql: &str) -> Result<Vec<Statement>, ParserError> {
   if !sql
      .as_bytes()
      .windows(4)
      .any(|word| word.eq_ignore_ascii_case(b"only"))
   {
      return Parser::parse_sql(dialect, sql);
   }
   let mut tokens = Tokenizer::new(dialect, sql).tokenize()?;
   let mut previous: Option<Token> = None;
   for token in &mut tokens {
      if matches!(token, Token::Whitespace(_)) {
         continue;
      }
      let is_only = matches!(token, Token::Word(word)
         if word.quote_style.is_none() && word.keyword == Keyword::ONLY);
      let names_relation = match &previous {
         Some(Token::Comma) => true,
         Some(Token::Word(word)) => matches!(
            word.keyword,
            Keyword::FROM | Keyword::JOIN | Keyword::UPDATE | Keyword::TRUNCATE | Keyword::TABLE
         ),
         _ => false,
      };
      if is_only && names_relation {
         *token = Token::Whitespace(Whitespace::Space);
      } else {
         previous = Some(token.clone());
      }
   }
   Parser::new(dialect).with_tokens(tokens).parse_statements()
}

// Registers both the qualified and bare name so unqualified writes still evict
// schema-qualified cache entries.
fn push_relation(
   tables: &mut Vec<String>,
   seen: &mut HashSet<String, FixedState>,
   parts: &[String],
) {
   if parts.len() > 1 {
      let full = parts.join(".");
      if seen.insert(full.clone()) {
         tables.push(full);
      }
   }
   if let Some(bare) = parts.last()
      && seen.insert(bare.clone())
   {
      tables.push(bare.clone());
   }
}

// Checks for non-deterministic or session-dependent SQL functions whose
// results must not be shared between clients.
fn is_volatile_func(name: &str) -> bool {
   matches!(
      name,
      "now"
         | "current_timestamp"
         | "current_time"
         | "current_date"
         | "timeofday"
         | "clock_timestamp"
         | "statement_timestamp"
         | "transaction_timestamp"
         | "random"
         | "uuid_generate_v4"
         | "gen_random_uuid"
         | "pg_backend_pid"
         | "nextval"
         | "currval"
         | "lastval"
         | "setval"
         | "current_user"
         | "session_user"
         | "current_role"
         | "current_schema"
         | "current_catalog"
         | "current_setting"
         | "txid_current"
         | "inet_client_addr"
         | "pg_sleep"
   )
}

// Parses and analyzes SQL queries using the AST visitor, falling back to a
// lexical scanner for vendor syntax.
pub fn parse_sql(raw: &str) -> ParsedQuery {
   let trimmed = raw.trim();
   let normalized = normalize_sql(trimmed);
   let fingerprint = compute_fingerprint(&normalized);

   let ast = parse_statements(&PostgreSqlDialect {}, trimmed)
      .or_else(|_| parse_statements(&GenericDialect {}, trimmed));

   if let Ok(statements) = ast
      && !statements.is_empty()
   {
      let mut extractor = AstTableExtractor::default();
      let mut session_changes = Vec::new();
      for stmt in &statements {
         let _ = stmt.visit(&mut extractor);
         if let Some(change) = session_change_for(stmt, &normalized) {
            session_changes.push(change);
         }
         // COPY FROM names its target table directly rather than through a
         // query, so collect it explicitly.
         if let Statement::Copy {
            source: CopySource::Table { table_name, .. },
            ..
         } = stmt
         {
            let parts: Vec<String> = table_name
               .0
               .iter()
               .map(|part| match part {
                  ObjectNamePart::Identifier(ident) => ident.value.to_ascii_lowercase(),
                  other => other.to_string().to_ascii_lowercase(),
               })
               .collect();
            push_relation(&mut extractor.tables, &mut extractor.seen_tables, &parts);
         }
      }

      let kind = match &statements[0] {
         Statement::Query(_) => QueryKind::Select,
         Statement::Insert { .. } => QueryKind::Insert,
         Statement::Update { .. } => QueryKind::Update,
         Statement::Delete { .. } => QueryKind::Delete,
         Statement::StartTransaction { .. } => QueryKind::Begin,
         Statement::Commit { .. } => QueryKind::Commit,
         // ROLLBACK TO SAVEPOINT keeps the transaction open, so it must not
         // be treated as a transaction end.
         Statement::Rollback {
            savepoint: None, ..
         } => QueryKind::Rollback,
         Statement::Rollback { .. } => QueryKind::Other,
         Statement::Savepoint { .. } => QueryKind::Savepoint,
         Statement::Set { .. } => QueryKind::Set,
         Statement::CreateTable { .. }
         | Statement::Drop { .. }
         | Statement::AlterTable { .. }
         | Statement::Truncate { .. } => QueryKind::Ddl,
         _ => QueryKind::Other,
      };

      let is_cacheable = statements.len() == 1
         && kind == QueryKind::Select
         && is_plain_select(&statements[0])
         && !extractor.has_volatile_functions
         && !extractor.tables.is_empty()
         && !extractor
            .tables
            .iter()
            // A `U&"..."` name arrives undecoded, so writes could not match it.
            .any(|table| is_system_relation(table) || table.starts_with("u&\""));
      let writes = extractor.has_writes;

      note_identity_changes(trimmed, &mut session_changes);

      let catalog_independent = is_cacheable && extractor.functions.is_empty();
      push_temporary_change(trimmed, &mut session_changes);

      return ParsedQuery {
         kind,
         tables: extractor.tables,
         normalized,
         fingerprint,
         is_cacheable,
         writes,
         functions: extractor.functions,
         session_changes,
         schema_change: extractor.schema_change,
         mutates_session: extractor.mutates_session,
         catalog_independent,
      };
   }

   fallback_parse_sql(trimmed, normalized, fingerprint)
}

// System catalogs and statistics views reflect live server state, so their
// results are never shared between sessions.
fn is_system_relation(name: &str) -> bool {
   let bare = name.rsplit('.').next().unwrap_or(name);
   bare.starts_with("pg_") || name.starts_with("information_schema.")
}

// Translates SET/RESET/DISCARD statements into a session-context update.
fn session_change_for(statement: &Statement, normalized: &str) -> Option<SessionChange> {
   match statement {
      Statement::Set(set) => {
         let local = match set {
            Set::SingleAssignment { scope, .. } => {
               matches!(scope, Some(ContextModifier::Local))
            }
            Set::SetTimeZone { local, .. } => *local,
            Set::SetRole {
               context_modifier, ..
            } => matches!(context_modifier, Some(ContextModifier::Local)),
            // SET TRANSACTION applies to the current transaction only.
            Set::SetTransaction { .. } => true,
            _ => false,
         };
         Some(SessionChange::Set {
            statement: normalized.to_string(),
            local,
         })
      }
      Statement::Reset(_) => Some(SessionChange::Reset),
      Statement::Discard {
         object_type: DiscardObject::ALL,
      } => Some(SessionChange::DiscardAll),
      _ => None,
   }
}

/// Adds what a text may do to who the session is. It reads tokens, so it holds
/// for every spelling, and for statements the parser does not know.
fn note_identity_changes(sql: &str, changes: &mut Vec<SessionChange>) {
   let lower = sql.to_ascii_lowercase();
   let words = [
      "role",
      "authorization",
      "set_config",
      "do",
      "call",
      "execute",
      "u&",
   ];
   if !words.iter().any(|word| lower.contains(word)) {
      return;
   }
   let Ok(tokens) = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize() else {
      changes.extend([SessionChange::Identity, SessionChange::Execute]);
      return;
   };

   let (mut switches, mut executes) = (false, false);
   let (mut other_set, mut other_reset) = (false, false);
   // Words in lower case, quoted ones with a leading quote.
   let mut statement: Vec<String> = Vec::new();
   for token in tokens.into_iter().chain([Token::SemiColon]) {
      match token {
         Token::Whitespace(_) => {}
         Token::Word(word) => {
            let mut text = word.value.to_ascii_lowercase();
            if word.quote_style.is_some() {
               text.insert(0, '"');
            }
            statement.push(text);
         }
         Token::Period => statement.push(".".to_string()),
         Token::Ampersand => statement.push("&".to_string()),
         Token::SemiColon => {
            // A `U&"..."` name arrives undecoded, so it may be any name.
            let escaped = statement
               .windows(3)
               .any(|w| w[0] == "u" && w[1] == "&" && w[2].starts_with('"'));
            switches |= escaped
               || statement
                  .iter()
                  .any(|word| word.trim_start_matches('"') == "set_config");
            executes |= statement.iter().any(|word| word == "execute");
            match statement.first().map(String::as_str) {
               Some("do" | "call") => switches = true,
               Some(verb @ ("set" | "reset")) => {
                  let mut rest = statement[1..]
                     .iter()
                     .skip_while(|word| matches!(word.as_str(), "session" | "local"));
                  let name = rest.next().map(|word| word.trim_start_matches('"'));
                  // With a period it is a custom setting of that prefix.
                  let identity = matches!(
                     name,
                     Some("role" | "authorization" | "session_authorization")
                  ) && rest.next().is_none_or(|word| word != ".");
                  switches |= identity;
                  if !identity {
                     if verb == "set" {
                        other_set = true;
                     } else {
                        other_reset = true;
                     }
                  }
               }
               _ => {}
            }
            statement.clear();
         }
         _ => statement.push("?".to_string()),
      }
   }

   if switches {
      // The probe shows what these did, so they need no mark in the history.
      changes.retain(|change| match change {
         SessionChange::Set { .. } => other_set,
         SessionChange::Reset => other_reset,
         _ => true,
      });
      changes.push(SessionChange::Identity);
   }
   if executes {
      changes.push(SessionChange::Execute);
   }
}

fn push_temporary_change(sql: &str, changes: &mut Vec<SessionChange>) {
   if is_only_discard_all(sql) {
      changes.push(SessionChange::DiscardedTemporary);
   } else if may_create_relations(sql) {
      changes.push(SessionChange::Temporary);
   }
}

// `DISCARD ALL`, with nothing around it but comments, space and semicolons.
fn is_only_discard_all(sql: &str) -> bool {
   if !sql.to_ascii_lowercase().contains("discard") {
      return false;
   }
   let Ok(tokens) = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize() else {
      return false;
   };
   let mut words = ["discard", "all"].into_iter();
   tokens.into_iter().all(|token| match token {
      Token::Whitespace(_) => true,
      // Only after both words.
      Token::SemiColon => words.len() == 0,
      Token::Word(word) => {
         word.quote_style.is_none()
            && words
               .next()
               .is_some_and(|expected| word.value.eq_ignore_ascii_case(expected))
      }
      _ => false,
   }) && words.len() == 0
}

// Whether running `sql` may leave a relation behind in the session. A
// temporary one needs no `TEMP` in the statement (`search_path` can put
// `pg_temp` first), so whatever creates, selects into or runs code counts:
// taking too many costs only that session its caching.
fn may_create_relations(sql: &str) -> bool {
   let lower = sql.to_ascii_lowercase();
   let words = ["create", "into", "do", "call", "import"];
   if !words.iter().any(|word| lower.contains(word)) {
      return false;
   }
   let Ok(tokens) = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize() else {
      return true;
   };
   let mut verb = None;
   // The two tokens before this one, and where the statement stands.
   let (mut last, mut before) = (String::new(), String::new());
   let (mut depth, mut selected) = (0usize, false);
   for token in tokens {
      let current = match token {
         Token::Whitespace(_) => continue,
         Token::SemiColon => {
            (verb, depth, selected) = (None, 0, false);
            String::new()
         }
         Token::LParen => {
            depth += 1;
            "(".to_string()
         }
         Token::RParen => {
            depth = depth.saturating_sub(1);
            ")".to_string()
         }
         Token::Period => ".".to_string(),
         Token::Word(word) => {
            // A quoted word is a name, never a keyword.
            let word = match word.quote_style {
               None => word.value.to_ascii_lowercase(),
               Some(_) => "\"".to_string(),
            };
            // Where only a name can stand, after `AS` as a label or after
            // `name.` as a column, `into` and `create` are just that name. `as`
            // itself can be that column or label, ahead of a real keyword.
            let named = match last.as_str() {
               "as" => before != "." && before != "as",
               "." => before.starts_with(|c: char| c.is_alphabetic() || "_\")".contains(c)),
               _ => false,
            };
            let word = match word.as_str() {
               "into" | "create" if named => "\"".to_string(),
               _ => word,
            };
            let verb = verb.get_or_insert_with(|| word.clone()).as_str();
            // `insert` and `merge` can also name a column, so their `INTO` is
            // excused only where they can be what the statement does: opening a
            // parenthesis, or ahead of any `SELECT` after a `WITH` list,
            // `EXPLAIN` or `PREPARE .. AS`.
            let writes = matches!(last.as_str(), "insert" | "merge")
               && (before == "("
                  || !selected
                     && depth == 0
                     && (matches!(before.as_str(), ")" | "explain" | "analyze" | "verbose")
                        || before == "as" && verb == "prepare"));
            let into = word == "into" && !writes;
            let creates = match verb {
               "create" | "do" | "call" | "import" => true,
               "select" | "with" | "prepare" => into,
               "explain" => into || word == "create",
               _ => false,
            };
            if creates {
               return true;
            }
            selected |= depth == 0 && word == "select";
            word
         }
         _ => "?".to_string(),
      };
      before = std::mem::replace(&mut last, current);
   }
   false
}

// Locking or side-effecting SELECTs (FOR UPDATE/SHARE, data-modifying CTEs)
// must reach the origin.
fn is_plain_select(stmt: &Statement) -> bool {
   match stmt {
      Statement::Query(query) => query_is_read_only(query),
      _ => false,
   }
}

fn query_is_read_only(query: &Query) -> bool {
   query.locks.is_empty()
      && query.for_clause.is_none()
      && set_expr_is_read_only(&query.body)
      && query.with.as_ref().is_none_or(|with| {
         with
            .cte_tables
            .iter()
            .all(|cte| query_is_read_only(&cte.query))
      })
}

fn set_expr_is_read_only(body: &SetExpr) -> bool {
   match body {
      SetExpr::Select(_) | SetExpr::Values(_) | SetExpr::Table(_) => true,
      SetExpr::Query(query) => query_is_read_only(query),
      SetExpr::SetOperation { left, right, .. } => {
         set_expr_is_read_only(left) && set_expr_is_read_only(right)
      }
      SetExpr::Insert(_) | SetExpr::Update(_) | SetExpr::Delete(_) | SetExpr::Merge(_) => false,
   }
}

fn is_write_statement(stmt: &Statement) -> bool {
   matches!(
      stmt,
      Statement::Insert { .. }
         | Statement::Update { .. }
         | Statement::Delete { .. }
         | Statement::Merge(_)
         | Statement::CreateTable { .. }
         | Statement::CreateView { .. }
         | Statement::Drop { .. }
         | Statement::AlterTable { .. }
         | Statement::Truncate { .. }
         // COPY TO only reads; COPY FROM table (or a query) loads rows.
         | Statement::Copy { to: false, .. }
   )
}

// Statements that can change table definitions, view definitions, or function
// volatility, invalidating the catalog snapshot used for cache decisions.
fn is_schema_change(stmt: &Statement) -> bool {
   matches!(
      stmt,
      Statement::CreateTable { .. }
         | Statement::CreateView { .. }
         | Statement::CreateFunction(_)
         | Statement::CreateProcedure { .. }
         | Statement::CreateTrigger(_)
         | Statement::CreateType { .. }
         | Statement::CreateSequence { .. }
         | Statement::CreateExtension(_)
         | Statement::AlterTable { .. }
         | Statement::AlterView { .. }
         | Statement::AlterFunction(_)
         | Statement::Drop { .. }
   )
}

/// `BEGIN`, `START TRANSACTION` or `SAVEPOINT`, for the forms the parser does
/// not read. Words are taken from the tokens, so comments change nothing.
fn transaction_opener(sql: &str) -> Option<QueryKind> {
   let tokens = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize().ok()?;
   let mut words = tokens
      .into_iter()
      .filter(|token| !matches!(token, Token::Whitespace(_)));
   let mut word = || match words.next()? {
      Token::Word(word) if word.quote_style.is_none() => Some(word.value.to_ascii_lowercase()),
      _ => None,
   };
   match word()?.as_str() {
      "begin" => Some(QueryKind::Begin),
      "start" => (word()? == "transaction").then_some(QueryKind::Begin),
      "savepoint" => Some(QueryKind::Savepoint),
      _ => None,
   }
}

// Fallback scanner for non-standard statements or custom vendor syntax.
fn fallback_parse_sql(trimmed: &str, normalized: String, fingerprint: u64) -> ParsedQuery {
   let lower = trimmed.to_ascii_lowercase();

   let kind = if let Some(kind) = transaction_opener(trimmed) {
      kind
   } else if lower.starts_with("select") || lower.starts_with("with") {
      QueryKind::Select
   } else if lower.starts_with("insert") {
      QueryKind::Insert
   } else if lower.starts_with("update") {
      QueryKind::Update
   } else if lower.starts_with("delete") {
      QueryKind::Delete
   } else if lower.starts_with("commit") {
      QueryKind::Commit
   } else if lower.starts_with("rollback") {
      QueryKind::Rollback
   } else if lower.starts_with("set ") {
      QueryKind::Set
   } else {
      QueryKind::Other
   };

   let tables = extract_tables_fallback(&lower, kind);
   // This scanner sees at most one name after each `FROM` and `JOIN`, so a
   // result could depend on tables it never lists. It is only used to
   // invalidate; nothing it reads is cached.
   let is_cacheable = false;
   let writes = matches!(
      kind,
      QueryKind::Insert | QueryKind::Update | QueryKind::Delete | QueryKind::Ddl
   ) || has_write_keyword(trimmed);
   let mut session_changes = fallback_session_changes(&normalized);
   note_identity_changes(trimmed, &mut session_changes);
   push_temporary_change(trimmed, &mut session_changes);

   ParsedQuery {
      kind,
      tables,
      normalized,
      fingerprint,
      is_cacheable,
      writes,
      functions: Vec::new(),
      session_changes,
      // A refresh replaces a materialized view's contents; it is treated as a
      // definition change because the scanner cannot name it reliably.
      schema_change: lower.starts_with("create ")
         || lower.starts_with("alter ")
         || lower.starts_with("drop ")
         || lower.starts_with("refresh materialized view "),
      mutates_session: lower.contains("set_config("),
      // Fallback path never extracts functions, so always catalog_independent.
      catalog_independent: is_cacheable,
   }
}

fn fallback_session_changes(normalized: &str) -> Vec<SessionChange> {
   let mut changes = Vec::new();
   for stmt in split_top_level(normalized) {
      let mut words = stmt.split_ascii_whitespace();
      let command = words.next().unwrap_or_default();
      if command.eq_ignore_ascii_case("set") {
         changes.push(SessionChange::Set {
            statement: normalized.to_string(),
            local: words
               .next()
               .is_some_and(|word| word.eq_ignore_ascii_case("local")),
         });
      } else if command.eq_ignore_ascii_case("reset") {
         changes.push(SessionChange::Reset);
      } else if command.eq_ignore_ascii_case("discard")
         && words
            .next()
            .is_some_and(|word| word.eq_ignore_ascii_case("all"))
         && words.next().is_none()
      {
         changes.push(SessionChange::DiscardAll);
      }
   }
   changes
}

// Splits on semicolons outside quoted literals and identifiers.
fn split_top_level(sql: &str) -> Vec<String> {
   let mut parts = Vec::new();
   let mut current = String::new();
   let mut in_quote = false;
   let mut quote_char = ' ';
   for ch in sql.chars() {
      if in_quote {
         current.push(ch);
         if ch == quote_char {
            in_quote = false;
         }
         continue;
      }
      if ch == '\'' || ch == '"' {
         in_quote = true;
         quote_char = ch;
         current.push(ch);
      } else if ch == ';' {
         if !current.trim().is_empty() {
            parts.push(std::mem::take(&mut current));
         }
      } else {
         current.push(ch);
      }
   }
   if !current.trim().is_empty() {
      parts.push(current);
   }
   parts
}

// Scans keywords outside string/identifier literals so a SELECT followed by a
// write still invalidates. False positives only cost cache misses.
fn has_write_keyword(sql: &str) -> bool {
   const WRITE_KEYWORDS: [&str; 9] = [
      "insert", "update", "delete", "truncate", "create", "drop", "alter", "merge", "copy",
   ];
   let mut in_quote = false;
   let mut quote_char = b' ';
   let mut word = [0u8; 12];
   let mut wlen = 0usize;

   for &b in sql.as_bytes() {
      if in_quote {
         if b == quote_char {
            in_quote = false;
         }
         continue;
      }
      if b == b'\'' || b == b'"' {
         in_quote = true;
         quote_char = b;
         wlen = 0;
         continue;
      }
      if b.is_ascii_alphanumeric() || b == b'_' {
         if wlen < 12 {
            word[wlen] = b.to_ascii_lowercase();
            wlen += 1;
         }
         continue;
      }
      if wlen > 0 {
         if WRITE_KEYWORDS.contains(&unsafe { std::str::from_utf8_unchecked(&word[..wlen]) }) {
            return true;
         }
         wlen = 0;
      }
   }
   wlen > 0 && WRITE_KEYWORDS.contains(&unsafe { std::str::from_utf8_unchecked(&word[..wlen]) })
}

// Normalizes SQL whitespace and lowercases keywords while preserving literal values.
pub fn normalize_sql(sql: &str) -> String {
   let sql = sql.trim();
   if sql.contains(['$', '\\', '\r', '\n']) || sql.contains("--") || sql.contains("/*") {
      return sql.to_owned();
   }
   let bytes = sql.as_bytes();
   let mut out = Vec::with_capacity(bytes.len());
   let mut in_str = false;
   let mut quote_char = 0u8;
   let mut in_whitespace = false;

   for &b in bytes {
      if in_str {
         out.push(b);
         if b == quote_char {
            in_str = false;
         }
         continue;
      }
      if b == b'\'' || b == b'"' {
         in_str = true;
         quote_char = b;
         out.push(b);
         continue;
      }
      if b == b' ' || b == b'\t' || b == b'\n' || b == b'\r' {
         if !in_whitespace {
            out.push(b' ');
            in_whitespace = true;
         }
      } else {
         in_whitespace = false;
         out.push(b.to_ascii_lowercase());
      }
   }
   // SAFETY: ASCII bytes are lowercased (still ASCII); multi-byte UTF-8 sequences
   // (bytes ≥ 0x80) pass through unchanged, so output is valid UTF-8.
   unsafe { String::from_utf8_unchecked(out) }
}

fn extract_tables_fallback(lower: &str, kind: QueryKind) -> Vec<String> {
   let mut tables = Vec::new();
   let mut seen: HashSet<String, FixedState> =
      HashSet::with_hasher(FixedState::with_seed(crate::keyed::table_seed()));
   let tokens: Vec<&str> = lower.split_whitespace().collect();

   for i in 0..tokens.len() {
      let tok = tokens[i];
      let target = match kind {
         QueryKind::Select => tok == "from" || tok == "join",
         QueryKind::Insert => tok == "into",
         QueryKind::Update => tok == "update",
         QueryKind::Delete => tok == "from",
         _ => false,
      };

      if target && i + 1 < tokens.len() {
         let candidate = clean_table_name(tokens[i + 1]);
         if !candidate.is_empty() && seen.insert(candidate.clone()) {
            tables.push(candidate);
         }
      }
   }

   tables
}

fn clean_table_name(name: &str) -> String {
   name
      .trim_matches(|c: char| c == '"' || c == '\'' || c == '`' || c == ';' || c == '(' || c == ')')
      .split('.')
      .next_back()
      .unwrap_or("")
      .to_string()
}

/// Keyed fingerprint of `sql` (see `crate::keyed`): stable within the
/// process, unpredictable to clients.
pub fn compute_fingerprint(sql: &str) -> u64 {
   let mut hasher = crate::keyed::hasher(crate::keyed::Domain::Fingerprint);
   hasher.write(sql.as_bytes());
   hasher.finish()
}

// Fingerprint including bound parameter values for prepared statements.
pub fn compute_fingerprint_with_params(
   normalized_sql: &str,
   params: &[Option<Vec<u8>>],
   param_formats: &[i16],
) -> u64 {
   let base = compute_fingerprint(normalized_sql);
   compute_fingerprint_with_params_base(base, params, param_formats)
}

// Computes parameter-bound fingerprint directly from a pre-calculated SQL base fingerprint.
pub fn compute_fingerprint_with_params_base(
   base_fingerprint: u64,
   params: &[Option<Vec<u8>>],
   param_formats: &[i16],
) -> u64 {
   params_fingerprint(
      base_fingerprint,
      params.iter().map(|param| param.as_deref()),
      param_formats,
   )
}

// Slice-based parameter-bound fingerprint with zero allocations.
pub fn compute_fingerprint_with_params_slice(
   base_fingerprint: u64,
   params: &[Option<&[u8]>],
   param_formats: &[i16],
) -> u64 {
   params_fingerprint(base_fingerprint, params.iter().copied(), param_formats)
}

/// Injective single-buffer SipHash of base fingerprint and bound params
/// (~11 ns vs ~25 ns incremental); allocates past stack buffer.
fn params_fingerprint<'a, I>(base_fingerprint: u64, params: I, param_formats: &[i16]) -> u64
where
   I: ExactSizeIterator<Item = Option<&'a [u8]>> + Clone,
{
   const HEAD: usize = 1 + 8 + 1 + 4;
   let len = HEAD
      + params
         .clone()
         .map(|param| 6 + param.map_or(0, <[u8]>::len))
         .sum::<usize>();
   let mut stack = [0u8; 64];
   let mut heap;
   let buf: &mut [u8] = if len <= stack.len() {
      &mut stack[..len]
   } else {
      heap = vec![0u8; len];
      &mut heap
   };
   let mut at = 0;
   let mut put = |bytes: &[u8]| {
      buf[at..at + bytes.len()].copy_from_slice(bytes);
      at += bytes.len();
   };
   put(&[crate::keyed::Domain::Params as u8]);
   put(&base_fingerprint.to_le_bytes());
   put(&[0xFF]);
   put(&(params.len() as u32).to_le_bytes());
   for (index, param) in params.enumerate() {
      put(&param_formats.get(index).copied().unwrap_or(0).to_le_bytes());
      match param {
         None => put(&(-1i32).to_le_bytes()),
         Some(bytes) => {
            put(&(bytes.len() as i32).to_le_bytes());
            put(bytes);
         }
      }
   }
   crate::keyed::hash_prefixed(buf)
}

const HEX: &[u8; 16] = b"0123456789abcdef";

// Builds the cache key for this query result in the shared key-value store.
pub fn make_cache_key(prefix: &str, table: &str, fingerprint: u64) -> String {
   let mut key = String::with_capacity(prefix.len() + table.len() + 17);
   key.push_str(prefix);
   key.push_str(table);
   key.push(':');
   let b = fingerprint.to_be_bytes();
   let hex = [
      HEX[(b[0] >> 4) as usize],
      HEX[(b[0] & 0xF) as usize],
      HEX[(b[1] >> 4) as usize],
      HEX[(b[1] & 0xF) as usize],
      HEX[(b[2] >> 4) as usize],
      HEX[(b[2] & 0xF) as usize],
      HEX[(b[3] >> 4) as usize],
      HEX[(b[3] & 0xF) as usize],
      HEX[(b[4] >> 4) as usize],
      HEX[(b[4] & 0xF) as usize],
      HEX[(b[5] >> 4) as usize],
      HEX[(b[5] & 0xF) as usize],
      HEX[(b[6] >> 4) as usize],
      HEX[(b[6] & 0xF) as usize],
      HEX[(b[7] >> 4) as usize],
      HEX[(b[7] & 0xF) as usize],
   ];
   // SAFETY: all bytes are ASCII hex digits.
   key.push_str(unsafe { std::str::from_utf8_unchecked(&hex) });
   key
}

// Formats cache key into buffer; returns empty str if buffer overflows.
pub fn make_cache_key_inline<'a>(
   prefix: &str,
   table: &str,
   fingerprint: u64,
   buf: &'a mut [u8; 512],
) -> &'a str {
   let p = prefix.as_bytes();
   let t = table.as_bytes();
   let needed = p.len() + t.len() + 17; // 1 ':' + 16 hex chars
   if needed > buf.len() {
      return "";
   }
   let mut pos = 0;
   unsafe {
      std::ptr::copy_nonoverlapping(p.as_ptr(), buf.as_mut_ptr(), p.len());
      pos += p.len();
      std::ptr::copy_nonoverlapping(t.as_ptr(), buf.as_mut_ptr().add(pos), t.len());
      pos += t.len();
      *buf.as_mut_ptr().add(pos) = b':';
      pos += 1;
      let b = fingerprint.to_be_bytes();
      for byte in b {
         *buf.as_mut_ptr().add(pos) = HEX[(byte >> 4) as usize];
         *buf.as_mut_ptr().add(pos + 1) = HEX[(byte & 0xF) as usize];
         pos += 2;
      }
      std::str::from_utf8_unchecked(&buf[..pos])
   }
}

// Sharded SQL analysis cache: parsing is the dominant cost on the hot path,
// so each distinct statement text is parsed only once per process.
pub struct ParsedQueryCache {
   shards: Box<[RwLock<HashMap<u64, ParsedEntry, FixedState>>]>,
   max_per_shard: usize,
}

struct ParsedEntry {
   sql: Arc<str>,
   parsed: Arc<ParsedQuery>,
}

impl Default for ParsedQueryCache {
   fn default() -> Self {
      Self::new(64, 2048)
   }
}

#[derive(Clone)]
struct ParsedL1Entry {
   hash: u64,
   sql: Arc<str>,
   parsed: Arc<ParsedQuery>,
}

thread_local! {
   static PARSED_L1: std::cell::RefCell<[Option<ParsedL1Entry>; 256]> = const { std::cell::RefCell::new([const { None }; 256]) };
}

impl ParsedQueryCache {
   pub fn new(shard_count: usize, max_per_shard: usize) -> Self {
      let shard_count = shard_count.next_power_of_two().max(1);
      let mut shards = Vec::with_capacity(shard_count);
      for _ in 0..shard_count {
         shards.push(RwLock::new(HashMap::with_hasher(FixedState::with_seed(
            crate::keyed::table_seed(),
         ))));
      }
      Self {
         shards: shards.into_boxed_slice(),
         max_per_shard,
      }
   }

   pub fn get_or_parse(&self, sql: &str) -> Arc<ParsedQuery> {
      let hash = hash_sql(sql);
      let idx = (hash as usize) & 255;
      if let Some(parsed) = PARSED_L1.with(|c| {
         let b = c.borrow();
         if let Some(slot) = &b[idx]
            && slot.hash == hash
            && *slot.sql == *sql
         {
            return Some(Arc::clone(&slot.parsed));
         }
         None
      }) {
         return parsed;
      }

      let index = (hash as usize) & (self.shards.len() - 1);
      let shard = &self.shards[index];

      let hit = shard
         .read()
         .get(&hash)
         .filter(|entry| *entry.sql == *sql)
         .map(|entry| (Arc::clone(&entry.sql), Arc::clone(&entry.parsed)));
      if let Some((text, p)) = hit {
         PARSED_L1.with(|c| {
            c.borrow_mut()[idx] = Some(ParsedL1Entry {
               hash,
               sql: text,
               parsed: Arc::clone(&p),
            });
         });
         return p;
      }

      let parsed = Arc::new(parse_sql(sql));
      let mut guard = shard.write();
      if guard.len() >= self.max_per_shard
         && !guard.contains_key(&hash)
         && let Some(evict) = guard.keys().next().copied()
      {
         guard.remove(&evict);
      }
      let text: Arc<str> = Arc::from(sql);
      guard.insert(
         hash,
         ParsedEntry {
            sql: Arc::clone(&text),
            parsed: Arc::clone(&parsed),
         },
      );
      PARSED_L1.with(|c| {
         c.borrow_mut()[idx] = Some(ParsedL1Entry {
            hash,
            sql: text,
            parsed: Arc::clone(&parsed),
         });
      });
      parsed
   }

   pub fn len(&self) -> usize {
      self.shards.iter().map(|shard| shard.read().len()).sum()
   }

   pub fn is_empty(&self) -> bool {
      self.len() == 0
   }
}

/// Process-seeded SQL hash; hits verify exact text equality so collisions
/// only force a re-parse.
fn hash_sql(sql: &str) -> u64 {
   let mut hasher = std::hash::BuildHasher::build_hasher(&FixedState::with_seed(
      crate::keyed::table_seed() ^ 0x5bd1_e995,
   ));
   hasher.write(sql.as_bytes());
   hasher.finish()
}

#[cfg(test)]
mod parse_cache_identity_tests {
   use super::*;

   /// Verifies hash collisions never return another SQL statement's parsed entry.
   #[test]
   fn an_index_collision_with_another_text_is_not_served() {
      let cache = ParsedQueryCache::new(1, 16);
      let victim = "update accounts set balance = 0";
      let other = "select * from public_posts";
      let forged = Arc::new(parse_sql(other));
      cache.shards[0].write().insert(
         hash_sql(victim),
         ParsedEntry {
            sql: Arc::from(other),
            parsed: Arc::clone(&forged),
         },
      );
      let parsed = cache.get_or_parse(victim);
      assert!(!Arc::ptr_eq(&parsed, &forged));
      assert_eq!(parsed.kind, QueryKind::Update);
      assert_eq!(parsed.tables, vec!["accounts".to_string()]);
      // A matching entry is served from the cache.
      assert!(Arc::ptr_eq(&cache.get_or_parse(victim), &parsed));
   }

   #[test]
   fn fingerprints_are_keyed_not_the_public_fixed_seed_hash() {
      let sql = "select * from users where id = $1";
      let mut public = std::hash::BuildHasher::build_hasher(&FixedState::with_seed(0));
      public.write(sql.as_bytes());
      assert_ne!(compute_fingerprint(sql), public.finish());
      assert_eq!(compute_fingerprint(sql), compute_fingerprint(sql));
   }
}

#[cfg(test)]
mod params_fingerprint_tests {
   use super::*;

   /// Owned and borrowed parameters fingerprint alike; values, NULLs,
   /// formats, counts and long values each change the result.
   #[test]
   fn the_encoding_distinguishes_every_part_and_both_entry_points_agree() {
      let base = compute_fingerprint("select * from t where a = $1 and b = $2");
      let owned = vec![Some(b"12".to_vec()), None];
      let borrowed: Vec<Option<&[u8]>> = owned.iter().map(|p| p.as_deref()).collect();
      let fp = compute_fingerprint_with_params_base(base, &owned, &[]);
      assert_eq!(
         fp,
         compute_fingerprint_with_params_slice(base, &borrowed, &[])
      );
      let other = |params: &[Option<&[u8]>], formats: &[i16]| {
         compute_fingerprint_with_params_slice(base, params, formats)
      };
      assert_ne!(fp, other(&[Some(b"1"), Some(b"2")], &[]));
      assert_ne!(fp, other(&[Some(b"12"), Some(b"")], &[]));
      assert_ne!(fp, other(&[Some(b"12")], &[]));
      assert_ne!(fp, other(&[Some(b"12"), None], &[1]));
      let long = vec![7u8; 4096];
      assert_ne!(
         other(&[Some(&long)], &[]),
         other(&[Some(&long[..4095])], &[])
      );
      assert_eq!(other(&[Some(&long)], &[]), other(&[Some(&long)], &[]));
   }
}
