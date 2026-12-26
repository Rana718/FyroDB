use super::{ClusterConfig, Slot, hash_slot};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteDecision<'a> {
   Local,
   Moved {
      slot: Slot,
      address: &'a str,
   },
   /// Redirect to a node by index in the caller's topology snapshot, so a
   /// hot misrouted connection does not allocate an address String per command.
   MovedNode {
      slot: Slot,
      node: usize,
   },
   Ask {
      slot: Slot,
      node: usize,
   },
   CrossSlot,
   Unassigned(Slot),
}

pub fn route_command<'a>(
   cluster: &'a ClusterConfig,
   command: &[u8],
   args: &[&[u8]],
) -> RouteDecision<'a> {
   route_command_with_topology(cluster, &cluster.topology, command, args)
}

pub fn route_command_with_topology<'a>(
   cluster: &'a ClusterConfig,
   topology: &'a super::Topology,
   command: &[u8],
   args: &[&[u8]],
) -> RouteDecision<'a> {
   if !cluster.enabled {
      return RouteDecision::Local;
   }
   let Some(pattern) = key_pattern(command) else {
      return RouteDecision::Local;
   };
   let mut indices = pattern.indices(args);
   let Some(first_index) = indices.next() else {
      return RouteDecision::Local;
   };
   let slot = hash_slot(args[first_index]);
   if indices.any(|index| hash_slot(args[index]) != slot) {
      return RouteDecision::CrossSlot;
   }
   match topology.owner(slot) {
      Some(owner) if owner.id == cluster.local_id => RouteDecision::Local,
      Some(owner) => RouteDecision::Moved {
         slot,
         address: &owner.address,
      },
      None => RouteDecision::Unassigned(slot),
   }
}

pub fn route_command_with_state<'a>(
   cluster: &'a ClusterConfig,
   state: &super::ClusterState,
   command: &[u8],
   args: &[&[u8]],
) -> RouteDecision<'a> {
   route_command_with_state_import(cluster, state, command, args, false)
}

pub fn route_command_with_state_import<'a>(
   cluster: &'a ClusterConfig,
   state: &super::ClusterState,
   command: &[u8],
   args: &[&[u8]],
   allow_import: bool,
) -> RouteDecision<'a> {
   let (topology, routing) = state.topology_and_routing_arc();
   route_command_with_snapshot(
      cluster,
      state,
      topology.as_ref(),
      routing.as_ref(),
      command,
      args,
      allow_import,
   )
}

/// Argument slices are materialized only when routing needs more than
/// the first key; keyless commands skip the cost entirely.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoutingScope {
   /// No keys: always local.
   Keyless,
   /// The first argument alone determines the slot.
   FirstKey,
   /// Several arguments must be checked for cross-slot violations.
   ManyKeys,
}

#[inline]
pub fn routing_scope(command: &[u8]) -> RoutingScope {
   match key_pattern(command) {
      None => RoutingScope::Keyless,
      Some(KeyPattern::First) => RoutingScope::FirstKey,
      Some(_) => RoutingScope::ManyKeys,
   }
}

/// Positions in `args` of the command's keys.
pub fn key_indices(command: &[u8], args: &[&[u8]]) -> impl Iterator<Item = usize> {
   key_pattern(command)
      .map(|pattern| pattern.indices(args))
      .into_iter()
      .flatten()
}

/// Same decisions as the snapshot variant, without building an
/// argument slice array.
pub fn route_single_key(
   cluster: &ClusterConfig,
   state: &super::ClusterState,
   topology: &super::Topology,
   routing: &super::RoutingTable,
   key: &[u8],
   allow_import: bool,
) -> RouteDecision<'static> {
   if !cluster.enabled {
      return RouteDecision::Local;
   }
   resolve_slot(
      cluster,
      state,
      topology,
      routing,
      hash_slot(key),
      allow_import,
   )
}

/// Shared tail of every routing decision once the slot is known.
#[inline]
fn resolve_slot(
   cluster: &ClusterConfig,
   state: &super::ClusterState,
   topology: &super::Topology,
   routing: &super::RoutingTable,
   slot: Slot,
   allow_import: bool,
) -> RouteDecision<'static> {
   // An inbound ASK for a slot being imported here outranks ownership: the
   // slot still belongs to the source until the migration commits.
   if allow_import && state.is_importing(slot) {
      return RouteDecision::Local;
   }

   let Some(owner_index) = routing.owner_index(slot) else {
      return RouteDecision::Unassigned(slot);
   };
   if topology.nodes[owner_index].id != cluster.local_id {
      return RouteDecision::MovedNode {
         slot,
         node: owner_index,
      };
   }

   // Owned locally, but a migration in flight must send writes to the target.
   match state.migrating_target(slot) {
      Some(target) => topology
         .nodes
         .iter()
         .position(|node| node.id == target)
         .map(|node| RouteDecision::Ask { slot, node })
         .unwrap_or(RouteDecision::Local),
      None => RouteDecision::Local,
   }
}

/// Routes commands against a cached topology and routing table snapshot.
pub fn route_command_with_snapshot(
   cluster: &ClusterConfig,
   state: &super::ClusterState,
   topology: &super::Topology,
   routing: &super::RoutingTable,
   command: &[u8],
   args: &[&[u8]],
   allow_import: bool,
) -> RouteDecision<'static> {
   if !cluster.enabled {
      return RouteDecision::Local;
   }
   let Some(pattern) = key_pattern(command) else {
      return RouteDecision::Local;
   };
   let mut indices = pattern.indices(args);
   let Some(first_index) = indices.next() else {
      return RouteDecision::Local;
   };
   let slot = hash_slot(args[first_index]);
   if indices.any(|index| hash_slot(args[index]) != slot) {
      let here = |index: usize| {
         let slot = hash_slot(args[index]);
         let owner = routing.owner_index(slot).map(|node| &topology.nodes[node]);
         owner.is_some_and(|node| node.id == cluster.local_id) && !state.is_migrating(slot)
      };
      return if takes_many_slots(command) && pattern.indices(args).all(here) {
         RouteDecision::Local
      } else {
         RouteDecision::CrossSlot
      };
   }
   resolve_slot(cluster, state, topology, routing, slot, allow_import)
}

#[derive(Clone, Copy)]
enum KeyPattern {
   All,
   EveryOther,
   FirstTwo,
   First,
   /// `numkeys key [key ...] ...`
   NumKeys,
   /// `dest numkeys key [key ...] ...`
   DestNumKeys,
   /// `key [key ...] argument`
   AllButLast,
   /// `argument key [key ...]`
   AllButFirst,
   /// `subcommand key ...`
   Second,
   /// `script numkeys key [key ...] ...`
   Script,
   /// `... STREAMS key [key ...] id [id ...]`
   Streams,
   /// `key ... [STORE dest]`
   Sort,
}

/// Key argument positions: an optional leading index, then a strided range.
struct KeyIndices {
   lead: Option<usize>,
   rest: std::iter::StepBy<std::ops::Range<usize>>,
}

impl Iterator for KeyIndices {
   type Item = usize;
   #[inline]
   fn next(&mut self) -> Option<usize> {
      self.lead.take().or_else(|| self.rest.next())
   }
}

fn count_arg(arg: Option<&&[u8]>) -> usize {
   arg.and_then(|a| std::str::from_utf8(a).ok())
      .and_then(|s| s.parse::<usize>().ok())
      .unwrap_or(0)
}

impl KeyPattern {
   fn indices(self, args: &[&[u8]]) -> KeyIndices {
      let len = args.len();
      let range = |start: usize, end: usize, step: usize| (start..end.max(start)).step_by(step);
      let after = |name: &[u8]| {
         let found = args.iter().rposition(|arg| arg.eq_ignore_ascii_case(name));
         found.map_or(len, |at| at + 1)
      };
      let (lead, rest) = match self {
         Self::All => (None, range(0, len, 1)),
         Self::EveryOther => (None, range(0, len, 2)),
         Self::FirstTwo => (None, range(0, len.min(2), 1)),
         Self::First => (None, range(0, len.min(1), 1)),
         Self::NumKeys => {
            let n = count_arg(args.first());
            (None, range(1, n.saturating_add(1).min(len), 1))
         }
         Self::DestNumKeys => {
            let n = count_arg(args.get(1));
            (
               (len > 0).then_some(0),
               range(2, n.saturating_add(2).min(len), 1),
            )
         }
         Self::AllButLast => (None, range(0, len.saturating_sub(1), 1)),
         Self::AllButFirst => (None, range(1, len, 1)),
         Self::Second => (None, range(1, len.min(2), 1)),
         Self::Script => {
            let n = count_arg(args.get(1));
            (None, range(2, n.saturating_add(2).min(len), 1))
         }
         Self::Streams => {
            let start = args
               .iter()
               .position(|arg| arg.eq_ignore_ascii_case(b"STREAMS"))
               .map_or(len, |at| at + 1);
            (None, range(start, start + (len - start) / 2, 1))
         }
         Self::Sort => {
            let dest = after(b"STORE");
            ((len > 0).then_some(0), range(dest, (dest + 1).min(len), 1))
         }
      };
      KeyIndices { lead, rest }
   }
}

/// Key pattern of an extension command, from its registry entry.
fn extension_pattern(command: &[u8]) -> Option<KeyPattern> {
   use crate::commands::registry::Keys;
   match crate::commands::registry::lookup(command)?.keys {
      Keys::None => None,
      Keys::First => Some(KeyPattern::First),
      Keys::FirstTwo => Some(KeyPattern::FirstTwo),
      Keys::NumKeys => Some(KeyPattern::NumKeys),
      Keys::DestNumKeys => Some(KeyPattern::DestNumKeys),
   }
}

/// Commands that run across slots as long as this node owns them all.
fn many_slot_pattern(command: &[u8]) -> Option<KeyPattern> {
   use KeyPattern::*;
   if !(3..=14).contains(&command.len()) {
      return None;
   }
   let mut upper = [0u8; 14];
   let upper = &mut upper[..command.len()];
   upper.copy_from_slice(command);
   upper.make_ascii_uppercase();
   Some(match &*upper {
      b"SINTER" | b"SUNION" | b"SDIFF" | b"SINTERSTORE" | b"SUNIONSTORE" | b"SDIFFSTORE"
      | b"PFCOUNT" | b"PFMERGE" => All,
      b"ZRANGESTORE" | b"GEOSEARCHSTORE" | b"LCS" | b"BLMOVE" | b"BRPOPLPUSH" => FirstTwo,
      b"ZUNION" | b"ZINTER" | b"ZDIFF" | b"SINTERCARD" => NumKeys,
      b"ZUNIONSTORE" | b"ZINTERSTORE" | b"ZDIFFSTORE" => DestNumKeys,
      b"BLPOP" | b"BRPOP" | b"BZPOPMIN" | b"BZPOPMAX" | b"JSON.MGET" => AllButLast,
      b"BITOP" => AllButFirst,
      b"XGROUP" | b"XINFO" | b"OBJECT" => Second,
      b"EVAL" | b"EVALSHA" => Script,
      b"XREAD" | b"XREADGROUP" => Streams,
      b"SORT" => Sort,
      _ => return None,
   })
}

fn takes_many_slots(command: &[u8]) -> bool {
   many_slot_pattern(command).is_some()
}

/// Resolves command key pattern using command length and leading byte.
#[inline]
fn key_pattern(command: &[u8]) -> Option<KeyPattern> {
   let &first = command.first()?;
   let multi_key = match (command.len(), first.to_ascii_uppercase()) {
      (4, b'M') => match command[1].to_ascii_uppercase() {
         b'G' if command.eq_ignore_ascii_case(b"MGET") => Some(KeyPattern::All),
         b'S' if command.eq_ignore_ascii_case(b"MSET") => Some(KeyPattern::EveryOther),
         _ => None,
      },
      (6, b'M') => command
         .eq_ignore_ascii_case(b"MSETNX")
         .then_some(KeyPattern::EveryOther),
      (3, b'D') => command
         .eq_ignore_ascii_case(b"DEL")
         .then_some(KeyPattern::All),
      (6, b'U') => command
         .eq_ignore_ascii_case(b"UNLINK")
         .then_some(KeyPattern::All),
      (6, b'E') => command
         .eq_ignore_ascii_case(b"EXISTS")
         .then_some(KeyPattern::All),
      (5, b'T') => command
         .eq_ignore_ascii_case(b"TOUCH")
         .then_some(KeyPattern::All),
      (6, b'R') => command
         .eq_ignore_ascii_case(b"RENAME")
         .then_some(KeyPattern::FirstTwo),
      (8, b'R') => command
         .eq_ignore_ascii_case(b"RENAMENX")
         .then_some(KeyPattern::FirstTwo),
      (4, b'C') => command
         .eq_ignore_ascii_case(b"COPY")
         .then_some(KeyPattern::FirstTwo),
      (5, b'S') => command
         .eq_ignore_ascii_case(b"SMOVE")
         .then_some(KeyPattern::FirstTwo),
      (5, b'L') => command
         .eq_ignore_ascii_case(b"LMOVE")
         .then_some(KeyPattern::FirstTwo),
      (9, b'R') => command
         .eq_ignore_ascii_case(b"RPOPLPUSH")
         .then_some(KeyPattern::FirstTwo),
      _ => None,
   };
   multi_key
      .or_else(|| many_slot_pattern(command))
      .or_else(|| is_single_key(command).then_some(KeyPattern::First))
      .or_else(|| extension_pattern(command))
}

/// Writes are refused on replicas and under memory pressure.
pub fn is_write_command(command: &[u8]) -> bool {
   is_builtin_write(command) || crate::commands::registry::is_write(command)
}

#[inline]
fn is_builtin_write(command: &[u8]) -> bool {
   let Some(&first) = command.first() else {
      return false;
   };
   match (command.len(), first.to_ascii_uppercase()) {
      (3, b'S') => command.eq_ignore_ascii_case(b"SET"),
      (3, b'D') => command.eq_ignore_ascii_case(b"DEL"),
      (4, b'I') => command.eq_ignore_ascii_case(b"INCR"),
      (4, b'D') => command.eq_ignore_ascii_case(b"DECR"),
      (4, b'C') => command.eq_ignore_ascii_case(b"COPY"),
      (4, b'E') => command.eq_ignore_ascii_case(b"EVAL"),
      (4, b'M') => command.eq_ignore_ascii_case(b"MSET"),
      (4, b'H') => command.eq_ignore_ascii_case(b"HSET") || command.eq_ignore_ascii_case(b"HDEL"),
      (4, b'L') => {
         command.eq_ignore_ascii_case(b"LPOP")
            || command.eq_ignore_ascii_case(b"LSET")
            || command.eq_ignore_ascii_case(b"LREM")
      }
      (4, b'R') => command.eq_ignore_ascii_case(b"RPOP"),
      (4, b'S') => {
         command.eq_ignore_ascii_case(b"SADD")
            || command.eq_ignore_ascii_case(b"SREM")
            || command.eq_ignore_ascii_case(b"SPOP")
            || command.eq_ignore_ascii_case(b"SORT")
      }
      (4, b'Z') => command.eq_ignore_ascii_case(b"ZADD") || command.eq_ignore_ascii_case(b"ZREM"),
      (4, b'X') => {
         command.eq_ignore_ascii_case(b"XADD")
            || command.eq_ignore_ascii_case(b"XDEL")
            || command.eq_ignore_ascii_case(b"XACK")
      }
      (5, b'B') => {
         command.eq_ignore_ascii_case(b"BLPOP")
            || command.eq_ignore_ascii_case(b"BRPOP")
            || command.eq_ignore_ascii_case(b"BITOP")
      }
      (5, b'F') => command.eq_ignore_ascii_case(b"FLUSH"),
      (5, b'G') => command.eq_ignore_ascii_case(b"GETEX"),
      (5, b'H') => command.eq_ignore_ascii_case(b"HMSET"),
      (5, b'L') => {
         command.eq_ignore_ascii_case(b"LPUSH")
            || command.eq_ignore_ascii_case(b"LMOVE")
            || command.eq_ignore_ascii_case(b"LTRIM")
      }
      (5, b'P') => command.eq_ignore_ascii_case(b"PFADD"),
      (5, b'R') => command.eq_ignore_ascii_case(b"RPUSH"),
      (5, b'S') => {
         command.eq_ignore_ascii_case(b"SETNX")
            || command.eq_ignore_ascii_case(b"SETEX")
            || command.eq_ignore_ascii_case(b"SMOVE")
      }
      (5, b'X') => command.eq_ignore_ascii_case(b"XTRIM"),
      (6, b'A') => command.eq_ignore_ascii_case(b"APPEND"),
      (6, b'B') => command.eq_ignore_ascii_case(b"BLMOVE"),
      (6, b'D') => command.eq_ignore_ascii_case(b"DECRBY"),
      (6, b'E') => command.eq_ignore_ascii_case(b"EXPIRE"),
      (6, b'G') => {
         command.eq_ignore_ascii_case(b"GETDEL")
            || command.eq_ignore_ascii_case(b"GETSET")
            || command.eq_ignore_ascii_case(b"GEOADD")
      }
      (6, b'H') => command.eq_ignore_ascii_case(b"HSETNX"),
      (6, b'I') => command.eq_ignore_ascii_case(b"INCRBY"),
      (6, b'M') => command.eq_ignore_ascii_case(b"MSETNX"),
      (6, b'P') => command.eq_ignore_ascii_case(b"PSETEX"),
      (6, b'R') => command.eq_ignore_ascii_case(b"RENAME"),
      (6, b'S') => command.eq_ignore_ascii_case(b"SETBIT"),
      (6, b'U') => command.eq_ignore_ascii_case(b"UNLINK"),
      (6, b'X') => {
         command.eq_ignore_ascii_case(b"XGROUP") || command.eq_ignore_ascii_case(b"XCLAIM")
      }
      (7, b'E') => command.eq_ignore_ascii_case(b"EVALSHA"),
      (7, b'F') => command.eq_ignore_ascii_case(b"FLUSHDB"),
      (7, b'H') => command.eq_ignore_ascii_case(b"HINCRBY"),
      (7, b'L') => command.eq_ignore_ascii_case(b"LINSERT"),
      (7, b'P') => {
         command.eq_ignore_ascii_case(b"PEXPIRE")
            || command.eq_ignore_ascii_case(b"PERSIST")
            || command.eq_ignore_ascii_case(b"PFMERGE")
      }
      (7, b'Z') => {
         command.eq_ignore_ascii_case(b"ZINCRBY")
            || command.eq_ignore_ascii_case(b"ZPOPMIN")
            || command.eq_ignore_ascii_case(b"ZPOPMAX")
      }
      (8, b'B') => {
         command.eq_ignore_ascii_case(b"BITFIELD")
            || command.eq_ignore_ascii_case(b"BZPOPMIN")
            || command.eq_ignore_ascii_case(b"BZPOPMAX")
      }
      (8, b'E') => command.eq_ignore_ascii_case(b"EXPIREAT"),
      (8, b'F') => {
         command.eq_ignore_ascii_case(b"FLUSHALL") || command.eq_ignore_ascii_case(b"FT.ALTER")
      }
      (8, b'J') => {
         command.eq_ignore_ascii_case(b"JSON.SET") || command.eq_ignore_ascii_case(b"JSON.DEL")
      }
      (8, b'R') => command.eq_ignore_ascii_case(b"RENAMENX"),
      (8, b'S') => command.eq_ignore_ascii_case(b"SETRANGE"),
      (9, b'F') => command.eq_ignore_ascii_case(b"FT.CREATE"),
      (9, b'P') => command.eq_ignore_ascii_case(b"PEXPIREAT"),
      (9, b'R') => command.eq_ignore_ascii_case(b"RPOPLPUSH"),
      (10, b'B') => command.eq_ignore_ascii_case(b"BRPOPLPUSH"),
      (10, b'J') => command.eq_ignore_ascii_case(b"JSON.CLEAR"),
      (10, b'S') => command.eq_ignore_ascii_case(b"SDIFFSTORE"),
      (10, b'X') => {
         command.eq_ignore_ascii_case(b"XREADGROUP") || command.eq_ignore_ascii_case(b"XAUTOCLAIM")
      }
      (10, b'Z') => command.eq_ignore_ascii_case(b"ZDIFFSTORE"),
      (11, b'F') => {
         command.eq_ignore_ascii_case(b"FT.ALIASADD")
            || command.eq_ignore_ascii_case(b"FT.ALIASDEL")
      }
      (11, b'I') => command.eq_ignore_ascii_case(b"INCRBYFLOAT"),
      (11, b'J') => {
         command.eq_ignore_ascii_case(b"JSON.FORGET")
            || command.eq_ignore_ascii_case(b"JSON.ARRPOP")
            || command.eq_ignore_ascii_case(b"JSON.TOGGLE")
      }
      (11, b'S') => {
         command.eq_ignore_ascii_case(b"SUNIONSTORE")
            || command.eq_ignore_ascii_case(b"SINTERSTORE")
      }
      (11, b'Z') => {
         command.eq_ignore_ascii_case(b"ZUNIONSTORE")
            || command.eq_ignore_ascii_case(b"ZINTERSTORE")
            || command.eq_ignore_ascii_case(b"ZRANGESTORE")
      }
      (12, b'F') => command.eq_ignore_ascii_case(b"FT.DROPINDEX"),
      (12, b'H') => command.eq_ignore_ascii_case(b"HINCRBYFLOAT"),
      (12, b'J') => command.eq_ignore_ascii_case(b"JSON.ARRTRIM"),
      (14, b'F') => command.eq_ignore_ascii_case(b"FT.ALIASUPDATE"),
      (14, b'G') => command.eq_ignore_ascii_case(b"GEOSEARCHSTORE"),
      (14, b'J') => {
         command.eq_ignore_ascii_case(b"JSON.NUMINCRBY")
            || command.eq_ignore_ascii_case(b"JSON.NUMMULTBY")
            || command.eq_ignore_ascii_case(b"JSON.STRAPPEND")
            || command.eq_ignore_ascii_case(b"JSON.ARRAPPEND")
            || command.eq_ignore_ascii_case(b"JSON.ARRINSERT")
      }
      _ => false,
   }
}

#[inline]
pub(crate) fn is_single_key(command: &[u8]) -> bool {
   let Some(&first) = command.first() else {
      return false;
   };
   match (command.len(), first.to_ascii_uppercase()) {
      (3, b'G') => command.eq_ignore_ascii_case(b"GET"),
      (3, b'S') => command.eq_ignore_ascii_case(b"SET"),
      (3, b'T') => command.eq_ignore_ascii_case(b"TTL"),
      (4, b'D') => command.eq_ignore_ascii_case(b"DECR"),
      (4, b'H') => {
         command.eq_ignore_ascii_case(b"HSET")
            || command.eq_ignore_ascii_case(b"HGET")
            || command.eq_ignore_ascii_case(b"HDEL")
            || command.eq_ignore_ascii_case(b"HLEN")
      }
      (4, b'I') => command.eq_ignore_ascii_case(b"INCR"),
      (4, b'L') => {
         command.eq_ignore_ascii_case(b"LPOP")
            || command.eq_ignore_ascii_case(b"LLEN")
            || command.eq_ignore_ascii_case(b"LSET")
            || command.eq_ignore_ascii_case(b"LREM")
            || command.eq_ignore_ascii_case(b"LPOS")
      }
      (4, b'P') => command.eq_ignore_ascii_case(b"PTTL"),
      (4, b'R') => command.eq_ignore_ascii_case(b"RPOP"),
      (4, b'S') => {
         command.eq_ignore_ascii_case(b"SADD")
            || command.eq_ignore_ascii_case(b"SREM")
            || command.eq_ignore_ascii_case(b"SPOP")
            || command.eq_ignore_ascii_case(b"SORT")
      }
      (4, b'T') => command.eq_ignore_ascii_case(b"TYPE"),
      (4, b'X') => {
         command.eq_ignore_ascii_case(b"XADD")
            || command.eq_ignore_ascii_case(b"XLEN")
            || command.eq_ignore_ascii_case(b"XDEL")
            || command.eq_ignore_ascii_case(b"XACK")
      }
      (4, b'Z') => command.eq_ignore_ascii_case(b"ZADD") || command.eq_ignore_ascii_case(b"ZREM"),
      (5, b'G') => command.eq_ignore_ascii_case(b"GETEX"),
      (5, b'H') => {
         command.eq_ignore_ascii_case(b"HMGET")
            || command.eq_ignore_ascii_case(b"HMSET")
            || command.eq_ignore_ascii_case(b"HKEYS")
            || command.eq_ignore_ascii_case(b"HVALS")
            || command.eq_ignore_ascii_case(b"HSCAN")
      }
      (5, b'L') => command.eq_ignore_ascii_case(b"LPUSH") || command.eq_ignore_ascii_case(b"LTRIM"),
      (5, b'P') => command.eq_ignore_ascii_case(b"PFADD"),
      (5, b'R') => command.eq_ignore_ascii_case(b"RPUSH"),
      (5, b'S') => {
         command.eq_ignore_ascii_case(b"SETNX")
            || command.eq_ignore_ascii_case(b"SETEX")
            || command.eq_ignore_ascii_case(b"SCARD")
            || command.eq_ignore_ascii_case(b"SSCAN")
      }
      (5, b'X') => command.eq_ignore_ascii_case(b"XTRIM"),
      (5, b'Z') => {
         command.eq_ignore_ascii_case(b"ZCARD")
            || command.eq_ignore_ascii_case(b"ZRANK")
            || command.eq_ignore_ascii_case(b"ZSCAN")
      }
      (6, b'A') => command.eq_ignore_ascii_case(b"APPEND"),
      (6, b'B') => command.eq_ignore_ascii_case(b"BITPOS"),
      (6, b'D') => command.eq_ignore_ascii_case(b"DECRBY"),
      (6, b'E') => command.eq_ignore_ascii_case(b"EXPIRE"),
      (6, b'G') => {
         command.eq_ignore_ascii_case(b"GETDEL")
            || command.eq_ignore_ascii_case(b"GETSET")
            || command.eq_ignore_ascii_case(b"GETBIT")
            || command.eq_ignore_ascii_case(b"GEOADD")
            || command.eq_ignore_ascii_case(b"GEOPOS")
      }
      (6, b'H') => command.eq_ignore_ascii_case(b"HSETNX"),
      (6, b'I') => command.eq_ignore_ascii_case(b"INCRBY"),
      (6, b'L') => {
         command.eq_ignore_ascii_case(b"LINDEX") || command.eq_ignore_ascii_case(b"LRANGE")
      }
      (6, b'P') => command.eq_ignore_ascii_case(b"PSETEX"),
      (6, b'S') => {
         command.eq_ignore_ascii_case(b"STRLEN")
            || command.eq_ignore_ascii_case(b"SUBSTR")
            || command.eq_ignore_ascii_case(b"SETBIT")
      }
      (6, b'X') => {
         command.eq_ignore_ascii_case(b"XRANGE") || command.eq_ignore_ascii_case(b"XCLAIM")
      }
      (6, b'Z') => {
         command.eq_ignore_ascii_case(b"ZSCORE")
            || command.eq_ignore_ascii_case(b"ZCOUNT")
            || command.eq_ignore_ascii_case(b"ZRANGE")
      }
      (7, b'G') => {
         command.eq_ignore_ascii_case(b"GEODIST") || command.eq_ignore_ascii_case(b"GEOHASH")
      }
      (7, b'H') => {
         command.eq_ignore_ascii_case(b"HGETALL")
            || command.eq_ignore_ascii_case(b"HEXISTS")
            || command.eq_ignore_ascii_case(b"HINCRBY")
      }
      (7, b'L') => command.eq_ignore_ascii_case(b"LINSERT"),
      (7, b'P') => {
         command.eq_ignore_ascii_case(b"PEXPIRE")
            || command.eq_ignore_ascii_case(b"PERSIST")
            || command.eq_ignore_ascii_case(b"PFCOUNT")
      }
      (7, b'Z') => {
         command.eq_ignore_ascii_case(b"ZMSCORE")
            || command.eq_ignore_ascii_case(b"ZINCRBY")
            || command.eq_ignore_ascii_case(b"ZPOPMIN")
            || command.eq_ignore_ascii_case(b"ZPOPMAX")
      }
      (8, b'B') => {
         command.eq_ignore_ascii_case(b"BITCOUNT") || command.eq_ignore_ascii_case(b"BITFIELD")
      }
      (8, b'E') => command.eq_ignore_ascii_case(b"EXPIREAT"),
      (8, b'G') => command.eq_ignore_ascii_case(b"GETRANGE"),
      (8, b'J') => {
         command.eq_ignore_ascii_case(b"JSON.SET")
            || command.eq_ignore_ascii_case(b"JSON.GET")
            || command.eq_ignore_ascii_case(b"JSON.DEL")
      }
      (8, b'S') => {
         command.eq_ignore_ascii_case(b"SETRANGE") || command.eq_ignore_ascii_case(b"SMEMBERS")
      }
      (8, b'X') => command.eq_ignore_ascii_case(b"XPENDING"),
      (8, b'Z') => command.eq_ignore_ascii_case(b"ZREVRANK"),
      (9, b'G') => command.eq_ignore_ascii_case(b"GEOSEARCH"),
      (9, b'J') => {
         command.eq_ignore_ascii_case(b"JSON.TYPE") || command.eq_ignore_ascii_case(b"JSON.RESP")
      }
      (9, b'P') => command.eq_ignore_ascii_case(b"PEXPIREAT"),
      (9, b'S') => command.eq_ignore_ascii_case(b"SISMEMBER"),
      (9, b'X') => command.eq_ignore_ascii_case(b"XREVRANGE"),
      (9, b'Z') => {
         command.eq_ignore_ascii_case(b"ZLEXCOUNT") || command.eq_ignore_ascii_case(b"ZREVRANGE")
      }
      (10, b'E') => command.eq_ignore_ascii_case(b"EXPIRETIME"),
      (10, b'H') => command.eq_ignore_ascii_case(b"HRANDFIELD"),
      (10, b'J') => command.eq_ignore_ascii_case(b"JSON.CLEAR"),
      (10, b'S') => command.eq_ignore_ascii_case(b"SMISMEMBER"),
      (10, b'X') => command.eq_ignore_ascii_case(b"XAUTOCLAIM"),
      (11, b'I') => command.eq_ignore_ascii_case(b"INCRBYFLOAT"),
      (11, b'J') => {
         command.eq_ignore_ascii_case(b"JSON.FORGET")
            || command.eq_ignore_ascii_case(b"JSON.STRLEN")
            || command.eq_ignore_ascii_case(b"JSON.ARRLEN")
            || command.eq_ignore_ascii_case(b"JSON.ARRPOP")
            || command.eq_ignore_ascii_case(b"JSON.OBJLEN")
            || command.eq_ignore_ascii_case(b"JSON.TOGGLE")
      }
      (11, b'P') => command.eq_ignore_ascii_case(b"PEXPIRETIME"),
      (11, b'S') => command.eq_ignore_ascii_case(b"SRANDMEMBER"),
      (11, b'Z') => {
         command.eq_ignore_ascii_case(b"ZRANGEBYLEX")
            || command.eq_ignore_ascii_case(b"ZRANDMEMBER")
      }
      (12, b'H') => command.eq_ignore_ascii_case(b"HINCRBYFLOAT"),
      (12, b'J') => {
         command.eq_ignore_ascii_case(b"JSON.ARRTRIM")
            || command.eq_ignore_ascii_case(b"JSON.OBJKEYS")
      }
      (13, b'J') => command.eq_ignore_ascii_case(b"JSON.ARRINDEX"),
      (13, b'Z') => command.eq_ignore_ascii_case(b"ZRANGEBYSCORE"),
      (14, b'J') => {
         command.eq_ignore_ascii_case(b"JSON.NUMINCRBY")
            || command.eq_ignore_ascii_case(b"JSON.NUMMULTBY")
            || command.eq_ignore_ascii_case(b"JSON.STRAPPEND")
            || command.eq_ignore_ascii_case(b"JSON.ARRAPPEND")
            || command.eq_ignore_ascii_case(b"JSON.ARRINSERT")
      }
      (16, b'Z') => command.eq_ignore_ascii_case(b"ZREVRANGEBYSCORE"),
      _ => false,
   }
}

#[cfg(test)]
mod tests {
   use super::*;
   use crate::cluster::{NodeInfo, NodeRole, SlotRange, Topology};

   fn config() -> ClusterConfig {
      let local_slot = hash_slot(b"local");
      let remote_slot = hash_slot(b"remote");
      ClusterConfig {
         enabled: true,
         local_id: "a".into(),
         listen_address: "127.0.0.1:18000".into(),
         peer_queue_capacity: 16,
         heartbeat_interval: std::time::Duration::from_secs(2),
         suspect_timeout: std::time::Duration::from_secs(6),
         pending_meet_timeout: crate::cluster::DEFAULT_PENDING_MEET_TIMEOUT,
         tombstone_window_limit: crate::cluster::DEFAULT_TOMBSTONE_WINDOW_LIMIT,
         tombstone_window: crate::cluster::DEFAULT_TOMBSTONE_WINDOW,
         failure_quorum: 2,
         min_replicas: 0,
         min_replicas_max_lag: std::time::Duration::from_secs(1),
         max_inbound_peers: 16,
         auth_token: None,
         replication_log_capacity: 16,
         is_replica: false,
         nodes_config_file: String::new(),
         topology: Topology::new(
            1,
            vec![
               NodeInfo {
                  id: "a".into(),
                  address: "a:8000".into(),
                  cluster_address: "a:18000".into(),
                  role: NodeRole::Primary,
                  replica_of: None,
                  epoch: 1,
                  slots: vec![SlotRange::new(local_slot, local_slot).unwrap()],
               },
               NodeInfo {
                  id: "b".into(),
                  address: "b:8000".into(),
                  cluster_address: "b:18000".into(),
                  role: NodeRole::Primary,
                  replica_of: None,
                  epoch: 1,
                  slots: vec![SlotRange::new(remote_slot, remote_slot).unwrap()],
               },
            ],
         ),
      }
   }

   #[test]
   fn routes_local_remote_and_cross_slot() {
      let config = config();
      assert_eq!(
         route_command(&config, b"GET", &[b"local"]),
         RouteDecision::Local
      );
      assert!(matches!(
         route_command(&config, b"GET", &[b"remote"]),
         RouteDecision::Moved { .. }
      ));
      assert!(matches!(
         route_command(&config, b"EXPIRE", &[b"remote", b"10"]),
         RouteDecision::Moved { .. }
      ));
      assert!(matches!(
         route_command(&config, b"ZRANGE", &[b"remote", b"0", b"-1"]),
         RouteDecision::Moved { .. }
      ));
      assert_eq!(
         route_command(&config, b"MGET", &[b"local", b"remote"]),
         RouteDecision::CrossSlot
      );
      assert_eq!(
         route_command(&config, b"MGET", &[b"a{same}", b"b{same}"]),
         RouteDecision::Unassigned(hash_slot(b"{same}"))
      );
   }

   #[test]
   fn classifies_replica_write_commands_without_marking_reads() {
      let writes = [
         "SET",
         "SETNX",
         "SETEX",
         "PSETEX",
         "GETDEL",
         "GETSET",
         "GETEX",
         "MSET",
         "MSETNX",
         "INCR",
         "DECR",
         "INCRBY",
         "DECRBY",
         "INCRBYFLOAT",
         "APPEND",
         "SETRANGE",
         "DEL",
         "UNLINK",
         "EXPIRE",
         "PEXPIRE",
         "PEXPIREAT",
         "EXPIREAT",
         "PERSIST",
         "RENAME",
         "RENAMENX",
         "COPY",
         "HSET",
         "HSETNX",
         "HMSET",
         "HDEL",
         "HINCRBY",
         "HINCRBYFLOAT",
         "LPUSH",
         "RPUSH",
         "LPOP",
         "RPOP",
         "LSET",
         "LTRIM",
         "LREM",
         "LINSERT",
         "LMOVE",
         "RPOPLPUSH",
         "BLPOP",
         "BRPOP",
         "BLMOVE",
         "BRPOPLPUSH",
         "BLMOVEM",
         "SADD",
         "SREM",
         "SPOP",
         "SMOVE",
         "SUNIONSTORE",
         "SINTERSTORE",
         "SDIFFSTORE",
         "ZADD",
         "ZREM",
         "ZINCRBY",
         "ZRANGESTORE",
         "ZPOPMIN",
         "ZPOPMAX",
         "BZPOPMIN",
         "BZPOPMAX",
         "ZUNIONSTORE",
         "ZINTERSTORE",
         "ZDIFFSTORE",
         "SETBIT",
         "BITOP",
         "BITFIELD",
         "PFADD",
         "PFMERGE",
         "JSON.SET",
         "JSON.DEL",
         "JSON.FORGET",
         "JSON.NUMINCRBY",
         "JSON.NUMMULTBY",
         "JSON.STRAPPEND",
         "JSON.ARRAPPEND",
         "JSON.ARRINSERT",
         "JSON.ARRPOP",
         "JSON.ARRTRIM",
         "JSON.TOGGLE",
         "JSON.CLEAR",
         "GEOADD",
         "GEOSEARCHSTORE",
         "XADD",
         "XTRIM",
         "XDEL",
         "XGROUP",
         "XACK",
         "XREADGROUP",
         "XCLAIM",
         "XAUTOCLAIM",
         "FLUSH",
         "FLUSHDB",
         "FLUSHALL",
         "SORT",
         "FT.CREATE",
         "FT.DROPINDEX",
         "FT.ALTER",
         "FT.ALIASADD",
         "FT.ALIASUPDATE",
         "FT.ALIASDEL",
         "EVAL",
         "EVALSHA",
      ];
      for cmd in writes {
         assert!(
            is_write_command(cmd.as_bytes()),
            "{cmd} must be classified as write"
         );
         assert!(
            is_write_command(cmd.to_ascii_lowercase().as_bytes()),
            "lowercase {cmd}"
         );
      }
      let reads = [
         "GET",
         "MGET",
         "STRLEN",
         "GETRANGE",
         "SUBSTR",
         "LCS",
         "EXISTS",
         "TTL",
         "PTTL",
         "EXPIRETIME",
         "PEXPIRETIME",
         "KEYS",
         "SCAN",
         "TOUCH",
         "RANDOMKEY",
         "HGET",
         "HMGET",
         "HGETALL",
         "HEXISTS",
         "HLEN",
         "HKEYS",
         "HVALS",
         "HRANDFIELD",
         "HSCAN",
         "LLEN",
         "LINDEX",
         "LRANGE",
         "LPOS",
         "SISMEMBER",
         "SMISMEMBER",
         "SMEMBERS",
         "SCARD",
         "SRANDMEMBER",
         "SUNION",
         "SINTER",
         "SDIFF",
         "SINTERCARD",
         "SSCAN",
         "ZSCORE",
         "ZMSCORE",
         "ZRANK",
         "ZREVRANK",
         "ZCARD",
         "ZCOUNT",
         "ZLEXCOUNT",
         "ZRANGE",
         "ZREVRANGE",
         "ZRANGEBYSCORE",
         "ZREVRANGEBYSCORE",
         "ZRANGEBYLEX",
         "ZUNION",
         "ZINTER",
         "ZDIFF",
         "ZRANDMEMBER",
         "ZSCAN",
         "GETBIT",
         "BITCOUNT",
         "BITPOS",
         "PFCOUNT",
         "JSON.GET",
         "JSON.TYPE",
         "JSON.STRLEN",
         "JSON.ARRINDEX",
         "JSON.ARRLEN",
         "JSON.OBJKEYS",
         "JSON.OBJLEN",
         "JSON.MGET",
         "JSON.RESP",
         "GEOPOS",
         "GEODIST",
         "GEOHASH",
         "GEOSEARCH",
         "XLEN",
         "XRANGE",
         "XREVRANGE",
         "XREAD",
         "XINFO",
         "XPENDING",
         "INFO",
         "PING",
         "PUBLISH",
         "FT.SEARCH",
         "FT.INFO",
         "FT.AGGREGATE",
         "FT.CURSOR",
      ];
      for cmd in reads {
         assert!(
            !is_write_command(cmd.as_bytes()),
            "{cmd} must NOT be marked write"
         );
      }
   }
}
