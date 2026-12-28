use crate::storage::{
   store::Store,
   value::{FyroDB, HashInner, ListInner, SetInner, SmallStr, StoreValue, now_ms},
};
use foldhash::HashMap;
use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::os::unix::io::AsRawFd;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

mod ext;
mod format;
mod index;
mod load;
mod meta;
mod save;
mod stream;

use ext::*;
use format::*;
use index::*;
pub use index::{apply_indexes, encode_indexes};
pub use load::{decode_single_value, load, load_strict, restore, salvage};
pub use meta::*;
pub(crate) use save::write_single_value;
pub use save::{
   background_save_loop, encode_single_value, encode_string_value, last_save, last_save_failed,
   note_save_result, save, save_copy,
};
use stream::*;

#[cfg(test)]
mod cluster_metadata_tests {
   use super::*;

   #[test]
   fn cluster_metadata_round_trip_is_strict() {
      let path = std::env::temp_dir().join(format!("fyrodb-cluster-meta-{}", std::process::id()));

      let path = path.to_str().unwrap();
      save_cluster_metadata(path, "node-a", 42).unwrap();
      assert_eq!(
         load_cluster_metadata(path).unwrap(),
         Some(("node-a".into(), 42))
      );
      let _ = std::fs::remove_file(path);
   }

   #[test]
   fn damaged_metadata_is_noticed_and_older_files_are_read() {
      let path = std::env::temp_dir().join(format!("fyrodb-damaged-meta-{}", std::process::id()));
      let path = path.to_str().unwrap();
      let position = LogPosition {
         rdb: [3; 12],
         identity: [4; 16],
         offset: 5,
      };
      type Kind = (fn(&str), fn(&str) -> bool, bool);
      let kinds: [Kind; 3] = [
         (
            |path| save_cluster_metadata(path, "node-a", 42).unwrap(),
            |path| matches!(load_cluster_metadata(path), Ok(Some((id, 42))) if id == "node-a"),
            true,
         ),
         (
            |path| save_replication_metadata(path, 7, 121).unwrap(),
            |path| matches!(load_replication_metadata(path), Ok(Some((7, 121)))),
            true,
         ),
         (
            |path| {
               let position = LogPosition {
                  rdb: [3; 12],
                  identity: [4; 16],
                  offset: 5,
               };
               save_log_positions(path, &[position, position]).unwrap();
            },
            |path| load_log_positions(path).len() == 2,
            false,
         ),
      ];
      for (save, is_read, has_older) in kinds {
         save(path);
         assert!(is_read(path));
         let whole = fs::read(path).unwrap();
         for bit in 0..whole.len() * 8 {
            let mut damaged = whole.clone();
            damaged[bit / 8] ^= 1 << (bit % 8);
            fs::write(path, &damaged).unwrap();
            assert!(!is_read(path), "bit {bit}");
         }
         fs::write(path, &whole[..whole.len() - 4]).unwrap();
         assert_eq!(is_read(path), has_older);
      }
      save_log_positions(path, &[position]).unwrap();
      assert_eq!(load_log_positions(path), [position]);
      let _ = fs::remove_file(path);
   }
}
