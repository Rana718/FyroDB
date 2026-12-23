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
}
