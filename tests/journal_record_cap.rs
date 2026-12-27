//! The journal reader never allocates for a record it will not accept.

mod counting_alloc;

use counting_alloc::measured;
use fyro_db::cluster::ReplicationCoordinator;

fn journal_with_tail(name: &str, tail: &[u8]) -> String {
   let path = std::env::temp_dir().join(format!("fyrodb-{name}-{}.journal", std::process::id()));
   let mut bytes = b"FLRJ\x02".to_vec();
   bytes.extend_from_slice(&[9; 16]);
   bytes.extend_from_slice(tail);
   std::fs::write(&path, bytes).unwrap();
   path.to_str().unwrap().to_owned()
}

fn open_measured(path: &str) -> (std::io::Result<()>, usize) {
   let coordinator = ReplicationCoordinator::new(16);
   measured(|| coordinator.open_journal(path, [9; 16]))
}

#[test]
fn a_record_declaring_a_huge_size_is_rejected_without_allocating_it() {
   for declared in [u32::MAX, 1 << 30, 64 << 20, 20 << 20] {
      let path = journal_with_tail("huge", &declared.to_le_bytes());
      let (result, bytes) = open_measured(&path);
      let error = result.unwrap_err();
      assert_eq!(error.kind(), std::io::ErrorKind::InvalidData, "{declared}");
      assert!(
         bytes < 1 << 20,
         "declared {declared}: allocated {bytes} bytes"
      );
      let _ = std::fs::remove_file(&path);
   }
}

#[test]
fn a_torn_record_declaring_a_big_size_fails_open_and_allocates_only_what_is_present() {
   let mut tail = (15u32 << 20).to_le_bytes().to_vec();
   tail.extend_from_slice(&[0; 100]);
   let path = journal_with_tail("torn", &tail);
   let (result, bytes) = open_measured(&path);
   let error = result.unwrap_err();
   assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
   assert!(bytes < 1 << 20, "allocated {bytes} bytes for 100 present");
   assert_eq!(
      std::fs::metadata(&path).unwrap().len(),
      21 + 4 + 100,
      "torn tail left in place"
   );
   let _ = std::fs::remove_file(&path);
}
