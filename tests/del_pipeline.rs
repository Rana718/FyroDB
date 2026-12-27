//! `DEL` commands that arrive together run as a batch, with the replies of single ones.

mod wire;

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::time::Duration;
use wire::{command, conn, read_reply, spawn_server};

struct Client(TcpStream, BufReader<TcpStream>);

impl Client {
   fn new(port: u16) -> Self {
      let (s, r) = conn(port);
      Self(s, r)
   }

   fn all(&mut self, commands: &[Vec<&[u8]>]) -> Vec<String> {
      let wire: Vec<u8> = commands.iter().flat_map(|parts| command(parts)).collect();
      self.0.write_all(&wire).unwrap();
      self.replies(commands.len())
   }

   fn replies(&mut self, count: usize) -> Vec<String> {
      let reply = |_| {
         String::from_utf8_lossy(&read_reply(&mut self.1))
            .trim()
            .to_owned()
      };
      (0..count).map(reply).collect()
   }

   fn ask(&mut self, commands: &[&str]) -> Vec<String> {
      let parts: Vec<Vec<&[u8]>> = commands
         .iter()
         .map(|command| command.split(' ').map(str::as_bytes).collect())
         .collect();
      self.all(&parts)
   }
}

#[test]
fn every_delete_of_a_batch_gets_its_own_reply() {
   let mut c = Client::new(spawn_server(usize::MAX));
   c.ask(&[
      "SET a 1",
      "SET b 2",
      "HSET h f v",
      "RPUSH l x",
      "SET gone 1 PX 1",
      "SET z 1",
   ]);
   std::thread::sleep(Duration::from_millis(20));
   let replies = c.ask(&[
      "DEL a", "del a", "DEL no", "DEL h", "DEL h", "DEL l", "DEL gone", "DEL b", "DEL z", "GET z",
      "DBSIZE",
   ]);
   let expected = [
      ":1", ":0", ":0", ":1", ":0", ":1", ":0", ":1", ":1", "$-1", ":0",
   ];
   assert_eq!(replies, expected);

   let binary: &[u8] = b"\xff\0\r\n";
   let long = vec![b'k'; 5_000];
   let batch: Vec<Vec<&[u8]>> = vec![
      vec![b"SET", binary, b"v"],
      vec![b"SET", &long, b"v"],
      vec![b"DEL", binary],
      vec![b"DEL", b""],
      vec![b"DEL", &long],
      vec![b"DEL", &long, binary],
      vec![b"DEL"],
      vec![b"DEL", binary],
   ];
   let replies = c.all(&batch);
   assert_eq!(replies[..6], ["+OK", "+OK", ":1", ":0", ":1", ":0"]);
   assert!(replies[6].starts_with("-ERR wrong number"));
   assert_eq!(replies[7], ":0");
}

#[test]
fn mixed_pipelines_match_a_model_however_the_bytes_are_cut() {
   let mut c = Client::new(spawn_server(usize::MAX));
   let mut model: HashMap<u64, bool> = HashMap::new();
   let mut seed = 7_u64;
   let mut random = |below: u64| {
      seed ^= seed << 13;
      seed ^= seed >> 7;
      seed ^= seed << 17;
      seed % below
   };
   for round in 0..400 {
      let (mut wire, mut expected) = (Vec::new(), Vec::new());
      for _ in 0..1 + random(300) {
         let id = random(500);
         let key = format!("key:{id}");
         // Runs of deletes, with a few strings and collections made in between.
         match random(10) {
            0 | 1 if !model.contains_key(&id) => {
               wire.extend(command(&[b"RPUSH", key.as_bytes(), b"x"]));
               model.insert(id, false);
               expected.push(":1");
            }
            0..3 => {
               wire.extend(command(&[b"SET", key.as_bytes(), b"value"]));
               model.insert(id, true);
               expected.push("+OK");
            }
            _ => {
               wire.extend(command(&[b"DEL", key.as_bytes()]));
               let there = model.remove(&id).is_some();
               expected.push(if there { ":1" } else { ":0" });
            }
         }
      }
      let mut rest = &wire[..];
      while !rest.is_empty() {
         let most = if round % 4 == 0 { 40 } else { 1 << 16 };
         let (now, later) = rest.split_at(rest.len().min(1 + random(most) as usize));
         c.0.write_all(now).unwrap();
         rest = later;
      }
      assert_eq!(c.replies(expected.len()), expected, "round {round}");
      assert_eq!(c.ask(&["DBSIZE"]), [format!(":{}", model.len())]);
   }
}

#[test]
fn a_batch_breaks_watches_and_keeps_transactions_and_resp3() {
   let port = spawn_server(usize::MAX);
   let (mut c, mut other) = (Client::new(port), Client::new(port));
   c.ask(&["SET w 1", "SET x 1", "WATCH w"]);
   assert_eq!(other.ask(&["DEL no", "DEL w", "DEL x"]), [":0", ":1", ":1"]);
   assert_eq!(c.ask(&["MULTI", "SET y 1", "EXEC"])[2], "*-1");

   c.ask(&["SET a 1"]);
   let replies = c.ask(&["MULTI", "DEL a", "DEL a", "EXEC", "DEL a"]);
   assert_eq!(replies[..3], ["+OK", "+QUEUED", "+QUEUED"]);
   assert_eq!(replies[3], "*2\r\n:1\r\n:0");
   assert_eq!(replies[4], ":0");

   // Past the map that `HELLO` answers with.
   c.0.write_all(&command(&[b"HELLO", b"3"])).unwrap();
   c.0.write_all(&command(&[b"SET", b"a", b"1"])).unwrap();
   let mut line = String::new();
   while line != "+OK\r\n" {
      line.clear();
      c.1.read_line(&mut line).unwrap();
   }
   assert_eq!(c.ask(&["DEL a", "DEL a", "DEL no"]), [":1", ":0", ":0"]);
}

#[test]
fn racing_batches_delete_each_value_once() {
   let port = spawn_server(usize::MAX);
   let count = |command: &'static str| {
      std::thread::spawn(move || {
         let mut c = Client::new(port);
         let commands: Vec<String> = (0..100)
            .map(|i| {
               format!(
                  "{command} r:{}{}",
                  i % 20,
                  if command == "SETNX" { " v" } else { "" }
               )
            })
            .collect();
         let commands: Vec<&str> = commands.iter().map(String::as_str).collect();
         let ones = |_| {
            c.ask(&commands)
               .iter()
               .filter(|reply| *reply == ":1")
               .count()
         };
         (0..300).map(ones).sum::<usize>()
      })
   };
   let made = [count("SETNX"), count("SETNX")];
   let deleted = [count("DEL"), count("DEL"), count("DEL")];
   let [made, deleted] = [
      made.into_iter().map(|t| t.join().unwrap()).sum::<usize>(),
      deleted.into_iter().map(|t| t.join().unwrap()).sum(),
   ];
   let left = Client::new(port).ask(&["DBSIZE"]).remove(0);
   assert_eq!(left, format!(":{}", made - deleted));
   assert!(deleted > 100);
}
