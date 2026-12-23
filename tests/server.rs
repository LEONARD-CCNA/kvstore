//! Drives the real program over TCP, and kills it without warning.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;

struct Server {
    child: Child,
    addr: String,
}

impl Server {
    fn start(dir: &Path) -> Server {
        let mut child =
            Command::new(env!("CARGO_BIN_EXE_kvstore")).args(["serve", "--listen", "127.0.0.1:0", "--dir"]).arg(dir).stdout(Stdio::piped()).spawn().unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.as_mut().unwrap()).read_line(&mut line).unwrap();
        let addr = line.trim().rsplit(' ').next().unwrap().to_string();
        Server { child, addr }
    }
    fn connect(&self) -> Client {
        Client(BufReader::new(TcpStream::connect(&self.addr).unwrap()))
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill(); // SIGKILL: no chance to tidy up
        let _ = self.child.wait();
    }
}

struct Client(BufReader<TcpStream>);

impl Client {
    fn send(&mut self, args: &[&str]) -> std::io::Result<()> {
        let mut out = format!("*{}\r\n", args.len());
        for a in args {
            out += &format!("${}\r\n{a}\r\n", a.len());
        }
        self.0.get_mut().write_all(out.as_bytes())
    }
    /// A reply, written the way redis-cli would show it. `None` when the server has gone.
    fn reply(&mut self) -> Option<String> {
        let mut line = String::new();
        if self.0.read_line(&mut line).ok()? == 0 {
            return None;
        }
        let line = line.trim_end();
        let (kind, rest) = line.split_at(1);
        Some(match kind {
            "$" if rest == "-1" => "nil".into(),
            "$" => {
                let mut b = vec![0; rest.parse::<usize>().unwrap() + 2];
                self.0.read_exact(&mut b).ok()?;
                b.truncate(b.len() - 2);
                String::from_utf8(b).unwrap()
            }
            "*" => (0..rest.parse().unwrap()).map(|_| self.reply().unwrap()).collect::<Vec<_>>().join(","),
            _ => rest.into(),
        })
    }
    fn ask(&mut self, words: &str) -> String {
        self.send(&words.split(' ').collect::<Vec<_>>()).unwrap();
        self.reply().unwrap()
    }
}

fn temp(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("kvstore-server-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

#[test]
fn commands() {
    let dir = temp("commands");
    let s = Server::start(&dir);
    let mut c = s.connect();
    for (ask, want) in [
        ("PING", "PONG"),
        ("ping hi", "hi"),
        ("GET a", "nil"),
        ("SET a 1", "OK"),
        ("get a", "1"),
        ("SET a 2 NX", "nil"),
        ("SET a 2 XX", "OK"),
        ("SETNX a 3", "0"),
        ("INCR a", "3"),
        ("DECRBY a 10", "-7"),
        ("INCRBY a x", "ERR value is not an integer or out of range"),
        ("SET big 9223372036854775807", "OK"),
        ("INCR big", "ERR increment or decrement would overflow"),
        ("GET big", "9223372036854775807"),
        ("SET name Achieng", "OK"),
        ("INCR name", "ERR value is not an integer or out of range"),
        ("APPEND name !", "8"),
        ("STRLEN name", "8"),
        ("MGET a none name", "-7,nil,Achieng!"),
        ("EXISTS a a none", "2"),
        ("KEYS *a*", "a,name"),
        ("DBSIZE", "3"),
        ("TTL a", "-1"),
        ("TTL none", "-2"),
        ("EXPIRE a 100", "1"),
        ("TTL a", "100"),
        ("PERSIST a", "1"),
        ("PERSIST a", "0"),
        ("TTL a", "-1"),
        ("SET a 5 EX 0", "ERR invalid expire time in 'set' command"),
        ("SET a 5 EX", "ERR syntax error"),
        ("SET a 5 NX XX", "ERR syntax error"),
        ("EXPIRE a 0", "1"),
        ("GET a", "nil"),
        ("DEL big name none", "2"),
        ("GET", "ERR wrong arguments for 'get'"),
        ("FLY", "ERR unknown command 'FLY'"),
    ] {
        assert_eq!(c.ask(ask), want, "{ask}");
    }
    let mut plain = s.connect();
    plain.0.get_mut().write_all(b"SET typed yes\r\nGET typed\r\nQUIT\r\n").unwrap();
    assert_eq!((plain.reply(), plain.reply(), plain.reply(), plain.reply()), (Some("OK".into()), Some("yes".into()), Some("OK".into()), None));
    let mut rude = s.connect();
    rude.0.get_mut().write_all(b"*1\r\nnonsense\r\n").unwrap();
    assert!(rude.reply().unwrap().starts_with("ERR Protocol error"));
    assert_eq!(rude.reply(), None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn many_commands_in_one_go() {
    let dir = temp("pipeline");
    let s = Server::start(&dir);
    let mut c = s.connect();
    for _ in 0..5000 {
        c.send(&["INCR", "n"]).unwrap();
    }
    for i in 1..=5000 {
        assert_eq!(c.reply(), Some(i.to_string()));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Kills the server in the middle of heavy writing, five times over. Whatever it said OK to must still be there.
#[test]
fn nothing_acknowledged_is_lost_when_killed() {
    let dir = temp("kill");
    let mut acknowledged = [0u32; 4];
    for round in 0..5 {
        let s = Server::start(&dir);
        let writers: Vec<_> = (0..4)
            .map(|w| {
                let (mut c, from) = (s.connect(), acknowledged[w]);
                thread::spawn(move || {
                    let mut n = from;
                    loop {
                        let next = (n + 1).to_string();
                        if c.send(&["SET", &format!("w{w}"), &next]).is_err() || c.reply().as_deref() != Some("OK") {
                            return n;
                        }
                        n += 1;
                    }
                })
            })
            .collect();
        thread::sleep(std::time::Duration::from_millis(120 + 37 * round));
        drop(s);
        for (w, t) in writers.into_iter().enumerate() {
            acknowledged[w] = t.join().unwrap();
        }
        let s = Server::start(&dir);
        let mut c = s.connect();
        for (w, n) in acknowledged.iter_mut().enumerate() {
            let kept: u32 = c.ask(&format!("GET w{w}")).parse().unwrap();
            // One more than acknowledged is fine: written, but killed before saying so.
            assert!(kept == *n || kept == *n + 1, "writer {w}: told {n}, kept {kept}");
            *n = kept;
        }
    }
    assert!(acknowledged.iter().all(|n| *n > 50), "{acknowledged:?}");
    let _ = std::fs::remove_dir_all(&dir);
}
