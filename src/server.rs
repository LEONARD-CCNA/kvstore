//! Commands, and the TCP server that takes them.

use std::io::{self, BufReader, BufWriter, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use crate::db::{Db, When};
use crate::resp::{Reply, read_command};

const MAX_CLIENTS: usize = 1000;

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

fn int(b: &[u8]) -> Result<i64, String> {
    std::str::from_utf8(b).ok().and_then(|s| s.parse().ok()).ok_or_else(|| "ERR value is not an integer or out of range".into())
}

/// Redis patterns: `*` for anything, `?` for one byte, `[a-c]` and `[^a]` for sets, and
/// `\` to take the next byte as it is.
pub fn matches(mut p: &[u8], mut s: &[u8]) -> bool {
    // Where to go back to when a guess about how much `*` covers turns out wrong.
    let mut retry: Option<(&[u8], &[u8])> = None;
    loop {
        let step = match (p.first(), s.first()) {
            (Some(b'*'), _) => {
                p = &p[1..];
                retry = Some((p, s));
                continue;
            }
            (None, None) => return true,
            (Some(b'?'), Some(_)) => Some(1),
            (Some(b'['), Some(c)) => set(p, *c),
            (Some(b'\\'), Some(c)) if p.len() > 1 => (p[1] == *c).then_some(2),
            (Some(x), Some(c)) => (x == c).then_some(1),
            _ => None,
        };
        match (step, retry) {
            (Some(n), _) => (p, s) = (&p[n..], &s[1..]),
            (None, Some((rp, rs))) if !rs.is_empty() => {
                retry = Some((rp, &rs[1..]));
                (p, s) = (rp, &rs[1..]);
            }
            _ => return false,
        }
    }
}

/// Matches one byte against the `[...]` at the start of `p`, giving its length on success.
fn set(p: &[u8], c: u8) -> Option<usize> {
    let (mut i, mut hit) = (1, false);
    let not = p.get(1) == Some(&b'^');
    if not {
        i += 1;
    }
    while *p.get(i)? != b']' {
        if p[i] == b'\\' {
            i += 1;
        }
        let from = *p.get(i)?;
        if p.get(i + 1) == Some(&b'-') && p.get(i + 2).is_some_and(|b| *b != b']') {
            hit |= (from.min(p[i + 2])..=from.max(p[i + 2])).contains(&c);
            i += 3;
        } else {
            hit |= from == c;
            i += 1;
        }
    }
    (hit != not).then_some(i + 1)
}

/// Runs one command.
pub fn run(db: &Db, args: &[Vec<u8>]) -> Reply {
    match command(db, args) {
        Ok(Ok(r)) => r,
        Ok(Err(msg)) => Reply::Error(msg),
        Err(e) => Reply::Error(format!("ERR {e}")),
    }
}

/// The outer error is trouble with the disk, the inner one a mistake in the command.
fn command(db: &Db, args: &[Vec<u8>]) -> io::Result<Result<Reply, String>> {
    let name = text(&args[0]).to_ascii_uppercase();
    let a = &args[1..];
    macro_rules! ok {
        ($e:expr) => {
            match $e {
                Ok(v) => v,
                Err(msg) => return Ok(Err(msg)),
            }
        };
    }
    let count = |yes: usize| Reply::Int(yes as i64);
    let reply = match (name.as_str(), a.len()) {
        ("PING", 0) => Reply::Simple("PONG"),
        ("PING" | "ECHO", 1) => Reply::Bulk(a[0].clone()),
        ("GET", 1) => db.get(&a[0])?.map_or(Reply::Nil, Reply::Bulk),
        ("SET", 2..) => {
            let (ttl, when) = ok!(set_options(&a[2..]));
            if db.set(&a[0], &a[1], ttl, when)? { Reply::Ok } else { Reply::Nil }
        }
        ("SETNX", 2) => count(db.set(&a[0], &a[1], None, When::Missing)?.into()),
        ("MGET", 1..) => {
            let mut out = Vec::with_capacity(a.len());
            for k in a {
                out.push(db.get(k)?.map_or(Reply::Nil, Reply::Bulk));
            }
            Reply::List(out)
        }
        ("DEL" | "UNLINK", 1..) => {
            let mut n = 0;
            for k in a {
                n += usize::from(db.delete(k)?);
            }
            count(n)
        }
        ("EXISTS", 1..) => count(a.iter().filter(|k| db.contains(k)).count()),
        ("STRLEN", 1) => count(db.get(&a[0])?.map_or(0, |v| v.len())),
        ("APPEND", 2) => {
            let new = db.update(&a[0], |old| Ok::<_, String>([old.unwrap_or_default(), &a[1]].concat()))?;
            count(ok!(new).len())
        }
        ("INCR" | "DECR", 1) | ("INCRBY" | "DECRBY", 2) => {
            let by = if a.len() == 2 { ok!(int(&a[1])) } else { 1 };
            let new = db.update(&a[0], |old| {
                let n = old.map_or(Ok(0), int)?;
                let sum = if name.starts_with("INCR") { n.checked_add(by) } else { n.checked_sub(by) };
                sum.map(|n| n.to_string().into_bytes()).ok_or_else(|| "ERR increment or decrement would overflow".to_string())
            })?;
            Reply::Int(ok!(int(&ok!(new))))
        }
        ("EXPIRE" | "PEXPIRE", 2) => {
            let t = ok!(int(&a[1]));
            let ms = if name == "EXPIRE" { t.saturating_mul(1000) } else { t };
            // A time that has already passed deletes the key.
            count(if ms <= 0 { db.delete(&a[0])? } else { db.expire(&a[0], Some(ms as u64))? }.into())
        }
        ("PERSIST", 1) => count((matches!(db.ttl(&a[0]), Some(Some(_))) && db.expire(&a[0], None)?).into()),
        ("TTL" | "PTTL", 1) => Reply::Int(match db.ttl(&a[0]) {
            None => -2,
            Some(None) => -1,
            Some(Some(ms)) if name == "TTL" => ms.div_ceil(1000) as i64,
            Some(Some(ms)) => ms as i64,
        }),
        ("KEYS", 1) => Reply::List(db.keys(|k| matches(&a[0], k)).into_iter().map(Reply::Bulk).collect()),
        ("DBSIZE", 0) => count(db.keys(|_| true).len()),
        ("COMPACT", 0) => count(db.compact()? as usize),
        ("INFO", _) => {
            let s = db.stats();
            Reply::Bulk(
                format!(
                    "# kvstore\r\nversion:{}\r\nkeys:{}\r\nsegments:{}\r\ntotal_bytes:{}\r\nlive_bytes:{}\r\nrecovered_bytes:{}\r\n",
                    env!("CARGO_PKG_VERSION"),
                    s.keys,
                    s.segments,
                    s.total_bytes,
                    s.live_bytes,
                    s.recovered_bytes
                )
                .into_bytes(),
            )
        }
        // redis-cli and redis-benchmark ask these when they connect.
        ("COMMAND" | "CONFIG", _) => Reply::List(vec![]),
        ("SELECT", 1) if a[0] == b"0" => Reply::Ok,
        (
            "PING" | "ECHO" | "GET" | "SET" | "SETNX" | "MGET" | "DEL" | "UNLINK" | "EXISTS" | "STRLEN" | "APPEND" | "INCR" | "DECR" | "INCRBY" | "DECRBY"
            | "EXPIRE" | "PEXPIRE" | "PERSIST" | "TTL" | "PTTL" | "KEYS" | "DBSIZE" | "COMPACT" | "SELECT",
            _,
        ) => return Ok(Err(format!("ERR wrong arguments for '{}'", name.to_lowercase()))),
        _ => return Ok(Err(format!("ERR unknown command '{}'", name.chars().take(64).collect::<String>()))),
    };
    Ok(Ok(reply))
}

fn set_options(mut a: &[Vec<u8>]) -> Result<(Option<u64>, When), String> {
    let syntax = || "ERR syntax error".to_string();
    let (mut ttl, mut when) = (None, When::Any);
    while let Some((opt, rest)) = a.split_first() {
        a = rest;
        match text(opt).to_ascii_uppercase().as_str() {
            "NX" if when == When::Any => when = When::Missing,
            "XX" if when == When::Any => when = When::Present,
            unit @ ("EX" | "PX") if ttl.is_none() => {
                let (n, rest) = a.split_first().ok_or_else(syntax)?;
                a = rest;
                let ms = int(n)?.checked_mul(if unit == "EX" { 1000 } else { 1 });
                ttl = Some(ms.filter(|t| *t > 0).ok_or("ERR invalid expire time in 'set' command")? as u64);
            }
            _ => return Err(syntax()),
        }
    }
    Ok((ttl, when))
}

/// Takes connections for ever, each on a thread of its own.
pub fn serve(listener: &TcpListener, db: &Arc<Db>) -> io::Result<()> {
    let clients = Arc::new(AtomicUsize::new(0));
    for stream in listener.incoming() {
        let stream = match stream {
            Ok(s) => s,
            Err(_) => {
                thread::sleep(Duration::from_millis(50)); // most likely out of file handles
                continue;
            }
        };
        let (db, clients) = (db.clone(), clients.clone());
        if clients.fetch_add(1, Ordering::Relaxed) >= MAX_CLIENTS {
            clients.fetch_sub(1, Ordering::Relaxed);
            let _ = Reply::Error("ERR too many clients".into()).write(&mut &stream);
            continue;
        }
        thread::spawn(move || {
            let _ = talk(&stream, &db);
            clients.fetch_sub(1, Ordering::Relaxed);
        });
    }
    Ok(())
}

fn talk(stream: &TcpStream, db: &Db) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let mut input = BufReader::with_capacity(16 * 1024, stream);
    let mut output = BufWriter::with_capacity(16 * 1024, stream);
    loop {
        let args = match read_command(&mut input) {
            Ok(Some(args)) => args,
            Ok(None) => return Ok(()),
            Err(e) => {
                // After a malformed command there's no telling where the next one starts.
                let _ = Reply::Error(format!("ERR Protocol error: {e}")).write(&mut output);
                return output.flush();
            }
        };
        if args[0].eq_ignore_ascii_case(b"QUIT") {
            Reply::Ok.write(&mut output)?;
            return output.flush();
        }
        run(db, &args).write(&mut output)?;
        // Clients may send many commands without waiting. Answer them in one go.
        if input.buffer().is_empty() {
            output.flush()?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::matches;

    #[test]
    fn patterns() {
        for (p, s, want) in [
            ("*", "", true),
            ("user:*", "user:1", true),
            ("user:*", "use", false),
            ("*:1", "user:1", true),
            ("a*b*c", "aXbXbXc", true),
            ("a*b*c", "aXbX", false),
            ("h?llo", "hello", true),
            ("h?llo", "hllo", false),
            ("h[ae]llo", "hallo", true),
            ("h[ae]llo", "hillo", false),
            ("h[^e]llo", "hello", false),
            ("h[^e]llo", "hallo", true),
            ("k[0-9]", "k7", true),
            ("k[9-0]", "k7", true),
            ("k[0-9]", "kx", false),
            (r"a\*b", "a*b", true),
            (r"a\*b", "axb", false),
            ("[", "[", false),
            ("", "", true),
            ("", "a", false),
            ("a", "", false),
        ] {
            assert_eq!(matches(p.as_bytes(), s.as_bytes()), want, "{p} on {s}");
        }
        // Patterns like this take for ever in a matcher that tries every combination.
        assert!(!matches("a*".repeat(40).as_bytes(), "a".repeat(39).as_bytes()));
        assert!(!matches(("*a".repeat(30) + "b").as_bytes(), "a".repeat(20000).as_bytes()));
    }
}
