//! The Redis protocol (RESP2): reading commands and writing replies.

use std::io::{self, BufRead, Read, Write};

/// Most words in one command, and most bytes in all of them.
const MAX_ARGS: usize = 1024 * 1024;
const MAX_COMMAND: usize = 80 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub enum Reply {
    Ok,
    Simple(&'static str),
    Error(String),
    Int(i64),
    Bulk(Vec<u8>),
    Nil,
    List(Vec<Reply>),
}

impl Reply {
    pub fn write(&self, w: &mut impl Write) -> io::Result<()> {
        match self {
            Reply::Ok => w.write_all(b"+OK\r\n"),
            Reply::Simple(s) => write!(w, "+{s}\r\n"),
            // A line break inside an error would be read as the start of the next reply.
            Reply::Error(s) => write!(w, "-{}\r\n", s.replace(['\r', '\n'], " ")),
            Reply::Int(n) => write!(w, ":{n}\r\n"),
            Reply::Bulk(b) => {
                write!(w, "${}\r\n", b.len())?;
                w.write_all(b)?;
                w.write_all(b"\r\n")
            }
            Reply::Nil => w.write_all(b"$-1\r\n"),
            Reply::List(items) => {
                write!(w, "*{}\r\n", items.len())?;
                items.iter().try_for_each(|i| i.write(w))
            }
        }
    }
}

fn bad(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

/// Reads up to a line end. `None` means the client has gone.
fn line(r: &mut impl BufRead) -> io::Result<Option<Vec<u8>>> {
    let mut out = Vec::new();
    r.by_ref().take(64 * 1024).read_until(b'\n', &mut out)?;
    if out.is_empty() {
        return Ok(None);
    }
    if out.pop() != Some(b'\n') {
        return Err(bad("line is too long or cut short"));
    }
    if out.last() == Some(&b'\r') {
        out.pop();
    }
    Ok(Some(out))
}

fn number(b: &[u8]) -> io::Result<usize> {
    std::str::from_utf8(b).ok().and_then(|s| s.parse().ok()).ok_or_else(|| bad("invalid length"))
}

/// Reads one command: a RESP array, or words on a plain line, as typed into telnet.
/// `None` means the client has gone.
pub fn read_command(r: &mut impl BufRead) -> io::Result<Option<Vec<Vec<u8>>>> {
    loop {
        let Some(first) = line(r)? else { return Ok(None) };
        let Some(count) = first.strip_prefix(b"*") else {
            let words: Vec<Vec<u8>> = first.split(u8::is_ascii_whitespace).filter(|w| !w.is_empty()).map(<[u8]>::to_vec).collect();
            if words.is_empty() {
                continue;
            }
            return Ok(Some(words));
        };
        let count = number(count)?;
        if count > MAX_ARGS {
            return Err(bad("too many arguments"));
        }
        if count == 0 {
            continue;
        }
        let (mut args, mut total) = (Vec::new(), 0usize);
        for _ in 0..count {
            let head = line(r)?.ok_or(io::ErrorKind::UnexpectedEof)?;
            let len = number(head.strip_prefix(b"$").ok_or_else(|| bad("expected '$'"))?)?;
            total = total.saturating_add(len);
            if total > MAX_COMMAND {
                return Err(bad("command is too long"));
            }
            // `take` grows the buffer as bytes arrive, so a false length can't claim memory.
            let mut arg = Vec::new();
            r.by_ref().take(len as u64 + 2).read_to_end(&mut arg)?;
            if arg.len() != len + 2 || !arg.ends_with(b"\r\n") {
                return Err(bad("argument has the wrong length"));
            }
            arg.truncate(len);
            args.push(arg);
        }
        return Ok(Some(args));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(s: &[u8]) -> io::Result<Option<Vec<Vec<u8>>>> {
        read_command(&mut io::Cursor::new(s))
    }

    #[test]
    fn reads_both_forms() {
        let want = Some(vec![b"SET".to_vec(), b"a\r\nb".to_vec(), vec![]]);
        assert_eq!(read(b"*3\r\n$3\r\nSET\r\n$4\r\na\r\nb\r\n$0\r\n\r\n").unwrap(), want);
        assert_eq!(read(b"\r\n  GET  a \n").unwrap(), Some(vec![b"GET".to_vec(), b"a".to_vec()]));
        assert_eq!(read(b"").unwrap(), None);
    }

    #[test]
    fn refuses_nonsense() {
        for s in
            [&b"*2\r\n$3\r\nGET\r\n"[..], b"*1\r\n:3\r\n", b"*x\r\n", b"*-1\r\n", b"*1\r\n$99999999999\r\nx", b"*99999999\r\n", b"*1\r\n$3\r\nGETxx", b"GET a"]
        {
            assert!(read(s).is_err(), "{}", String::from_utf8_lossy(s));
        }
    }

    #[test]
    fn writes_replies() {
        let mut out = Vec::new();
        Reply::List(vec![Reply::Int(-1), Reply::Bulk(b"a\r\n".to_vec()), Reply::Nil, Reply::Error("ERR a\r\nb".into())]).write(&mut out).unwrap();
        assert_eq!(out, b"*4\r\n:-1\r\n$3\r\na\r\n\r\n$-1\r\n-ERR a  b\r\n");
    }
}
