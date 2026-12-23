use std::net::TcpListener;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;
use std::{env, io, thread};

use kvstore::{Db, Options, Sync, server};

const USAGE: &str = "\
kvstore: a key-value database spoken to like Redis.

  kvstore serve   [--dir data] [--listen 127.0.0.1:6380] [--sync always|everysec|never]
  kvstore stats   [--dir data]     show what's stored
  kvstore compact [--dir data]     clear out old values now
";

fn main() -> ExitCode {
    match run(env::args().skip(1).collect()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("kvstore: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: Vec<String>) -> io::Result<()> {
    let wrong = |msg: String| io::Error::new(io::ErrorKind::InvalidInput, format!("{msg}\n\n{USAGE}"));
    let Some((command, rest)) = args.split_first() else { return Err(wrong("say what to do".into())) };
    let (mut dir, mut listen, mut options) = ("data".to_string(), "127.0.0.1:6380".to_string(), Options::default());
    let mut rest = rest.iter();
    while let Some(flag) = rest.next() {
        let value = rest.next().ok_or_else(|| wrong(format!("{flag} needs a value")))?;
        match flag.as_str() {
            "--dir" => dir = value.clone(),
            "--listen" => listen = value.clone(),
            "--sync" => {
                options.sync = match value.as_str() {
                    "always" => Sync::Always,
                    "everysec" => Sync::EverySecond,
                    "never" => Sync::Never,
                    _ => return Err(wrong(format!("--sync can't be {value}"))),
                }
            }
            _ => return Err(wrong(format!("unknown option {flag}"))),
        }
    }
    match command.as_str() {
        "serve" => {}
        "stats" => {
            let s = Db::open(&dir, options)?.stats();
            println!("keys      {}\nfiles     {}\non disk   {} bytes\nneeded    {} bytes", s.keys, s.segments, s.total_bytes, s.live_bytes);
            return Ok(());
        }
        "compact" => {
            println!("freed {} bytes", Db::open(&dir, options)?.compact()?);
            return Ok(());
        }
        _ => return Err(wrong(format!("unknown command {command}"))),
    }

    let sync = options.sync;
    let db = Arc::new(Db::open(&dir, options)?);
    let listener = TcpListener::bind(&listen)?;
    let s = db.stats();
    println!("{} keys from {} files; listening on {}", s.keys, s.segments, listener.local_addr()?);
    if s.recovered_bytes > 0 {
        println!("the last write before the crash was incomplete: cut off {} bytes", s.recovered_bytes);
    }
    let background = db.clone();
    thread::spawn(move || {
        loop {
            thread::sleep(Duration::from_secs(1));
            if sync == Sync::EverySecond
                && let Err(e) = background.sync()
            {
                eprintln!("could not write to the disk: {e}");
            }
            background.drop_expired();
            if background.wants_compaction(16 * 1024 * 1024) {
                match background.compact() {
                    Ok(n) => println!("compacted: freed {n} bytes"),
                    Err(e) => eprintln!("could not compact: {e}"),
                }
            }
        }
    });
    server::serve(&listener, &db)
}
