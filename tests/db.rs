use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::thread;
use std::time::Duration;

use kvstore::db::When;
use kvstore::{Db, Options, Sync, record};

struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static N: AtomicU32 = AtomicU32::new(0);
        let d = std::env::temp_dir().join(format!("kvstore-{}-{}", std::process::id(), N.fetch_add(1, Ordering::Relaxed)));
        fs::create_dir_all(&d).unwrap();
        Dir(d)
    }
    fn open(&self) -> Db {
        self.open_with(400)
    }
    fn open_with(&self, segment_bytes: u64) -> Db {
        Db::open(&self.0, Options { sync: Sync::Never, segment_bytes }).unwrap()
    }
    fn logs(&self) -> Vec<PathBuf> {
        let mut v: Vec<_> = fs::read_dir(&self.0).unwrap().map(|f| f.unwrap().path()).filter(|p| p.extension().is_some_and(|e| e == "log")).collect();
        v.sort();
        v
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn set(db: &Db, k: &str, v: &str) {
    assert!(db.set(k.as_bytes(), v.as_bytes(), None, When::Any).unwrap());
}

fn get(db: &Db, k: &str) -> Option<String> {
    db.get(k.as_bytes()).unwrap().map(|v| String::from_utf8(v).unwrap())
}

#[test]
fn everything_is_there_after_reopening() {
    let dir = Dir::new();
    {
        let db = dir.open();
        for i in 0..50 {
            set(&db, &format!("key{i}"), &format!("first {i}"));
        }
        for i in 0..50 {
            if i % 2 == 0 { set(&db, &format!("key{i}"), &format!("second {i}")) } else { assert!(db.delete(format!("key{i}").as_bytes()).unwrap()) }
        }
        assert!(!db.delete(b"key1").unwrap());
    }
    assert!(dir.logs().len() > 3, "should have used several files");
    let db = dir.open();
    for i in 0..50 {
        assert_eq!(get(&db, &format!("key{i}")), (i % 2 == 0).then(|| format!("second {i}")));
    }
    assert_eq!(db.stats().keys, 25);
}

#[test]
fn a_write_cut_short_at_any_byte_loses_only_itself() {
    let dir = Dir::new();
    {
        let db = dir.open_with(1 << 20);
        set(&db, "safe", "yes");
        set(&db, "last", "maybe");
    }
    let log = &dir.logs()[0];
    let whole = fs::read(log).unwrap();
    let first = record::decode(&whole).unwrap().size;
    for cut in first..whole.len() {
        fs::write(log, &whole[..cut]).unwrap();
        let db = dir.open_with(1 << 20);
        assert_eq!((get(&db, "safe"), get(&db, "last")), (Some("yes".into()), None), "cut at {cut}");
        assert_eq!(db.stats().recovered_bytes, (cut - first) as u64);
        set(&db, "after", "fine"); // and the log can be written to again
        drop(db);
        assert_eq!(get(&dir.open_with(1 << 20), "after"), Some("fine".into()));
    }
}

#[test]
fn damage_in_the_middle_is_reported_not_hidden() {
    let dir = Dir::new();
    {
        let db = dir.open_with(1 << 20);
        for i in 0..5 {
            set(&db, &format!("k{i}"), "value");
        }
    }
    let log = &dir.logs()[0];
    let mut bytes = fs::read(log).unwrap();
    bytes[40] ^= 1;
    fs::write(log, &bytes).unwrap();
    let e = Db::open(&dir.0, Options::default()).err().expect("opened a damaged log");
    assert!(e.to_string().contains("damaged at byte"), "{e}");
    assert_eq!(fs::read(log).unwrap(), bytes, "and the file must be left alone");
}

#[test]
fn compaction_keeps_what_matters() {
    let dir = Dir::new();
    let db = dir.open();
    for round in 0..20 {
        for i in 0..10 {
            set(&db, &format!("key{i}"), &format!("round {round}"));
        }
    }
    db.delete(b"key3").unwrap();
    db.set(b"brief", b"x", Some(1), When::Any).unwrap();
    db.set(b"long", b"x", Some(600_000), When::Any).unwrap();
    thread::sleep(Duration::from_millis(5));
    assert!(db.wants_compaction(1000));
    let before = db.stats().total_bytes;
    assert_eq!(db.compact().unwrap(), before - db.stats().total_bytes);
    assert_eq!(db.stats().total_bytes, db.stats().live_bytes);
    assert!(!db.wants_compaction(0));
    set(&db, "key4", "newer");
    let check = |db: &Db| {
        for i in 0..10 {
            let want = match i {
                3 => None,
                4 => Some("newer".to_string()),
                _ => Some("round 19".to_string()),
            };
            assert_eq!(get(db, &format!("key{i}")), want, "key{i}");
        }
        assert_eq!(get(db, "brief"), None);
        assert!(matches!(db.ttl(b"long"), Some(Some(590_000..=600_000))));
    };
    check(&db);
    drop(db);
    let db = dir.open();
    check(&db);
    db.compact().unwrap();
    db.compact().unwrap(); // with nothing to do
    check(&db);
}

/// Stops a compaction at each point where a crash could leave files behind.
#[test]
fn a_crash_during_compaction_brings_nothing_back() {
    let dir = Dir::new();
    {
        let db = dir.open_with(60); // about one record per file
        for (k, v) in [("a", "old"), ("b", "old"), ("a", "new")] {
            set(&db, k, v);
        }
        db.delete(b"b").unwrap();
    }
    let old: Vec<_> = dir.logs().into_iter().map(|p| (p.clone(), fs::read(p).unwrap())).collect();
    dir.open_with(60).compact().unwrap();
    let new: Vec<_> = dir.logs().into_iter().map(|p| (p.clone(), fs::read(p).unwrap())).collect();
    for deleted in 0..=old.len() {
        for p in dir.logs() {
            fs::remove_file(p).unwrap();
        }
        for (p, b) in old[deleted..].iter().chain(&new) {
            fs::write(p, b).unwrap();
        }
        fs::write(dir.0.join("compact.tmp"), b"half a file").unwrap();
        let db = dir.open_with(60);
        assert_eq!((get(&db, "a"), get(&db, "b")), (Some("new".into()), None), "after deleting {deleted} files");
        assert!(!dir.0.join("compact.tmp").exists());
    }
}

#[test]
fn reads_and_writes_carry_on_during_compaction() {
    let dir = Dir::new();
    let db = dir.open_with(20_000);
    let done = AtomicBool::new(false);
    thread::scope(|s| {
        let writers: Vec<_> = (0..4)
            .map(|w| {
                let db = &db;
                s.spawn(move || {
                    for i in 0..3000 {
                        let key = format!("w{w}:{}", i % 50);
                        set(db, &key, &i.to_string());
                        assert_eq!(get(db, &key), Some(i.to_string()));
                    }
                })
            })
            .collect();
        let compactor = s.spawn(|| {
            let mut n = 0;
            while !done.load(Ordering::Relaxed) {
                db.compact().unwrap();
                n += 1;
            }
            n
        });
        for w in writers {
            w.join().unwrap();
        }
        done.store(true, Ordering::Relaxed);
        assert!(compactor.join().unwrap() > 1);
    });
    let expected: HashMap<String, String> = (0..4).flat_map(|w| (0..50).map(move |i| (format!("w{w}:{i}"), (2950 + i).to_string()))).collect();
    drop(db);
    let db = dir.open();
    assert_eq!(db.stats().keys, expected.len());
    for (k, v) in expected {
        assert_eq!(get(&db, &k), Some(v));
    }
}

#[test]
fn counting_from_many_threads_loses_nothing() {
    let dir = Dir::new();
    let db = dir.open_with(1 << 20);
    thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                for _ in 0..500 {
                    let add = |old: Option<&[u8]>| -> Result<_, ()> {
                        let n: u32 = old.map_or(0, |b| std::str::from_utf8(b).unwrap().parse().unwrap());
                        Ok((n + 1).to_string().into_bytes())
                    };
                    db.update(b"n", add).unwrap().unwrap();
                }
            });
        }
    });
    assert_eq!(get(&db, "n"), Some("4000".into()));
}

#[test]
fn expiry_and_conditions() {
    let dir = Dir::new();
    let db = dir.open();
    assert!(!db.set(b"k", b"1", None, When::Present).unwrap());
    assert!(db.set(b"k", b"1", Some(30), When::Missing).unwrap());
    assert!(!db.set(b"k", b"2", None, When::Missing).unwrap());
    thread::sleep(Duration::from_millis(40));
    assert_eq!((get(&db, "k"), db.ttl(b"k"), db.contains(b"k")), (None, None, false));
    assert!(!db.delete(b"k").unwrap());
    assert!(db.set(b"k", b"3", Some(50), When::Missing).unwrap());
    assert!(db.expire(b"k", None).unwrap());
    assert_eq!(db.ttl(b"k"), Some(None));
    db.expire(b"k", Some(30)).unwrap();
    drop(db);
    let db = dir.open(); // the time to live is in the log too
    assert_eq!(get(&db, "k"), Some("3".into()));
    thread::sleep(Duration::from_millis(40));
    assert_eq!(get(&db, "k"), None);
}

#[test]
fn expired_keys_give_their_memory_back() {
    let dir = Dir::new();
    let db = dir.open();
    set(&db, "stays", "x");
    for i in 0..100 {
        db.set(format!("brief{i}").as_bytes(), b"x", Some(10), When::Any).unwrap();
    }
    assert_eq!(db.stats().keys, 101);
    thread::sleep(Duration::from_millis(20));
    set(&db, "brief7", "back again");
    assert_eq!((db.drop_expired(), db.drop_expired()), (99, 0));
    assert_eq!((db.stats().keys, get(&db, "brief7")), (2, Some("back again".into())));
    drop(db);
    assert_eq!(dir.open().stats().keys, 2);
}

#[test]
fn only_one_program_at_a_time() {
    let dir = Dir::new();
    let db = dir.open();
    assert!(Db::open(&dir.0, Options::default()).is_err());
    drop(db);
    Db::open(&dir.0, Options::default()).unwrap();
}

#[test]
fn a_full_garbage_file_is_refused() {
    let dir = Dir::new();
    let mut f = OpenOptions::new().create(true).write(true).truncate(false).open(dir.0.join("notes.log")).unwrap();
    f.write_all(b"not ours").unwrap();
    assert!(Db::open(&dir.0, Options::default()).is_err());
}
