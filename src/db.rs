//! The database: log files, the index, recovery and compaction.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::record::{self, HEADER, MAX_KEY, MAX_VALUE};

/// When changes are forced out of the operating system's memory onto the disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sync {
    /// After every change. Survives a power cut, but each write waits for the disk.
    Always,
    /// About once a second, by calling [`Db::sync`]. A power cut can lose the last second.
    EverySecond,
    /// Whenever the operating system likes.
    Never,
}

#[derive(Clone, Debug)]
pub struct Options {
    pub sync: Sync,
    /// Start a new log file when the current one reaches this size.
    pub segment_bytes: u64,
}

impl Default for Options {
    fn default() -> Self {
        Options { sync: Sync::EverySecond, segment_bytes: 64 * 1024 * 1024 }
    }
}

/// Where a key's latest value is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Entry {
    segment: u64,
    offset: u64, // of the whole record
    key_len: u32,
    value_len: u32,
    expires: u64,
}

impl Entry {
    fn size(&self) -> u64 {
        HEADER as u64 + u64::from(self.key_len) + u64::from(self.value_len)
    }
    fn alive(&self, now: u64) -> bool {
        self.expires == 0 || now < self.expires
    }
}

struct Inner {
    index: HashMap<Box<[u8]>, Entry>,
    segments: BTreeMap<u64, Arc<File>>,
    active: u64,
    active_len: u64,
    total_bytes: u64,
    live_bytes: u64,
    /// Set when a write failed part way and could not be undone.
    broken: bool,
}

/// What [`Db::stats`] reports.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stats {
    pub keys: usize,
    pub segments: usize,
    pub total_bytes: u64,
    /// Bytes still needed. The rest is old values, which compaction clears out.
    pub live_bytes: u64,
    /// Bytes cut off a half-written end when the database was opened.
    pub recovered_bytes: u64,
}

pub struct Db {
    dir: PathBuf,
    options: Options,
    inner: RwLock<Inner>,
    compacting: Mutex<()>,
    recovered_bytes: u64,
    _lock: File,
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

fn segment_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:012}.log"))
}

fn invalid(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

/// Makes file creations, renames and deletions in the folder permanent.
fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// A condition for [`Db::set`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum When {
    Any,
    Missing,
    Present,
}

impl Db {
    /// Opens the database in `dir`, making it if it isn't there. Only one program can
    /// have it open at a time.
    pub fn open(dir: impl AsRef<Path>, options: Options) -> io::Result<Db> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let lock = OpenOptions::new().create(true).truncate(false).write(true).open(dir.join("lock"))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Err(io::Error::new(io::ErrorKind::AddrInUse, format!("{} is open in another program", dir.display())));
            }
            Err(TryLockError::Error(e)) => return Err(e),
        }

        let mut ids = Vec::new();
        for f in fs::read_dir(&dir)? {
            let path = f?.path();
            match path.extension().and_then(|e| e.to_str()) {
                Some("tmp") => fs::remove_file(&path)?, // a compaction that never finished
                Some("log") => {
                    let id = path.file_stem().and_then(|s| s.to_str()).and_then(|s| s.parse().ok());
                    ids.push(id.ok_or_else(|| invalid(format!("{} is not one of this database's files", path.display())))?);
                }
                _ => {}
            }
        }
        ids.sort_unstable();

        let mut inner = Inner { index: HashMap::new(), segments: BTreeMap::new(), active: 0, active_len: 0, total_bytes: 0, live_bytes: 0, broken: false };
        let mut recovered = 0;
        for (i, &id) in ids.iter().enumerate() {
            recovered += inner.replay(&dir, id, i + 1 == ids.len())?;
        }
        match ids.last() {
            Some(&id) => inner.active = id,
            None => inner.start_segment(&dir, 1)?,
        }
        let now = now_ms();
        let expired: Vec<_> = inner.index.iter().filter(|(_, e)| !e.alive(now)).map(|(k, _)| k.clone()).collect();
        for k in expired {
            inner.forget(&k);
        }
        Ok(Db { dir, options, inner: RwLock::new(inner), compacting: Mutex::new(()), recovered_bytes: recovered, _lock: lock })
    }

    // A thread that panicked while holding the lock can't leave the index half changed:
    // every change to it comes after the log write, in one step.
    fn read(&self) -> RwLockReadGuard<'_, Inner> {
        self.inner.read().unwrap_or_else(|e| e.into_inner())
    }
    fn write(&self) -> RwLockWriteGuard<'_, Inner> {
        self.inner.write().unwrap_or_else(|e| e.into_inner())
    }

    pub fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        let (entry, file) = {
            let inner = self.read();
            match inner.live(key) {
                Some(e) => (e, inner.segments[&e.segment].clone()),
                None => return Ok(None),
            }
        };
        // The lock is free again here, so a slow disk read holds nobody up. The file stays
        // readable even if compaction deletes it meanwhile, because it's still open.
        read_value(&file, key, &entry).map(Some)
    }

    /// Stores a value. Returns whether it did, which depends on `when`.
    pub fn set(&self, key: &[u8], value: &[u8], ttl_ms: Option<u64>, when: When) -> io::Result<bool> {
        let mut inner = self.write();
        let exists = inner.live(key).is_some();
        if (when == When::Missing && exists) || (when == When::Present && !exists) {
            return Ok(false);
        }
        let expires = ttl_ms.map_or(0, |t| now_ms().saturating_add(t));
        self.put(&mut inner, key, value, expires)?;
        Ok(true)
    }

    fn put(&self, inner: &mut Inner, key: &[u8], value: &[u8], expires: u64) -> io::Result<()> {
        if key.len() > MAX_KEY || value.len() > MAX_VALUE {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "the key or the value is too long"));
        }
        let offset = self.append(inner, &record::encode(key, Some(value), expires))?;
        let entry = Entry { segment: inner.active, offset, key_len: key.len() as u32, value_len: value.len() as u32, expires };
        inner.remember(key, entry);
        Ok(())
    }

    /// Removes a key. Returns whether it was there.
    pub fn delete(&self, key: &[u8]) -> io::Result<bool> {
        let mut inner = self.write();
        let was_live = inner.live(key).is_some();
        if inner.index.contains_key(key) {
            self.append(&mut inner, &record::encode(key, None, 0))?;
            inner.forget(key);
        }
        Ok(was_live)
    }

    /// Changes a value in one step: nobody else can get in between reading and writing.
    /// `f` gets the current value and returns the new one. The time to live is kept.
    pub fn update<E>(&self, key: &[u8], f: impl FnOnce(Option<&[u8]>) -> Result<Vec<u8>, E>) -> io::Result<Result<Vec<u8>, E>> {
        let mut inner = self.write();
        let old = inner.live(key);
        let value = old.map(|e| read_value(&inner.segments[&e.segment], key, &e)).transpose()?;
        match f(value.as_deref()) {
            Ok(new) => {
                self.put(&mut inner, key, &new, old.map_or(0, |e| e.expires))?;
                Ok(Ok(new))
            }
            Err(e) => Ok(Err(e)),
        }
    }

    /// Sets or, with `None`, clears a key's time to live. Returns whether the key exists.
    pub fn expire(&self, key: &[u8], ttl_ms: Option<u64>) -> io::Result<bool> {
        let mut inner = self.write();
        let Some(e) = inner.live(key) else { return Ok(false) };
        let value = read_value(&inner.segments[&e.segment], key, &e)?;
        self.put(&mut inner, key, &value, ttl_ms.map_or(0, |t| now_ms().saturating_add(t)))?;
        Ok(true)
    }

    /// Milliseconds left: `None` if there's no such key, `Some(None)` if it never expires.
    pub fn ttl(&self, key: &[u8]) -> Option<Option<u64>> {
        let e = self.read().live(key)?;
        Some((e.expires != 0).then(|| e.expires.saturating_sub(now_ms())))
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        self.read().live(key).is_some()
    }

    /// All the keys that `wanted` accepts, in order.
    pub fn keys(&self, wanted: impl Fn(&[u8]) -> bool) -> Vec<Vec<u8>> {
        let now = now_ms();
        let mut out: Vec<Vec<u8>> = self.read().index.iter().filter(|(k, e)| e.alive(now) && wanted(k)).map(|(k, _)| k.to_vec()).collect();
        out.sort_unstable();
        out
    }

    pub fn stats(&self) -> Stats {
        let inner = self.read();
        Stats {
            keys: inner.index.len(),
            segments: inner.segments.len(),
            total_bytes: inner.total_bytes,
            live_bytes: inner.live_bytes,
            recovered_bytes: self.recovered_bytes,
        }
    }

    /// Forgets keys whose time is up, to free their memory. Nothing has to be written: the
    /// log already says when they end. Returns how many there were.
    pub fn drop_expired(&self) -> usize {
        let now = now_ms();
        let due: Vec<Box<[u8]>> = self.read().index.iter().filter(|(_, e)| !e.alive(now)).map(|(k, _)| k.clone()).collect();
        if due.is_empty() {
            return 0;
        }
        let mut inner = self.write();
        // Look again: a key may have been set anew in between.
        due.iter().filter(|k| inner.index.get(*k).is_some_and(|e| !e.alive(now))).cloned().collect::<Vec<_>>().iter().map(|k| inner.forget(k)).count()
    }

    /// Forces everything written so far onto the disk.
    pub fn sync(&self) -> io::Result<()> {
        let file = {
            let inner = self.read();
            inner.segments[&inner.active].clone()
        };
        file.sync_data()
    }

    /// Adds bytes to the end of the log and returns where they start.
    fn append(&self, inner: &mut Inner, bytes: &[u8]) -> io::Result<u64> {
        if inner.broken {
            return Err(io::Error::other("an earlier write failed; restart the database"));
        }
        if inner.active_len > 0 && inner.active_len + bytes.len() as u64 > self.options.segment_bytes {
            inner.segments[&inner.active].sync_data()?;
            inner.start_segment(&self.dir, inner.active + 1)?;
        }
        let file = inner.segments[&inner.active].clone();
        let offset = inner.active_len;
        let written = (&*file).write_all(bytes).and_then(|()| if self.options.sync == Sync::Always { file.sync_data() } else { Ok(()) });
        if let Err(e) = written {
            // Take the half-written record back out, or later ones would follow garbage.
            inner.broken = file.set_len(offset).is_err();
            return Err(e);
        }
        inner.active_len += bytes.len() as u64;
        inner.total_bytes += bytes.len() as u64;
        Ok(offset)
    }

    /// Is it worth compacting? True when more than half of at least `min_bytes` is stale.
    pub fn wants_compaction(&self, min_bytes: u64) -> bool {
        let s = self.stats();
        s.total_bytes >= min_bytes && s.live_bytes * 2 < s.total_bytes
    }

    /// Rewrites the log without the old values. Reads and writes carry on meanwhile.
    /// Returns the number of bytes freed.
    pub fn compact(&self) -> io::Result<u64> {
        let _one_at_a_time = self.compacting.lock().unwrap_or_else(|e| e.into_inner());

        // 1. Freeze the log so far, leaving a gap in the numbers for the compacted file:
        //    it has to be replayed after the files it replaces and before anything newer.
        let (output, old, files, mut wanted) = {
            let mut inner = self.write();
            let frozen = inner.active;
            inner.segments[&frozen].sync_data()?;
            inner.start_segment(&self.dir, frozen + 2)?;
            let now = now_ms();
            let wanted: Vec<(Box<[u8]>, Entry)> = inner.index.iter().filter(|(_, e)| e.alive(now)).map(|(k, e)| (k.clone(), *e)).collect();
            let files: BTreeMap<u64, Arc<File>> = inner.segments.range(..=frozen).map(|(id, f)| (*id, f.clone())).collect();
            (frozen + 1, files.keys().copied().collect::<Vec<_>>(), files, wanted)
        };
        wanted.sort_unstable_by_key(|(_, e)| (e.segment, e.offset)); // read the disk in order

        // 2. Copy what's still needed, without holding any lock.
        let tmp = self.dir.join("compact.tmp");
        let mut out = io::BufWriter::with_capacity(1 << 20, File::create(&tmp)?);
        let mut moved = Vec::with_capacity(wanted.len());
        let mut offset = 0;
        for (key, e) in wanted {
            let mut bytes = vec![0; e.size() as usize];
            files[&e.segment].read_exact_at(&mut bytes, e.offset)?;
            if record::decode(&bytes).is_none_or(|r| r.key != &*key) {
                return Err(invalid(format!("damaged record in {}, at byte {}", segment_path(&self.dir, e.segment).display(), e.offset)));
            }
            out.write_all(&bytes)?;
            moved.push((key, e, Entry { segment: output, offset, ..e }));
            offset += bytes.len() as u64;
        }
        out.into_inner().map_err(|e| e.into_error())?.sync_all()?;

        // 3. Put the new file in place in one move. From here on a crash is harmless: the
        //    old files are replayed first, and the new one after them says the same thing.
        let path = segment_path(&self.dir, output);
        fs::rename(&tmp, &path)?;
        sync_dir(&self.dir)?;
        let file = Arc::new(OpenOptions::new().read(true).append(true).open(&path)?);

        // 4. Point the index at it, except for keys that changed while copying.
        let freed = {
            let mut inner = self.write();
            for (key, from, to) in moved {
                if let Some(e) = inner.index.get_mut(&key)
                    && *e == from
                {
                    *e = to;
                }
            }
            inner.segments.insert(output, file);
            let mut old_bytes = 0;
            let now = now_ms();
            let expired: Vec<_> = inner.index.iter().filter(|(_, e)| e.segment < output && !e.alive(now)).map(|(k, _)| k.clone()).collect();
            for k in expired {
                inner.forget(&k);
            }
            for id in &old {
                if let Some(f) = inner.segments.remove(id) {
                    old_bytes += f.metadata()?.len();
                }
            }
            inner.total_bytes = inner.total_bytes + offset - old_bytes;
            old_bytes - offset
        };

        // 5. Delete the old files, oldest first. A value is always older than the note that
        //    deleted it, so stopping half way can't bring a deleted key back.
        for id in old {
            fs::remove_file(segment_path(&self.dir, id))?;
            sync_dir(&self.dir)?;
        }
        Ok(freed)
    }
}

fn read_value(file: &File, key: &[u8], e: &Entry) -> io::Result<Vec<u8>> {
    let mut bytes = vec![0; e.size() as usize];
    file.read_exact_at(&mut bytes, e.offset)?;
    match record::decode(&bytes) {
        Some(r) if r.key == key && r.value.is_some() => {}
        _ => return Err(invalid(format!("the stored value is damaged (file {}, byte {})", e.segment, e.offset))),
    }
    bytes.drain(..HEADER + key.len());
    Ok(bytes)
}

impl Inner {
    fn live(&self, key: &[u8]) -> Option<Entry> {
        self.index.get(key).copied().filter(|e| e.expires == 0 || e.alive(now_ms()))
    }

    fn remember(&mut self, key: &[u8], e: Entry) {
        self.live_bytes += e.size();
        let old = match self.index.get_mut(key) {
            Some(slot) => Some(std::mem::replace(slot, e)),
            None => self.index.insert(key.into(), e),
        };
        self.live_bytes -= old.map_or(0, |o| o.size());
    }

    fn forget(&mut self, key: &[u8]) {
        if let Some(e) = self.index.remove(key) {
            self.live_bytes -= e.size();
        }
    }

    fn start_segment(&mut self, dir: &Path, id: u64) -> io::Result<()> {
        let file = OpenOptions::new().create_new(true).read(true).append(true).open(segment_path(dir, id))?;
        sync_dir(dir)?;
        self.segments.insert(id, Arc::new(file));
        self.active = id;
        self.active_len = 0;
        Ok(())
    }

    /// Reads a log file into the index. The last file may end in a record that was being
    /// written when the power went; it's cut off, and the number of bytes returned.
    /// Damage anywhere else means the disk or a person changed the file, and is an error.
    fn replay(&mut self, dir: &Path, id: u64, last: bool) -> io::Result<u64> {
        let path = segment_path(dir, id);
        let file = OpenOptions::new().read(true).append(true).open(&path)?;
        let bytes = fs::read(&path)?;
        let mut at = 0;
        while let Some(r) = record::decode(&bytes[at..]) {
            match r.value {
                Some(v) => {
                    let e = Entry { segment: id, offset: at as u64, key_len: r.key.len() as u32, value_len: v.len() as u32, expires: r.expires };
                    self.remember(r.key, e);
                }
                None => self.forget(r.key),
            }
            at += r.size;
        }
        let cut = (bytes.len() - at) as u64;
        if cut > 0 {
            // A torn write is the last thing in the last file. If a good record follows, this is damage.
            if !last || (at + 1..bytes.len()).any(|i| record::decode(&bytes[i..]).is_some()) {
                return Err(invalid(format!("{} is damaged at byte {at}", path.display())));
            }
            file.set_len(at as u64)?;
            file.sync_all()?;
        }
        self.segments.insert(id, Arc::new(file));
        self.active_len = at as u64;
        self.total_bytes += at as u64;
        Ok(cut)
    }
}
