# kvstore

A key-value database in Rust, written from scratch with no dependencies. It keeps your data in a log that can survive a crash at any moment, and it speaks the Redis protocol, so `redis-cli` and existing Redis clients work with it.

```text
$ redis-cli -p 6380
127.0.0.1:6380> set city Nairobi
OK
127.0.0.1:6380> get city
"Nairobi"
127.0.0.1:6380> incrby visits 5
(integer) 5
127.0.0.1:6380> set otp 4417 ex 60
OK
127.0.0.1:6380> ttl otp
(integer) 60
```

## Try it

You need Linux or macOS and [Rust 1.89](https://rustup.rs) or newer.

```bash
cargo run --release -- serve --dir data
```

Then connect with `redis-cli -p 6380`, or `nc 127.0.0.1 6380` and type commands.

## How it works

Every change is added to the end of a log file. Nothing already written is ever changed in place. An index in memory maps each key to where its latest value sits in the log, so reading a value takes one disk read, and writing one takes one append.

```text
  set a 1      set b 2      set a 3      del b
┌──────────┬────────────┬────────────┬──────────┐
│ a = 1    │ b = 2      │ a = 3      │ b gone   │ ──▶ data/000000000001.log
└──────────┴────────────┴────────────┴──────────┘
                              ▲
index:  a ────────────────────┘
```

- **Opening** replays the log to rebuild the index.
- **Recovery.** Each record carries a CRC-32 checksum. If the power went while the last one was being written, it's cut off and everything before it is kept. If a record in the *middle* is damaged, the database refuses to open and says where, because that means the disk or a person changed the file, and quietly dropping data would be worse.
- **Compaction** copies the values still needed into a new file and deletes the old ones, while reads and writes carry on. The order of each step is chosen so that a crash in between can't lose a value or bring a deleted one back. It starts by itself when more than half the log is out of date.
- **Expiry** is part of the record, so a key with a time to live still has it after a restart.

This is the design of [Bitcask](https://riak.com/assets/bitcask-intro.pdf). Its limit is that all the keys (not the values) must fit in memory.

## How safe is a write?

| `--sync` | After "OK", survives | Speed |
|---|---|---|
| `always` | the program being killed, and a power cut | as fast as the disk can confirm each write |
| `everysec` (default) | the program being killed; a power cut can take the last second | fast |
| `never` | the program being killed; a power cut can take more | fast |

## Speed

Measured by `redis-benchmark` in this repository's CI, on GitHub's shared runner with 50 clients, 100-byte values and `everysec`:

| | One at a time | 16 per round trip |
|---|---|---|
| SET | 51,000 a second | 265,000 a second |
| GET | 52,000 a second | 153,000 a second |

After 300,000 writes over 86,000 keys, compaction took the log from 45 MB to 12 MB.

## Commands

`GET` `SET` (with `EX`, `PX`, `NX`, `XX`) `SETNX` `MGET` `DEL` `EXISTS` `STRLEN` `APPEND` `INCR` `DECR` `INCRBY` `DECRBY` `EXPIRE` `PEXPIRE` `PERSIST` `TTL` `PTTL` `KEYS` `DBSIZE` `INFO` `PING` `ECHO` `QUIT`, and `COMPACT`, which Redis doesn't have.

It stores strings only: no lists, hashes or sets, and no replication. There's no password, so keep it on `127.0.0.1` or a private network.

It can also be used inside a Rust program:

```rust
let db = kvstore::Db::open("data", kvstore::Options::default())?;
db.set(b"city", b"Nairobi", None, kvstore::db::When::Any)?;
assert_eq!(db.get(b"city")?, Some(b"Nairobi".to_vec()));
```

## Layout

```text
src/record.rs   the format of one log record, and the checksum
src/db.rs       the log files, the index, recovery and compaction
src/resp.rs     the Redis protocol
src/server.rs   the commands and the TCP server
src/main.rs     the command line
```

## Tests

```bash
cargo test
```

Some of what they do:

- cut the log short at every possible byte of the last record and check that only that record is lost
- flip every bit of a record and check that each flip is noticed
- stop a compaction after each file it deletes and check that nothing deleted comes back
- write from four threads while compacting over and over
- kill the server without warning in the middle of heavy writing, five times, and check that every write it said OK to is still there

## Licence

MIT
