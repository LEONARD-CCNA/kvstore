//! A small key-value database.
//!
//! Every change is added to the end of a log file, and an index in memory says where
//! each key's latest value is. Opening the database replays the log.

pub mod db;
pub mod record;
pub mod resp;
pub mod server;

pub use db::{Db, Options, Sync};
