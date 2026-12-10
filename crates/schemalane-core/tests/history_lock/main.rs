//! Which relation lock each history operation takes, against a real server.
//!
//! The discriminator is `pg_locks`, never the clock: a blocked read or write is reported
//! with the lock mode it is waiting for, and the safety timeout only ends a hung test.

#[path = "../support/lock_probe.rs"]
mod lock_probe;
#[path = "../support/mod.rs"]
mod support;

mod helpers;
mod noop;
mod reads;
mod timeouts;
mod writes;
