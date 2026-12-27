//! Offline PostgreSQL replay. Keep the arithmetic out of both libraries.

#![forbid(unsafe_code)]

mod equality;
pub mod grouped_keys;
mod history;
mod joint;
mod projection;
