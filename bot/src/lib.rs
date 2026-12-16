pub mod abi;
pub mod backup;
pub mod borrowers;
pub mod config;
pub mod dashboard;
pub mod judge;
pub mod log;
pub mod matcher;
pub mod mcp;
mod nodereal;
mod notify;
pub mod rpc;
pub mod send;
pub mod stats;
pub mod store;
pub mod trial;
pub mod watch;
mod web;

// Share the integration-test fork fixture with private live startup checks.
#[cfg(test)]
extern crate self as bot;
#[cfg(test)]
#[path = "../tests/common/mod.rs"]
mod common;
#[cfg(test)]
#[path = "../tests/common/fork.rs"]
mod fork;
