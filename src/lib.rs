//! TR-369 USP for an app that runs on a broadband gateway, over the
//! gateway's Unix domain sockets, with no dependencies and no generated
//! code.
//!
//! A gateway's USP Broker listens on two sockets, and an app uses one or
//! both:
//!
//! - [`service`]: the app has objects of its own, either one object with
//!   read-only tables under it or a [`tree`] of objects and tables
//!   Controllers add rows to. It registers them on the Broker's
//!   controller socket, and Controllers then reach them through the
//!   gateway's agent.
//! - [`client`]: the app reads or changes the gateway's data model. It
//!   connects to the Broker's agent socket and acts as a Controller.

pub mod client;
mod pb;
pub mod service;
pub mod stop;
pub mod tree;
mod uds;

/// USP ParamValueType, for a parameter's `ty`.
pub const BOOLEAN: u8 = 2;
pub const DATE_TIME: u8 = 3;
pub const INT: u8 = 6;
pub const LONG: u8 = 7;
pub const STRING: u8 = 8;
pub const UNSIGNED_INT: u8 = 9;
pub const UNSIGNED_LONG: u8 = 10;

const RECORD_VERSION: &str = "1.3";

/// A USP Record carrying one message, with no session context.
fn record(from: &str, to: &str, msg: &[u8]) -> Vec<u8> {
    let mut w = pb::Writer::default();
    w.str(1, RECORD_VERSION)
        .str(2, to)
        .str(3, from)
        .msg(7, |n| {
            n.bytes(2, msg);
        });
    w.buf
}

/// A USP Msg: its header, then a body the caller fills in.
fn message(id: &str, ty: u64, body: impl FnOnce(&mut pb::Writer)) -> Vec<u8> {
    let mut w = pb::Writer::default();
    w.msg(1, |h| {
        h.str(1, id).uint(2, ty);
    })
    .msg(2, body);
    w.buf
}

/// The first of `paths` that exists.
fn first_socket(paths: &[&'static str]) -> &'static str {
    paths
        .iter()
        .copied()
        .find(|p| std::path::Path::new(p).exists())
        .unwrap_or(paths[0])
}
