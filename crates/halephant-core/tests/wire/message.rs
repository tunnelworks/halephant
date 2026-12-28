//! The messages of a client, each as the bytes that it writes. `concat` joins messages into a single write.

use bytes::{BufMut, BytesMut};
use postgres_protocol::IsNull;
use postgres_protocol::authentication::sasl::SCRAM_SHA_256;
use postgres_protocol::message::frontend;

pub(crate) const PORTAL: u8 = b'P';
pub(crate) const STATEMENT: u8 = b'S';

pub(crate) fn startup(user: &str, database: &str) -> Vec<u8> {
    bytes(|buf| frontend::startup_message([("user", user), ("database", database)], buf))
}

pub(crate) fn sasl_initial_response(data: &[u8]) -> Vec<u8> {
    bytes(|buf| frontend::sasl_initial_response(SCRAM_SHA_256, data, buf))
}

pub(crate) fn sasl_response(data: &[u8]) -> Vec<u8> {
    bytes(|buf| frontend::sasl_response(data, buf))
}

pub(crate) fn query(sql: &str) -> Vec<u8> {
    bytes(|buf| frontend::query(sql, buf))
}

/// A whole batch of the extended protocol, with the unnamed statement and the unnamed portal.
pub(crate) fn batch(sql: &str, values: &[&str]) -> Vec<u8> {
    [
        parse("", sql),
        bind("", "", values),
        describe(PORTAL, ""),
        execute("", 0),
        sync(),
    ]
    .concat()
}

pub(crate) fn parse(statement: &str, sql: &str) -> Vec<u8> {
    bytes(|buf| frontend::parse(statement, sql, [], buf))
}

pub(crate) fn bind(portal: &str, statement: &str, values: &[&str]) -> Vec<u8> {
    let text = |value: &&str, buf: &mut BytesMut| {
        buf.put_slice(value.as_bytes());
        Ok(IsNull::No)
    };
    bytes(|buf| frontend::bind(portal, statement, [], values, text, [], buf))
}

pub(crate) fn describe(kind: u8, name: &str) -> Vec<u8> {
    bytes(|buf| frontend::describe(kind, name, buf))
}

pub(crate) fn execute(portal: &str, max_rows: i32) -> Vec<u8> {
    bytes(|buf| frontend::execute(portal, max_rows, buf))
}

pub(crate) fn close(kind: u8, name: &str) -> Vec<u8> {
    bytes(|buf| frontend::close(kind, name, buf))
}

pub(crate) fn flush() -> Vec<u8> {
    frame(b'H', &[])
}

pub(crate) fn sync() -> Vec<u8> {
    frame(b'S', &[])
}

pub(crate) fn copy_data(data: &str) -> Vec<u8> {
    frame(b'd', data.as_bytes())
}

pub(crate) fn copy_done() -> Vec<u8> {
    frame(b'c', &[])
}

pub(crate) fn copy_fail(reason: &str) -> Vec<u8> {
    bytes(|buf| frontend::copy_fail(reason, buf))
}

/// A message with any type and body, for what the functions above cannot say.
pub(crate) fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let length = i32::try_from(body.len() + 4).expect("the message is short");
    [&[tag], &length.to_be_bytes()[..], body].concat()
}

fn bytes<E>(write: impl FnOnce(&mut BytesMut) -> Result<(), E>) -> Vec<u8> {
    let mut buf = BytesMut::new();
    write(&mut buf).ok().expect("the message is valid");
    buf.to_vec()
}
