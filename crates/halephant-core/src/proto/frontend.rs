//! The messages of a client: readers for what halephant acts on, and builders for what it sends itself.

use std::mem;

use bytes::{Buf, Bytes};

use super::frame::{Frame, take_text};
use crate::errors::ProtocolError;

pub const BIND: u8 = b'B';
pub const CLOSE: u8 = b'C';
pub const COPY_DATA: u8 = b'd';
pub const COPY_DONE: u8 = b'c';
pub const COPY_FAIL: u8 = b'f';
pub const DESCRIBE: u8 = b'D';
pub const EXECUTE: u8 = b'E';
pub const FLUSH: u8 = b'H';
pub const FUNCTION_CALL: u8 = b'F';
pub const PARSE: u8 = b'P';
pub const PASSWORD: u8 = b'p';
pub const QUERY: u8 = b'Q';
pub const SYNC: u8 = b'S';
pub const TERMINATE: u8 = b'X';

// The codes that a packet without a type byte starts with.
pub const PROTOCOL_3_0: u32 = 3 << 16;
pub const CANCEL_REQUEST: u32 = 80_877_102;
pub const SSL_REQUEST: u32 = 80_877_103;
pub const GSSENC_REQUEST: u32 = 80_877_104;

// The kinds of a `Target`.
pub const PORTAL: u8 = b'P';
pub const STATEMENT: u8 = b'S';

/// The code of a packet without a type byte.
pub fn code(packet: &Frame) -> Result<u32, ProtocolError> {
    packet.read(|rest| {
        let code = rest.try_get_u32().ok()?;
        rest.clear();
        Some(code)
    })
}

pub struct Startup {
    pub parameters: Vec<(Bytes, Bytes)>,
}

impl Startup {
    pub fn read(packet: &Frame) -> Result<Self, ProtocolError> {
        packet.read(|rest| {
            rest.try_get_u32().ok()?;
            let mut parameters = Vec::new();
            loop {
                let name = take_text(rest)?;
                if name.is_empty() {
                    return Some(Self { parameters });
                }
                parameters.push((name, take_text(rest)?));
            }
        })
    }
}

/// The text of a `Query`.
pub fn text(query: &Frame) -> Result<Bytes, ProtocolError> {
    query.read(take_text)
}

pub struct Parse {
    pub name: Bytes,
    pub query: Bytes,
    /// The parameter types with their count, as the client sent them.
    pub types: Bytes,
}

impl Parse {
    pub fn read(frame: &Frame) -> Result<Self, ProtocolError> {
        frame.read(|rest| {
            Some(Self {
                name: take_text(rest)?,
                query: take_text(rest)?,
                types: mem::take(rest),
            })
        })
    }
}

pub struct Bind {
    pub portal: Bytes,
    pub statement: Bytes,
    /// The parameters and the formats, as the client sent them.
    pub rest: Bytes,
}

impl Bind {
    pub fn read(frame: &Frame) -> Result<Self, ProtocolError> {
        frame.read(|rest| {
            Some(Self {
                portal: take_text(rest)?,
                statement: take_text(rest)?,
                rest: mem::take(rest),
            })
        })
    }
}

/// The statement or the portal that a `Describe` or a `Close` names.
pub struct Target {
    pub kind: u8,
    pub name: Bytes,
}

impl Target {
    pub fn read(frame: &Frame) -> Result<Self, ProtocolError> {
        frame.read(|rest| {
            Some(Self {
                kind: rest.try_get_u8().ok()?,
                name: take_text(rest)?,
            })
        })
    }
}

/// The portal of an `Execute`.
pub fn portal(execute: &Frame) -> Result<Bytes, ProtocolError> {
    execute.read(|rest| {
        let portal = take_text(rest)?;
        rest.clear();
        Some(portal)
    })
}

pub fn startup(parameters: &[(&str, &str)]) -> Frame {
    let parameters: String = parameters
        .iter()
        .flat_map(|&(name, value)| [name, "\0", value, "\0"])
        .collect();
    Frame::new(
        0,
        &[&PROTOCOL_3_0.to_be_bytes(), parameters.as_bytes(), b"\0"],
    )
}

/// An answer to a request for a password.
pub fn password(data: &[u8]) -> Frame {
    Frame::new(PASSWORD, &[data])
}

pub fn query(text: &[u8]) -> Frame {
    Frame::new(QUERY, &[text, b"\0"])
}

pub fn parse(name: &[u8], query: &[u8], types: &[u8]) -> Frame {
    Frame::new(PARSE, &[name, b"\0", query, b"\0", types])
}

pub fn bind(portal: &[u8], statement: &[u8], rest: &[u8]) -> Frame {
    Frame::new(BIND, &[portal, b"\0", statement, b"\0", rest])
}

pub fn describe(kind: u8, name: &[u8]) -> Frame {
    Frame::new(DESCRIBE, &[&[kind], name, b"\0"])
}

/// Runs a portal to its end.
pub fn execute(portal: &[u8]) -> Frame {
    Frame::new(EXECUTE, &[portal, b"\0", &[0; 4]])
}

pub fn close(kind: u8, name: &[u8]) -> Frame {
    Frame::new(CLOSE, &[&[kind], name, b"\0"])
}

pub fn sync() -> Frame {
    Frame::new(SYNC, &[])
}

pub fn terminate() -> Frame {
    Frame::new(TERMINATE, &[])
}
