//! The messages of a server: readers for what halephant acts on, and builders for what it sends itself.

use std::borrow::Cow;
use std::mem;

use bytes::{Buf, Bytes};

use super::frame::{Frame, take_text};
use crate::errors::ProtocolError;

pub const AUTHENTICATION: u8 = b'R';
pub const BACKEND_KEY_DATA: u8 = b'K';
pub const BIND_COMPLETE: u8 = b'2';
pub const CLOSE_COMPLETE: u8 = b'3';
pub const COMMAND_COMPLETE: u8 = b'C';
pub const COPY_IN_RESPONSE: u8 = b'G';
pub const DATA_ROW: u8 = b'D';
pub const EMPTY_QUERY_RESPONSE: u8 = b'I';
pub const ERROR_RESPONSE: u8 = b'E';
pub const NO_DATA: u8 = b'n';
pub const NOTICE_RESPONSE: u8 = b'N';
pub const NOTIFICATION_RESPONSE: u8 = b'A';
pub const PARAMETER_STATUS: u8 = b'S';
pub const PARSE_COMPLETE: u8 = b'1';
pub const PORTAL_SUSPENDED: u8 = b's';
pub const READY_FOR_QUERY: u8 = b'Z';
pub const ROW_DESCRIPTION: u8 = b'T';

/// A step of a login.
pub struct Authentication {
    pub code: u32,
    pub data: Bytes,
}

impl Authentication {
    pub const OK: u32 = 0;
    pub const CLEARTEXT_PASSWORD: u32 = 3;
    pub const MD5_PASSWORD: u32 = 5;
    pub const SASL: u32 = 10;
    pub const SASL_CONTINUE: u32 = 11;
    pub const SASL_FINAL: u32 = 12;

    pub fn read(frame: &Frame) -> Result<Self, ProtocolError> {
        frame.read(|rest| {
            Some(Self {
                code: rest.try_get_u32().ok()?,
                data: mem::take(rest),
            })
        })
    }

    /// Whether the mechanisms of a `SASL` step include this one.
    pub fn offers(&self, mechanism: &str) -> bool {
        let mut mechanisms = self.data.split(|byte| *byte == 0);
        mechanisms.any(|offered| offered == mechanism.as_bytes())
    }
}

/// The state of a session in a `ReadyForQuery`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Status {
    Idle = b'I',
    InTransaction = b'T',
    Failed = b'E',
}

impl Status {
    pub fn read(ready: &Frame) -> Result<Self, ProtocolError> {
        match &ready.body[..] {
            b"I" => Ok(Self::Idle),
            b"T" => Ok(Self::InTransaction),
            b"E" => Ok(Self::Failed),
            _ => Err(ProtocolError::Malformed(ready.tag.into())),
        }
    }
}

/// The fields of an error or a notice.
pub struct Fields(Bytes);

impl Fields {
    pub fn read(frame: &Frame) -> Self {
        Self(frame.body.clone())
    }

    pub fn get(&self, code: u8) -> Option<&[u8]> {
        let mut fields = self.0.split(|byte| *byte == 0);
        fields.find_map(|field| field.strip_prefix(&[code]))
    }

    /// The text for logs and spans.
    pub fn message(&self) -> Cow<'_, str> {
        self.get(b'M')
            .map_or("unknown".into(), String::from_utf8_lossy)
    }
}

/// The values of a `DataRow`.
pub fn values(row: &Frame) -> Result<Vec<Option<Bytes>>, ProtocolError> {
    row.read(|rest| {
        let count = rest.try_get_u16().ok()?;
        (0..count)
            .map(|_| {
                // A negative length stands for a null.
                let Ok(length) = usize::try_from(rest.try_get_i32().ok()?) else {
                    return Some(None);
                };
                (length <= rest.len()).then(|| Some(rest.split_to(length)))
            })
            .collect()
    })
}

/// The name of the setting that a `ParameterStatus` reports.
pub fn setting(status: &Frame) -> Result<Bytes, ProtocolError> {
    status.read(|rest| {
        let name = take_text(rest)?;
        let _value = take_text(rest)?;
        Some(name)
    })
}

/// The channel of a `NotificationResponse`.
pub fn channel(notification: &Frame) -> Result<Bytes, ProtocolError> {
    notification.read(|rest| {
        let _process_id = rest.try_get_u32().ok()?;
        let channel = take_text(rest)?;
        rest.clear();
        Some(channel)
    })
}

pub fn authentication(code: u32, data: &[u8]) -> Frame {
    Frame::new(AUTHENTICATION, &[&code.to_be_bytes(), data])
}

pub fn parse_complete() -> Frame {
    Frame::new(PARSE_COMPLETE, &[])
}

pub fn close_complete() -> Frame {
    Frame::new(CLOSE_COMPLETE, &[])
}

pub fn command_complete(tag: &str) -> Frame {
    Frame::new(COMMAND_COMPLETE, &[tag.as_bytes(), b"\0"])
}

pub fn ready_for_query(status: Status) -> Frame {
    Frame::new(READY_FOR_QUERY, &[&[status as u8]])
}

pub fn error(severity: &str, code: &str, message: &str) -> Frame {
    let [severity, code, message] = [severity, code, message].map(str::as_bytes);
    Frame::new(
        ERROR_RESPONSE,
        &[
            b"S", severity, b"\0V", severity, b"\0C", code, b"\0M", message, b"\0\0",
        ],
    )
}
