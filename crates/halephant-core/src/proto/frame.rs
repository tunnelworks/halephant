//! A message as its sender wrote it, and the codec that cuts it out of a stream.

use std::ffi::CStr;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio_util::codec::{Decoder, Encoder};

use crate::errors::ProtocolError;

/// A message. The first packets of a client have no type byte, so their tag means nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub tag: u8,
    pub body: Bytes,
}

impl Frame {
    pub fn new(tag: u8, body: &[&[u8]]) -> Self {
        Self {
            tag,
            body: body.concat().into(),
        }
    }

    /// Copies the frame out of its read buffer, which a slice keeps alive as a whole.
    pub(crate) fn detached(&self) -> Self {
        Self::new(self.tag, &[&self.body])
    }

    /// Splits the body into slices. Whatever `split` leaves over makes the frame malformed.
    pub(super) fn read<T>(
        &self,
        split: impl FnOnce(&mut Bytes) -> Option<T>,
    ) -> Result<T, ProtocolError> {
        let mut rest = self.body.clone();
        split(&mut rest)
            .filter(|_| rest.is_empty())
            .ok_or(ProtocolError::Malformed(self.tag.into()))
    }
}

/// Takes a string and its terminator off the front of a body.
pub(super) fn take_text(rest: &mut Bytes) -> Option<Bytes> {
    let length = CStr::from_bytes_until_nul(rest).ok()?.count_bytes();
    let text = rest.split_to(length);
    rest.advance(1);
    Some(text)
}

/// The form of the frames in a stream, the same in both directions.
#[derive(Debug, Clone, Copy)]
pub struct Codec {
    has_tag: bool,
    /// The bytes that a body holds at most.
    cap: usize,
}

impl Codec {
    /// The packets of a client up to and including its startup packet.
    pub const STARTUP: Self = Self {
        has_tag: false,
        cap: 10_000,
    };
    /// The messages of a client between its startup packet and the end of its login.
    pub const LOGIN: Self = Self {
        has_tag: true,
        cap: 65_535,
    };
    /// Every other message.
    pub const REGULAR: Self = Self {
        has_tag: true,
        cap: 1 << 30,
    };
}

impl Decoder for Codec {
    type Item = Frame;
    type Error = ProtocolError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Frame>, ProtocolError> {
        let header = usize::from(self.has_tag) + 4;
        let Some(mut head) = src.get(..header) else {
            return Ok(None);
        };
        let tag = if self.has_tag { head.get_u8() } else { 0 };
        let length = head.get_u32();
        // The length counts its own four bytes.
        let body = (length as usize)
            .checked_sub(4)
            .filter(|body| *body <= self.cap)
            .ok_or(ProtocolError::Length(length))?;
        if src.len() < header + body {
            return Ok(None);
        }
        src.advance(header);
        let body = src.split_to(body).freeze();
        Ok(Some(Frame { tag, body }))
    }
}

impl Encoder<Frame> for Codec {
    type Error = ProtocolError;

    fn encode(&mut self, frame: Frame, dst: &mut BytesMut) -> Result<(), ProtocolError> {
        dst.reserve(5 + frame.body.len());
        if self.has_tag {
            dst.put_u8(frame.tag);
        }
        dst.put_u32(4 + frame.body.len() as u32);
        dst.put(frame.body);
        Ok(())
    }
}
