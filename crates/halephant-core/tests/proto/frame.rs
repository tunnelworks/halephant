use bytes::{BufMut, BytesMut};
use halephant_core::errors::ProtocolError;
use halephant_core::proto::frame::{Codec, Frame};
use tokio_util::codec::{Decoder, Encoder};

#[test]
fn a_frame_waits_for_its_last_byte() -> Result<(), ProtocolError> {
    for (mut codec, bytes, tag, body) in [
        (Codec::STARTUP, &b"\0\0\0\x06ab"[..], 0, &b"ab"[..]),
        (Codec::LOGIN, b"p\0\0\0\x06a\xe9", b'p', b"a\xe9"),
        (Codec::REGULAR, b"S\0\0\0\x04", b'S', b""),
        (Codec::REGULAR, b"\0\0\0\0\x04", 0, b""),
    ] {
        let mut stream = BytesMut::new();
        let mut frames = Vec::new();
        for byte in bytes {
            assert_eq!(frames, []);
            stream.put_u8(*byte);
            frames.extend(codec.decode(&mut stream)?);
        }
        assert_eq!(frames, [Frame::new(tag, &[body])]);

        for frame in frames {
            codec.encode(frame, &mut stream)?;
        }
        assert_eq!(stream, bytes);
    }
    Ok(())
}

#[test]
fn a_length_outside_its_range_fails_ahead_of_the_body() {
    for (mut codec, tag, cap) in [
        (Codec::STARTUP, &b""[..], 10_000),
        (Codec::LOGIN, b"p", 65_535),
        (Codec::REGULAR, b"Q", 1 << 30),
    ] {
        let mut decode = |length: u32| {
            let mut stream = BytesMut::from(&[tag, &length.to_be_bytes()].concat()[..]);
            let capacity = stream.capacity();
            let frame = codec.decode(&mut stream);
            assert_eq!(stream.capacity(), capacity);
            frame
        };
        assert!(matches!(decode(3), Err(ProtocolError::Length(3))));
        assert!(matches!(decode(4 + cap), Ok(None)));
        assert!(matches!(decode(5 + cap), Err(ProtocolError::Length(_))));
    }
}
