use halephant_core::proto::backend::{self, Authentication, Fields, Status};
use halephant_core::proto::frame::Frame;

#[test]
fn a_row_has_the_values_that_it_counts() {
    let values = |body: &[u8]| backend::values(&Frame::new(backend::DATA_ROW, &[body])).ok();
    assert_eq!(
        values(b"\0\x02\xff\xff\xff\xff\0\0\0\x02a\xe9"),
        Some(vec![None, Some(b"a\xe9"[..].into())])
    );
    for body in [
        &b"\0"[..],
        b"\0\x01",
        b"\xff\xff",
        b"\0\x01\0\0\0\x02a",
        b"\0\x01\x7f\xff\xff\xffa",
        b"\0\x01\0\0\0\x01ab",
    ] {
        assert_eq!(values(body), None, "{}", body.escape_ascii());
    }
}

#[test]
fn an_error_has_the_fields_that_every_server_sends() {
    let error = backend::error("FATAL", "08006", "gone");
    assert_eq!(error.body, b"SFATAL\0VFATAL\0C08006\0Mgone\0\0"[..]);

    let fields = Fields::read(&error);
    assert_eq!(fields.get(b'C'), Some(&b"08006"[..]));
    assert_eq!(fields.get(b'D'), None);
}

#[test]
fn a_status_is_a_single_known_byte() {
    for status in [Status::Idle, Status::InTransaction, Status::Failed] {
        let ready = backend::ready_for_query(status);
        assert_eq!(Status::read(&ready).ok(), Some(status));
    }
    for body in [&b""[..], b"?", b"II"] {
        let ready = Frame::new(backend::READY_FOR_QUERY, &[body]);
        assert!(Status::read(&ready).is_err(), "{ready:?}");
    }
}

#[test]
fn a_mechanism_is_a_whole_name() -> anyhow::Result<()> {
    let offers = |mechanisms: &[u8]| {
        let request = backend::authentication(Authentication::SASL, mechanisms);
        Authentication::read(&request).map(|request| request.offers("SCRAM-SHA-256"))
    };
    assert!(offers(b"SCRAM-SHA-256-PLUS\0SCRAM-SHA-256\0\0")?);
    assert!(!offers(b"SCRAM-SHA-256-PLUS\0\0")?);
    Ok(())
}
