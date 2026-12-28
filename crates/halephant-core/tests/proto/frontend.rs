use halephant_core::proto::frame::Frame;
use halephant_core::proto::frontend::{self, Bind, Parse, STATEMENT, Startup, Target};

type IsReadable = fn(&Frame) -> bool;

#[test]
fn a_body_that_breaks_off_is_no_message() {
    let readers: [(Frame, IsReadable); 7] = [
        (frontend::parse(b"s", b"select 1", b""), |f| {
            Parse::read(f).is_ok()
        }),
        (frontend::bind(b"p", b"s", b""), |f| Bind::read(f).is_ok()),
        (frontend::describe(STATEMENT, b"s"), |f| {
            Target::read(f).is_ok()
        }),
        (frontend::close(STATEMENT, b"s"), |f| {
            Target::read(f).is_ok()
        }),
        (frontend::query(b"select 1"), |f| frontend::text(f).is_ok()),
        (Frame::new(frontend::EXECUTE, &[b"p\0"]), |f| {
            frontend::portal(f).is_ok()
        }),
        (frontend::startup(&[("user", "app")]), |f| {
            Startup::read(f).is_ok()
        }),
    ];
    for (frame, is_readable) in readers {
        assert!(is_readable(&frame), "{frame:?}");
        for end in 0..frame.body.len() {
            let short = Frame::new(frame.tag, &[&frame.body[..end]]);
            assert!(!is_readable(&short), "{short:?}");
        }
    }
}

#[test]
fn a_name_ends_its_message() {
    let close = Frame::new(frontend::CLOSE, &[b"Ss\0", b"?"]);
    assert!(Target::read(&close).is_err());
}
