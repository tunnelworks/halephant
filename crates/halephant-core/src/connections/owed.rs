//! The replies that a server connection owes.

use std::collections::VecDeque;
use std::mem;

use crate::errors::ProtocolError;
use crate::proto::backend::{self, Status};
use crate::proto::frame::Frame;
use crate::proto::frontend;

/// The messages without their reply, from the oldest to the newest.
///
/// A client writes only while the gate stands open. Without a doubt, the queue therefore ends with
/// the first message that ends a cycle.
#[derive(Debug)]
pub(crate) struct Owed {
    queue: VecDeque<Entry>,
    phase: Phase,
    /// The status in the last `ReadyForQuery`.
    status: Status,
    /// Whether the copy got a `Sync`. The server drops it, or answers it when the copy fails first.
    sync_in_copy: bool,
    /// Whether the server can owe something that the queue lacks.
    doubtful: bool,
}

#[derive(Debug)]
pub(crate) struct Entry {
    tag: u8,
    /// Whether halephant sent the message on its own account.
    pub(crate) hidden: bool,
    /// The pool name of the statement that a `Parse` prepares.
    pub(crate) canon: Option<String>,
    /// Whether the end of a copy already followed the message.
    copy_ended: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// A `ReadyForQuery` answered the last message.
    Settled,
    /// The server works, or a batch waits for its `Sync`.
    Open,
    /// The server reads the data of a copy.
    CopyIn,
    /// The server drops every message ahead of the next `Sync`.
    Skipping,
}

impl Entry {
    /// Whether this is the last reply to the message.
    fn ends_with(&self, reply: u8) -> bool {
        match self.tag {
            frontend::PARSE => reply == backend::PARSE_COMPLETE,
            frontend::BIND => reply == backend::BIND_COMPLETE,
            frontend::CLOSE => reply == backend::CLOSE_COMPLETE,
            frontend::DESCRIBE => matches!(reply, backend::ROW_DESCRIPTION | backend::NO_DATA),
            frontend::EXECUTE => matches!(
                reply,
                backend::COMMAND_COMPLETE
                    | backend::EMPTY_QUERY_RESPONSE
                    | backend::PORTAL_SUSPENDED
            ),
            frontend::QUERY | frontend::FUNCTION_CALL | frontend::SYNC => {
                reply == backend::READY_FOR_QUERY
            }
            // PostgreSQL ends the connection over a message that it does not know.
            _ => false,
        }
    }

    fn ends_cycle(&self) -> bool {
        self.ends_with(backend::READY_FOR_QUERY)
    }
}

impl Owed {
    /// The state of a connection behind its login.
    pub(crate) fn nothing() -> Self {
        Self {
            queue: VecDeque::new(),
            phase: Phase::Settled,
            status: Status::Idle,
            sync_in_copy: false,
            doubtful: false,
        }
    }

    /// Records a message ahead of its write.
    pub(crate) fn sent(&mut self, frame: &Frame, hidden: bool, canon: Option<String>) {
        match (self.phase, frame.tag) {
            (_, frontend::FLUSH | frontend::COPY_DATA) => {}
            (Phase::CopyIn, frontend::SYNC) => self.sync_in_copy = true,
            (Phase::CopyIn, frontend::COPY_DONE | frontend::COPY_FAIL) => self.phase = Phase::Open,
            (_, frontend::COPY_DONE | frontend::COPY_FAIL) => {
                // The reply that starts the copy can still be on its way.
                if let Some(last) = self.queue.back_mut() {
                    last.copy_ended = true;
                }
            }
            (Phase::Skipping, tag) if tag != frontend::SYNC => {}
            (_, tag) => {
                self.phase = Phase::Open;
                self.queue.push_back(Entry {
                    tag,
                    hidden,
                    canon,
                    copy_ended: false,
                });
            }
        }
    }

    /// Returns the entry that the reply takes off the queue.
    pub(crate) fn received(&mut self, reply: &Frame) -> Result<Option<Entry>, ProtocolError> {
        let answered = self.queue.pop_front_if(|entry| entry.ends_with(reply.tag));
        match reply.tag {
            backend::READY_FOR_QUERY => {
                self.status = Status::read(reply)?;
                if self.queue.is_empty() {
                    self.phase = Phase::Settled;
                }
                self.doubtful |= answered.is_none();
            }
            backend::PARSE_COMPLETE | backend::BIND_COMPLETE | backend::CLOSE_COMPLETE => {
                self.doubtful |= answered.is_none();
            }
            backend::COPY_IN_RESPONSE => {
                if !self.queue.iter().any(|entry| entry.copy_ended) {
                    self.phase = Phase::CopyIn;
                    let sync = self.queue.pop_back_if(|entry| entry.tag == frontend::SYNC);
                    self.sync_in_copy = sync.is_some();
                }
            }
            backend::COMMAND_COMPLETE => self.sync_in_copy = false,
            backend::ERROR_RESPONSE => {
                self.doubtful |= mem::take(&mut self.sync_in_copy);
                self.phase = Phase::Open;
                if !self.queue.front().is_some_and(Entry::ends_cycle) {
                    let mut skipped = self.queue.iter();
                    let sync = skipped.position(|entry| entry.tag == frontend::SYNC);
                    self.queue.drain(..sync.unwrap_or(self.queue.len()));
                    if self.queue.is_empty() {
                        self.phase = Phase::Skipping;
                    }
                }
            }
            _ => {}
        }
        Ok(answered)
    }

    /// Whether a message on its way prepares the statement.
    pub(crate) fn prepares(&self, canon: &str) -> bool {
        let mut names = self.queue.iter().filter_map(|entry| entry.canon.as_deref());
        names.any(|name| name == canon)
    }

    /// Whether the next message of the client may go out.
    pub(crate) fn gate_open(&self) -> bool {
        let waits = self.queue.back().is_some_and(Entry::ends_cycle);
        self.phase == Phase::CopyIn || self.doubtful || !waits
    }

    /// Whether the server waits for the first message of a cycle.
    pub(crate) fn between_cycles(&self) -> bool {
        self.phase == Phase::Settled
    }

    pub(crate) fn status(&self) -> Status {
        self.status
    }

    /// Whether another client can take the connection.
    pub(crate) fn at_rest(&self) -> bool {
        self.between_cycles() && self.status == Status::Idle && !self.doubtful
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn reply(tag: u8, status: Status) -> Frame {
        match tag {
            backend::READY_FOR_QUERY => backend::ready_for_query(status),
            tag => Frame::new(tag, &[]),
        }
    }

    /// The types of messages and of replies in the order of a conversation.
    impl Owed {
        fn send(&mut self, tags: &str) {
            for tag in tags.bytes() {
                self.sent(&Frame::new(tag, &[]), false, None);
            }
        }

        fn receive(&mut self, tags: &str) {
            for tag in tags.bytes() {
                let reply = reply(tag, Status::Idle);
                self.received(&reply).expect("the reply is valid");
            }
        }
    }

    #[test]
    fn the_last_reply_to_a_message_takes_it_off_the_queue() {
        for (message, replies) in [
            ("P", "1"),
            ("B", "2"),
            ("C", "3"),
            ("D", "tT"),
            ("D", "tn"),
            ("E", "DC"),
            ("E", "I"),
            ("E", "Ds"),
            ("Q", "TDCTDCZ"),
            ("F", "VZ"),
            ("S", "Z"),
        ] {
            let mut owed = Owed::nothing();
            owed.send(message);
            let (others, last) = replies.split_at(replies.len() - 1);
            owed.receive(others);
            assert_eq!(owed.queue.len(), 1, "{message} {others}");
            owed.receive(last);
            assert_eq!(owed.queue.len(), 0, "{message} {replies}");
            assert!(!owed.doubtful, "{message} {replies}");
        }
    }

    #[test]
    fn a_reply_names_the_message_that_it_answers() {
        let mut owed = Owed::nothing();
        let parse = Frame::new(frontend::PARSE, &[]);
        owed.sent(&parse, true, Some("a".into()));
        owed.sent(&parse, false, Some("b".into()));
        assert!(owed.prepares("a") && owed.prepares("b"));

        let complete = backend::parse_complete();
        for (hidden, canon) in [(true, "a"), (false, "b")] {
            let answered = owed.received(&complete).expect("the reply is valid");
            let answered = answered.expect("the reply has its message");
            assert_eq!(
                (answered.hidden, answered.canon.as_deref()),
                (hidden, Some(canon))
            );
            assert!(!owed.prepares(canon));
        }
    }

    #[test]
    fn the_gate_waits_for_the_end_of_a_cycle() {
        for end in ["Q", "F", "S"] {
            let mut owed = Owed::nothing();
            owed.send("PBE");
            assert!(owed.gate_open());
            owed.send(end);
            owed.receive("12C");
            assert!(!owed.gate_open(), "{end}");
            owed.receive("Z");
            assert!(owed.gate_open(), "{end}");
        }
    }

    #[test]
    fn a_batch_is_open_until_its_sync() {
        let mut owed = Owed::nothing();
        owed.send("PH");
        owed.receive("1");
        assert!(!owed.between_cycles() && !owed.at_rest());
        owed.send("S");
        owed.receive("Z");
        assert!(owed.between_cycles() && owed.at_rest());
    }

    #[test]
    fn a_transaction_is_not_at_rest() {
        for status in [Status::InTransaction, Status::Failed] {
            let mut owed = Owed::nothing();
            owed.send("Q");
            let ready = backend::ready_for_query(status);
            owed.received(&ready).expect("the reply is valid");
            assert!(owed.between_cycles() && !owed.at_rest());
            assert_eq!(owed.status(), status);
        }
    }

    #[test]
    fn a_message_without_a_reply_changes_nothing() {
        let mut owed = Owed::nothing();
        owed.send("Hdcf");
        assert!(owed.at_rest());
    }

    #[test]
    fn a_message_of_an_unknown_type_stays_owed() {
        let mut owed = Owed::nothing();
        owed.send("?");
        assert!(!owed.at_rest());
        owed.receive("E");
        assert!(!owed.at_rest());
    }

    #[test]
    fn a_copy_opens_the_gate_until_its_end() {
        let mut owed = Owed::nothing();
        owed.send("Q");
        owed.receive("G");
        assert!(owed.gate_open());
        owed.send("dc");
        assert!(!owed.gate_open());
        owed.receive("CZ");
        assert!(owed.at_rest());
    }

    #[test]
    fn a_copy_swallows_each_sync_ahead_of_its_end() {
        let mut owed = Owed::nothing();
        owed.send("ES");
        owed.receive("G");
        owed.send("dSdcS");
        owed.receive("CZ");
        assert!(owed.at_rest());

        owed.send("Q");
        owed.receive("EZ");
        assert!(owed.at_rest(), "the error belongs to another message");
    }

    #[test]
    fn a_copy_can_end_before_its_start_is_known() {
        for end in ["c", "f"] {
            let mut owed = Owed::nothing();
            owed.send(&format!("Ed{end}S"));
            owed.receive("G");
            assert!(!owed.gate_open(), "{end}");
            owed.receive("CZ");
            assert!(owed.at_rest(), "{end}");
        }
    }

    #[test]
    fn an_error_in_a_batch_skips_to_the_next_sync() {
        let mut owed = Owed::nothing();
        owed.send("PBES");
        owed.receive("1EZ");
        assert!(owed.at_rest());

        owed.send("PBE");
        owed.receive("1E");
        owed.send("BQ");
        assert!(owed.gate_open() && !owed.between_cycles());
        owed.send("S");
        assert!(!owed.gate_open());
        owed.receive("Z");
        assert!(owed.at_rest());
    }

    #[test]
    fn an_error_at_the_end_of_a_cycle_leaves_its_ready_for_query_owed() {
        for (messages, replies) in [("Q", "E"), ("F", "E"), ("PBES", "12CE"), ("Q", "GE")] {
            let mut owed = Owed::nothing();
            owed.send(messages);
            owed.receive(replies);
            assert!(!owed.gate_open() && !owed.at_rest(), "{messages} {replies}");
            owed.receive("Z");
            assert!(owed.at_rest(), "{messages} {replies}");
        }
    }

    /// The server fails a copy into a view, for example, before it reads the `Sync`.
    #[test]
    fn a_failed_copy_with_a_sync_in_it_is_doubtful() {
        for (ahead, data, at_rest) in [("ES", "d", false), ("E", "dS", false), ("E", "d", true)] {
            let mut owed = Owed::nothing();
            owed.send(ahead);
            owed.receive("G");
            owed.send(data);
            owed.receive("E");
            owed.send("cS");
            owed.receive("Z");
            assert!(owed.between_cycles());
            assert_eq!(owed.at_rest(), at_rest, "{ahead} {data}");
        }
    }

    /// Nobody knows which reply opens the gate again.
    #[test]
    fn doubt_opens_the_gate() {
        let mut owed = Owed::nothing();
        owed.send("ES");
        owed.receive("GE");
        owed.send("cS");
        assert!(owed.gate_open());
    }

    #[test]
    fn a_reply_without_its_message_is_doubtful() {
        for reply in ["Z", "1", "2", "3"] {
            let mut owed = Owed::nothing();
            owed.receive(reply);
            assert!(owed.doubtful, "{reply}");
        }
    }

    /// A message of the client. A copy is the effect of a `Query` or an `Execute`.
    #[derive(Debug, Clone)]
    struct Message {
        tag: u8,
        copies: bool,
        /// The status of the transaction behind the message, unless it fails.
        status: Status,
    }

    #[derive(Debug, Clone)]
    enum Step {
        Send(Message),
        /// The server reads a message, or fails its copy without it.
        Turn {
            fails: bool,
        },
        Deliver,
    }

    /// What PostgreSQL does with the messages of a client.
    struct Server {
        inbox: VecDeque<Message>,
        outbox: VecDeque<Frame>,
        /// The message whose copy reads the inbox.
        copy: Option<Message>,
        skips: bool,
        batch: bool,
        ended: bool,
        status: Status,
    }

    impl Server {
        fn new() -> Self {
            Self {
                inbox: VecDeque::new(),
                outbox: VecDeque::new(),
                copy: None,
                skips: false,
                batch: false,
                ended: false,
                status: Status::Idle,
            }
        }

        fn reply(&mut self, tags: &[u8]) {
            let replies = tags.iter().map(|tag| reply(*tag, self.status));
            self.outbox.extend(replies);
        }

        fn turn(&mut self, fails: bool) {
            if self.ended {
                return;
            }
            if let Some(copy) = self.copy.take_if(|_| fails) {
                return self.fail(&copy);
            }
            let Some(message) = self.inbox.pop_front() else {
                return;
            };
            if let Some(copy) = self.copy.take() {
                match message.tag {
                    frontend::COPY_DONE => self.complete(&copy),
                    frontend::COPY_FAIL => self.fail(&copy),
                    frontend::COPY_DATA | frontend::SYNC | frontend::FLUSH => {
                        self.copy = Some(copy);
                    }
                    _ => self.end(),
                }
                return;
            }
            self.skips &= message.tag != frontend::SYNC;
            match message.tag {
                b'?' => self.end(),
                _ if self.skips => {}
                frontend::FLUSH
                | frontend::COPY_DATA
                | frontend::COPY_DONE
                | frontend::COPY_FAIL => {}
                _ if fails => self.fail(&message),
                _ if message.copies => {
                    self.reply(b"G");
                    self.copy = Some(message);
                }
                _ => self.complete(&message),
            }
        }

        fn complete(&mut self, message: &Message) {
            match message.tag {
                frontend::PARSE => self.reply(b"1"),
                frontend::BIND => self.reply(b"2"),
                frontend::CLOSE => self.reply(b"3"),
                frontend::DESCRIBE => self.reply(b"tT"),
                frontend::EXECUTE => {
                    self.reply(b"DC");
                    self.status = message.status;
                }
                frontend::QUERY => {
                    self.status = message.status;
                    self.reply(b"TDCZ");
                }
                frontend::FUNCTION_CALL => self.reply(b"VZ"),
                _ => self.reply(b"Z"),
            }
            self.batch = !ends_cycle(message);
        }

        fn fail(&mut self, message: &Message) {
            if self.status == Status::InTransaction {
                self.status = Status::Failed;
            }
            self.reply(b"E");
            self.batch = !ends_cycle(message);
            self.skips = self.batch;
            if ends_cycle(message) {
                self.reply(b"Z");
            }
        }

        fn end(&mut self) {
            self.reply(b"E");
            self.ended = true;
        }

        fn owes_nothing(&self) -> bool {
            let stray = |message: &Message| b"Hdcf".contains(&message.tag);
            let waits = self.copy.is_none() && !self.skips && !self.batch && !self.ended;
            waits && self.outbox.is_empty() && self.inbox.iter().all(stray)
        }

        fn is_done(&self) -> bool {
            self.inbox.is_empty() && self.outbox.is_empty() && !self.ended
        }
    }

    fn ends_cycle(message: &Message) -> bool {
        b"QFS".contains(&message.tag)
    }

    fn message() -> impl Strategy<Value = Message> {
        let tag = prop_oneof![
            8 => prop::sample::select(b"PBDEEECSSSQF".to_vec()),
            6 => prop::sample::select(b"dcfH".to_vec()),
            1 => Just(b'?'),
        ];
        let status = prop::sample::select(vec![Status::Idle, Status::InTransaction]);
        (tag, any::<bool>(), status).prop_map(|(tag, copies, status)| Message {
            tag,
            copies: copies && b"QE".contains(&tag),
            status,
        })
    }

    fn step() -> impl Strategy<Value = Step> {
        prop_oneof![
            message().prop_map(Step::Send),
            prop::bool::weighted(0.2).prop_map(|fails| Step::Turn { fails }),
            Just(Step::Deliver),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig {
            cases: 5_000,
            failure_persistence: None,
            ..ProptestConfig::default()
        })]

        #[test]
        fn a_connection_is_at_rest_when_the_server_owes_nothing(
            steps in prop::collection::vec(step(), 0..80)
        ) {
            let (mut owed, mut server) = (Owed::nothing(), Server::new());
            // Whether the client owes the end of a copy, and whether it ever sent something else first.
            let (mut copying, mut strays) = (false, false);
            for step in steps {
                match step {
                    Step::Send(message) => if owed.gate_open() {
                        match message.tag {
                            frontend::COPY_DATA | frontend::FLUSH => {}
                            frontend::COPY_DONE | frontend::COPY_FAIL => copying = false,
                            _ => {
                                strays |= copying;
                                copying |= message.copies;
                            }
                        }
                        owed.sent(&Frame::new(message.tag, &[]), false, None);
                        server.inbox.push_back(message);
                    },
                    Step::Turn { fails } => server.turn(fails),
                    Step::Deliver => if let Some(reply) = server.outbox.pop_front() {
                        owed.received(&reply).expect("the reply is valid");
                        copying &= reply.tag != backend::ERROR_RESPONSE;
                    },
                }
                prop_assert!(strays || !owed.doubtful, "doubt without a reason");
                if !owed.doubtful {
                    let rests = server.owes_nothing() && server.status == Status::Idle;
                    prop_assert_eq!(owed.at_rest(), rests);
                }
                if server.is_done() {
                    prop_assert!(owed.gate_open(), "the client waits forever");
                }
            }
        }
    }
}
