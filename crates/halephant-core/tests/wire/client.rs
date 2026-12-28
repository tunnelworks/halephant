//! A client that writes what a scenario gives it and returns each reply as it arrived.

use std::fmt;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use postgres_protocol::authentication::sasl::{ChannelBinding, ScramSha256};
use postgres_protocol::message::backend::{
    AUTHENTICATION_TAG, DATA_ROW_TAG, Header, READY_FOR_QUERY_TAG,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

use crate::message;

/// The role of `tests/compose.yml`.
pub(crate) const USER: &str = "postgres";
pub(crate) const PASSWORD: &str = "halephant";

const DEADLINE: Duration = Duration::from_secs(5);

/// Where a client logs in: a database of PostgreSQL or a pool of halephant.
#[derive(Clone)]
pub(crate) struct Target {
    pub(crate) address: String,
    pub(crate) database: &'static str,
}

pub(crate) struct Client {
    target: Target,
    stream: TcpStream,
    unread: BytesMut,
}

impl Client {
    pub(crate) async fn login(target: &Target) -> Self {
        let mut client = Self::connect(target).await;
        let replies = client.authenticate(PASSWORD).await;
        assert!(
            replies.last().and_then(Reply::tag) == Some(READY_FOR_QUERY_TAG),
            "the login to {} fails:\n{}",
            target.database,
            transcript(&replies)
        );
        client
    }

    /// Opens the connection and says nothing yet.
    pub(crate) async fn connect(target: &Target) -> Self {
        let stream = TcpStream::connect(&target.address)
            .await
            .expect("the servers of tests/compose.yml are up");
        stream.set_nodelay(true).expect("the socket is open");
        Self {
            target: target.clone(),
            stream,
            unread: BytesMut::new(),
        }
    }

    /// Sends the startup packet and proves the password. Returns the replies behind the proof.
    pub(crate) async fn authenticate(&mut self, password: &str) -> Vec<Reply> {
        let mut scram = ScramSha256::new(password.as_bytes(), ChannelBinding::unsupported());
        self.send([message::startup(USER, self.target.database)])
            .await;
        self.challenge().await;
        self.send([message::sasl_initial_response(scram.message())])
            .await;
        scram
            .update(&self.challenge().await)
            .expect("the server continues the exchange");
        self.send([message::sasl_response(scram.message())]).await;

        let mut replies = self.ready(1).await;
        if replies[0].tag() == Some(AUTHENTICATION_TAG) {
            scram
                .finish(&replies.remove(0).body()[4..])
                .expect("the server knows the password");
        }
        replies
    }

    async fn challenge(&mut self) -> Bytes {
        let reply = self.reply().await;
        assert!(
            reply.tag() == Some(AUTHENTICATION_TAG),
            "the server asks for no password: {reply}"
        );
        reply.body().slice(4..)
    }

    /// Leaves without a `Terminate` and logs in as the next client. Returns the replies to the login.
    pub(crate) async fn reconnect(&mut self) -> Vec<Reply> {
        // The next client of a full pool waits for the end of this one.
        let _ = self.stream.shutdown().await;
        *self = Self::connect(&self.target).await;
        self.authenticate(PASSWORD).await
    }

    /// Sends the messages in a single write.
    pub(crate) async fn send(&mut self, messages: impl IntoIterator<Item = Vec<u8>>) {
        let bytes = messages.into_iter().collect::<Vec<_>>().concat();
        // After a failed write, the next read returns the end of the connection.
        let _ = self.stream.write_all(&bytes).await;
    }

    /// Sends each message after the `ReadyForQuery` of the message before it.
    pub(crate) async fn ask(&mut self, messages: impl IntoIterator<Item = Vec<u8>>) -> Vec<Reply> {
        let mut replies = Vec::new();
        for message in messages {
            self.send([message]).await;
            replies.extend(self.ready(1).await);
        }
        replies
    }

    /// Repeats a query until it returns a row.
    pub(crate) async fn wait_for_row(&mut self, sql: &str) {
        let row = async { while values(&self.ask([message::query(sql)]).await).is_empty() {} };
        timeout(DEADLINE, row).await.expect("the row appears");
    }

    /// The replies up to the `ReadyForQuery` with this count.
    pub(crate) async fn ready(&mut self, mut count: usize) -> Vec<Reply> {
        self.replies(|reply| {
            count -= usize::from(reply.tag() == Some(READY_FOR_QUERY_TAG));
            count == 0
        })
        .await
    }

    /// The replies up to the first message of this type.
    pub(crate) async fn until(&mut self, tag: u8) -> Vec<Reply> {
        self.replies(|reply| reply.tag() == Some(tag)).await
    }

    /// The replies up to the end of the connection.
    pub(crate) async fn rest(&mut self) -> Vec<Reply> {
        self.replies(|_| false).await
    }

    async fn replies(&mut self, mut is_last: impl FnMut(&Reply) -> bool) -> Vec<Reply> {
        let mut replies = Vec::new();
        loop {
            let reply = self.reply().await;
            let last = reply.tag().is_none() || is_last(&reply);
            replies.push(reply);
            if last {
                return replies;
            }
        }
    }

    async fn reply(&mut self) -> Reply {
        timeout(DEADLINE, self.read())
            .await
            .unwrap_or(Reply::Silence)
    }

    async fn read(&mut self) -> Reply {
        loop {
            let header = Header::parse(&self.unread).expect("the length of a message is valid");
            if let Some(header) = header
                && self.unread.len() > header.len() as usize
            {
                let mut message = self.unread.split_to(header.len() as usize + 1).freeze();
                return Reply::Message(header.tag(), message.split_off(5));
            }
            match self.stream.read_buf(&mut self.unread).await {
                Ok(0) | Err(_) => return Reply::End,
                Ok(_) => {}
            }
        }
    }
}

#[derive(Debug, PartialEq)]
pub(crate) enum Reply {
    /// The type and the body of a message.
    Message(u8, Bytes),
    /// The server closed the connection.
    End,
    /// No reply came before the deadline.
    Silence,
}

impl Reply {
    pub(crate) fn tag(&self) -> Option<u8> {
        match self {
            Self::Message(tag, _) => Some(*tag),
            Self::End | Self::Silence => None,
        }
    }

    pub(crate) fn body(&self) -> Bytes {
        match self {
            Self::Message(_, body) => body.clone(),
            Self::End | Self::Silence => Bytes::new(),
        }
    }
}

impl fmt::Display for Reply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::End => "end of the connection",
            Self::Silence => "no reply before the deadline",
            Self::Message(tag, _) => match tag {
                b'1' => "ParseComplete",
                b'2' => "BindComplete",
                b'3' => "CloseComplete",
                b'A' => "NotificationResponse",
                b'c' => "CopyDone",
                b'C' => "CommandComplete",
                b'd' => "CopyData",
                b'D' => "DataRow",
                b'E' => "ErrorResponse",
                b'G' => "CopyInResponse",
                b'H' => "CopyOutResponse",
                b'I' => "EmptyQueryResponse",
                b'K' => "BackendKeyData",
                b'n' => "NoData",
                b'N' => "NoticeResponse",
                b'R' => "Authentication",
                b's' => "PortalSuspended",
                b'S' => "ParameterStatus",
                b't' => "ParameterDescription",
                b'T' => "RowDescription",
                b'V' => "FunctionCallResponse",
                b'Z' => "ReadyForQuery",
                _ => "message of an unknown type",
            },
        };
        let body = self.body().escape_ascii().to_string().replace("\\x00", "·");
        write!(f, "{name} {body:.300}")
    }
}

/// The replies as numbered lines, with a dot for each zero byte.
pub(crate) fn transcript(replies: &[Reply]) -> String {
    let lines = (1..).zip(replies);
    let lines: Vec<_> = lines.map(|(n, reply)| format!("{n:4} {reply}")).collect();
    lines.join("\n")
}

/// The values of a result with a single column.
pub(crate) fn values(replies: &[Reply]) -> Vec<String> {
    let rows = replies.iter().filter(|r| r.tag() == Some(DATA_ROW_TAG));
    rows.map(|row| String::from_utf8_lossy(&row.body()[6..]).into_owned())
        .collect()
}
