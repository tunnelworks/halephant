//! Scenarios of the wire protocol, against the servers of `tests/compose.yml`.
//!
//! A scenario is a client in a few lines. `compare` runs it on a direct connection and through halephant in both pool
//! modes, and every reply has to be the same, byte by byte. A scenario without a counterpart on a direct connection,
//! such as the routing to a replica, starts a `Proxy` and checks the replies itself.
//!
//! To add a scenario, copy one from the file of its subject.

mod client;
mod compare;
mod message;
mod proxy;

mod batches;
mod copy;
mod framing;
mod notifications;
mod queries;
mod replicas;
mod sessions;
mod statements;
