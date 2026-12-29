//! Per-client prepared statement state and server-side rewriting.
//!
//! When a server connection is reassigned between clients in
//! transaction-mode pooling, prepared statements from the previous
//! client do not exist on the new server. This module solves the
//! problem by:
//!
//! 1. Intercepting `Parse` messages and assigning canonical names
//!    based on a hash of the query text and parameter types.
//! 2. Maintaining a per-client mapping from client-side names to
//!    canonical names.
//! 3. Transparently re-preparing a statement that the server
//!    connection lacks. Each [`ServerConn`] knows its statements.
//!
//! The global, reference-counted store of Parse messages lives in
//! [`crate::pool::prepared::StatementStore`].

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Context;
use sha2::{Digest, Sha256};
use tracing::trace;

use crate::connections::server::ServerConn;
use crate::pool::PoolManager;
use crate::pool::prepared::StatementStore;
use crate::proto::frame::Frame;
use crate::proto::frontend::{self, Bind, Parse, Target};

// ---------------------------------------------------------------------------
// Canonical name generation
// ---------------------------------------------------------------------------

/// Compute a canonical statement name from the query text, the encoding that
/// gives its bytes a meaning, and the parameter types. Identical queries
/// produce the same canonical name, enabling deduplication across clients.
pub fn canonical_name(encoding: &[u8], query: &[u8], types: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(encoding);
    hasher.update(b"\0");
    hasher.update(query);
    hasher.update(b"\0");
    hasher.update(types);
    let hash = hasher.finalize();
    format!(
        "_hp_{:016x}",
        u64::from_le_bytes(
            hash[..8]
                .try_into()
                .expect("SHA-256 produces at least 8 bytes"),
        )
    )
}

// ---------------------------------------------------------------------------
// Per-client state
// ---------------------------------------------------------------------------

/// Tracks the client-side → canonical name mapping for a single client session.
#[derive(Default)]
pub struct ClientPrepared {
    /// client statement name → canonical name (includes `""` for unnamed)
    names: HashMap<Vec<u8>, String>,
}

impl ClientPrepared {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a client-side name for a Parse, returning the canonical name.
    /// Works for both named and unnamed (`""`) statements — unnamed
    /// entries are tracked the same way so `Bind("")` in a subsequent
    /// transaction resolves to the canonical name and gets re-prepared
    /// on a fresh server connection automatically.
    pub fn register(
        &mut self,
        encoding: &[u8],
        parse: &Parse,
        store: &mut StatementStore,
    ) -> String {
        let canon = canonical_name(encoding, &parse.query, &parse.types);
        match self.names.insert(parse.name.to_vec(), canon.clone()) {
            Some(ref old_canon) if old_canon == &canon => {
                // Same canonical — no ref-count change needed.
            }
            Some(old_canon) => {
                store.add_ref(canon.clone(), parse);
                store.release(&old_canon);
            }
            None => {
                store.add_ref(canon.clone(), parse);
            }
        }
        canon
    }

    /// Look up the canonical name for a client-side statement name.
    /// Returns `None` if the name isn't tracked (first use, or the
    /// client never sent a `Parse` for it).
    pub fn resolve(&self, client_name: &[u8]) -> Option<&str> {
        self.names.get(client_name).map(String::as_str)
    }

    /// Remove a client-side name mapping (client sent Close for this statement).
    pub fn remove(&mut self, client_name: &[u8], store: &mut StatementStore) {
        if let Some(canon) = self.names.remove(client_name) {
            store.release(&canon);
        }
    }

    /// Release all references held by this client. Call when the client
    /// disconnects to allow the global store to reclaim memory.
    pub fn release_all(&mut self, store: &mut StatementStore) {
        for canon in self.names.values() {
            store.release(canon);
        }
        self.names.clear();
    }
}

/// RAII holder for a session's [`ClientPrepared`] that releases every
/// statement-store reference on drop — including when the client task is
/// cancelled mid-`await`, where an explicit cleanup after the forward
/// loop would never run. Shared by both pool modes.
pub(super) struct PreparedGuard {
    pub(super) inner: ClientPrepared,
    pub(super) pools: Arc<PoolManager>,
}

impl Drop for PreparedGuard {
    fn drop(&mut self) {
        let mut store = self.pools.stmt_store.lock();
        self.inner.release_all(&mut store);
    }
}

// ---------------------------------------------------------------------------
// Outbound rewriting + server-side preparation
// ---------------------------------------------------------------------------

/// Sends a message of the client to the server, under the canonical name of its statement.
///
/// The server answers every message, so each reply comes in its place. Where the message has nothing
/// to do, it names the unnamed statement of the server, which serves no client.
pub(super) async fn forward(
    msg: Frame,
    client_prepared: &mut ClientPrepared,
    server: &mut ServerConn,
    pools: &PoolManager,
) -> anyhow::Result<()> {
    let msg = match msg.tag {
        frontend::PARSE => {
            let parse = Parse::read(&msg)?;
            let encoding = server.params.get(&b"client_encoding"[..]);
            let encoding = encoding.map_or(&[][..], |report| &report.body);
            let canon = client_prepared.register(encoding, &parse, &mut pools.stmt_store.lock());
            if !server.holds(&canon) {
                let parse = frontend::parse(canon.as_bytes(), &parse.query, &parse.types);
                return Ok(server.prepare(&canon, parse, false).await?);
            }
            frontend::parse(b"", b"", &[0; 2])
        }
        frontend::BIND => {
            let bind = Bind::read(&msg)?;
            if let Some(canon) = client_prepared.resolve(&bind.statement) {
                ensure_prepared(canon, server, pools).await?;
                frontend::bind(&bind.portal, canon.as_bytes(), &bind.rest)
            } else {
                msg
            }
        }
        frontend::DESCRIBE => {
            let target = Target::read(&msg)?;
            if target.kind == frontend::STATEMENT
                && let Some(canon) = client_prepared.resolve(&target.name)
            {
                ensure_prepared(canon, server, pools).await?;
                frontend::describe(target.kind, canon.as_bytes())
            } else {
                msg
            }
        }
        frontend::CLOSE => {
            let target = Target::read(&msg)?;
            if target.kind == frontend::STATEMENT {
                client_prepared.remove(&target.name, &mut pools.stmt_store.lock());
                frontend::close(target.kind, b"")
            } else {
                msg
            }
        }
        _ => msg,
    };
    trace!(?msg, "client -> server");
    Ok(server.send(msg).await?)
}

/// Prepares a statement for a client that prepared it on another connection.
async fn ensure_prepared(
    canon: &str,
    server: &mut ServerConn,
    pools: &PoolManager,
) -> anyhow::Result<()> {
    if server.holds(canon) {
        return Ok(());
    }
    let parse = pools.stmt_store.lock().get(canon).cloned();
    let parse = parse.with_context(|| format!("no stored Parse for the statement {canon}"))?;
    Ok(server.prepare(canon, parse, true).await?)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    const NO_TYPES: &[u8] = b"\0\0";

    fn parse(name: &'static str, query: &'static str) -> Parse {
        Parse {
            name: name.into(),
            query: query.into(),
            types: NO_TYPES.into(),
        }
    }

    #[test]
    fn canonical_name_deterministic() {
        let a = canonical_name(b"", b"SELECT 1", NO_TYPES);
        let b = canonical_name(b"", b"SELECT 1", NO_TYPES);
        assert_eq!(a, b);
        assert!(a.starts_with("_hp_"));
    }

    #[test]
    fn canonical_name_differs_by_query() {
        let a = canonical_name(b"", b"SELECT 1", NO_TYPES);
        let b = canonical_name(b"", b"SELECT 2", NO_TYPES);
        assert_ne!(a, b);
    }

    #[test]
    fn canonical_name_differs_by_params() {
        let a = canonical_name(b"", b"SELECT $1", b"\0\x01\0\0\0\x17"); // int4
        let b = canonical_name(b"", b"SELECT $1", b"\0\x01\0\0\0\x19"); // text
        assert_ne!(a, b);
    }

    #[test]
    fn client_register_and_resolve() {
        let mut store = StatementStore::new();
        let mut client = ClientPrepared::new();

        let parse = parse("my_stmt", "SELECT 1");

        let canon = client.register(b"", &parse, &mut store);
        assert_eq!(client.resolve(b"my_stmt"), Some(canon.as_str()));
        assert!(store.get(&canon).is_some());
    }

    #[test]
    fn client_unnamed_tracked() {
        let mut store = StatementStore::new();
        let mut client = ClientPrepared::new();

        let parse = parse("", "SELECT 1");

        let canon = client.register(b"", &parse, &mut store);
        assert_eq!(client.resolve(b""), Some(canon.as_str()));
        assert!(store.get(&canon).is_some());
    }

    #[test]
    fn client_unnamed_replaced_by_new_parse() {
        let mut store = StatementStore::new();
        let mut client = ClientPrepared::new();

        let parse1 = parse("", "SELECT 1");
        let parse2 = parse("", "SELECT 2");

        let canon1 = client.register(b"", &parse1, &mut store);
        let canon2 = client.register(b"", &parse2, &mut store);
        assert_ne!(canon1, canon2);

        // The unnamed slot now points to the second query.
        assert_eq!(client.resolve(b""), Some(canon2.as_str()));
        // First query's refcount dropped to zero — removed from store.
        assert!(store.get(&canon1).is_none());
        assert!(store.get(&canon2).is_some());
    }

    #[test]
    fn reparse_same_query_does_not_leak_refcount() {
        let mut store = StatementStore::new();
        let mut client = ClientPrepared::new();

        let parse = parse("", "SELECT 1");

        let canon = client.register(b"", &parse, &mut store);
        // Re-register the exact same query — refcount must stay at 1.
        client.register(b"", &parse, &mut store);
        client.register(b"", &parse, &mut store);

        // release_all releases one ref — should reach zero.
        client.release_all(&mut store);
        assert!(
            store.get(&canon).is_none(),
            "store entry should be gone after release_all, but refcount leaked"
        );
    }

    #[test]
    fn client_remove() {
        let mut store = StatementStore::new();
        let mut client = ClientPrepared::new();

        let parse = parse("s1", "SELECT 1");

        client.register(b"", &parse, &mut store);
        assert!(client.resolve(b"s1").is_some());
        client.remove(b"s1", &mut store);
        assert!(client.resolve(b"s1").is_none());
    }

    #[test]
    fn deduplication_across_clients() {
        let mut store = StatementStore::new();
        let mut client_a = ClientPrepared::new();
        let mut client_b = ClientPrepared::new();

        let parse_a = parse("s1", "SELECT 1");
        let parse_b = parse("s1", "SELECT 1");

        let canon_a = client_a.register(b"", &parse_a, &mut store);
        let canon_b = client_b.register(b"", &parse_b, &mut store);

        // Same query text → same canonical name.
        assert_eq!(canon_a, canon_b);
    }

    #[test]
    fn no_collision_different_queries_same_client_name() {
        let mut store = StatementStore::new();
        let mut client_a = ClientPrepared::new();
        let mut client_b = ClientPrepared::new();

        let parse_a = parse("s1", "SELECT 1");
        let parse_b = parse("s1", "SELECT 2");

        let canon_a = client_a.register(b"", &parse_a, &mut store);
        let canon_b = client_b.register(b"", &parse_b, &mut store);

        // Same client name, different queries → different canonical names.
        assert_ne!(canon_a, canon_b);
    }

    #[test]
    fn store_refcount_cleanup() {
        let mut store = StatementStore::new();
        let mut client_a = ClientPrepared::new();
        let mut client_b = ClientPrepared::new();

        let parse = parse("s1", "SELECT 1");

        let canon = client_a.register(b"", &parse, &mut store);
        client_b.register(b"", &parse, &mut store);

        // Both clients reference it — store has the entry.
        assert!(store.get(&canon).is_some());

        // Release client A — refcount drops to 1, still in store.
        client_a.release_all(&mut store);
        assert!(store.get(&canon).is_some());

        // Release client B — refcount drops to 0, removed from store.
        client_b.release_all(&mut store);
        assert!(store.get(&canon).is_none());
    }

    #[test]
    fn remove_decrements_refcount() {
        let mut store = StatementStore::new();
        let mut client = ClientPrepared::new();

        let parse = parse("s1", "SELECT 1");

        let canon = client.register(b"", &parse, &mut store);
        assert!(store.get(&canon).is_some());

        client.remove(b"s1", &mut store);
        // Single reference removed — gone from store.
        assert!(store.get(&canon).is_none());
    }
}
