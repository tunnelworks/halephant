//! Minimal SQL parser for halephant's routing and interception needs.
//!
//! The module is split into three layers:
//!
//! - `lexer`: chumsky character-level tokenizer — handles nested
//!   block comments, dollar-quoted strings, single-quoted strings with
//!   `''` escapes, and double-quoted identifiers with `""` escapes.
//! - `parser`: a tiny hand-written recursive-descent walker over the
//!   token slice, producing a [`Statement`] AST.
//! - `ast`: the AST — one variant per statement shape halephant
//!   cares about, with all relevant fields captured inline so
//!   consumers never need a second extraction helper.
//!
//! Public API is deliberately small: [`parse`] to get a [`Statement`].
//! Everything else is a method on the AST (see [`Statement::is_read_only`]
//! and [`Statement::is_read_write_override`]).

mod ast;
mod lexer;
mod parser;

pub use ast::{DeallocateTarget, DiscardTarget, Statement, TransactionOptions, UnlistenTarget};
pub use parser::parse;
