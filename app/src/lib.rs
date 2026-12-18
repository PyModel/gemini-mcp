//! Pure-Rust library modules for `gemini-gateway`.

#![forbid(unsafe_code)]
#![expect(
    missing_docs,
    clippy::missing_errors_doc,
    reason = "publish = false: only this crate's binary and tests use the API; comments stay on contracts and invariants"
)]

pub mod cli;
pub mod cli_chat;
pub mod cli_check;
pub mod cli_daemon;
pub mod cli_launch;
mod cli_login;
pub mod cli_media;
pub mod gateway;
pub mod openai;
pub mod setup_clients;
pub mod setup_clients_extra;
pub mod wire;
