//! `OpenAI` compatibility contract (Models, Chat Completions, Responses, Images, Tool protocol).

#![forbid(unsafe_code)]

pub mod caller_result;
pub mod contract;
pub(crate) mod contract_compat;
pub mod media_parts;
pub mod media_validate;
mod media_validate_img;
pub mod models;
pub mod response;
pub mod stop_filter;
pub mod structured_output;
pub mod text_filter;
pub mod thinking;
pub mod tool_namespaces;
pub mod tool_nonce;
pub mod tool_protocol;
pub mod tool_repair;
