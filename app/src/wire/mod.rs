//! Native Gemini HTTP/2 protobuf wire codec, proxy resolver, and `h2` transport.

#![forbid(unsafe_code)]

pub mod h2_dial;
pub(crate) mod h2_pool;
pub mod http1_stream;
pub mod oauth;
pub mod passive_quota;
pub mod protobuf;
pub mod proxy;
pub mod robin;
pub mod robin_media;
mod robin_meta;
pub mod robin_video;
pub mod terms;
pub mod transport;
pub mod user_agent;
