//! Native Gemini HTTP/2 protobuf wire codec, proxy resolver, and `h2` transport.

#![forbid(unsafe_code)]

mod h2_pool;
pub mod http1_stream;
pub mod oauth;
pub mod protobuf;
pub mod proxy;
pub mod robin;
pub mod robin_media;
pub mod robin_video;
pub mod terms;
pub mod transport;
pub mod user_agent;
