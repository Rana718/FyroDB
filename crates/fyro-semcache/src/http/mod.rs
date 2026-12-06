//! Just enough HTTP/1.1 for an OpenAI-compatible reverse proxy.

pub mod body;
pub mod client;
pub mod message;
pub mod url;

pub use message::{Headers, Request, Response};
pub use url::UpstreamUrl;
