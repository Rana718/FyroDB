//! Upstream base URL: `http[s]://host[:port][/base/path]`.

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpstreamUrl {
   pub tls: bool,
   pub host: String,
   pub port: u16,
   /// Path prefix without a trailing slash (`""` or `/proxy`).
   pub base_path: String,
   authority: String,
   host_header: String,
}

impl UpstreamUrl {
   pub fn parse(raw: &str) -> Result<Self, String> {
      let (tls, rest) = if let Some(r) = raw.strip_prefix("https://") {
         (true, r)
      } else if let Some(r) = raw.strip_prefix("http://") {
         (false, r)
      } else {
         return Err(format!(
            "upstream '{raw}' must start with http:// or https://"
         ));
      };
      let (authority, path) = match rest.find('/') {
         Some(i) => (&rest[..i], &rest[i..]),
         None => (rest, ""),
      };
      if authority.is_empty() {
         return Err(format!("upstream '{raw}' has no host"));
      }
      let default_port = if tls { 443 } else { 80 };
      let bad_port = || format!("bad port in '{raw}'");
      let (host, port) = if let Some(v6) = authority.strip_prefix('[') {
         let (h, after) = v6
            .split_once(']')
            .ok_or_else(|| format!("unterminated IPv6 host in '{raw}'"))?;
         let port = match after.strip_prefix(':') {
            Some(p) => p.parse::<u16>().map_err(|_| bad_port())?,
            None if after.is_empty() => default_port,
            None => return Err(bad_port()),
         };
         (h.to_string(), port)
      } else {
         match authority.rsplit_once(':') {
            Some((h, p)) => (h.to_string(), p.parse::<u16>().map_err(|_| bad_port())?),
            None => (authority.to_string(), default_port),
         }
      };
      if host.is_empty() {
         return Err(format!("upstream '{raw}' has no host"));
      }
      let mut base_path = path.trim_end_matches('/').to_string();
      // `OPENAI_BASE_URL`-style values end in /v1; requests carry it already.
      if base_path.ends_with("/v1") {
         base_path.truncate(base_path.len() - 3);
      }
      let authority = if host.contains(':') {
         format!("[{host}]:{port}")
      } else {
         format!("{host}:{port}")
      };
      let host_header = if port == default_port {
         host.clone()
      } else {
         format!("{host}:{port}")
      };
      Ok(Self {
         tls,
         host,
         port,
         base_path,
         authority,
         host_header,
      })
   }

   /// `host:port` for `TcpStream::connect`.
   #[inline]
   pub fn authority(&self) -> &str {
      &self.authority
   }

   /// The `Host` header value.
   #[inline]
   pub fn host_header(&self) -> &str {
      &self.host_header
   }

   pub fn join(&self, path: &str) -> String {
      format!("{}{}", self.base_path, path)
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn parses_common_upstreams() {
      let u = UpstreamUrl::parse("https://api.openai.com/v1").unwrap();
      assert_eq!((u.tls, u.port, u.base_path.as_str()), (true, 443, ""));
      assert_eq!(u.join("/v1/chat/completions"), "/v1/chat/completions");
      let u = UpstreamUrl::parse("http://localhost:8000/proxy/").unwrap();
      assert_eq!(
         (u.host.as_str(), u.port, u.base_path.as_str()),
         ("localhost", 8000, "/proxy")
      );
      assert_eq!(u.host_header(), "localhost:8000");
      let u = UpstreamUrl::parse("http://[::1]:9000").unwrap();
      assert_eq!((u.host.as_str(), u.port), ("::1", 9000));
      assert_eq!(u.authority(), "[::1]:9000");
      assert!(UpstreamUrl::parse("ftp://x").is_err());
   }
}
