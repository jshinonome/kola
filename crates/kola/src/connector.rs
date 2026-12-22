use crate::errors::KolaError;
use crate::serde6::{compress, decompress, deserialize_message, serialize};
use crate::types::{MsgType, K};
use rustls::pki_types::ServerName;
use rustls::StreamOwned;
use std::collections::VecDeque;
use std::io::{self, Read as IoRead, Write as IoWrite};
use std::net::{Shutdown, TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug)]
struct NoCertVerifier;

impl rustls::client::danger::ServerCertVerifier for NoCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

pub(crate) trait QStream: IoRead + IoWrite {
    fn shutdown(&mut self, how: Shutdown) -> io::Result<()>;
}

// the peer may have closed the connection already
fn ignore_not_connected(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(e) if e.kind() == io::ErrorKind::NotConnected => Ok(()),
        result => result,
    }
}

impl QStream for TcpStream {
    fn shutdown(&mut self, how: Shutdown) -> io::Result<()> {
        ignore_not_connected(TcpStream::shutdown(self, how))
    }
}

impl QStream for StreamOwned<rustls::ClientConnection, TcpStream> {
    fn shutdown(&mut self, how: Shutdown) -> io::Result<()> {
        self.conn.send_close_notify();
        // best effort, the socket is closed anyway
        let _ = self.flush();
        ignore_not_connected(self.sock.shutdown(how))
    }
}

/// Maximum received frame size, including its IPC header, unless configured otherwise.
pub const DEFAULT_MAX_MESSAGE_BYTES: usize = 256 * 1024 * 1024;
const HEADER_BYTES: usize = 8;
const MAX_CAPABILITY: u8 = 5;
const MAX_PENDING_ASYNC: usize = 1024;

struct Frame {
    kind: MsgType,
    payload: Vec<u8>,
}

fn protocol_max_message_bytes(capability: u8) -> u64 {
    if capability >= 5 {
        (1 << 40) - 1
    } else {
        i32::MAX as u64
    }
}

fn checked_payload_len(
    length: u64,
    capability: u8,
    receive_limit: usize,
) -> Result<usize, KolaError> {
    let limit = protocol_max_message_bytes(capability).min(receive_limit as u64);
    if length <= HEADER_BYTES as u64 || length > limit {
        return Err(KolaError::DeserializationErr(format!(
            "IPC message length {length} is outside the allowed range ({}–{limit} bytes)",
            HEADER_BYTES + 1,
        )));
    }
    Ok(length as usize - HEADER_BYTES)
}

fn allocate_payload(length: usize) -> Result<Vec<u8>, KolaError> {
    let mut payload = Vec::new();
    payload.try_reserve_exact(length).map_err(|_| {
        KolaError::DeserializationErr(format!("Could not allocate {length} bytes for IPC payload"))
    })?;
    payload.resize(length, 0);
    Ok(payload)
}

fn read_ipc_frame(
    stream: &mut dyn QStream,
    capability: u8,
    receive_limit: usize,
) -> Result<Frame, KolaError> {
    let mut header = [0; HEADER_BYTES];
    stream.read_exact(&mut header)?;
    match header[0] {
        1 => (),
        0 => return Err(KolaError::NotSupportedBigEndianErr()),
        _ => {
            return Err(KolaError::DeserializationErr(
                "Invalid IPC byte order".into(),
            ))
        }
    }
    let kind = match header[1] {
        0 => MsgType::Async,
        1 => MsgType::Sync,
        2 => MsgType::Response,
        _ => {
            return Err(KolaError::DeserializationErr(
                "Invalid IPC message type".into(),
            ))
        }
    };
    let length_size = match header[2] {
        0 => 0,
        1 => 4,
        2 if capability >= 5 => 8,
        _ => {
            return Err(KolaError::DeserializationErr(
                "Unsupported IPC compression mode".into(),
            ))
        }
    };

    let length = u64::from(u32::from_le_bytes(header[4..].try_into().unwrap()))
        | (u64::from(header[3]) << 32);
    let payload_len = checked_payload_len(length, capability, receive_limit)?;
    if length_size != 0 && payload_len <= length_size {
        return Err(KolaError::DeserializationErr(
            "Incomplete compressed IPC frame".into(),
        ));
    }
    let mut payload = allocate_payload(payload_len)?;
    stream.read_exact(&mut payload)?;

    if length_size != 0 {
        let length = if length_size == 4 {
            u64::from(u32::from_le_bytes(payload[..4].try_into().unwrap()))
        } else {
            u64::from_le_bytes(payload[..8].try_into().unwrap())
        };
        let output_len = checked_payload_len(length, capability, receive_limit)?;
        let mut output = allocate_payload(output_len)?;
        decompress(&payload, &mut output, length_size)?;
        payload = output;
    }
    Ok(Frame { kind, payload })
}

fn contains_guids(value: &K) -> bool {
    match value {
        K::Guid(_) => true,
        K::Series(series) => series.binary().is_ok(),
        K::DataFrame(table) => table
            .columns()
            .iter()
            .any(|col| col.as_materialized_series().binary().is_ok()),
        K::MixedList(items) => items.iter().any(contains_guids),
        K::Dict(items) => items.values().any(contains_guids),
        _ => false,
    }
}

pub struct Connector {
    pub enable_tls: bool,
    pub is_local: bool,
    pub port: u16,
    pub version: u8,
    pub host: String,
    pub user: String,
    pub password: String,
    pub timeout: Duration,
    /// Limit for received IPC frames, expanded payloads, and queued async data.
    pub max_message_bytes: usize,
    negotiated_capability: Option<u8>,
    pending_async: VecDeque<Vec<u8>>,
    pending_async_bytes: usize,
    stream: Option<Box<dyn QStream + Send + Sync>>,
}

impl Connector {
    pub fn new(
        host: &str,
        port: u16,
        user: &str,
        password: &str,
        enable_tls: bool,
        timeout: u64,
        version: u8,
    ) -> Self {
        let host = if host.is_empty() { "127.0.0.1" } else { host };
        let is_local = host == "127.0.0.1" || host == "localhost";
        Connector {
            host: host.to_string(),
            port,
            user: user.to_string(),
            password: password.to_string(),
            enable_tls,
            stream: None,
            is_local,
            timeout: Duration::new(timeout, 0),
            max_message_bytes: DEFAULT_MAX_MESSAGE_BYTES,
            negotiated_capability: None,
            pending_async: VecDeque::new(),
            pending_async_bytes: 0,
            version,
        }
    }

    fn requested_capability(&self) -> Result<u8, KolaError> {
        match self.version {
            1..=3 | 5 => Ok(self.version),
            // This codec supports large messages with 32-bit list counts.
            6 => Ok(MAX_CAPABILITY),
            _ => Err(KolaError::VersionErr()),
        }
    }

    fn auth(&self, q_stream: &mut impl QStream) -> Result<u8, KolaError> {
        let requested = self.requested_capability()?;
        let mut credential = format!("{}:{}", &self.user, &self.password).into_bytes();
        credential.extend_from_slice(&[requested, 0]);
        q_stream.write_all(&credential)?;
        let mut reply = [0];
        match q_stream.read_exact(&mut reply) {
            Ok(()) if matches!(reply[0], 1..=3 | 5) && reply[0] <= requested => Ok(reply[0]),
            Ok(()) => Err(KolaError::VersionErr()),
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Err(KolaError::AuthErr()),
            Err(e) => Err(e.into()),
        }
    }

    pub fn send(&mut self, msg_type: MsgType, expr: &str, args: &[K]) -> Result<(), KolaError> {
        self.send_request(msg_type, expr, args, false)
    }

    fn send_request(
        &mut self,
        msg_type: MsgType,
        expr: &str,
        args: &[K],
        as_symbol: bool,
    ) -> Result<(), KolaError> {
        let capability = self
            .negotiated_capability
            .ok_or_else(KolaError::NotConnectedErr)?;
        let stream = self
            .stream
            .as_mut()
            .ok_or_else(KolaError::NotConnectedErr)?;
        if args.len() > 8 {
            return Err(KolaError::TooManyArgumentErr());
        }
        if capability < 3 && args.iter().any(contains_guids) {
            return Err(KolaError::NotAbleToSerializeErr(
                "GUIDs require IPC capability 3 or higher".into(),
            ));
        }

        let expr = if as_symbol { expr } else { expr.trim() };
        let expr_len = if as_symbol {
            if expr.as_bytes().contains(&0) {
                return Err(KolaError::NotAbleToSerializeErr(
                    "IPC symbol contains a NUL byte".into(),
                ));
            }
            None
        } else {
            Some(i32::try_from(expr.len()).map_err(|_| KolaError::OverLengthErr())?)
        };
        let mut parts = Vec::with_capacity(args.len());
        let is_lambda =
            !as_symbol && !args.is_empty() && expr.starts_with('{') && expr.ends_with('}');
        let expr_overhead = if as_symbol { 2 } else { 6 };
        let prefix_len = HEADER_BYTES
            + expr_overhead
            + expr.len()
            + if args.is_empty() {
                0
            } else {
                6 + 2 * usize::from(is_lambda)
            };
        let mut total_len = prefix_len;
        let protocol_limit = protocol_max_message_bytes(capability);
        for arg in args {
            let body = serialize(arg)?;
            total_len = total_len
                .checked_add(body.len())
                .ok_or_else(KolaError::OverLengthErr)?;
            if total_len as u64 > protocol_limit {
                return Err(KolaError::OverLengthErr());
            }
            parts.push(body);
        }
        if total_len as u64 > protocol_limit {
            return Err(KolaError::OverLengthErr());
        }

        let compress_frame = !args.is_empty() && !self.is_local && total_len >= 10_000_000;
        let mut prefix = Vec::with_capacity(if compress_frame {
            total_len
        } else {
            prefix_len
        });
        let length_bytes = (total_len as u64).to_le_bytes();
        prefix.extend_from_slice(&[1, msg_type as u8, 0, length_bytes[4]]);
        prefix.extend_from_slice(&length_bytes[..4]);
        if !args.is_empty() {
            prefix.extend_from_slice(&[0, 0]);
            prefix.extend_from_slice(&((args.len() + 1) as u32).to_le_bytes());
            if is_lambda {
                prefix.extend_from_slice(&[100, 0]);
            }
        }
        if let Some(expr_len) = expr_len {
            prefix.extend_from_slice(&[10, 0]);
            prefix.extend_from_slice(&expr_len.to_le_bytes());
            prefix.extend_from_slice(expr.as_bytes());
        } else {
            prefix.push(245);
            prefix.extend_from_slice(expr.as_bytes());
            prefix.push(0);
        }

        let result = if compress_frame {
            for body in parts {
                prefix.extend_from_slice(&body);
            }
            stream.write_all(&compress(prefix))
        } else {
            stream
                .write_all(&prefix)
                .and_then(|()| parts.iter().try_for_each(|body| stream.write_all(body)))
        };
        if result.is_err() {
            let _ = self.shutdown();
        }
        result.map_err(KolaError::IOError)
    }

    fn read_frame(&mut self) -> Result<Frame, KolaError> {
        let capability = self
            .negotiated_capability
            .ok_or_else(KolaError::NotConnectedErr)?;
        let stream = self
            .stream
            .as_mut()
            .ok_or_else(KolaError::NotConnectedErr)?;
        let frame = read_ipc_frame(stream.as_mut(), capability, self.max_message_bytes);
        if frame.is_err() {
            let _ = self.shutdown();
        }
        frame
    }

    fn decode_frame(&mut self, payload: &[u8]) -> Result<K, KolaError> {
        let capability = self
            .negotiated_capability
            .ok_or_else(KolaError::NotConnectedErr)?;
        let value = deserialize_message(payload, capability >= 3);
        if matches!(value, Err(ref e) if !matches!(e, KolaError::ServerErr(_))) {
            let _ = self.shutdown();
        }
        value
    }

    pub fn receive(&mut self) -> Result<K, KolaError> {
        if let Some(payload) = self.pending_async.pop_front() {
            self.pending_async_bytes -= HEADER_BYTES + payload.len();
            self.decode_frame(&payload)
        } else {
            let frame = self.read_frame()?;
            self.decode_frame(&frame.payload)
        }
    }

    pub fn connect(&mut self) -> Result<(), KolaError> {
        if let Some(_stream) = &self.stream {
            Ok(())
        } else {
            self.requested_capability()?;
            let socket = format!("{}:{}", &self.host, self.port);
            let mut tcp_stream = if self.timeout.is_zero() {
                match TcpStream::connect(&socket) {
                    Ok(stream) => stream,
                    Err(e) => return Err(KolaError::IOError(e)),
                }
            } else {
                // try every resolved address, same as TcpStream::connect
                let mut result = Err(KolaError::FailedToConnectErr(format!(
                    "Failed to connect to {}",
                    socket
                )));
                for addr in socket.to_socket_addrs().map_err(KolaError::IOError)? {
                    match TcpStream::connect_timeout(&addr, self.timeout) {
                        Ok(stream) => {
                            result = Ok(stream);
                            break;
                        }
                        Err(e) => result = Err(KolaError::IOError(e)),
                    }
                }
                result?
            };
            tcp_stream.set_nodelay(true)?;
            if !self.timeout.is_zero() {
                tcp_stream
                    .set_read_timeout(Some(self.timeout))
                    .map_err(KolaError::IOError)?;
                tcp_stream.set_write_timeout(Some(self.timeout))?;
            }

            if self.enable_tls {
                let config = rustls::ClientConfig::builder_with_provider(Arc::new(
                    rustls::crypto::ring::default_provider(),
                ))
                .with_safe_default_protocol_versions()
                .map_err(|e| KolaError::Err(e.to_string()))?
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(NoCertVerifier))
                .with_no_client_auth();
                let server_name = ServerName::try_from(self.host.as_str())
                    .map_err(|_| KolaError::Err(format!("Invalid host {}", self.host)))?
                    .to_owned();
                let conn = rustls::ClientConnection::new(Arc::new(config), server_name)
                    .map_err(|e| KolaError::Err(e.to_string()))?;
                let mut tls_stream = StreamOwned::new(conn, tcp_stream);
                self.negotiated_capability = Some(self.auth(&mut tls_stream)?);
                self.stream = Some(Box::new(tls_stream));
                Ok(())
            } else {
                self.negotiated_capability = Some(self.auth(&mut tcp_stream)?);
                self.stream = Some(Box::new(tcp_stream));
                Ok(())
            }
        }
    }

    pub fn shutdown(&mut self) -> Result<(), KolaError> {
        self.negotiated_capability = None;
        self.pending_async.clear();
        self.pending_async_bytes = 0;
        let mut stream = self.stream.take().ok_or_else(KolaError::NotConnectedErr)?;
        stream.shutdown(Shutdown::Both).map_err(KolaError::IOError)
    }

    pub fn execute(&mut self, expr: &str, args: &[K]) -> Result<K, KolaError> {
        self.execute_request(expr, args, false)
    }

    /// Send a synchronous request with a symbol as the request head.
    pub fn execute_symbol(&mut self, symbol: &str, args: &[K]) -> Result<K, KolaError> {
        self.execute_request(symbol, args, true)
    }

    fn execute_request(&mut self, expr: &str, args: &[K], as_symbol: bool) -> Result<K, KolaError> {
        if self.stream.is_none() {
            self.connect()?;
        }
        self.send_request(MsgType::Sync, expr, args, as_symbol)?;
        loop {
            let frame = self.read_frame()?;
            match frame.kind {
                MsgType::Response => return self.decode_frame(&frame.payload),
                MsgType::Async => {
                    let bytes = self
                        .pending_async_bytes
                        .saturating_add(HEADER_BYTES + frame.payload.len());
                    if bytes > self.max_message_bytes
                        || self.pending_async.len() >= MAX_PENDING_ASYNC
                    {
                        let _ = self.shutdown();
                        return Err(KolaError::DeserializationErr(
                            "IPC async queue limit exceeded".into(),
                        ));
                    }
                    self.pending_async.push_back(frame.payload);
                    self.pending_async_bytes = bytes;
                }
                MsgType::Sync => {
                    let _ = self.shutdown();
                    return Err(KolaError::DeserializationErr(
                        "Incoming IPC sync requests require a callback".into(),
                    ));
                }
            }
        }
    }

    pub fn execute_async(&mut self, expr: &str, args: &[K]) -> Result<(), KolaError> {
        self.execute_async_request(expr, args, false)
    }

    /// Send an asynchronous request with a symbol as the request head.
    pub fn execute_async_symbol(&mut self, symbol: &str, args: &[K]) -> Result<(), KolaError> {
        self.execute_async_request(symbol, args, true)
    }

    fn execute_async_request(
        &mut self,
        expr: &str,
        args: &[K],
        as_symbol: bool,
    ) -> Result<(), KolaError> {
        if self.stream.is_none() {
            self.connect()?;
        }
        self.send_request(MsgType::Async, expr, args, as_symbol)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::generate_j6_ipc_msg;
    use polars::prelude::{NamedFrom, Series};
    use rustls::client::danger::ServerCertVerifier;
    use std::io::Cursor;
    use std::sync::Mutex;

    #[derive(Default)]
    struct MemoryStream {
        input: Cursor<Vec<u8>>,
        output: Arc<Mutex<Vec<u8>>>,
    }

    impl IoRead for MemoryStream {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.input.read(buf)
        }
    }

    impl IoWrite for MemoryStream {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.output.lock().unwrap().write(buf)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl QStream for MemoryStream {
        fn shutdown(&mut self, _: Shutdown) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn auth_uses_supported_capability_and_reports_the_peer_choice() {
        let connector = Connector::new("localhost", 5000, "user", "pass", false, 0, 6);
        let mut stream = MemoryStream {
            input: Cursor::new(vec![3]),
            ..MemoryStream::default()
        };
        assert_eq!(connector.auth(&mut stream).unwrap(), 3);
        assert_eq!(*stream.output.lock().unwrap(), b"user:pass\x05\0");
    }

    #[test]
    fn symbol_requests_encode_the_symbol_as_the_request_head() {
        let mut connector = Connector::new("localhost", 5000, "", "", false, 0, 5);
        let output = Arc::new(Mutex::new(Vec::new()));
        connector.negotiated_capability = Some(3);
        connector.stream = Some(Box::new(MemoryStream {
            input: Cursor::new(generate_j6_ipc_msg(MsgType::Response, false, K::I64(42)).unwrap()),
            output: Arc::clone(&output),
        }));

        assert_eq!(
            connector
                .execute_symbol(".api.lookup", &[K::I64(7)])
                .unwrap(),
            K::I64(42)
        );
        connector
            .execute_async_symbol(".api.update", &[K::Symbol("trade".into())])
            .unwrap();
        connector.execute_async_symbol("status", &[]).unwrap();
        assert!(matches!(
            connector.execute_async_symbol("bad\0name", &[]),
            Err(KolaError::NotAbleToSerializeErr(_))
        ));

        let expected = [
            generate_j6_ipc_msg(
                MsgType::Sync,
                false,
                K::MixedList(vec![K::Symbol(".api.lookup".into()), K::I64(7)]),
            )
            .unwrap(),
            generate_j6_ipc_msg(
                MsgType::Async,
                false,
                K::MixedList(vec![
                    K::Symbol(".api.update".into()),
                    K::Symbol("trade".into()),
                ]),
            )
            .unwrap(),
            generate_j6_ipc_msg(MsgType::Async, false, K::Symbol("status".into())).unwrap(),
        ]
        .concat();
        assert_eq!(*output.lock().unwrap(), expected);
    }

    #[test]
    fn sync_preserves_pending_async_messages_in_arrival_order() {
        let mut connector = Connector::new("localhost", 5000, "", "", false, 0, 5);
        let bytes = [
            generate_j6_ipc_msg(MsgType::Async, false, K::I64(11)).unwrap(),
            generate_j6_ipc_msg(MsgType::Async, false, K::I64(12)).unwrap(),
            generate_j6_ipc_msg(MsgType::Response, false, K::I64(42)).unwrap(),
        ]
        .concat();
        connector.negotiated_capability = Some(3);
        connector.stream = Some(Box::new(MemoryStream {
            input: Cursor::new(bytes),
            ..MemoryStream::default()
        }));

        assert_eq!(connector.execute("40+2", &[]).unwrap(), K::I64(42));
        assert_eq!(connector.receive().unwrap(), K::I64(11));
        assert_eq!(connector.receive().unwrap(), K::I64(12));
        assert_eq!(connector.pending_async_bytes, 0);
    }

    #[test]
    fn receive_respects_capability_and_limits_both_frame_sizes() {
        let length = u64::from(i32::MAX as u32) + 1;
        assert!(checked_payload_len(length, 3, usize::MAX).is_err());
        assert!(checked_payload_len(length, 5, usize::MAX).is_ok());

        let value = K::Series(Series::new("boolean".into(), vec![true; 2000]));
        let plain_len = generate_j6_ipc_msg(
            MsgType::Response,
            false,
            K::Series(Series::new("boolean".into(), vec![true; 2000])),
        )
        .unwrap()
        .len();
        let compressed = generate_j6_ipc_msg(MsgType::Response, true, value).unwrap();
        assert!(compressed.len() < plain_len);
        for limit in [compressed.len() - 1, compressed.len()] {
            let mut stream = MemoryStream {
                input: Cursor::new(compressed.clone()),
                ..MemoryStream::default()
            };
            assert!(read_ipc_frame(&mut stream, 3, limit).is_err());
        }
        let mut stream = MemoryStream {
            input: Cursor::new(compressed),
            ..MemoryStream::default()
        };
        let frame = read_ipc_frame(&mut stream, 3, plain_len).unwrap();
        assert_eq!(
            deserialize_message(&frame.payload, true).unwrap(),
            K::Series(Series::new("boolean".into(), vec![true; 2000]))
        );
    }

    #[test]
    fn tls_server_name_accepts_ip_and_rejects_invalid_host() {
        assert!(ServerName::try_from("localhost").is_ok());
        assert!(ServerName::try_from("127.0.0.1").is_ok());
        assert!(ServerName::try_from("::1").is_ok());
        assert!(ServerName::try_from("invalid host").is_err());
    }

    #[test]
    fn tls_client_config_builds_without_panic() {
        let _config = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("failed to set protocol versions")
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(NoCertVerifier))
        .with_no_client_auth();
    }

    #[test]
    fn no_cert_verifier_returns_supported_schemes() {
        let verifier = NoCertVerifier;
        let schemes = verifier.supported_verify_schemes();
        assert!(!schemes.is_empty(), "should return at least one scheme");
    }
}
