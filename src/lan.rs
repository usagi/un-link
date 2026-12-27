//! Explicit QUIC over UDP. All members with the same code form one trust group.
//! Use separate routes for LAN. A label or address is not an authenticated identity.
use super::*;
use quinn::{
	Connection, Endpoint,
	crypto::rustls::{QuicClientConfig, QuicServerConfig},
};
use rustls::pki_types::PrivatePkcs8KeyDer;
use std::net::SocketAddr;
#[path = "code.rs"]
mod code;
pub use code::Code;
const ALPN: &[u8] = b"un-link/1";
const DNS: &str = "group.un-link.invalid";

/// SHA-256 over the authenticated leaf SubjectPublicKeyInfo DER.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PeerId(pub [u8; 32]);

fn fingerprint(leaf: &rustls::pki_types::CertificateDer<'_>) -> io::Result<PeerId> {
	let cert = webpki::EndEntityCert::try_from(leaf).map_err(|_| bad())?;
	let hash = ring::digest::digest(&ring::digest::SHA256, cert.subject_public_key_info().as_ref());
	Ok(PeerId(hash.as_ref().try_into().map_err(|_| bad())?))
}
fn check_peer(connection: &Connection, expected: Option<PeerId>) -> io::Result<()> {
	if let Some(expected) = expected {
		let chain = connection
			.peer_identity()
			.ok_or_else(bad)?
			.downcast::<Vec<rustls::pki_types::CertificateDer<'static>>>()
			.map_err(|_| bad())?;
		if fingerprint(chain.first().ok_or_else(bad)?)? != expected {
			return Err(io::ErrorKind::PermissionDenied.into());
		}
	}
	Ok(())
}
/// Device secret. Persist only in the application's protected credential store.
pub struct Identity(rcgen::KeyPair);
impl Identity {
	pub fn generate() -> io::Result<Self> {
		rcgen::KeyPair::generate().map(Self).map_err(io::Error::other)
	}
	pub fn from_pkcs8(secret: &[u8]) -> io::Result<Self> {
		rcgen::KeyPair::try_from(secret).map(Self).map_err(io::Error::other)
	}
	pub fn secret_pkcs8(&self) -> Vec<u8> {
		self.0.serialize_der()
	}
}

/// Create once per process, outside latency-sensitive tasks. No credential is advertised.
#[derive(Clone)]
pub struct Credentials {
	own: PeerId,
	expected: Option<PeerId>,
	server: quinn::ServerConfig,
	client: quinn::ClientConfig,
}
impl Credentials {
	pub fn new(code: &Code) -> io::Result<Self> {
		Self::with_identity(code, &Identity::generate()?)
	}
	pub fn expected_peer(&self) -> Option<PeerId> {
		self.expected
	}
	pub fn peer_id(&self) -> PeerId {
		self.own
	}
	/// Only accept this device on subsequent inbound and outbound connections.
	/// Provision the expected fingerprint through a trusted channel.
	pub fn pinned(mut self, expected: PeerId) -> Self {
		self.expected = Some(expected);
		self
	}
	pub fn with_identity(code: &Code, identity: &Identity) -> io::Result<Self> {
		use rcgen::*;
		fn other(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
			io::Error::other(e)
		}
		let ca = code.root()?;
		let mut params = CertificateParams::default();
		params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
		params.distinguished_name.push(DnType::CommonName, DNS);
		let mut trust = rustls::RootCertStore::empty();
		trust.add(params.self_signed(&ca).map_err(other)?.der().clone()).map_err(other)?;
		let key = &identity.0;
		let cert = CertificateParams::new(vec![DNS.into()])
			.map_err(other)?
			.signed_by(key, &Issuer::from_params(&params, &ca))
			.map_err(other)?;
		let chain = vec![cert.der().clone()];
		let private = || PrivatePkcs8KeyDer::from(key.serialize_der()).into();
		// Match Quinn and rcgen ring backend without installing a process-wide provider.
		#[allow(deprecated)]
		let provider = Arc::new(rustls::crypto::ring::default_provider());
		let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(Arc::new(trust.clone()), provider.clone())
			.build()
			.map_err(other)?;
		let mut server = rustls::ServerConfig::builder_with_provider(provider.clone())
			.with_protocol_versions(&[&rustls::version::TLS13])
			.map_err(other)?
			.with_client_cert_verifier(verifier)
			.with_single_cert(chain.clone(), private())
			.map_err(other)?;
		server.alpn_protocols = vec![ALPN.into()];
		let mut client = rustls::ClientConfig::builder_with_provider(provider)
			.with_protocol_versions(&[&rustls::version::TLS13])
			.map_err(other)?
			.with_root_certificates(trust)
			.with_client_auth_cert(chain, private())
			.map_err(other)?;
		client.alpn_protocols = vec![ALPN.into()];
		let mut server = quinn::ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(server).map_err(other)?));
		let mut client = quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(client).map_err(other)?));
		let mut config = quinn::TransportConfig::default();
		config
			.max_concurrent_bidi_streams(1u8.into())
			.max_concurrent_uni_streams(0u8.into())
			.datagram_receive_buffer_size(Some(2 * MAX))
			.datagram_send_buffer_size(2 * MAX)
			.keep_alive_interval(Some(Duration::from_secs(2)));
		let config = Arc::new(config);
		client.transport_config(config.clone());
		server.transport_config(config);
		Ok(Self {
			server,
			client,
			own: fingerprint(cert.der())?,
			expected: None,
		})
	}
	/// Read-only even if a local table is reused. The bound address includes the actual port if given port zero.
	pub fn serve(&self, bind: SocketAddr, routes: Routes) -> io::Result<(SocketAddr, Server)> {
		let mut readonly = routes;
		for (_, commands) in readonly.0.values_mut() {
			*commands = None;
		}
		self.serve_with_commands(bind, readonly)
	}
	/// Explicitly trust every admitted peer (all code holders unless pinned) for the routes with a command sender.
	/// Validate target and session in the application before acting.
	pub fn serve_with_commands(&self, bind: SocketAddr, routes: Routes) -> io::Result<(SocketAddr, Server)> {
		let runtime = quinn::default_runtime().ok_or_else(|| io::Error::other("no async runtime"))?;
		let socket = runtime.wrap_udp_socket(std::net::UdpSocket::bind(bind)?)?;
		let endpoint =
			Endpoint::new_with_abstract_socket(quinn::EndpointConfig::default(), Some(self.server.clone()), socket.clone(), runtime)?;
		let (signal, mut stop) = oneshot::channel();
		let expected = self.expected;
		let here = endpoint.local_addr()?;
		let routes = Arc::new(routes);
		let task = tokio::spawn(async move {
			let mut peers = tokio::task::JoinSet::new();
			loop {
				tokio::select! {
					_=&mut stop=>{
						endpoint.close(0u32.into(),b"shutdown");
						peers.shutdown().await;
						endpoint.wait_idle().await;
						drop(endpoint);
						// The endpoint driver can outlive wait_idle. Keep the last
						// socket reference here so shutdown includes the OS close.
						while Arc::strong_count(&socket)>1 {
							tokio::time::sleep(Duration::from_millis(1)).await;
						}
						drop(socket);
						return Ok(());
					}
					incoming=endpoint.accept()=>{
						let Some(incoming)=incoming else{return Ok(())};
						if peers.len()>=64 {incoming.refuse();continue}
						let routes=routes.clone();
						peers.spawn(async move{
							let link=timeout(DEADLINE,async move{
								let c=incoming.await?;check_peer(&c,expected)?;
								let (w,r)=c.accept_bi().await?;
								Ok::<_,io::Error>(Link{w:Box::new(w),r:Box::new(r),dg:Some(c)})
							}).await??;
							link.serve(routes).await
						});
					}
					_=peers.join_next(),if !peers.is_empty()=>{}
				}
			}
		});
		Ok((here, Server(task, Some(signal))))
	}
	pub async fn subscribe(&self, addr: SocketAddr, topic: &str, wait: Duration) -> io::Result<Subscription> {
		timeout(wait, async {
			let bind = if addr.is_ipv4() {
				SocketAddr::from(([0; 4], 0))
			} else {
				SocketAddr::from(([0; 16], 0))
			};
			let endpoint = Endpoint::client(bind)?;
			let c = endpoint
				.connect_with(self.client.clone(), addr, DNS)
				.map_err(io::Error::other)?
				.await?;
			check_peer(&c, self.expected)?;
			let (w, r) = c.open_bi().await?;
			Link {
				w: Box::new(w),
				r: Box::new(r),
				dg: Some(c),
			}
			.subscribe(topic)
			.await
		})
		.await?
	}
}

const CHUNK: usize = 1100;
fn fragment(p: &Record, i: usize) -> Bytes {
	use bytes::{BufMut, BytesMut};
	let start = i * CHUNK;
	let data = &p.data[start..p.data.len().min(start + CHUNK)];
	let mut buf = BytesMut::with_capacity(19 + data.len());
	buf.extend_from_slice(MAGIC);
	buf.put_u8(FRAME);
	buf.put_u64(p.id);
	buf.put_u32(p.data.len() as u32);
	buf.put_u16(i as u16);
	buf.extend_from_slice(data);
	buf.freeze()
}
pub(super) fn send(c: &Connection, p: Record) -> io::Result<()> {
	for i in 0..p.data.len().div_ceil(CHUNK).max(1) {
		c.send_datagram(fragment(&p, i)).map_err(io::Error::other)?;
	}
	Ok(())
}
#[derive(Default)]
struct Assembly {
	seq: u64,
	data: Vec<u8>,
	seen: Vec<bool>,
	remaining: usize,
}
impl Assembly {
	fn push(&mut self, bytes: &[u8]) -> io::Result<Option<Message>> {
		if bytes.len() < 19 || &bytes[..4] != MAGIC || bytes[4] != FRAME {
			return Err(bad());
		}
		let seq = u64::from_be_bytes(bytes[5..13].try_into().unwrap());
		let len = u32::from_be_bytes(bytes[13..17].try_into().unwrap()) as usize;
		let i = u16::from_be_bytes(bytes[17..19].try_into().unwrap()) as usize;
		let start = i * CHUNK;
		let n = len.div_ceil(CHUNK).max(1);
		if seq == 0 || len > MAX || i >= n || bytes.len() != 19 + (len - start).min(CHUNK) {
			return Err(bad());
		}
		if seq < self.seq || (seq == self.seq && self.remaining == 0) {
			return Ok(None);
		}
		if seq > self.seq {
			self.seq = seq;
			self.data = vec![0; len];
			self.seen = vec![false; n];
			self.remaining = n;
		}
		if self.data.len() != len {
			return Err(bad());
		}
		if !self.seen[i] {
			self.data[start..start + bytes.len() - 19].copy_from_slice(&bytes[19..]);
			self.seen[i] = true;
			self.remaining -= 1;
		}
		Ok((self.remaining == 0).then(|| Message {
			kind: Kind::Frame,
			sequence: seq,
			data: std::mem::take(&mut self.data).into(),
		}))
	}
}
pub(super) async fn receive(c: Connection, tx: &watch::Sender<Option<Message>>) -> io::Result<()> {
	let mut a = Assembly::default();
	loop {
		if let Some(msg) = a.push(&c.read_datagram().await?)? {
			tx.send_replace(Some(msg));
		}
	}
}
#[cfg(test)]
mod tests {
	use super::*;
	#[test]
	fn loss_reorder_duplicate_and_malformed() {
		let mut a = Assembly::default();
		let x = Record::new(FRAME, 1, vec![1; 2000]);
		let y = Record::new(FRAME, 2, vec![2; 2000]);
		for f in [fragment(&x, 0), fragment(&y, 1), fragment(&y, 1), fragment(&x, 1)] {
			assert!(a.push(&f).unwrap().is_none())
		}
		assert_eq!(a.push(&fragment(&y, 0)).unwrap().unwrap().data, y.data);
		assert!(a.push(&fragment(&y, 0)).unwrap().is_none());
		let mut bad = fragment(&x, 0).to_vec();
		bad[13] = 255;
		assert!(a.push(&bad).is_err());
	}
}
