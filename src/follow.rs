//! Explicit connection epochs. Only subscription intent survives a disconnect.
use super::*;
#[derive(Clone)]
pub enum Target {
	#[cfg(feature = "local")]
	Local(String),
	#[cfg(feature = "lan")]
	Quic(std::net::SocketAddr, Arc<lan::Credentials>),
}

#[derive(Debug)]
pub enum Update {
	Connected { epoch: u64 },
	Received { epoch: u64, message: Message },
	Disconnected { epoch: u64, error: io::Error },
}
/// Pull-driven reconnect for a known address. No multicast, no fallback to another peer.
/// A connection error is observable and the next poll retries with bounded backoff.
pub struct Follow {
	target: Target,
	topic: String,
	epoch: u64,
	live: Option<Subscription>,
	retry: Option<tokio::time::Instant>,
	delay: Duration,
}
impl Follow {
	pub fn new(target: Target, topic: &str) -> io::Result<Self> {
		if !valid(topic) {
			return Err(io::ErrorKind::InvalidInput.into());
		}
		Ok(Self {
			target,
			topic: topic.into(),
			epoch: 0,
			live: None,
			retry: None,
			delay: Duration::from_millis(100),
		})
	}
	/// Re-resolve a configured instance on the specified interface after disconnect.
	/// Discovery only supplies an address. The next handshake still requires the same pin.
	#[cfg(all(feature = "lan", feature = "discovery"))]
	pub async fn rediscover_v4(&mut self, ip: std::net::Ipv4Addr, instance: &str, wait: Duration) -> io::Result<std::net::SocketAddr> {
		if self.live.is_some() {
			return Err(io::ErrorKind::AlreadyExists.into());
		}
		#[allow(irrefutable_let_patterns)]
		let Target::Quic(address, credentials) = &mut self.target else {
			return Err(io::ErrorKind::InvalidInput.into());
		};
		if credentials.expected_peer().is_none() {
			return Err(io::ErrorKind::PermissionDenied.into());
		}
		let candidates = discovery::browse_v4(ip, wait).await?;
		let mut addresses = candidates
			.iter()
			.filter(|c| c.instance == instance)
			.flat_map(|c| c.addresses.iter());
		let new = *addresses.next().ok_or(io::ErrorKind::NotFound)?;
		if addresses.next().is_some() {
			return Err(io::ErrorKind::InvalidData.into());
		}
		*address = new;
		Ok(new)
	}

	/// A UI action must retain its original epoch, never infer the current target on retry.
	pub async fn call(&self, epoch: u64, data: impl Into<Bytes>, wait: Duration) -> Result<Bytes, CallError> {
		let s = self.live.as_ref().filter(|_| self.epoch == epoch).ok_or(CallError::NotSent)?;
		s.call(data, wait).await
	}
	pub async fn next_update(&mut self) -> Update {
		let error = if let Some(s) = &mut self.live {
			match s.recv().await {
				Ok(message) => {
					return Update::Received {
						epoch: self.epoch,
						message,
					};
				}
				Err(e) => {
					self.live = None;
					e
				}
			}
		} else {
			if let Some(at) = self.retry {
				tokio::time::sleep_until(at).await
			}
			let result = match &self.target {
				#[cfg(feature = "local")]
				Target::Local(name) => local::subscribe(name, &self.topic, Duration::from_secs(1)).await,
				#[cfg(feature = "lan")]
				Target::Quic(addr, creds) => creds.subscribe(*addr, &self.topic, DEADLINE).await,
			};
			match result {
				Ok(s) => {
					self.live = Some(s);
					self.delay = Duration::from_millis(100);
					self.retry = None;
					self.epoch += 1;
					return Update::Connected { epoch: self.epoch };
				}
				Err(e) => e,
			}
		};
		self.retry = Some(tokio::time::Instant::now() + self.delay);
		self.delay = (self.delay * 2).min(Duration::from_secs(3));
		Update::Disconnected { epoch: self.epoch, error }
	}
}
