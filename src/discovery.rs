//! Optional mDNS/DNS-SD on a selected interface. A candidate never grants access.
use mdns_sd::{IfKind, ServiceDaemon, ServiceEvent, ServiceInfo};
use std::{
	collections::BTreeMap,
	io,
	net::{IpAddr, SocketAddr},
	time::Duration,
};
const TYPE: &str = "_un-link._udp.local.";
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
	pub instance: String,
	pub label: String,
	pub addresses: Vec<SocketAddr>,
}
pub struct Discovery {
	daemon: ServiceDaemon,
	ip: IpAddr,
	advertised: Option<String>,
}
fn label_ok(label: &str) -> bool {
	!label.trim().is_empty() && label.len() <= 64 && !label.chars().any(char::is_control)
}
impl Discovery {
	/// Explicit opt-in. Open separately per service and per concurrent scan.
	pub fn on(ip: IpAddr) -> io::Result<Self> {
		if ip.is_unspecified() || ip.is_multicast() {
			return Err(io::ErrorKind::InvalidInput.into());
		}
		let daemon = ServiceDaemon::new().map_err(io::Error::other)?;
		let this = Self {
			daemon,
			ip,
			advertised: None,
		};
		this.daemon.disable_interface(IfKind::All).map_err(io::Error::other)?;
		this.daemon.enable_interface(IfKind::Addr(ip)).map_err(io::Error::other)?;
		Ok(this)
	}
	pub fn advertise(&mut self, instance: &str, label: &str, port: u16) -> io::Result<()> {
		if self.advertised.is_some()
			|| instance.is_empty()
			|| instance.len() > 40
			|| !instance.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
			|| !label_ok(label)
			|| port == 0
		{
			return Err(io::ErrorKind::InvalidInput.into());
		}
		let info = ServiceInfo::new(
			TYPE,
			instance,
			&format!("ul-{instance}.local."),
			self.ip,
			port,
			&[("v", "1"), ("label", label)][..],
		)
		.map_err(io::Error::other)?;
		let name = info.get_fullname().to_owned();
		self.daemon.register(info).map_err(io::Error::other)?;
		self.advertised = Some(name);
		Ok(())
	}
	/// Consume this browser so cancellation also ends the browse.
	pub async fn find(self, wait: Duration) -> io::Result<Vec<Candidate>> {
		let rx = self.daemon.browse(TYPE).map_err(io::Error::other)?;
		let mut found = BTreeMap::new();
		tokio::time::timeout(wait, async {
			loop {
				match rx.recv_async().await.map_err(io::Error::other)? {
					ServiceEvent::ServiceResolved(info) => {
						let Some(label) = info.get_property_val_str("label").filter(|l| label_ok(l)) else {
							continue;
						};
						if info.get_property_val_str("v") != Some("1") || info.get_port() == 0 {
							continue;
						}
						let mut addresses: Vec<_> = info
							.get_addresses()
							.iter()
							.map(|ip| ip.to_ip_addr())
							.filter(|ip| {
								!ip.is_unspecified()
									&& !ip.is_multicast()
									&& ip.is_loopback() == self.ip.is_loopback()
									&& ip.is_ipv4() == self.ip.is_ipv4()
							})
							.map(|ip| SocketAddr::new(ip, info.get_port()))
							.collect();
						addresses.sort_unstable();
						addresses.dedup();
						let instance = info.get_fullname().to_owned();
						if !addresses.is_empty() {
							found.insert(
								instance.clone(),
								Candidate {
									instance,
									label: label.into(),
									addresses,
								},
							);
						}
						if found.len() >= 128 {
							return Ok::<(), io::Error>(());
						}
					}
					ServiceEvent::ServiceRemoved(_, name) => {
						found.remove(&name);
					}
					_ => {}
				}
			}
		})
		.await
		.unwrap_or(Ok(()))?;
		Ok(found.into_values().collect())
	}
}
impl Drop for Discovery {
	fn drop(&mut self) {
		if let Some(name) = &self.advertised {
			let _ = self.daemon.unregister(name);
		}
		let _ = self.daemon.shutdown();
	}
}

/// IPv4 single-shot discovery for clients without a multicast listener.
/// Accept only complete same-packet advertisements matching the source address.
pub async fn browse_v4(ip: std::net::Ipv4Addr, wait: Duration) -> io::Result<Vec<Candidate>> {
	use dns_parser::{Builder, Packet, QueryClass, QueryType, RData};
	use tokio::net::UdpSocket;
	if ip.is_unspecified() || ip.is_multicast() || ip.is_broadcast() {
		return Err(io::ErrorKind::InvalidInput.into());
	}
	let socket = UdpSocket::bind((ip, 0)).await?;
	socket2::SockRef::from(&socket).set_multicast_if_v4(&ip)?;
	let id = socket.local_addr()?.port();
	let mut b = Builder::new_query(id, false);
	let service = TYPE.trim_end_matches('.');
	b.add_question(service, false, QueryType::PTR, QueryClass::IN);
	let question = b.build().map_err(|_| io::ErrorKind::InvalidInput)?;
	let mut found = BTreeMap::new();
	let mut buf = [0; 9000];
	let mut timer = tokio::time::interval(Duration::from_secs(1));
	tokio::time::timeout(wait, async {
		while found.len() < 128 {
			let (n, src) = tokio::select! {
				_=timer.tick()=>{socket.send_to(&question,"224.0.0.251:5353").await?;continue},
				msg=socket.recv_from(&mut buf)=>msg?,
			};
			if src.port() != 5353 || src.ip().is_loopback() != ip.is_loopback() {
				continue;
			}
			let Ok(p) = Packet::parse(&buf[..n]) else { continue };
			if p.header.query || p.header.id != id {
				continue;
			}
			let records = || p.answers.iter().chain(&p.additional).filter(|r| r.ttl > 0);
			for r in records() {
				let RData::PTR(ptr) = &r.data else { continue };
				let name = ptr.0.to_string();
				if r.name.to_string() != service || !name.ends_with(&format!(".{service}")) {
					continue;
				}
				let same = || records().filter(|v| v.name.to_string() == name);
				let Some(srv) = same().find_map(|v| match &v.data {
					RData::SRV(s) if s.port != 0 => Some(s),
					_ => None,
				}) else {
					continue;
				};
				let Some(txt) = same().find_map(|v| match &v.data {
					RData::TXT(s) => Some(s),
					_ => None,
				}) else {
					continue;
				};
				if !txt.iter().any(|t| t == b"v=1")
					|| !records().any(|v| matches!(&v.data,RData::A(a) if src.ip()==a.0 && v.name.to_string()==srv.target.to_string()))
				{
					continue;
				}
				let Some(label) = txt
					.iter()
					.find_map(|t| std::str::from_utf8(t.strip_prefix(b"label=")?).ok())
					.filter(|s| label_ok(s))
				else {
					continue;
				};
				let instance = format!("{name}.");
				let addr = SocketAddr::new(src.ip(), srv.port);
				found.insert(
					(instance.clone(), addr),
					Candidate {
						instance,
						label: label.into(),
						addresses: vec![addr],
					},
				);
				if found.len() >= 128 {
					break;
				}
			}
		}
		Ok::<(), io::Error>(())
	})
	.await
	.unwrap_or(Ok(()))?;
	Ok(found.into_values().collect())
}
