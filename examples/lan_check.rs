//! Controlled two-host check. Use only a freshly generated code on stdin.
use std::{io::Write, net::Ipv4Addr, time::Duration};
use un_link::*;
#[tokio::main(flavor = "current_thread")]
async fn main() {
	let mut args = std::env::args().skip(1);
	let ip: Ipv4Addr = args.next().unwrap().parse().unwrap();
	let instance = args.next().unwrap();
	let mut input = String::new();
	std::io::stdin().read_line(&mut input).unwrap();
	let c = lan::Credentials::new(&lan::Code::parse(&input).unwrap()).unwrap();
	if let Some(peer) = args.next() {
		let remote: Ipv4Addr = peer.parse().unwrap();
		let port: u16 = args.next().unwrap().parse().unwrap();
		let hex = args.next().unwrap();
		assert_eq!(hex.len(), 64);
		let mut pin = [0; 32];
		for (d, b) in pin.iter_mut().zip(hex.as_bytes().as_chunks::<2>().0) {
			*d = u8::from_str_radix(std::str::from_utf8(b).unwrap(), 16).unwrap();
		}
		let address = (remote, port).into();
		let found = discovery::browse_v4(ip, Duration::from_secs(4)).await.unwrap();
		let candidate = found
			.iter()
			.find(|entry| entry.instance == format!("{instance}._un-link._udp.local.") && entry.addresses.contains(&address));
		let address = candidate.expect("no matching mDNS candidate").addresses[0];
		println!("mDNS exact match");
		let mut follow = Follow::new(Target::Quic(address, c.pinned(lan::PeerId(pin)).into()), "probe").unwrap();
		tokio::time::timeout(Duration::from_secs(20), async {
			let mut last = 0;
			loop {
				match follow.next_update().await {
					Update::Connected { epoch } => println!("connected epoch {epoch}"),
					Update::Disconnected { epoch, error } => {
						println!("disconnected {epoch} {error}");
						if epoch == 1 {
							let new = follow
								.rediscover_v4(ip, &candidate.unwrap().instance, Duration::from_secs(4))
								.await
								.unwrap();
							assert_ne!(new.port(), address.port());
							assert_eq!(follow.call(epoch, "ok", Duration::from_secs(1)).await, Err(CallError::NotSent));
							println!("rediscovered changed port");
						}
					}
					Update::Received { epoch, message } => {
						if message.kind != Kind::Frame {
							continue;
						}
						if epoch == last {
							continue;
						}
						assert_eq!(epoch, last + 1);
						assert_eq!(&message.data[..], vec![epoch as u8; 2800]);
						assert_eq!(follow.call(epoch, "ok", Duration::from_secs(2)).await.unwrap(), "ack");
						println!("frame and reply epoch {epoch}");
						last = epoch;
						if epoch == 2 {
							break;
						}
					}
				}
			}
		})
		.await
		.unwrap();
	} else {
		let mut address: std::net::SocketAddr = (ip, 0).into();

		for generation in 1..=2 {
			let feed = Feed::default();
			let mut routes = Routes::default();
			let (tx, mut rx) = tokio::sync::mpsc::channel(1);
			routes.expose("probe", &feed, Some(tx)).unwrap();
			let mut ad = discovery::Discovery::on(ip.into()).unwrap();
			let (bound, server) = c.serve_with_commands((ip, 0).into(), routes).unwrap();
			assert_ne!(address.port(), bound.port());
			address = bound;
			ad.advertise(&instance, "UNLink lab", address.port()).unwrap();
			if generation == 1 {
				let id = c.peer_id().0.iter().map(|v| format!("{v:02x}")).collect::<String>();
				println!("READY {} {}", address.port(), id);
				std::io::stdout().flush().unwrap();
			}
			let mut timer = tokio::time::interval(Duration::from_millis(33));
			tokio::time::timeout(Duration::from_secs(22), async {
				loop {
					tokio::select! {
						_=timer.tick()=>{feed.frame(vec![generation;2800]).unwrap();},
						r=rx.recv()=>{let r=r.unwrap(); assert_eq!(r.data,"ok");r.respond("ack").unwrap();break;}
					}
				}
			})
			.await
			.unwrap();
			tokio::time::sleep(Duration::from_millis(300)).await;
			drop(ad);
			server.shutdown().await.unwrap();
			tokio::time::sleep(Duration::from_millis(600)).await;
		}
	}
}
