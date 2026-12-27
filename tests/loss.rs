#![cfg(feature = "lan")]
use std::{
	sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	time::Duration,
};
use tokio::{net::UdpSocket, sync::oneshot, time::timeout};
use un_link::*;
const WAIT: Duration = Duration::from_secs(5);

/// Switch a loopback UDP relay to a complete downlink blackout, without reading QUIC data.
#[tokio::test]
async fn reliable_release_and_fresh_snapshot_after_blackout() {
	let creds = lan::Credentials::new(&lan::Code::generate().unwrap()).unwrap();
	let feed = Feed::default();
	let mut table = Routes::default();
	table.expose("motion", &feed, None).unwrap();
	let (server, _guard) = creds.serve("127.0.0.1:0".parse().unwrap(), table).unwrap();
	let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
	let target = socket.local_addr().unwrap();
	let block = Arc::new(AtomicBool::new(false));
	let down = block.clone();
	let (dropped, seen) = oneshot::channel();
	let relay = tokio::spawn(async move {
		let mut buf = vec![0u8; 65536];
		let mut client = None;
		let mut report = Some(dropped);
		loop {
			let (n, from) = socket.recv_from(&mut buf).await.unwrap();
			let dest = if from == server {
				if down.load(Ordering::SeqCst) {
					if n > 1100
						&& let Some(tx) = report.take()
					{
						tx.send(()).unwrap();
					}
					continue;
				}
				client.unwrap()
			} else {
				client = Some(from);
				server
			};
			socket.send_to(&buf[..n], dest).await.unwrap();
		}
	});
	let mut receiver = creds.subscribe(target, "motion", WAIT).await.unwrap();
	block.store(true, Ordering::SeqCst);
	feed.frame(vec![1; 30000]).unwrap();
	feed.release("release").unwrap();
	timeout(WAIT, seen).await.unwrap().unwrap();
	tokio::time::sleep(Duration::from_millis(120)).await;
	block.store(false, Ordering::SeqCst);
	let release = timeout(WAIT, receiver.recv()).await.unwrap().unwrap();
	assert_eq!(release.kind, Kind::Release);
	assert_eq!(release.data, "release");
	// Datagram delivery itself is never guaranteed. Keep publishing live samples.
	let latest = timeout(WAIT, async {
		loop {
			feed.frame(vec![2; 2800]).unwrap();
			if let Ok(result) = timeout(Duration::from_millis(60), receiver.recv()).await {
				break result.unwrap();
			}
		}
	})
	.await
	.unwrap();
	assert_eq!(latest.kind, Kind::Frame);
	assert!(latest.sequence > 1);
	assert_eq!(&latest.data[..], &[2; 2800]);
	relay.abort();
}
