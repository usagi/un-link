#![cfg(feature = "local")]
use std::time::Duration;
use un_link::*;
const WAIT: Duration = Duration::from_secs(4);

#[tokio::test]
async fn many_to_many() {
	let mut feeds = Vec::new();
	let mut listeners = Vec::new();
	let mut receivers = Vec::new();
	for i in 0..4u8 {
		let name = format!("multi-{}-{i}", std::process::id());
		let feed = Feed::default();
		let mut table = Routes::default();
		table.expose("owner", &feed, None).unwrap();
		listeners.push(local::serve(&name, table).unwrap());
		feeds.push(feed);
		for _ in 0..4 {
			receivers.push((i, local::subscribe(&name, "owner", WAIT).await.unwrap()));
		}
	}
	for seq in 1..=64u8 {
		for (i, feed) in feeds.iter().enumerate() {
			feed.frame(vec![i as u8, seq]).unwrap();
		}
		for (i, receiver) in &mut receivers {
			let msg = tokio::time::timeout(WAIT, receiver.recv()).await.unwrap().unwrap();
			assert_eq!(&msg.data[..], &[*i, seq]);
		}
	}
}
#[cfg(feature = "lan")]
#[tokio::test]
async fn local_and_lan_share_only_an_explicit_feed() {
	let name = format!("shared-{}", std::process::id());
	let feed = Feed::default();
	let mut private = Routes::default();
	private.expose("motion", &feed, None).unwrap();
	private.expose("private", &Feed::default(), None).unwrap();
	let mut public = Routes::default();
	let (sender, mut requests) = tokio::sync::mpsc::channel(1);
	public.expose("motion", &feed, Some(sender)).unwrap();
	let _s = local::serve(&name, private).unwrap();
	let c = lan::Credentials::new(&lan::Code::generate().unwrap()).unwrap();
	let (addr, _net) = c.serve("127.0.0.1:0".parse().unwrap(), public).unwrap();
	assert!(c.subscribe(addr, "private", WAIT).await.is_err());
	let mut a = local::subscribe(&name, "motion", WAIT).await.unwrap();
	let mut b = c.subscribe(addr, "motion", WAIT).await.unwrap();
	assert!(!b.can_call());
	assert_eq!(b.call("stop", WAIT).await, Err(CallError::NotSent));
	assert!(requests.try_recv().is_err());
	feed.frame("joint").unwrap();
	for peer in [&mut a, &mut b] {
		let msg = tokio::time::timeout(WAIT, peer.recv()).await.unwrap().unwrap();
		assert_eq!(msg.data, "joint");
	}
}

#[tokio::test]
async fn seventeen_subscribers_independent_and_ordered() {
	let name = format!("seats-{}", std::process::id());
	let feed = Feed::default();
	let mut table = Routes::default();
	table.expose("eyes", &feed, None).unwrap();
	let _server = local::serve(&name, table).unwrap();
	let mut seats = Vec::new();
	for _ in 0..17 {
		seats.push(local::subscribe(&name, "eyes", WAIT).await.unwrap());
	}
	for n in 0..8u8 {
		feed.event(vec![n]).unwrap();
	}
	for peer in &mut seats {
		for n in 0..8u8 {
			let got = tokio::time::timeout(WAIT, peer.recv()).await.unwrap().unwrap();
			assert_eq!(got.kind, Kind::Event);
			assert_eq!(got.data[..], [n]);
		}
	}
}
