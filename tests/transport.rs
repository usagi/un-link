#![cfg(any(feature = "lan", feature = "local"))]
use std::time::Duration;
use tokio::time::timeout;
use un_link::*;
const WAIT: Duration = Duration::from_secs(6);
const TOPIC: &str = "unmf/2/user";
fn routes(feed: &Feed) -> Routes {
	let mut table = Routes::default();
	let (tx, mut requests) = tokio::sync::mpsc::channel::<Request>(4);
	tokio::spawn(async move {
		while let Some(call) = requests.recv().await {
			if call.data == "ping" {
				call.respond("ok").unwrap()
			} else {
				call.reject()
			}
		}
	});
	table.expose(TOPIC, feed, Some(tx)).unwrap();
	table.expose("read", feed, None).unwrap();
	table
}
async fn next(s: &mut Subscription) -> Message {
	timeout(WAIT, s.recv()).await.unwrap().unwrap()
}
async fn exercise(feed: &Feed, mut sub: Subscription, mut second: Subscription) {
	for peer in [&mut sub, &mut second] {
		let got = next(peer).await;
		assert_eq!(got.kind, Kind::State);
		assert_eq!(got.data, "current");
	}
	assert_eq!(sub.call("ping", WAIT).await.unwrap(), "ok");
	assert_eq!(sub.call("forbidden", WAIT).await, Err(CallError::Rejected));
	assert_eq!(second.call("ping", WAIT).await, Err(CallError::NotSent));
	for n in [0, 2800, 30000] {
		let data = Bytes::from(vec![7; n]);
		let sequence = feed.frame(data.clone()).unwrap();
		for peer in [&mut sub, &mut second] {
			let got = next(peer).await;
			assert_eq!((got.kind, got.sequence, got.data), (Kind::Frame, sequence, data.clone()));
		}
	}
	for n in 1..=4 {
		feed.event(vec![n]).unwrap();
	}
	for peer in [&mut sub, &mut second] {
		for n in 1..=4 {
			let v = next(peer).await;
			assert_eq!((v.kind, v.sequence), (Kind::Event, n));
		}
	}
}
#[cfg(feature = "local")]
#[tokio::test]
async fn ipc() {
	let feed = Feed::default();
	feed.state("current").unwrap();
	let name = format!("probe-{}", std::process::id());
	let later = name.clone();
	let first = tokio::spawn(async move { local::subscribe(&later, TOPIC, WAIT).await.unwrap() });
	tokio::time::sleep(Duration::from_millis(75)).await;
	let _server = local::serve(&name, routes(&feed)).unwrap();
	assert!(local::serve(&name, routes(&feed)).is_err());
	let sub = first.await.unwrap();
	assert!(local::subscribe(&name, "missing", WAIT).await.is_err());
	exercise(&feed, sub, local::subscribe(&name, "read", WAIT).await.unwrap()).await;
}
#[cfg(feature = "lan")]
#[tokio::test]
async fn quic() {
	use lan::*;
	let feed = Feed::default();
	feed.state("current").unwrap();
	let code = Code::generate().unwrap();
	let (addr, _s) = Credentials::new(&code)
		.unwrap()
		.serve_with_commands("127.0.0.1:0".parse().unwrap(), routes(&feed))
		.unwrap();
	let other = Credentials::new(&Code::generate().unwrap()).unwrap();
	assert!(other.subscribe(addr, TOPIC, WAIT).await.is_err());
	let client = Credentials::new(&Code::parse(&code.reveal().to_lowercase()).unwrap()).unwrap();
	let first = client.subscribe(addr, TOPIC, WAIT).await.unwrap();
	let second = client.subscribe(addr, "read", WAIT).await.unwrap();
	exercise(&feed, first, second).await;
}
#[cfg(feature = "local")]
#[tokio::test]
async fn paused_peer_does_not_hold_other_subscriber() {
	let feed = Feed::default();
	let name = format!("slow-{}", std::process::id());
	let _s = local::serve(&name, routes(&feed)).unwrap();
	let mut paused = local::subscribe(&name, TOPIC, WAIT).await.unwrap();
	let mut active = local::subscribe(&name, TOPIC, WAIT).await.unwrap();
	let data = Bytes::from(vec![42; 30000]);
	for _ in 0..128 {
		let seq = feed.frame(data.clone()).unwrap();
		assert_eq!(next(&mut active).await.sequence, seq);
	}
	assert_eq!(active.call("ping", WAIT).await.unwrap(), "ok");
	assert_eq!(paused.call("ping", WAIT).await.unwrap(), "ok");
	assert_eq!(next(&mut paused).await.sequence, 128);
}

async fn restart(target: Target, old: Server, restart: impl FnOnce() -> Server) {
	let mut follow = Follow::new(target, TOPIC).unwrap();
	assert!(matches!(follow.next_update().await, Update::Connected { epoch: 1 }));
	assert_eq!(follow.call(1, "ping", WAIT).await.unwrap(), "ok");
	old.shutdown().await.unwrap();
	assert!(matches!(
		timeout(WAIT, follow.next_update()).await.unwrap(),
		Update::Disconnected { epoch: 1, .. }
	));

	let _new = restart();
	assert!(matches!(follow.next_update().await, Update::Connected { epoch: 2 }));
	assert_eq!(follow.call(1, "ping", WAIT).await, Err(CallError::NotSent));
	assert_eq!(follow.call(2, "ping", WAIT).await.unwrap(), "ok");
}
#[cfg(feature = "local")]
#[tokio::test]
async fn restart_ipc() {
	let name = format!("restart-{}", std::process::id());
	let bind = || local::serve(&name, routes(&Feed::default())).unwrap();
	restart(Target::Local(name.clone()), bind(), bind).await;
}
#[cfg(feature = "lan")]
#[tokio::test]
async fn restart_quic() {
	let code = lan::Code::generate().unwrap();
	let first = lan::Credentials::new(&code).unwrap();
	let (addr, old) = first
		.serve_with_commands("127.0.0.1:0".parse().unwrap(), routes(&Feed::default()))
		.unwrap();
	let client = lan::Credentials::new(&code).unwrap();
	restart(Target::Quic(addr, client.into()), old, || {
		first.serve_with_commands(addr, routes(&Feed::default())).unwrap().1
	})
	.await;
}
#[cfg(feature = "local")]
#[tokio::test]
async fn no_retry_on_unknown_outcome() {
	let name = format!("once-{}", std::process::id());
	let mut table = Routes::default();
	let (tx, mut rx) = tokio::sync::mpsc::channel(2);
	table.expose(TOPIC, &Feed::default(), Some(tx)).unwrap();
	let _s = local::serve(&name, table).unwrap();
	let sub = local::subscribe(&name, TOPIC, WAIT).await.unwrap();
	assert_eq!(sub.call("effect", Duration::from_millis(100)).await, Err(CallError::OutcomeUnknown));
	let sent = timeout(WAIT, rx.recv()).await.unwrap().unwrap();
	assert_eq!(sent.data, "effect");
	sent.respond("accepted").unwrap();
	assert!(timeout(Duration::from_millis(100), rx.recv()).await.is_err());
}

#[cfg(feature = "lan")]
#[tokio::test]
async fn pinned_identity_survives_restart_and_rejects_other_group_members() {
	use lan::*;
	let code = Code::generate().unwrap();
	let identity = Identity::generate().unwrap();
	let server = Credentials::with_identity(&code, &identity).unwrap();
	let restored = Credentials::with_identity(&code, &Identity::from_pkcs8(&identity.secret_pkcs8()).unwrap()).unwrap();
	assert_eq!(server.peer_id(), restored.peer_id());
	let client = Credentials::new(&code).unwrap();
	let other = Credentials::new(&code).unwrap();
	let (addr, _server) = restored
		.pinned(client.peer_id())
		.serve_with_commands("127.0.0.1:0".parse().unwrap(), routes(&Feed::default()))
		.unwrap();
	assert!(other.subscribe(addr, TOPIC, WAIT).await.is_err());
	assert!(
		matches!(client.clone().pinned(other.peer_id()).subscribe(addr,TOPIC,WAIT).await,Err(e) if e.kind()==std::io::ErrorKind::PermissionDenied)
	);
	let s = client.pinned(server.peer_id()).subscribe(addr, TOPIC, WAIT).await.unwrap();
	assert_eq!(s.call("ping", WAIT).await.unwrap(), "ok");
}

#[cfg(all(feature = "lan", feature = "discovery"))]
#[tokio::test]
async fn no_rediscovery_for_unpinned_targets() {
	let c = lan::Credentials::new(&lan::Code::generate().unwrap()).unwrap();
	let mut follow = Follow::new(Target::Quic("127.0.0.1:12345".parse().unwrap(), c.into()), TOPIC).unwrap();
	assert_eq!(
		follow
			.rediscover_v4(std::net::Ipv4Addr::LOCALHOST, "demo", WAIT)
			.await
			.unwrap_err()
			.kind(),
		std::io::ErrorKind::PermissionDenied
	);
}

#[cfg(feature = "lan")]
#[tokio::test]
async fn repeated_port_reuse_without_sleep() {
	let c = lan::Credentials::new(&lan::Code::generate().unwrap()).unwrap();
	let mut addr = "127.0.0.1:0".parse().unwrap();
	for _ in 0..5 {
		let (bound, server) = c.serve(addr, routes(&Feed::default())).unwrap();
		addr = bound;
		let _client = c.subscribe(addr, TOPIC, WAIT).await.unwrap();
		server.shutdown().await.unwrap();
	}
}
