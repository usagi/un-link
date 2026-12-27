use std::{io, time::Duration};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use un_link::{Kind, Stream, Subscription};

const WAIT: Duration = Duration::from_secs(1);

// Write the full burst before the reply, without relying on timers or broadcast scheduling.
async fn connect() -> (Subscription, DuplexStream) {
	let (client, mut server) = tokio::io::duplex(8192);
	let handshake = async {
		let mut hello = [0; 18];
		server.read_exact(&mut hello).await.unwrap();
		assert_eq!(hello[4], 1);
		hello[4] = 2;
		hello[17] = 1;
		server.write_all(&hello).await.unwrap();
	};
	let (sub, ()) = tokio::join!(Stream::new(client).subscribe("a"), handshake);
	(sub.unwrap(), server)
}

async fn send(peer: &mut DuplexStream, kind: u8, id: u64) {
	let mut record = [0; 18];
	record[..4].copy_from_slice(b"UNL\x01");
	record[4] = kind;
	record[5..13].copy_from_slice(&id.to_be_bytes());
	record[16] = 1;
	record[17] = 42;
	peer.write_all(&record).await.unwrap();
}

async fn burst(kind: u8, count: u64) -> Subscription {
	let (sub, mut peer) = connect().await;
	let reply = async {
		let mut call = [0; 18];
		peer.read_exact(&mut call).await.unwrap();
		assert_eq!(call[4], 6);
		for id in 1..=count {
			send(&mut peer, kind, id).await;
		}
		send(&mut peer, 7, 1).await;
	};
	let (outcome, ()) = tokio::join!(sub.call("x", WAIT), reply);
	assert_eq!(outcome.unwrap().as_ref(), &[42]);
	sub
}

#[tokio::test]
async fn reply_passes_unread_events() {
	let mut sub = burst(5, 17).await;
	for seq in 1..=17 {
		let m = sub.recv().await.unwrap();
		assert_eq!((m.kind, m.sequence), (Kind::Event, seq));
	}
}

#[tokio::test]
async fn retained_state_coalesces_before_reply() {
	let mut sub = burst(4, 128).await;
	let state = sub.recv().await.unwrap();
	assert_eq!((state.kind, state.sequence), (Kind::State, 128));
}

#[tokio::test]
async fn overflow_ends_session_and_reports_reason() {
	let (mut sub, mut peer) = connect().await;
	for seq in 1..=33 {
		send(&mut peer, 5, seq).await;
	}
	// Wait until the receiver closes instead of draining messages during the burst.
	let mut byte = [0];
	assert_eq!(tokio::time::timeout(WAIT, peer.read(&mut byte)).await.unwrap().unwrap(), 0);
	for seq in 1..=32 {
		assert_eq!(sub.recv().await.unwrap().sequence, seq);
	}
	assert!(sub.recv().await.unwrap_err().to_string().contains("overflow"));
	assert_eq!(sub.recv().await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
}

#[tokio::test]
async fn malformed_record_is_not_reported_as_plain_eof() {
	let (mut sub, mut peer) = connect().await;
	send(&mut peer, 5, 0).await;
	assert_eq!(sub.recv().await.unwrap_err().kind(), io::ErrorKind::InvalidData);
}

#[tokio::test]
async fn full_queue_still_allows_replies_and_releases() {
	let mut sub = burst(9, 32).await;
	for id in 1..=32 {
		let msg = sub.recv().await.unwrap();
		assert_eq!((msg.kind, msg.sequence), (Kind::Release, id));
	}
}

#[tokio::test]
async fn final_state_and_frame_survive_eof() {
	let (mut sub, mut peer) = connect().await;
	send(&mut peer, 3, 1).await;
	send(&mut peer, 4, 1).await;
	drop(peer);
	let mut kinds = vec![];
	for _ in 0..2 {
		kinds.push(tokio::time::timeout(WAIT, sub.recv()).await.unwrap().unwrap().kind);
	}
	assert!(kinds.contains(&Kind::Frame) && kinds.contains(&Kind::State));
	assert!(sub.recv().await.is_err());
	assert!(!sub.can_call());
}
