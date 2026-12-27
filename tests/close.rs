use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use un_link::Stream;
#[tokio::test]
async fn reply_immediately_before_eof_is_final() {
	let (a, mut b) = tokio::io::duplex(128);
	let peer = tokio::spawn(async move {
		let mut input = [0; 18];
		b.read_exact(&mut input).await.unwrap();
		input[4] = 2;
		input[17] = 1;
		b.write_all(&input).await.unwrap();
		b.read_exact(&mut input).await.unwrap();
		assert_eq!(input[4], 6);
		input[4] = 7;
		input[17] = 42;
		b.write_all(&input).await.unwrap();
	});
	let client = Stream::new(a).subscribe("a").await.unwrap();
	assert_eq!(&client.call(vec![1], Duration::from_secs(2)).await.unwrap()[..], &[42]);
	peer.await.unwrap();
}

#[tokio::test]
async fn delayed_release_cannot_cancel_a_newer_snapshot() {
	use un_link::Kind;
	let (a, mut b) = tokio::io::duplex(512);
	let mut hello = [0; 20];
	// Explicit wire records make the reverse arrival deterministic.
	let handshake = async {
		b.read_exact(&mut hello).await.unwrap();
		hello[4] = 2;
		hello[16] = 1;
		hello[17] = 0;
		b.write_all(&hello[..18]).await.unwrap();
	};
	let (client, _) = tokio::join!(Stream::new(a).subscribe("arm"), handshake);
	let mut sub = client.unwrap();
	let wait = Duration::from_secs(2);
	hello[4] = 3;
	hello[12] = 3;
	hello[17] = 42;
	b.write_all(&hello[..18]).await.unwrap();
	let sample = tokio::time::timeout(wait, sub.recv()).await.unwrap().unwrap();
	assert_eq!((sample.kind, sample.sequence), (Kind::Frame, 3));
	hello[4] = 9;
	hello[12] = 2;
	b.write_all(&hello[..18]).await.unwrap();
	hello[4] = 5;
	hello[12] = 1;
	b.write_all(&hello[..18]).await.unwrap();
	assert_eq!(tokio::time::timeout(wait, sub.recv()).await.unwrap().unwrap().kind, Kind::Event);
}
