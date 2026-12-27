//! Cross-platform lab only. The test driver supplies a disposable code via stdin.
use std::{io::Write, time::Duration};
use un_link::*;
#[tokio::main(flavor = "current_thread")]
async fn main() {
	let mut code = String::new();
	std::io::stdin().read_line(&mut code).unwrap();
	let cred = lan::Credentials::new(&lan::Code::parse(&code).unwrap()).unwrap();
	let wait = Duration::from_secs(12);
	if let Some(target) = std::env::args().nth(1) {
		let mut peer = cred.subscribe(target.parse().unwrap(), "probe", wait).await.unwrap();
		let init = tokio::time::timeout(wait, peer.recv()).await.unwrap().unwrap();
		assert_eq!(init.kind, Kind::State);
		assert_eq!(init.data, "ready");
		assert_eq!(peer.call("go", wait).await.unwrap(), "accepted");
		let msg = tokio::time::timeout(wait, peer.recv()).await.unwrap().unwrap();
		assert_eq!(msg.kind, Kind::Frame);
		assert_eq!(&msg.data[..], &vec![42; 30000]);
		println!("state, command/reply and 30000 bytes OK");
	} else {
		let mut table = Routes::default();
		let feed = Feed::default();
		feed.state("ready").unwrap();
		let (tx, mut rx) = tokio::sync::mpsc::channel(1);
		table.expose("probe", &feed, Some(tx)).unwrap();
		let (address, _server) = cred.serve_with_commands("127.0.0.1:0".parse().unwrap(), table).unwrap();
		println!("{}", address.port());
		std::io::stdout().flush().unwrap();
		let call = tokio::time::timeout(wait, rx.recv()).await.unwrap().unwrap();
		assert_eq!(call.data, "go");
		call.respond("accepted").unwrap();
		let bytes = Bytes::from(vec![42; 30000]);
		for _ in 0..60 {
			feed.frame(bytes.clone()).unwrap();
			tokio::time::sleep(Duration::from_millis(50)).await;
		}
	}
}
