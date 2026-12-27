#![cfg(feature = "local")]
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use un_link::*;

const WAIT: Duration = Duration::from_secs(8);
#[test]
#[ignore = "Runs as a separate test process"]
fn provider() {
	let Ok(name) = std::env::var("UNLINK_CHILD_FIXTURE") else {
		return;
	};
	tokio::runtime::Builder::new_current_thread()
		.enable_all()
		.build()
		.unwrap()
		.block_on(async {
			let feed = Feed::default();
			feed.state(std::process::id().to_string()).unwrap();
			let mut table = Routes::default();
			table.expose("owner", &feed, None).unwrap();
			let _s = local::serve(&name, table).unwrap();
			println!("ready");
			std::io::stdout().flush().unwrap();
			tokio::time::sleep(Duration::from_secs(20)).await;
		});
}
struct ChildGuard(Child);
impl Drop for ChildGuard {
	fn drop(&mut self) {
		let _ = self.0.kill();
		let _ = self.0.wait();
	}
}
fn start(name: &str) -> ChildGuard {
	let mut child = ChildGuard(
		Command::new(std::env::current_exe().unwrap())
			.args(["--ignored", "--exact", "provider", "--nocapture"])
			.env("UNLINK_CHILD_FIXTURE", name)
			.stdout(Stdio::piped())
			.spawn()
			.unwrap(),
	);
	assert!(
		BufReader::new(child.0.stdout.take().unwrap())
			.lines()
			.any(|l| l.unwrap().ends_with("ready"))
	);
	child
}
#[tokio::test]
async fn crash_and_reconnect() {
	let name = format!("recover-{}", std::process::id());
	let mut rx = Follow::new(Target::Local(name.clone()), "owner").unwrap();
	for generation in 1..=2 {
		let p = start(&name);
		assert!(matches!(rx.next_update().await,Update::Connected{epoch} if epoch==generation));
		let msg = tokio::time::timeout(WAIT, rx.next_update()).await.unwrap();
		assert!(matches!(msg,Update::Received{epoch,message} if epoch==generation && message.data==p.0.id().to_string()));
		drop(p);
		assert!(matches!(
			tokio::time::timeout(WAIT, rx.next_update()).await.unwrap(),
			Update::Disconnected { .. }
		));
	}
}
