use std::{io, time::Duration};
use un_link::{Feed, Routes, local};

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
	let name = format!("motion-{}", std::process::id());
	let head = Feed::default();
	let mut routes = Routes::default();
	routes.expose("actor/head", &head, None)?;
	let server = local::serve(&name, routes)?;

	let wait = Duration::from_secs(2);
	let mut a = local::subscribe(&name, "actor/head", wait).await?;
	let mut b = local::subscribe(&name, "actor/head", wait).await?;
	head.frame("yaw=30")?;
	for reader in [&mut a, &mut b] {
		let message = tokio::time::timeout(wait, reader.recv()).await??;
		assert_eq!(message.data, "yaw=30");
	}
	println!("Two subscribers received yaw=30");
	server.shutdown().await
}
