//! Brokerless UNLink sessions. One connection subscribes to one exact topic.
//! Publish complete snapshots with [Feed::frame], never dependent deltas.
//! Commands are scoped to one established connection and are never replayed.
#![cfg_attr(feature = "local", doc = include_str!("../README.md"))]
#![deny(unsafe_op_in_unsafe_fn)]
pub use bytes::Bytes;
use std::{io, sync::Arc, time::Duration};
use tokio::{
	io::{AsyncRead, AsyncWrite},
	sync::oneshot,
	task::JoinHandle,
	time::timeout,
};
mod client;
mod feed;
mod provider;
pub use client::{CallError, Kind, Message, Subscription};
pub use feed::{Feed, Request, Routes};
#[cfg(any(feature = "local", feature = "lan"))]
const MAX_PEERS: usize = 64;
#[cfg(any(feature = "lan", feature = "local"))]
mod follow;
mod wire;
#[cfg(any(feature = "lan", feature = "local"))]
pub use follow::{Follow, Target, Update};

#[cfg(feature = "discovery")]
pub mod discovery;
#[cfg(feature = "lan")]
pub mod lan;
#[cfg(feature = "local")]
pub mod local;

const DEADLINE: Duration = Duration::from_secs(5);
fn valid(topic: &str) -> bool {
	!topic.is_empty()
		&& topic.len() <= 255
		&& topic
			.split('/')
			.all(|s| !s.is_empty() && s != "." && s != ".." && s.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b)))
}
#[cfg(feature = "lan")]
type Datagram = Option<quinn::Connection>;

type Reader = Box<dyn AsyncRead + Send + Unpin>;
type Writer = Box<dyn AsyncWrite + Send + Unpin>;
struct Link {
	r: Reader,
	w: Writer,
	#[cfg(feature = "lan")]
	dg: Datagram,
}
/// Owns all sessions on one listener. Dropping it also drops the connection tasks.
pub struct Server {
	task: Option<JoinHandle<io::Result<()>>>,
	stop: Option<oneshot::Sender<()>>,
}
impl Server {
	#[cfg(any(feature = "local", feature = "lan", test))]
	fn new(task: JoinHandle<io::Result<()>>, stop: oneshot::Sender<()>) -> Self {
		Self {
			task: Some(task),
			stop: Some(stop),
		}
	}

	/// Close sessions and wait for the listener to release its transport.
	/// Prefer this to drop when immediately reusing the same endpoint.
	pub async fn shutdown(mut self) -> io::Result<()> {
		if let Some(tx) = self.stop.take() {
			let _ = tx.send(());
		}
		timeout(DEADLINE, self.stopped()).await?
	}
	/// Wait without requesting shutdown. The first completed wait reports any
	/// listener error. Subsequent waits return immediately.
	pub async fn stopped(&mut self) -> io::Result<()> {
		let Some(task) = &mut self.task else { return Ok(()) };
		let outcome = task.await;
		self.task = None;
		outcome.map_err(io::Error::other)?
	}
}
impl Drop for Server {
	fn drop(&mut self) {
		if let Some(task) = &self.task {
			task.abort()
		}
	}
}

/// Integrate an already authenticated, ordered, duplex byte stream. The caller
/// owns transport access control. A stream carries exactly one subscription.
pub struct Stream(Link);

impl Stream {
	pub fn new(stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static) -> Self {
		let (r, w) = tokio::io::split(stream);
		Self(Link {
			r: Box::new(r),
			w: Box::new(w),
			#[cfg(feature = "lan")]
			dg: None,
		})
	}
	pub async fn subscribe(self, topic: &str) -> io::Result<Subscription> {
		self.0.subscribe(topic).await
	}
	pub async fn serve(self, routes: Arc<Routes>) -> io::Result<()> {
		self.0.serve(routes).await
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	#[tokio::test]
	async fn waiting_twice_does_not_poll_a_completed_listener() {
		let (stop, _) = oneshot::channel();
		let mut server = Server::new(tokio::spawn(async { Err(io::ErrorKind::AddrInUse.into()) }), stop);
		assert_eq!(server.stopped().await.unwrap_err().kind(), io::ErrorKind::AddrInUse);
		server.stopped().await.unwrap();
		server.shutdown().await.unwrap();
	}
}
