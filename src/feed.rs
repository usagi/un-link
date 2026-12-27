//! Publishing and route registration. A publication assigns its sequence and
//! notifies subscribers under one lock, even with multiple producer threads.
use crate::{Bytes, valid, wire::*};
use std::{
	collections::HashMap,
	io,
	sync::{Arc, Mutex},
};
use tokio::sync::{broadcast, mpsc, oneshot, watch};
#[derive(Default)]
struct Counters {
	frame: u64,
	state: u64,
	event: u64,
}

/// A single topic. Frame and state updates replace their predecessors independently.
#[derive(Clone)]
pub struct Feed {
	seq: Arc<Mutex<Counters>>,
	pub(crate) frames: watch::Sender<Option<Record>>,
	pub(crate) state: watch::Sender<Option<Record>>,
	pub(crate) events: broadcast::Sender<Record>,
}
impl Default for Feed {
	fn default() -> Self {
		Self {
			seq: Default::default(),
			frames: watch::channel(None).0,
			state: watch::channel(None).0,
			events: broadcast::channel(16).0,
		}
	}
}
impl Feed {
	/// Replace the latest complete sample. New subscribers wait for the next live sample.
	pub fn frame(&self, payload: impl Into<Bytes>) -> io::Result<u64> {
		self.publish(FRAME, payload.into())
	}
	/// Invalidate all earlier snapshots on this topic. A later complete frame
	/// supersedes this marker. Use one topic per independently released input.
	pub fn release(&self, payload: impl Into<Bytes>) -> io::Result<u64> {
		self.publish(RELEASE, payload.into())
	}
	/// Retain until superseded, including for late subscribers.
	pub fn state(&self, payload: impl Into<Bytes>) -> io::Result<u64> {
		self.publish(STATE, payload.into())
	}
	/// Ordered while connected. A lagging peer is disconnected on event overflow.
	pub fn event(&self, payload: impl Into<Bytes>) -> io::Result<u64> {
		self.publish(EVENT, payload.into())
	}
	fn publish(&self, kind: u8, data: Bytes) -> io::Result<u64> {
		size(&data)?;
		let mut seq = self.seq.lock().unwrap();
		let id = match kind {
			FRAME | RELEASE => &mut seq.frame,
			STATE => &mut seq.state,
			EVENT => &mut seq.event,
			_ => return Err(bad()),
		};
		*id = id.checked_add(1).ok_or_else(bad)?;
		let packet = Record::new(kind, *id, data);
		match kind {
			FRAME => {
				self.frames.send_replace(Some(packet));
			}
			STATE => {
				self.state.send_replace(Some(packet));
			}
			_ => {
				let _ = self.events.send(packet);
			}
		}
		Ok(*id)
	}
}

/// One incoming request. The application validates identity, arguments and actual permissions.
pub struct Request {
	pub data: Bytes,
	pub(crate) reply: oneshot::Sender<Option<Bytes>>,
}
impl Request {
	pub fn respond(self, data: impl Into<Bytes>) -> io::Result<()> {
		let data = data.into();
		size(&data)?;
		self.reply.send(Some(data)).map_err(|_| io::ErrorKind::BrokenPipe.into())
	}
	pub fn reject(self) {
		let _ = self.reply.send(None);
	}
}
type Table = HashMap<String, (Feed, Option<mpsc::Sender<Request>>)>;
/// Create separate route tables for private, local and LAN listeners. No implicit forwarding.
#[derive(Clone, Default)]
pub struct Routes(Table);
impl Routes {
	pub(crate) fn lookup(&self, topic: &str) -> Option<&(Feed, Option<mpsc::Sender<Request>>)> {
		self.0.get(topic)
	}
	#[cfg(feature = "lan")]
	pub(crate) fn without_commands(mut self) -> Self {
		for (_, commands) in self.0.values_mut() {
			*commands = None;
		}
		self
	}

	pub fn expose(&mut self, topic: &str, feed: &Feed, commands: Option<mpsc::Sender<Request>>) -> io::Result<()> {
		if !valid(topic) || self.0.contains_key(topic) {
			return Err(io::ErrorKind::InvalidInput.into());
		}
		self.0.insert(topic.to_owned(), (feed.clone(), commands));
		Ok(())
	}
}
