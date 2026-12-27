//! Subscriber half. Reading a command reply must never wait on application delivery.
use crate::{Bytes, DEADLINE, Link, Reader, Writer, valid, wire::*};
use std::{io, sync::Mutex, time::Duration};
use tokio::{
	sync::{mpsc, oneshot, watch},
	task::JoinHandle,
	time::timeout,
};

// A bounded burst of ordered notifications. Overflow terminates the subscription;
// replaceable snapshots and state each use a separate single-slot mailbox.
const ORDERED_CAPACITY: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
	Frame,
	Release,
	State,
	Event,
}
#[derive(Clone, Debug)]
pub struct Message {
	pub kind: Kind,
	pub sequence: u64,
	pub data: Bytes,
}
impl From<Record> for Message {
	fn from(p: Record) -> Self {
		Self {
			kind: match p.kind {
				FRAME => Kind::Frame,
				RELEASE => Kind::Release,
				STATE => Kind::State,
				EVENT => Kind::Event,
				_ => unreachable!(),
			},
			sequence: p.id,
			data: p.data,
		}
	}
}
#[derive(Debug, PartialEq, Eq)]
pub enum CallError {
	/// The request was not queued for transmission.
	NotSent,
	/// The provider explicitly declined the request.
	Rejected,
	/// No definitive reply. The operation may have run. Do not retry blindly.
	OutcomeUnknown,
}
struct Pending {
	data: Bytes,
	reply: oneshot::Sender<Result<Bytes, CallError>>,
}

// One command in flight. The reader completes it before observing a possible EOF.
struct InFlight {
	id: u64,
	reply: oneshot::Sender<Result<Bytes, CallError>>,
	done: oneshot::Sender<()>,
}
type Active = Mutex<Option<InFlight>>;

struct Delivery {
	ordered: mpsc::Sender<Message>,
	state: watch::Sender<Option<Message>>,
	frames: watch::Sender<Option<Message>>,
}

#[derive(Default)]
struct Received {
	frame: u64,
	release: u64,
	state: u64,
	event: u64,
}

impl Delivery {
	fn deliver(&self, seq: &mut Received, record: Record) -> io::Result<()> {
		let last = match record.kind {
			FRAME => &mut seq.frame,
			RELEASE => &mut seq.release,
			STATE => &mut seq.state,
			EVENT => &mut seq.event,
			_ => return Err(bad()),
		};
		if record.id <= *last {
			return Err(bad());
		}
		*last = record.id;
		match record.kind {
			FRAME => {
				self.frames.send_replace(Some(record.into()));
			}
			STATE => {
				self.state.send_replace(Some(record.into()));
			}
			_ => self.ordered.try_send(record.into()).map_err(|err| match err {
				mpsc::error::TrySendError::Full(_) => io::Error::other("UNLink ordered notification queue overflow"),
				mpsc::error::TrySendError::Closed(_) => io::ErrorKind::BrokenPipe.into(),
			})?,
		}
		Ok(())
	}
}

/// Dropping the subscription stops both directions. A reconnect creates a fresh instance.
pub struct Subscription {
	messages: mpsc::Receiver<Message>,
	applied: u64,
	latest: watch::Receiver<Option<Message>>,
	state: watch::Receiver<Option<Message>>,
	calls: Option<mpsc::Sender<Pending>>,
	task: Option<JoinHandle<io::Result<()>>>,
}
impl Drop for Subscription {
	fn drop(&mut self) {
		if let Some(task) = &self.task {
			task.abort();
		}
	}
}
impl Subscription {
	pub fn can_call(&self) -> bool {
		self.calls.as_ref().is_some_and(|tx| !tx.is_closed())
	}
	/// Drain pending records before returning the session error once. Later polls
	/// return BrokenPipe. Only the latest unread state and frame are retained.
	pub async fn recv(&mut self) -> io::Result<Message> {
		loop {
			let next = tokio::select! {
				Some(message) = self.messages.recv() => message,
				Ok(()) = self.latest.changed() => self.latest.borrow_and_update().clone().ok_or_else(bad)?,
				Ok(()) = self.state.changed() => self.state.borrow_and_update().clone().ok_or_else(bad)?,
				else => return self.terminal_error().await,
			};
			// Compare at delivery, after merging independent stream and datagram
			// queues. A release may overtake an old frame, or vice versa.
			if matches!(next.kind, Kind::Frame | Kind::Release) {
				if next.sequence <= self.applied {
					continue;
				}
				self.applied = next.sequence;
			}
			return Ok(next);
		}
	}
	// All delivery channels are closed. Await by reference so cancellation
	// cannot detach the task or lose its terminal error.
	async fn terminal_error(&mut self) -> io::Result<Message> {
		if let Some(task) = &mut self.task {
			let result = task.await;
			self.task = None;
			result.map_err(io::Error::other)??;
		}
		Err(io::ErrorKind::BrokenPipe.into())
	}

	/// No implicit retry after a lost response. A timeout can mean the command ran.
	pub async fn call(&self, data: impl Into<Bytes>, wait: Duration) -> Result<Bytes, CallError> {
		let data = data.into();
		if wait.is_zero() || data.len() > MAX {
			return Err(CallError::NotSent);
		}
		let (reply, rx) = oneshot::channel();
		self.calls
			.as_ref()
			.ok_or(CallError::NotSent)?
			.try_send(Pending { data, reply })
			.map_err(|_| CallError::NotSent)?;
		timeout(wait, rx)
			.await
			.map_err(|_| CallError::OutcomeUnknown)?
			.map_err(|_| CallError::OutcomeUnknown)?
	}
}

impl Link {
	pub(crate) async fn subscribe(mut self, topic: &str) -> io::Result<Subscription> {
		if !valid(topic) {
			return Err(io::ErrorKind::InvalidInput.into());
		}
		let ready = timeout(DEADLINE, async {
			Record::new(HELLO, 0, topic.to_owned()).write(&mut self.w).await?;
			Record::read(&mut self.r, 1).await
		})
		.await??;
		if ready.kind == REJECT && ready.id == 0 && ready.data.is_empty() {
			return Err(io::ErrorKind::PermissionDenied.into());
		}
		if ready.kind != READY || ready.id != 0 || !matches!(&ready.data[..], [0] | [1]) {
			return Err(bad());
		}

		let (ordered, messages) = mpsc::channel(ORDERED_CAPACITY);
		let (frames, latest) = watch::channel(None);
		let (retained, state) = watch::channel(None);
		let delivery = Delivery {
			ordered,
			state: retained,
			frames,
		};
		let (calls, queue) = mpsc::channel(1);
		let task = tokio::spawn(async move {
			let active = Active::default();
			let datagrams = async {
				#[cfg(feature = "lan")]
				if let Some(connection) = self.dg {
					return crate::lan::receive(connection, &delivery.frames).await;
				}
				std::future::pending::<io::Result<()>>().await
			};
			tokio::select! {
				result = read(self.r, &delivery, &active) => result,
				result = write(self.w, queue, &active) => result,
				result = datagrams => result,
			}
		});
		Ok(Subscription {
			messages,
			applied: 0,
			latest,
			state,
			calls: (ready.data[0] == 1).then_some(calls),
			task: Some(task),
		})
	}
}

async fn read(mut reader: Reader, delivery: &Delivery, active: &Active) -> io::Result<()> {
	let mut seq = Received::default();
	loop {
		let p = Record::read(&mut reader, MAX).await?;
		if !matches!(p.kind, RESPONSE | REJECT) {
			delivery.deliver(&mut seq, p)?;
			continue;
		}
		let InFlight { id, reply, done } = active.lock().unwrap().take().ok_or_else(bad)?;
		if p.id != id || (p.kind == REJECT && !p.data.is_empty()) {
			return Err(bad());
		}
		let _ = reply.send(if p.kind == RESPONSE { Ok(p.data) } else { Err(CallError::Rejected) });
		let _ = done.send(());
	}
}

async fn write(mut writer: Writer, mut queue: mpsc::Receiver<Pending>, active: &Active) -> io::Result<()> {
	let mut id = 0u64;
	loop {
		let Some(p) = queue.recv().await else {
			return std::future::pending::<io::Result<()>>().await;
		};
		if p.reply.is_closed() {
			continue;
		}
		id = id.checked_add(1).ok_or_else(bad)?;
		let (done, wait) = oneshot::channel();
		*active.lock().unwrap() = Some(InFlight { id, reply: p.reply, done });
		timeout(DEADLINE, async {
			Record::new(CALL, id, p.data).write(&mut writer).await?;
			wait.await.map_err(|_| bad())
		})
		.await??;
	}
}
