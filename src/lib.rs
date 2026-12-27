//! Brokerless UNLink sessions. One connection subscribes to one exact topic.
//! Publish complete snapshots with [Feed::frame], never dependent deltas.
//! Commands are scoped to one established connection and are never replayed.
#![cfg_attr(feature = "local", doc = include_str!("../README.md"))]
#![deny(unsafe_op_in_unsafe_fn)]
pub use bytes::Bytes;
use std::{
	collections::HashMap,
	io,
	sync::{Arc, Mutex},
	time::Duration,
};
use tokio::{
	io::{AsyncRead, AsyncWrite},
	sync::{broadcast, mpsc, oneshot, watch},
	task::JoinHandle,
	time::timeout,
};
#[cfg(any(feature = "lan", feature = "local"))]
mod follow;
mod wire;
#[cfg(any(feature = "lan", feature = "local"))]
pub use follow::{Follow, Target, Update};
use wire::*;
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
#[derive(Default)]
struct Seq {
	frame: u64,
	state: u64,
	event: u64,
	release: u64,
}

/// A single topic. Frame and state updates replace their predecessors independently.
#[derive(Clone)]
pub struct Feed {
	seq: Arc<Mutex<Seq>>,
	frames: watch::Sender<Option<Record>>,
	state: watch::Sender<Option<Record>>,
	events: broadcast::Sender<Record>,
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
			_ => &mut seq.event,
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
	reply: oneshot::Sender<Option<Bytes>>,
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
	pub fn expose(&mut self, topic: &str, feed: &Feed, commands: Option<mpsc::Sender<Request>>) -> io::Result<()> {
		if !valid(topic) || self.0.contains_key(topic) {
			return Err(io::ErrorKind::InvalidInput.into());
		}
		self.0.insert(topic.to_owned(), (feed.clone(), commands));
		Ok(())
	}
}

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
	NotSent,
	Rejected,
	OutcomeUnknown,
}
struct Pending {
	data: Bytes,
	reply: oneshot::Sender<Result<Bytes, CallError>>,
}
/// Dropping the subscription stops both directions. A reconnect creates a fresh instance.
pub struct Subscription {
	messages: mpsc::Receiver<Message>,
	applied: u64,
	latest: watch::Receiver<Option<Message>>,
	calls: Option<mpsc::Sender<Pending>>,
	task: JoinHandle<io::Result<()>>,
}
impl Drop for Subscription {
	fn drop(&mut self) {
		self.task.abort();
	}
}
impl Subscription {
	pub fn can_call(&self) -> bool {
		self.calls.is_some()
	}
	pub async fn recv(&mut self) -> io::Result<Message> {
		loop {
			let next = tokio::select! {
				msg=self.messages.recv()=>msg,
				result=self.latest.changed()=>{
					if result.is_err(){self.messages.recv().await}
					else {self.latest.borrow_and_update().clone()}
				}
			}
			.ok_or(io::ErrorKind::BrokenPipe)?;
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
impl Link {
	async fn subscribe(mut self, topic: &str) -> io::Result<Subscription> {
		if !valid(topic) {
			return Err(io::ErrorKind::InvalidInput.into());
		}
		let ready = timeout(DEADLINE, async {
			Record::new(HELLO, 0, topic.to_owned()).write(&mut self.w).await?;
			Record::read(&mut self.r, 1).await
		})
		.await??;
		if ready.kind == REJECT {
			return Err(io::ErrorKind::PermissionDenied.into());
		}
		if ready.kind != READY || ready.id != 0 || !matches!(&ready.data[..], [0] | [1]) {
			return Err(bad());
		}
		let (tx, messages) = mpsc::channel(16);
		let (fresh, latest) = watch::channel(None);
		let (calls, mut queue) = mpsc::channel::<Pending>(1);
		// Complete the reply in the reader before it can observe EOF.
		let active = Mutex::new(None::<(u64, oneshot::Sender<Result<Bytes, CallError>>, oneshot::Sender<()>)>);
		let task = tokio::spawn(async move {
			let read = async {
				let mut seq = Seq::default();
				loop {
					let p = Record::read(&mut self.r, MAX).await?;
					match p.kind {
						FRAME | STATE | EVENT | RELEASE => {
							let n = match p.kind {
								FRAME => &mut seq.frame,
								STATE => &mut seq.state,
								RELEASE => &mut seq.release,
								_ => &mut seq.event,
							};
							if p.id <= *n {
								return Err(bad());
							}
							*n = p.id;
							if p.kind == FRAME {
								fresh.send_replace(Some(p.into()));
							} else {
								tx.send(p.into()).await.map_err(|_| bad())?;
							}
						}
						RESPONSE | REJECT => {
							let (id, reply, done) = active.lock().unwrap().take().ok_or_else(bad)?;
							if p.id != id {
								return Err(bad());
							}
							let _ = reply.send(if p.kind == RESPONSE { Ok(p.data) } else { Err(CallError::Rejected) });
							let _ = done.send(());
						}
						_ => return Err(bad()),
					}
				}
			};
			let write = async {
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
					*active.lock().unwrap() = Some((id, p.reply, done));
					timeout(DEADLINE, async {
						Record::new(CALL, id, p.data).write(&mut self.w).await?;
						wait.await.map_err(|_| bad())
					})
					.await??;
				}
			};
			let datagrams = async {
				#[cfg(feature = "lan")]
				if let Some(c) = self.dg {
					return lan::receive(c, &fresh).await;
				}
				std::future::pending::<io::Result<()>>().await
			};
			tokio::select! {r=read=>r,r=write=>r,r=datagrams=>r}
		});
		Ok(Subscription {
			applied: 0,
			messages,
			latest,
			calls: (ready.data[0] == 1).then_some(calls),
			task,
		})
	}

	async fn serve(mut self, routes: Arc<Routes>) -> io::Result<()> {
		let request = timeout(DEADLINE, Record::read(&mut self.r, 255)).await??;
		if request.kind != HELLO || request.id != 0 {
			return Err(bad());
		}
		let topic = std::str::from_utf8(&request.data).map_err(|_| bad())?;
		let Some((feed, commands)) = routes.0.get(topic) else {
			Record::new(REJECT, 0, Bytes::new()).write(&mut self.w).await?;
			return Ok(());
		};
		let mut frames = feed.frames.subscribe();
		let mut state = feed.state.subscribe();
		state.mark_changed();
		let mut events = feed.events.subscribe();
		Record::new(READY, 0, vec![u8::from(commands.is_some())]).write(&mut self.w).await?;
		let (ack, mut replies) = mpsc::channel(1);
		let reader = async {
			let mut last = 0;
			loop {
				let p = Record::read(&mut self.r, MAX).await?;
				if p.kind != CALL || p.id <= last {
					return Err(bad());
				}
				last = p.id;
				let Some(commands) = commands else {
					return Err(bad());
				};
				let (reply, answer) = oneshot::channel();
				let response = if commands.try_send(Request { data: p.data, reply }).is_ok() {
					timeout(DEADLINE, answer).await.map_err(|_| bad())?.map_err(|_| bad())?
				} else {
					None
				};
				let result = match response {
					Some(data) => Record::new(RESPONSE, last, data),
					None => Record::new(REJECT, last, Bytes::new()),
				};
				ack.send(result).await.map_err(|_| bad())?;
			}
		};
		let writer = async {
			loop {
				let packet = tokio::select! {
					p=replies.recv()=>p.ok_or_else(bad)?,
					e=events.recv()=>e.map_err(|_|bad())?,
					s=state.changed()=>{s.map_err(|_|bad())?;let Some(p)=state.borrow_and_update().clone() else{continue};p},
					f=frames.changed()=>{f.map_err(|_|bad())?;let p=frames.borrow_and_update().clone().ok_or_else(bad)?;
						#[cfg(feature="lan")]
						if let Some(c)=&self.dg{lan::send(c,p)?;continue}
						p}
				};
				timeout(DEADLINE, packet.write(&mut self.w)).await??;
			}
		};
		tokio::select! {r=reader=>r,r=writer=>r}
	}
}

/// Owns all sessions on one listener. Dropping it also drops the connection tasks.
pub struct Server(JoinHandle<io::Result<()>>, Option<oneshot::Sender<()>>);
impl Server {
	/// Close sessions and wait for the listener to release its transport.
	/// Prefer this to drop when immediately reusing the same endpoint.
	pub async fn shutdown(mut self) -> io::Result<()> {
		if let Some(tx) = self.1.take() {
			let _ = tx.send(());
		}
		timeout(DEADLINE, self.stopped()).await?
	}
	pub async fn stopped(&mut self) -> io::Result<()> {
		(&mut self.0).await.map_err(io::Error::other)?
	}
}
impl Drop for Server {
	fn drop(&mut self) {
		self.0.abort()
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
