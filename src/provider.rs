//! Provider half of a session. Keep reading commands independently of outgoing feeds.
use crate::{Bytes, DEADLINE, Link, Reader, Request, Routes, valid, wire::*};
use std::{io, sync::Arc};
use tokio::{
	sync::{mpsc, oneshot},
	time::timeout,
};
impl Link {
	pub(crate) async fn serve(mut self, routes: Arc<Routes>) -> io::Result<()> {
		let request = timeout(DEADLINE, Record::read(&mut self.r, 255)).await??;
		if request.kind != HELLO || request.id != 0 {
			return Err(bad());
		}
		let topic = std::str::from_utf8(&request.data).map_err(|_| bad())?;
		if !valid(topic) {
			return Err(bad());
		}
		let Some((feed, commands)) = routes.lookup(topic) else {
			timeout(DEADLINE, Record::new(REJECT, 0, Bytes::new()).write(&mut self.w)).await??;
			return Ok(());
		};
		let mut frames = feed.frames.subscribe();
		let mut state = feed.state.subscribe();
		state.mark_changed();
		let mut events = feed.events.subscribe();
		timeout(
			DEADLINE,
			Record::new(READY, 0, vec![u8::from(commands.is_some())]).write(&mut self.w),
		)
		.await??;
		let (ack, mut replies) = mpsc::channel(1);
		let reader = respond(self.r, commands.as_ref(), ack);
		let writer = async {
			loop {
				let packet = tokio::select! {
					result = replies.recv() => result.ok_or_else(bad)?,
					event = events.recv() => event.map_err(io::Error::other)?,
					changed = state.changed() => {
						changed.map_err(io::Error::other)?;
						let Some(record) = state.borrow_and_update().clone() else { continue };
						record
					}
					changed = frames.changed() => {
						changed.map_err(io::Error::other)?;
						let record = frames.borrow_and_update().clone().ok_or_else(bad)?;
						#[cfg(feature = "lan")]
						if let Some(connection) = &self.dg {
							crate::lan::send(connection, record)?;
							continue;
						}
						record
					}
				};
				timeout(DEADLINE, packet.write(&mut self.w)).await??;
			}
		};
		tokio::select! { result = reader => result, result = writer => result }
	}
}

async fn respond(mut reader: Reader, commands: Option<&mpsc::Sender<Request>>, ack: mpsc::Sender<Record>) -> io::Result<()> {
	let mut last = 0;
	loop {
		let p = Record::read(&mut reader, MAX).await?;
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
}
