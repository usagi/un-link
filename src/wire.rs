use bytes::{BufMut, Bytes, BytesMut};
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const MAX: usize = 1_048_576;
pub const HELLO: u8 = 1;
pub const READY: u8 = 2;
pub const FRAME: u8 = 3;
pub const STATE: u8 = 4;
pub const EVENT: u8 = 5;
pub const CALL: u8 = 6;
pub const RESPONSE: u8 = 7;
pub const REJECT: u8 = 8;
pub const RELEASE: u8 = 9;
pub const MAGIC: &[u8; 4] = b"UNL\x01";

pub fn bad() -> io::Error {
	io::Error::new(io::ErrorKind::InvalidData, "invalid UNLink record")
}
pub fn size(data: &[u8]) -> io::Result<()> {
	if data.len() > MAX {
		return Err(io::Error::new(io::ErrorKind::InvalidInput, "record exceeds 1 MiB"));
	}
	Ok(())
}
#[derive(Clone, Debug)]
pub struct Record {
	pub kind: u8,
	pub id: u64,
	pub data: Bytes,
}
impl Record {
	pub fn new(kind: u8, id: u64, data: impl Into<Bytes>) -> Self {
		Self {
			kind,
			id,
			data: data.into(),
		}
	}
	pub async fn read(r: &mut (impl AsyncRead + Unpin), limit: usize) -> io::Result<Self> {
		let mut buf = [0u8; 17];
		r.read_exact(&mut buf).await?;
		if &buf[..4] != MAGIC {
			return Err(bad());
		}
		let n = u32::from_be_bytes(buf[13..].try_into().unwrap()) as usize;
		if n > limit {
			return Err(bad());
		}
		let mut payload = vec![0u8; n];
		r.read_exact(&mut payload).await?;
		Ok(Self::new(buf[4], u64::from_be_bytes(buf[5..13].try_into().unwrap()), payload))
	}
	pub async fn write(&self, w: &mut (impl AsyncWrite + Unpin)) -> io::Result<()> {
		size(&self.data)?;
		let mut bytes = BytesMut::with_capacity(17 + self.data.len());
		bytes.extend_from_slice(MAGIC);
		bytes.put_u8(self.kind);
		bytes.put_u64(self.id);
		bytes.put_u32(self.data.len() as u32);
		bytes.extend_from_slice(&self.data);
		w.write_all(&bytes).await?;
		w.flush().await
	}
}
#[cfg(test)]
mod tests {
	use super::*;
	#[tokio::test]
	async fn vector() {
		let mut buf = Vec::new();
		Record::new(HELLO, 0, "abc").write(&mut buf).await.unwrap();
		assert_eq!(buf, b"UNL\x01\x01\0\0\0\0\0\0\0\0\0\0\0\x03abc");
		assert!(Record::read(&mut &buf[..], 2).await.is_err());
		for n in 0..buf.len() {
			assert!(Record::read(&mut &buf[..n], MAX).await.is_err());
		}
		buf[3] = 2;
		assert!(Record::read(&mut &buf[..], MAX).await.is_err());
	}
}
