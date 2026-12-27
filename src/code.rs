//! Code input compatible with UNMF. Derive separate credentials for the new protocol.
use ring::rand::SecureRandom as _;
use std::{fmt, io, num::NonZeroU32};
const LETTERS: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
const CODE_LEN: usize = 12;
/// 変えると、保存してある合言葉でつながらなくなる。
const ROUNDS: NonZeroU32 = NonZeroU32::new(600_000).unwrap();
const SALT: &[u8] = b"USAGI.NETWORK UNLink QUIC v1";
/// 合言葉。12 文字、60 ビット。推測できないよう [`Code::generate`] で作り、人が考えた言葉は使わない。
///
/// 秘密なので `Debug` には出ない。見せる・保存する時は [`Code::reveal`]。
#[derive(Clone, PartialEq, Eq)]
pub struct Code([u8; CODE_LEN]);

impl Code {
	pub fn generate() -> io::Result<Self> {
		let mut bytes = [0; CODE_LEN];
		ring::rand::SystemRandom::new()
			.fill(&mut bytes)
			.map_err(|_| io::Error::other("the system has no random numbers"))?;
		Ok(Self(bytes.map(|b| LETTERS[usize::from(b % 32)])))
	}

	/// 打ち込まれた文字を読む。大文字と小文字、区切り、`O` と `0`、`I`・`L` と `1` の違いは問わない。
	pub fn parse(text: &str) -> Option<Self> {
		let mut letters = text
			.chars()
			.filter(|c| !c.is_whitespace() && *c != '-')
			.map(|c| match c.to_ascii_uppercase() {
				'O' => Some(b'0'),
				'I' | 'L' => Some(b'1'),
				c => u8::try_from(c).ok().filter(|b| LETTERS.contains(b)),
			});
		let mut code = [0; CODE_LEN];
		for slot in &mut code {
			*slot = letters.next()??;
		}
		letters.next().is_none().then_some(Self(code))
	}

	/// `ABCD-EFGH-JKMN` の形。
	pub fn reveal(&self) -> String {
		let text: Vec<&str> = self.0.chunks(4).filter_map(|part| std::str::from_utf8(part).ok()).collect();
		text.join("-")
	}
}

impl fmt::Debug for Code {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str("Code(***)")
	}
}

impl Code {
	pub(super) fn root(&self) -> io::Result<rcgen::KeyPair> {
		let mut seed = [0u8; 32];
		ring::pbkdf2::derive(ring::pbkdf2::PBKDF2_HMAC_SHA256, ROUNDS, SALT, &self.0, &mut seed);
		let mut der = vec![
			0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20,
		];
		der.extend(seed);
		rcgen::KeyPair::try_from(der).map_err(io::Error::other)
	}
}
