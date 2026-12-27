//! Build a protected pipe descriptor from binary Windows SIDs and ACEs.
//! The listener stores only self-contained ACL bytes. The absolute descriptor,
//! which contains pointers, lives for one synchronous pipe creation.
use std::{
	io,
	os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
	ptr,
};
use tokio::net::windows::named_pipe::{NamedPipeServer, ServerOptions};
use windows_sys::Win32::{
	Foundation::GENERIC_ALL,
	Security::*,
	System::{
		Pipes::GetNamedPipeServerSessionId,
		SystemServices::{SECURITY_DESCRIPTOR_REVISION, SYSTEM_MANDATORY_LABEL_NO_WRITE_UP},
		Threading::{GetCurrentProcess, OpenProcessToken},
	},
};

fn require(success: i32) -> io::Result<()> {
	match success {
		0 => Err(io::Error::last_os_error()),
		_ => Ok(()),
	}
}

fn process_token() -> io::Result<OwnedHandle> {
	let mut handle = ptr::null_mut();
	// SAFETY: successful OpenProcessToken transfers a new handle to us.
	unsafe {
		require(OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut handle))?;
		Ok(OwnedHandle::from_raw_handle(handle))
	}
}

const SID_WORDS: usize = SECURITY_MAX_SID_SIZE as usize / size_of::<u32>();

#[repr(C)]
#[derive(Default)]
struct Account {
	token: TOKEN_USER,
	sid: [u32; SID_WORDS],
}

impl Account {
	// TOKEN_USER points into this buffer. Never move it while using the SID.
	fn read(&mut self) -> io::Result<PSID> {
		let token = process_token()?;
		let mut size = 0;
		// SAFETY: repr(C) provides TOKEN_USER alignment and trailing SID space.
		unsafe {
			require(GetTokenInformation(
				token.as_raw_handle(),
				TokenUser,
				ptr::from_mut(self).cast(),
				size_of::<Self>() as u32,
				&mut size,
			))?;
		}
		Ok(self.token.User.Sid)
	}
}

fn well_known(kind: WELL_KNOWN_SID_TYPE) -> io::Result<[u32; SID_WORDS]> {
	let mut words = [0; SID_WORDS];
	let mut bytes = SECURITY_MAX_SID_SIZE;
	// SAFETY: DWORD-aligned storage for a maximum-size SID, no domain required.
	unsafe {
		require(CreateWellKnownSid(kind, ptr::null_mut(), words.as_mut_ptr().cast(), &mut bytes))?;
	}
	Ok(words)
}

// Both lists hold at most two standard ACEs. All Windows ACLs require DWORD alignment.
const WORDS: usize = (size_of::<ACL>() + 2 * (size_of::<ACCESS_ALLOWED_ACE>() + SECURITY_MAX_SID_SIZE as usize)).div_ceil(4);
type List = [u32; WORDS];

pub(super) struct Policy {
	permissions: List,
	integrity: List,
}

impl Policy {
	pub(super) fn new() -> io::Result<Self> {
		let mut policy = Self {
			permissions: [0; WORDS],
			integrity: [0; WORDS],
		};
		let mut user = Account::default();
		let mut system = well_known(WinLocalSystemSid)?;
		let mut medium = well_known(WinMediumLabelSid)?;
		let dacl = policy.permissions.as_mut_ptr().cast();
		let sacl = policy.integrity.as_mut_ptr().cast();
		// SAFETY: the ACLs are distinct, initialized before insertion and own
		// the copies of each SID made by AddAccessAllowedAce/AddMandatoryAce.
		unsafe {
			for list in [dacl, sacl] {
				require(InitializeAcl(list, size_of::<List>() as u32, ACL_REVISION))?;
			}
			require(AddAccessAllowedAce(dacl, ACL_REVISION, GENERIC_ALL, user.read()?))?;
			require(AddAccessAllowedAce(dacl, ACL_REVISION, GENERIC_ALL, system.as_mut_ptr().cast()))?;
			require(AddMandatoryAce(
				sacl,
				ACL_REVISION,
				0,
				SYSTEM_MANDATORY_LABEL_NO_WRITE_UP,
				medium.as_mut_ptr().cast(),
			))?;
		}
		Ok(policy)
	}

	pub(super) fn create(&mut self, name: &str, first: bool) -> io::Result<NamedPipeServer> {
		let mut storage = SECURITY_DESCRIPTOR::default();
		let descriptor = ptr::from_mut(&mut storage).cast();
		// SAFETY: both ACLs and the descriptor live through CreateNamedPipeW.
		// Failure at any step prevents creation with a default or null DACL.
		unsafe {
			require(InitializeSecurityDescriptor(descriptor, SECURITY_DESCRIPTOR_REVISION))?;
			require(SetSecurityDescriptorDacl(descriptor, 1, self.permissions.as_mut_ptr().cast(), 0))?;
			require(SetSecurityDescriptorSacl(descriptor, 1, self.integrity.as_mut_ptr().cast(), 0))?;
			require(SetSecurityDescriptorControl(descriptor, SE_DACL_PROTECTED, SE_DACL_PROTECTED))?;
			let mut attributes = SECURITY_ATTRIBUTES {
				nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
				lpSecurityDescriptor: descriptor,
				bInheritHandle: 0,
			};
			ServerOptions::new()
				.first_pipe_instance(first)
				.reject_remote_clients(true)
				.create_with_security_attributes_raw(name, ptr::from_mut(&mut attributes).cast())
		}
	}
}

fn match_session(expected: u32, actual: u32) -> io::Result<()> {
	if expected != actual {
		return Err(io::ErrorKind::PermissionDenied.into());
	}
	Ok(())
}

pub(super) fn verify_server(pipe: &impl AsRawHandle) -> io::Result<()> {
	let token = process_token()?;
	let mut local = 0u32;
	let mut server = 0u32;
	let mut bytes = 0;
	// SAFETY: TokenSessionId returns a DWORD. Both handles are borrowed here.
	unsafe {
		require(GetTokenInformation(
			token.as_raw_handle(),
			TokenSessionId,
			ptr::from_mut(&mut local).cast(),
			size_of::<u32>() as u32,
			&mut bytes,
		))?;
		require(GetNamedPipeServerSessionId(pipe.as_raw_handle(), &mut server))?;
	}
	match_session(local, server)
}

#[test]
fn session_mismatch_is_denied() {
	assert_eq!(match_session(1, 2).unwrap_err().kind(), io::ErrorKind::PermissionDenied);
	match_session(2, 2).unwrap();
}

#[cfg(test)]
pub(super) fn is_process_user(sid: &str) -> bool {
	use windows_sys::Win32::{Foundation::LocalFree, Security::Authorization::ConvertStringSidToSidW};
	let mut user = Account::default();
	let expected = user.read().unwrap();
	let encoded: Vec<_> = sid.encode_utf16().chain([0]).collect();
	let mut decoded = ptr::null_mut();
	// SAFETY: test descriptor SID is nul terminated and freed after comparison.
	unsafe {
		require(ConvertStringSidToSidW(encoded.as_ptr(), &mut decoded)).unwrap();
		let equal = EqualSid(expected, decoded) != 0;
		LocalFree(decoded);
		equal
	}
}
