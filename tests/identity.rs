#![cfg(feature = "local")]
#[cfg(windows)]
#[tokio::test]
async fn anonymous_pipe_open_denied() {
	use un_link::*;
	use windows_sys::Win32::{
		Security::{ImpersonateAnonymousToken, RevertToSelf},
		System::Threading::GetCurrentThread,
	};
	let name = format!("acl-{}", std::process::id());
	let feed = Feed::default();
	let mut routes = Routes::default();
	routes.expose("owner", &feed, None).unwrap();
	let _listener = local::serve(&name, routes).unwrap();
	let path = format!(r"\\.\pipe\USAGI.NETWORK.un-link.1.{name}");
	let failure = std::thread::spawn(move || {
		// SAFETY: only this short-lived test thread changes identity. Revert
		// before formatting results. Never pass the thread handle elsewhere.
		assert_ne!(unsafe { ImpersonateAnonymousToken(GetCurrentThread()) }, 0);
		let result = std::fs::OpenOptions::new().read(true).write(true).open(path);
		assert_ne!(unsafe { RevertToSelf() }, 0);
		result.unwrap_err()
	})
	.join()
	.unwrap();
	assert_eq!(failure.kind(), std::io::ErrorKind::PermissionDenied);
	let _peer = local::subscribe(&name, "owner", std::time::Duration::from_secs(2)).await.unwrap();
}
#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "Manual Linux test. Run unprivileged, confirm rejection from another UID, then enter denied"]
async fn different_uid_denied() {
	use un_link::*;
	let uid = rustix::process::geteuid().as_raw();
	assert_ne!(uid, 0);
	let name = format!("acl-{}", std::process::id());
	let feed = Feed::default();
	let mut routes = Routes::default();
	routes.expose("owner", &feed, None).unwrap();
	let _listener = local::serve(&name, routes).unwrap();
	let path = std::path::PathBuf::from(std::env::var_os("XDG_RUNTIME_DIR").unwrap()).join(format!("ul1-{name}.sock"));
	assert!(!std::fs::metadata(&path).unwrap().is_dir());
	println!("SOCKET {}", path.display());
	use std::io::Write;
	std::io::stdout().flush().unwrap();
	let mut line = String::new();
	std::io::stdin().read_line(&mut line).unwrap();
	assert_eq!(line.trim(), "denied");
	let _peer = local::subscribe(&name, "owner", std::time::Duration::from_secs(3)).await.unwrap();
}

#[cfg(windows)]
#[tokio::test]
async fn low_integrity_owner_cannot_write() {
	use std::{
		os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle},
		ptr,
	};
	use windows_sys::Win32::{
		Security::*,
		System::{SystemServices::SE_GROUP_INTEGRITY, Threading::*},
	};
	let name = format!("low-{}", std::process::id());
	let mut routes = un_link::Routes::default();
	routes.expose("owner", &un_link::Feed::default(), None).unwrap();
	let _server = un_link::local::serve(&name, routes).unwrap();
	let path = format!(r"\\.\pipe\USAGI.NETWORK.un-link.1.{name}");
	let denied = std::thread::spawn(move || {
		// SAFETY: only the duplicate is modified, and only this temporary thread
		// impersonates it. All backing storage lives past the synchronous calls.
		unsafe {
			let mut raw = ptr::null_mut();
			assert_ne!(OpenProcessToken(GetCurrentProcess(), TOKEN_DUPLICATE, &mut raw), 0);
			let process = OwnedHandle::from_raw_handle(raw);
			let mut temp = ptr::null_mut();
			assert_ne!(
				DuplicateTokenEx(
					process.as_raw_handle(),
					TOKEN_QUERY | TOKEN_ADJUST_DEFAULT | TOKEN_IMPERSONATE,
					ptr::null(),
					SecurityImpersonation,
					TokenImpersonation,
					&mut temp
				),
				0
			);
			let token = OwnedHandle::from_raw_handle(temp);
			let mut bytes = SECURITY_MAX_SID_SIZE;
			let mut sid = [0u32; SECURITY_MAX_SID_SIZE as usize / 4];
			assert_ne!(
				CreateWellKnownSid(WinLowLabelSid, ptr::null_mut(), sid.as_mut_ptr().cast(), &mut bytes),
				0
			);
			let label = TOKEN_MANDATORY_LABEL {
				Label: SID_AND_ATTRIBUTES {
					Sid: sid.as_mut_ptr().cast(),
					Attributes: SE_GROUP_INTEGRITY as u32,
				},
			};
			assert_ne!(
				SetTokenInformation(
					token.as_raw_handle(),
					TokenIntegrityLevel,
					ptr::from_ref(&label).cast(),
					size_of_val(&label) as u32
				),
				0
			);
			assert_ne!(SetThreadToken(ptr::null(), token.as_raw_handle()), 0);
			let result = std::fs::OpenOptions::new().write(true).open(path);
			assert_ne!(RevertToSelf(), 0);
			result.unwrap_err()
		}
	})
	.join()
	.unwrap();
	assert_eq!(denied.kind(), std::io::ErrorKind::PermissionDenied);
	let _client = un_link::local::subscribe(&name, "owner", std::time::Duration::from_secs(2))
		.await
		.unwrap();
}
