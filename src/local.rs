//! Explicit same-user IPC. No IP listener or background discovery.
use super::*;
use tokio::task::JoinSet;
#[cfg(windows)]
#[path = "pipe_policy.rs"]
mod pipe_policy;

fn validate(name: &str) -> io::Result<()> {
	if name.is_empty()
		|| name.len() > 42
		|| !name
			.bytes()
			.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"-_".contains(&b))
	{
		return Err(io::ErrorKind::InvalidInput.into());
	}
	Ok(())
}

#[cfg(windows)]
mod os {
	use super::*;
	use tokio::net::windows::named_pipe::*;
	fn path(name: &str) -> String {
		format!(r"\\.\pipe\USAGI.NETWORK.un-link.1.{name}")
	}
	pub(super) struct Listener {
		next: NamedPipeServer,
		path: String,
		policy: pipe_policy::Policy,
	}
	#[tokio::test]
	async fn pipe_acl_allows_owner_and_system_only() {
		use std::{os::windows::io::AsRawHandle, ptr};
		use windows_sys::Win32::{
			Foundation::LocalFree,
			Security::{
				Authorization::{ConvertSecurityDescriptorToStringSecurityDescriptorW, GetSecurityInfo, SDDL_REVISION_1, SE_KERNEL_OBJECT},
				DACL_SECURITY_INFORMATION, LABEL_SECURITY_INFORMATION,
			},
		};
		let listener = Listener::bind(&format!("check-dacl-{}", std::process::id())).unwrap();
		let mut sd = ptr::null_mut();
		let mut text = ptr::null_mut();
		let mut len = 0;
		// SAFETY: the pipe stays open during the query. Both returned allocations
		// belong to this test and are released after copying the UTF-16 string.
		let acl = unsafe {
			assert_eq!(
				GetSecurityInfo(
					listener.next.as_raw_handle(),
					SE_KERNEL_OBJECT,
					DACL_SECURITY_INFORMATION | LABEL_SECURITY_INFORMATION,
					ptr::null_mut(),
					ptr::null_mut(),
					ptr::null_mut(),
					ptr::null_mut(),
					&mut sd
				),
				0
			);
			let ok = ConvertSecurityDescriptorToStringSecurityDescriptorW(
				sd,
				SDDL_REVISION_1,
				DACL_SECURITY_INFORMATION | LABEL_SECURITY_INFORMATION,
				&mut text,
				&mut len,
			);
			LocalFree(sd);
			assert_ne!(ok, 0);
			let s = String::from_utf16_lossy(std::slice::from_raw_parts(text, len as usize));
			LocalFree(text.cast());
			s
		};
		let acl = acl.trim_end_matches('\0');
		let (permissions, integrity) = acl.split_once("S:").unwrap();
		let sid = permissions
			.strip_prefix("D:P(A;;FA;;;")
			.unwrap()
			.strip_suffix(")(A;;FA;;;SY)")
			.unwrap();
		assert!(pipe_policy::is_process_user(sid));
		assert_eq!(integrity.trim_start_matches("AI"), "(ML;;NW;;;ME)");
		eprintln!("PIPE {}", acl.replace(sid, "OWNER"));
	}
	impl Listener {
		pub(super) fn bind(name: &str) -> io::Result<Self> {
			let mut policy = pipe_policy::Policy::new()?;
			let path = path(name);
			Ok(Self {
				next: policy.create(&path, true)?,
				path,
				policy,
			})
		}
		pub(super) async fn accept(&mut self) -> io::Result<Stream> {
			self.next.connect().await?;
			let next = self.policy.create(&self.path, false)?;
			Ok(Stream::new(std::mem::replace(&mut self.next, next)))
		}
	}
	pub(super) async fn connect(name: &str) -> io::Result<Stream> {
		let pipe = ClientOptions::new().open(path(name))?;
		pipe_policy::verify_server(&pipe)?;
		Ok(Stream::new(pipe))
	}
}
#[cfg(unix)]
mod os {
	use super::*;
	use std::{
		fs,
		os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt},
		path::PathBuf,
	};
	use tokio::net::{UnixListener, UnixStream};
	fn path(name: &str) -> io::Result<PathBuf> {
		let uid = rustix::process::geteuid().as_raw();
		let dir = match std::env::var_os("XDG_RUNTIME_DIR").filter(|s| !s.is_empty()) {
			Some(d) => PathBuf::from(d),
			None => {
				let d = std::env::temp_dir().join(format!("un-link-{uid}"));
				if let Err(e) = fs::DirBuilder::new().mode(0o700).create(&d)
					&& e.kind() != io::ErrorKind::AlreadyExists
				{
					return Err(e);
				}
				d
			}
		};
		let meta = dir.symlink_metadata()?;
		if !dir.is_absolute() || !meta.is_dir() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
			return Err(io::ErrorKind::PermissionDenied.into());
		}
		Ok(dir.join(format!("ul1-{name}.sock")))
	}
	pub(super) struct Listener {
		listener: UnixListener,
		path: PathBuf,
		_lock: fs::File,
	}
	impl Drop for Listener {
		fn drop(&mut self) {
			let _ = fs::remove_file(&self.path);
		}
	}
	impl Listener {
		pub(super) fn bind(name: &str) -> io::Result<Self> {
			let path = path(name)?;
			let lock = fs::File::options()
				.read(true)
				.write(true)
				.create(true)
				.truncate(false)
				.open(path.with_extension("lock"))?;
			lock.try_lock().map_err(|e| match e {
				fs::TryLockError::WouldBlock => io::ErrorKind::AddrInUse.into(),
				fs::TryLockError::Error(e) => e,
			})?;
			if let Ok(m) = path.symlink_metadata() {
				if !m.file_type().is_socket() {
					return Err(io::ErrorKind::AlreadyExists.into());
				}
				fs::remove_file(&path)?;
			}
			Ok(Self {
				listener: UnixListener::bind(&path)?,
				path,
				_lock: lock,
			})
		}
		pub(super) async fn accept(&mut self) -> io::Result<Stream> {
			let (s, _) = self.listener.accept().await?;
			checked(s)
		}
	}
	fn checked(s: UnixStream) -> io::Result<Stream> {
		if s.peer_cred()?.uid() != rustix::process::geteuid().as_raw() {
			return Err(io::ErrorKind::PermissionDenied.into());
		}
		Ok(Stream::new(s))
	}
	pub(super) async fn connect(name: &str) -> io::Result<Stream> {
		checked(UnixStream::connect(path(name)?).await?)
	}
}

/// Bind one named endpoint. The name uses 1–42 lowercase ASCII letters, digits, '-' or '_'.
pub fn serve(name: &str, routes: Routes) -> io::Result<Server> {
	validate(name)?;
	let mut listener = os::Listener::bind(name)?;
	let routes = Arc::new(routes);
	let (signal, mut stop) = oneshot::channel();
	Ok(Server::new(
		tokio::spawn(async move {
			let mut peers = JoinSet::new();
			loop {
				tokio::select! {
					_=&mut stop=>{peers.shutdown().await;return Ok(())},
					next=listener.accept(),if peers.len()<MAX_PEERS=>{
						let link=match next {
							Err(e) if matches!(e.kind(),io::ErrorKind::ConnectionReset | io::ErrorKind::ConnectionAborted | io::ErrorKind::PermissionDenied)=>continue,
							other=>other?,
						};
						peers.spawn(link.serve(routes.clone()));
					}
					_=peers.join_next(),if !peers.is_empty()=>{}
				}
			}
		}),
		signal,
	))
}
/// Wait up to the specified duration for a provider, regardless of startup order.
pub async fn subscribe(name: &str, topic: &str, wait: Duration) -> io::Result<Subscription> {
	validate(name)?;
	timeout(wait, async {
		loop {
			match os::connect(name).await {
				Ok(link) => return link.subscribe(topic).await,
				Err(e)
					if matches!(
						e.kind(),
						io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused | io::ErrorKind::WouldBlock
					) || (cfg!(windows) && e.raw_os_error() == Some(231)) =>
				{
					tokio::time::sleep(Duration::from_millis(50)).await
				}
				Err(e) => return Err(e),
			}
		}
	})
	.await?
}
