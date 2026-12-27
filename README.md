# U.N. Link

[![crates.io](https://img.shields.io/crates/v/un-link.svg)](https://crates.io/crates/un-link)
[![docs.rs](https://docs.rs/un-link/badge.svg)](https://docs.rs/un-link)
[![Rust 1.90+](https://img.shields.io/badge/rust-1.90%2B-blue.svg)](https://github.com/usagi/un-link/blob/main/Cargo.toml)
[![MIT](https://img.shields.io/badge/license-MIT-green.svg)](https://github.com/usagi/un-link/blob/main/LICENSE)

**Publish once, subscribe from multiple processes.** One tracker can drive two renderers. Stop the microphone and the avatar’s head can keep moving. A dashboard that joins later can read the current camera setting.

We built UNLink to give U.N. applications one Rust API for motion, state and commands across local IPC and QUIC. The same five delivery rules work on both transports. No broker is required, and the default local transport opens no IP port.

UNLink は、同じPCの複数アプリやLAN上の端末をつなぐRustライブラリだ。たとえば首と口を別々に送れば、マイクを停止しても首の追従を続けられる。標準設定ではIPポートを開かない。[日本語ガイド](#日本語ガイド) · [通信仕様](https://github.com/usagi/un-link/blob/main/docs/protocol.md)

## First local connection

From a source checkout, run `cargo run --example local`. The example creates a private endpoint for this run and delivers a snapshot to two subscribers.

For an application, add the following dependencies. Use Rust 1.90 or later and a Tokio runtime with I/O and timers enabled.

```toml
[dependencies]
un-link = "1.0"
tokio = { version = "1.48", features = ["macros", "rt", "net", "time"] }
```

```rust
use std::{io, time::Duration};
use un_link::{Feed, Routes, local};

#[tokio::main(flavor = "current_thread")]
async fn main() -> io::Result<()> {
	let name = format!("motion-{}", std::process::id());
	let head = Feed::default();
	let mut routes = Routes::default();
	routes.expose("actor/head", &head, None)?;
	let server = local::serve(&name, routes)?;

	let wait = Duration::from_secs(2);
	let mut a = local::subscribe(&name, "actor/head", wait).await?;
	let mut b = local::subscribe(&name, "actor/head", wait).await?;
	head.frame("yaw=30")?;
	for reader in [&mut a, &mut b] {
		let message = tokio::time::timeout(wait, reader.recv()).await??;
		assert_eq!(message.data, "yaw=30");
	}
	println!("Two subscribers received yaw=30");
	server.shutdown().await
}
```

For separate processes, agree on the endpoint name and exact topic. Keep the server handle alive. Subscribers receive live frames **after** subscribing. Use retained state when a late joiner needs a value immediately.

## Choose the delivery rule

| API | Example | What the receiver can rely on |
| --- | --- | --- |
| `Feed::frame` | Complete head pose | A newer snapshot can replace an older one. |
| `Feed::release` | Stop tracking | Earlier frames on this topic cannot revive the released pose. A newer frame can supersede the release. |
| `Feed::state` | Selected camera | Late subscribers receive the latest retained value. |
| `Feed::event` | Ordered changes | Live events are ordered. Overflow disconnects a slow subscriber. No replay. |
| `Subscription::call` | Request an action | Requires a command route. A timeout after dispatch leaves the result unknown. |

Use separate feeds and topics for independently released inputs. Use events when every transition matters. When using `Follow`, drop cached input on disconnect and discard work belonging to a previous connection epoch. Commands are never replayed automatically.

### When a subscriber falls behind

Keep polling `recv` even when the UI is idle. Each subscription retains only the latest unread frame and state independently. Ordered events and releases share a bounded queue. As of 1.0.1, a pending call can receive its reply even when that queue is full. If another ordered notification cannot fit, the session closes. Drain queued messages, handle the terminal error and resynchronize from the provider. Never assume an unanswered command was not executed.

## Transports

| Cargo feature | Transport | Scope |
| --- | --- | --- |
| `local` (default) | Windows named pipes | Access is limited to the creating user and SYSTEM. Remote clients are rejected. The client checks the server’s Windows session ID. |
| `local` (default) | Linux Unix domain sockets | Both ends check the peer UID against their own effective UID. |
| `lan` | QUIC with mutual TLS | Use `Code::generate` for a random 12-character pairing code. Optionally pin a peer with `Credentials::pinned` using its `PeerId` (SHA-256 of the certificate’s public key in SPKI DER form). |
| `discovery` | mDNS/DNS-SD | Finds unauthenticated candidates on a chosen interface. Verify the peer when connecting. |

Local IPC assumes you trust other processes running as your user. For LAN examples, see [direct QUIC](https://github.com/usagi/un-link/blob/main/examples/interop.rs) (`lan`) and [discovery and reconnect](https://github.com/usagi/un-link/blob/main/examples/lan_check.rs) (`lan,discovery`).

Discovery results are unauthenticated. Verify the peer before acting on a candidate. A shared code admits the whole group. Use a persistent identity and a verified peer ID for a pinned connection. LAN commands require explicit opt-in with `serve_with_commands`. Keep pairing codes and private keys out of logs.

UNLink carries bytes. Your application defines the payload, its lifetime and how to recover missed changes. UNLink is the migration target for U.N. applications using UNMF, UNMF/Z and UNAA/Z. Migrate both endpoints explicitly. UNLink does not translate legacy payloads or automatically switch to a legacy transport.

## 日本語ガイド

UNLinkはUNMF・UNMF/Z・UNAA/Zを使うアプリの移行先として設計した。送受信の両端で移行が必要になる。データ形式の変換や旧方式への自動切り替えは行わない。

1. 手元で試すには、このリポジトリで `cargo run --example local` を実行する。2つの購読者が同じ首の向きを受け取る。
2. アプリを分けるときは、送信側と受信側で接続先名とトピック名を合わせる。例の接続先名には実行ごとに異なるプロセス番号を使っている。
3. 首と口のように別々に停止したい入力には、異なる `Feed` とトピックを割り当てる。再接続時には古い接続の入力を破棄する。

**途中参加で値が届かないとき**　`frame` は購読開始後の新しい入力を待つ。現在値をすぐに届けたい設定には `state` を使う。

**解除が抜けて見えるとき**　`release` の後に新しい姿勢が届くと、最新の姿勢が優先される。解除と復帰を必ず順番に処理する演出には `event` を使う。

**受信が追いつかないとき**　画面を操作していない間も受信を続ける。1.0.1では未読の姿勢と状態をそれぞれ最新値にまとめ、通知と解除の待ち行列が満杯でも命令の応答を受け取れる。さらに通知や解除が届いて上限を超えると切断する。受信済みの分を読み出した後に切断理由を確認し、再接続時に状態を同期し直す。結果が不明な命令を無条件に再送しない。

**LANで見つからないとき**　探索は任意で、既知の接続先へ直接接続できる。探索で見つけた名前だけで相手を信用しない。合言葉を共有する全員が同じ信頼範囲に入る。

## Development

```sh
cargo test --locked
cargo test --locked --all-features
cargo doc --locked --all-features --no-deps
```

The optional `fanout` example compares local IPC and loopback QUIC. The `interop` and `lan_check` examples are two-peer test utilities for controlled environments. They read a disposable pairing code from standard input. The default test run excludes checks requiring another OS user or an isolated network.

## License

UNLink is licensed under the [MIT License](https://github.com/usagi/un-link/blob/main/LICENSE).
Dependencies retain their own licenses.
