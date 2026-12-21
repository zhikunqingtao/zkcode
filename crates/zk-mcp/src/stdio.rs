//! MCP STDIO 传输 — 子进程 stdin/stdout 的 JSON-RPC 行协议。
//!
//! 对照 Java 基线 `mcp/McpStdioTransport.java`（174 行）：`ProcessBuilder` →
//! [`tokio::process::Command`]；请求 id 自增（从 1 起）；stdin 写
//! `json + "\n"` 并 flush；stdout 逐行读；`isConnected` = 连接标志 ∧ 进程存活；
//! 关闭序列 destroy → 5s → destroyForcibly。
//!
//! STDIO **不支持重连**：进程死亡即不可恢复（`McpClientManager` 的健康检查对
//! `STDIO` 类型不触发退避重连，对照 Java `healthCheck` 的 `type != STDIO` 判定）。
//!
//! 偏离（长期正确方案，均为 Java 侧缺陷的修正）：
//! 1. **响应按 id 匹配**。Java `readResponseWithTimeout` 取到的**第一行**即视为
//!    本次请求的响应，不校验 id——服务端主动推送的通知（stdio MCP 服务器的
//!    `notifications/progress`、日志行）会被误当成响应返回，并让后续所有请求
//!    与响应整体错位一格。本实现起一个常驻读流任务：有 `id` 且无 `method`
//!    的行按 id 投递给等待者，其余行走通知分发。
//! 2. **通知实际分发**。Java 的 `notificationHandler` 字段被赋值但从未调用
//!    （stdio 服务器的 `roots/list` 反向请求因此永远得不到回复）。本实现把无
//!    `id` 的行、以及带 `method` 的反向请求交给处理器。
//! 3. **stderr 抽干**。Java `redirectErrorStream(false)` 后从不读 stderr，管道
//!    写满（64KB）时子进程阻塞在 write 上、整个服务器假死。本实现起抽干任务
//!    并以 `debug` 记录。
//! 4. **忙轮询消除**。Java 以 `reader.ready()` + `Thread.sleep(10)` 忙等
//!    （每请求最坏 3000 次唤醒），Rust 侧为 `tokio::time::timeout` + oneshot。
//! 5. **进程组终止**。Java `destroy()` 只终止直接子进程，`npx` 一类包装器
//!    留下孤儿孙进程；本实现与 `zk_tools::process` 同范式：
//!    `Command::process_group(0)` + `nix::killpg`（安全 API，符合
//!    `unsafe_code = "forbid"`）。
//! 6. **未连接时的通知写入**。Java `sendNotification` 不判连接状态，`stdinWriter`
//!    为 null 时抛 NPE（非 `IOException`，逃出 catch）；本实现降级为 warn。

use std::collections::{BTreeMap, HashMap};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::Duration;

use futures::future::BoxFuture;
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::config::McpServerConfig;
use crate::error::McpProtocolError;
use crate::jsonrpc::{
    IncomingMessage, JsonRpcNotification, JsonRpcRequest, JsonRpcResponse, RequestId,
};
use crate::transport::{DisconnectCallback, McpTransport, NotificationHandler, timeout_or_default};

/// SIGTERM → SIGKILL 宽限期（对照 Java `process.waitFor(5, SECONDS)`）。
const MAX_STDIO_LINE_BYTES: u64 = 8 * 1024 * 1024;

/// 等待响应的一次性通道。
type Pending = oneshot::Sender<Result<Option<Value>, McpProtocolError>>;

/// 读流任务与请求方共享的状态。
#[derive(Default)]
struct StdioShared {
    connected: AtomicBool,
    pending: Mutex<HashMap<String, Pending>>,
    notification_handler: RwLock<Option<NotificationHandler>>,
    disconnect_callback: RwLock<Option<DisconnectCallback>>,
}

impl StdioShared {
    /// 摘出等待者（响应到达 / 超时清理共用）。
    fn take_pending(&self, key: &str) -> Option<Pending> {
        lock(&self.pending).remove(key)
    }

    /// 以同一错误失败掉全部等待者（流关闭 / 传输关闭）。
    fn fail_all_pending(&self, message: &str) {
        let drained: Vec<Pending> = lock(&self.pending).drain().map(|(_, tx)| tx).collect();
        for tx in drained {
            let _ = tx.send(Err(McpProtocolError::internal(message.to_owned())));
        }
    }

    fn notification_handler(&self) -> Option<NotificationHandler> {
        self.notification_handler
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn mark_disconnected(&self, message: &str, notify: bool) {
        let was_connected = self.connected.swap(false, Ordering::AcqRel);
        self.fail_all_pending(message);
        if was_connected && notify {
            let callback = self
                .disconnect_callback
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            if let Some(callback) = callback {
                callback();
            }
        }
    }
}

/// Drop cleanup covers task cancellation in addition to the explicit
/// response/error/timeout branches.
struct PendingGuard<'a> {
    shared: &'a StdioShared,
    key: String,
}

impl<'a> PendingGuard<'a> {
    fn insert(shared: &'a StdioShared, key: String, sender: Pending) -> Self {
        lock(&shared.pending).insert(key.clone(), sender);
        Self { shared, key }
    }
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        self.shared.take_pending(&self.key);
    }
}

/// 锁获取（中毒后继续使用内部数据——本 crate 的状态均为可继续使用的集合，
/// 让传输因一次 panic 永久瘫痪反而放大故障面）。
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// MCP STDIO 传输实现。
pub struct StdioTransport {
    close_lock: tokio::sync::Mutex<()>,
    execution_context: RwLock<Option<zk_tools::ToolContext>>,
    resource_lease: Mutex<Option<zk_tools::tool::ExecutionResourceLease>>,
    process_group: Mutex<Option<u32>>,
    released_process_group: Mutex<Option<u32>>,
    command: String,
    args: Vec<String>,
    env: BTreeMap<String, String>,
    request_id: AtomicI64,
    shared: Arc<StdioShared>,
    child: Mutex<Option<Child>>,
    stdin: tokio::sync::Mutex<Option<ChildStdin>>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

/// Taking Child across an await must not turn cancellation into loss of ownership.
/// PGID and the durable lease stay in their slots until actual cleanup is confirmed.
struct ClosingChild<'a> {
    owner: &'a StdioTransport,
    child: Option<Child>,
}
impl Drop for ClosingChild<'_> {
    fn drop(&mut self) {
        if let Some(child) = self.child.take() {
            *self.owner.child_slot() = Some(child);
        }
    }
}

/// Kill the owned group if runtime shutdown drops its cleanup task before confirmation.
struct CleanupProcessGroup(Option<u32>);
impl CleanupProcessGroup {
    fn disarm(&mut self) {
        self.0 = None;
    }
}
impl Drop for CleanupProcessGroup {
    fn drop(&mut self) {
        #[cfg(unix)]
        if let Some(pid) = self.0.and_then(|pid| i32::try_from(pid).ok()) {
            let _ = nix::sys::signal::killpg(
                nix::unistd::Pid::from_raw(pid),
                nix::sys::signal::Signal::SIGKILL,
            );
        }
    }
}

impl std::fmt::Debug for StdioTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StdioTransport")
            .field("command", &self.command)
            .field("argument_count", &self.args.len())
            .field("connected", &self.shared.connected.load(Ordering::SeqCst))
            .finish_non_exhaustive()
    }
}

impl Drop for StdioTransport {
    fn drop(&mut self) {
        self.shared.mark_disconnected("Transport dropped", false);
        for task in lock(&self.tasks).drain(..) {
            task.abort();
        }
        let mut child = self.child_slot().take();
        let pid = lock(&self.process_group).take();
        let lease = lock(&self.resource_lease).take();
        let confirmed_pid = *lock(&self.released_process_group);
        let context = self
            .execution_context
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if child.is_none() && pid.is_none() && lease.is_none() {
            return;
        }
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let mut backstop = CleanupProcessGroup(pid);
            // Match the existing detached process supervisor: caller cancellation
            // cannot release this owner, and persistence failure remains retryable.
            runtime.spawn(async move {
                let mut released = child.is_none() && pid.is_none();
                loop {
                    if !released && let (Some(child), Some(pid)) = (child.as_mut(), pid) {
                        released = zk_tools::process::terminate_process_group(child, pid).await;
                    }
                    if released {
                        backstop.disarm();
                    }
                    let mut persisted = true;
                    if let (Some(context), Some(lease)) = (&context, &lease) {
                        let terminal = if released {
                            zk_tools::ExecutionResourceTerminal::Released
                        } else {
                            zk_tools::ExecutionResourceTerminal::Unconfirmed
                        };
                        let mut result = context
                            .finish_execution_resource(lease.clone(), terminal)
                            .await;
                        if released
                            && result.is_err()
                            && let Some(pid) = pid.or(confirmed_pid)
                        {
                            result = context
                                .reconcile_execution_resource(lease, pid.to_string())
                                .await;
                        }
                        persisted = result.is_ok();
                    }
                    if released && persisted {
                        break;
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            });
        } else {
            // Runtime shutdown cannot acknowledge async cleanup. Kill the entire
            // owned group and leave any durable lease unreleased for host recovery.
            #[cfg(unix)]
            if let Some(pid) = pid.and_then(|pid| i32::try_from(pid).ok()) {
                let _ = nix::sys::signal::killpg(
                    nix::unistd::Pid::from_raw(pid),
                    nix::sys::signal::Signal::SIGKILL,
                );
            }
            if let Some(child) = child.as_mut() {
                let _ = child.start_kill();
            }
            tracing::warn!("MCP cleanup runtime unavailable; durable cleanup remains unconfirmed");
        }
    }
}

impl StdioTransport {
    /// 由服务器配置构造（`command` 缺失时以空串占位，`connect` 必然失败并回报
    /// `"Failed to start STDIO process"`——对照 Java `config.command()` 为 null
    /// 时 `ProcessBuilder` 抛 `NullPointerException` 的等价失败路径）。
    #[must_use]
    pub fn new(config: &McpServerConfig) -> Self {
        Self {
            close_lock: tokio::sync::Mutex::new(()),
            execution_context: RwLock::new(None),
            resource_lease: Mutex::new(None),
            process_group: Mutex::new(None),
            released_process_group: Mutex::new(None),
            command: config.command.clone().unwrap_or_default(),
            args: config.args.clone(),
            env: config.env.clone(),
            request_id: AtomicI64::new(1),
            shared: Arc::new(StdioShared::default()),
            child: Mutex::new(None),
            stdin: tokio::sync::Mutex::new(None),
            tasks: Mutex::new(Vec::new()),
        }
    }

    /// 写一行（`payload + "\n"` + flush，对照 Java 的写法）。
    async fn write_line(&self, payload: &str) -> std::io::Result<()> {
        let mut guard = self.stdin.lock().await;
        let stdin = guard.as_mut().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::BrokenPipe, "STDIO stdin unavailable")
        })?;
        stdin.write_all(payload.as_bytes()).await?;
        stdin.write_all(b"\n").await?;
        stdin.flush().await
    }

    fn child_slot(&self) -> MutexGuard<'_, Option<Child>> {
        lock(&self.child)
    }
}

impl McpTransport for StdioTransport {
    fn set_execution_context(&self, context: zk_tools::ToolContext) {
        *self
            .execution_context
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(context);
    }

    fn next_request_id(&self) -> RequestId {
        RequestId::Number(self.request_id.fetch_add(1, Ordering::SeqCst))
    }

    fn connect(&self) -> BoxFuture<'_, Result<(), McpProtocolError>> {
        Box::pin(async move {
            let context = self
                .execution_context
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            if let Some(context) = &context {
                if context.cancel.is_cancelled() {
                    return Err(McpProtocolError::internal("MCP scope cancelled"));
                }
                let lease = context
                    .register_execution_resource(
                        "processGroup",
                        None,
                        serde_json::json!({"protocol":"mcp-stdio", "phase":"reserved"}),
                    )
                    .await
                    .map_err(McpProtocolError::internal)?;
                *lock(&self.resource_lease) = lease;
            }
            let mut builder = Command::new(&self.command);
            if let Some(context) = &context {
                builder.current_dir(context.working_dir());
            }
            // A server receives its own explicit credentials. In particular, never
            // inherit GITHUB_TOOLSETS, loader hooks or another provider's tokens.
            builder.env_clear();
            for key in [
                "PATH",
                "HOME",
                "TMPDIR",
                "LANG",
                "LC_ALL",
                "LC_CTYPE",
                "TZ",
                "USER",
                "SHELL",
                "SSL_CERT_FILE",
                "SSL_CERT_DIR",
                "XDG_CACHE_HOME",
                "XDG_CONFIG_HOME",
            ] {
                if let Some(value) = std::env::var_os(key) {
                    builder.env(key, value);
                }
            }
            builder
                .args(&self.args)
                .envs(&self.env)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .kill_on_drop(true);
            #[cfg(unix)]
            builder.process_group(0);
            let mut child = match builder.spawn() {
                Ok(child) => child,
                Err(error) => {
                    self.close().await;
                    return Err(McpProtocolError::wrapped(format!(
                        "Failed to start STDIO process: {}",
                        error.kind()
                    )));
                }
            };

            let stdout = child.stdout.take();
            let stderr = child.stderr.take();
            let stdin = child.stdin.take();
            let pid = child.id();
            *lock(&self.process_group) = pid;
            *lock(&self.released_process_group) = None;
            *self.child_slot() = Some(child);
            *self.stdin.lock().await = stdin;

            let shared = Arc::clone(&self.shared);
            let reader = tokio::spawn(async move { read_loop(stdout, shared).await });
            let command = self.command.clone();
            let drain = tokio::spawn(async move { drain_stderr(stderr, command).await });
            {
                let mut tasks = lock(&self.tasks);
                for task in tasks.drain(..) {
                    task.abort();
                }
                tasks.push(reader);
                tasks.push(drain);
            }
            let lease = lock(&self.resource_lease).clone();
            if let (Some(context), Some(lease), Some(pid)) = (&context, lease, pid)
                && (context
                    .bind_execution_resource_external(&lease, pid.to_string())
                    .await
                    .is_err()
                    || context.cancel.is_cancelled())
            {
                self.close().await;
                return Err(McpProtocolError::internal(
                    "MCP scope resource binding failed or cancelled",
                ));
            }
            self.shared.connected.store(true, Ordering::SeqCst);
            tracing::info!(?pid, command = %self.command, "STDIO transport connected");
            Ok(())
        })
    }

    fn send_request<'a>(
        &'a self,
        request_id: RequestId,
        method: &'a str,
        params: Option<Value>,
        timeout: Duration,
    ) -> BoxFuture<'a, Result<Option<Value>, McpProtocolError>> {
        Box::pin(async move {
            if !self.shared.connected.load(Ordering::SeqCst) {
                return Err(McpProtocolError::not_initialized("STDIO not connected"));
            }
            let key = request_id.as_key();
            let request = JsonRpcRequest::new(request_id, method, params);
            let payload = serde_json::to_string(&request).map_err(|error| {
                McpProtocolError::wrapped(format!("STDIO communication error: {error}"))
            })?;

            let (tx, rx) = oneshot::channel();
            let _pending = PendingGuard::insert(&self.shared, key, tx);

            if let Err(error) = self.write_line(&payload).await {
                return Err(McpProtocolError::wrapped(format!(
                    "STDIO communication error: {error}"
                )));
            }

            match tokio::time::timeout(timeout_or_default(timeout), rx).await {
                Ok(Ok(result)) => result,
                Ok(Err(_)) => Err(McpProtocolError::wrapped(
                    "STDIO communication error: response channel closed",
                )),
                Err(_) => Err(McpProtocolError::timeout(format!(
                    "STDIO timeout: {method}"
                ))),
            }
        })
    }

    fn send_notification<'a>(
        &'a self,
        method: &'a str,
        params: Option<Value>,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let notification = JsonRpcNotification::new(method, params);
            match serde_json::to_string(&notification) {
                Ok(payload) => {
                    if let Err(error) = self.write_line(&payload).await {
                        tracing::warn!(method, %error, "Failed to send STDIO notification");
                    }
                }
                Err(error) => {
                    tracing::warn!(method, %error, "Failed to send STDIO notification");
                }
            }
        })
    }

    fn send_response(&self, id: RequestId, result: Value) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if !self.shared.connected.load(Ordering::SeqCst) {
                tracing::warn!("Cannot send STDIO response — transport not connected");
                return;
            }
            let response = JsonRpcResponse::success(id.clone(), result);
            match serde_json::to_string(&response) {
                Ok(payload) => {
                    if let Err(error) = self.write_line(&payload).await {
                        tracing::warn!(%id, %error, "Failed to send STDIO response");
                    }
                }
                Err(error) => {
                    tracing::warn!(%id, %error, "Failed to send STDIO response");
                }
            }
        })
    }

    fn is_connected(&self) -> bool {
        if !self.shared.connected.load(Ordering::SeqCst) {
            return false;
        }
        match self.child.try_lock() {
            Ok(mut guard) => guard
                .as_mut()
                .is_some_and(|child| matches!(child.try_wait(), Ok(None))),
            // 锁被 close()/connect() 占用；连接标志仍为真则视为存活。
            Err(_) => true,
        }
    }

    fn set_notification_handler(&self, handler: NotificationHandler) {
        *self
            .shared
            .notification_handler
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(handler);
    }

    fn set_disconnect_callback(&self, callback: DisconnectCallback) {
        *self
            .shared
            .disconnect_callback
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(callback);
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let _close = self.close_lock.lock().await;
            self.shared.mark_disconnected("Transport closed", false);
            let mut closing = ClosingChild {
                owner: self,
                child: self.child_slot().take(),
            };
            let pid = *lock(&self.process_group);
            let released = if let Some(child) = closing.child.as_mut() {
                match pid {
                    Some(pid) => zk_tools::process::terminate_process_group(child, pid).await,
                    None => false,
                }
            } else {
                pid.is_none()
            };
            if released {
                closing.child.take();
                lock(&self.process_group).take();
            }
            drop(closing);
            if released && pid.is_some() {
                *lock(&self.released_process_group) = pid;
            }
            let context = self
                .execution_context
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            let lease = lock(&self.resource_lease).clone();
            if let (Some(context), Some(lease)) = (context, lease) {
                let terminal = if released {
                    zk_tools::tool::ExecutionResourceTerminal::Released
                } else {
                    zk_tools::tool::ExecutionResourceTerminal::Unconfirmed
                };
                let mut persisted = context
                    .finish_execution_resource(lease.clone(), terminal)
                    .await;
                let confirmed_pid = *lock(&self.released_process_group);
                if released
                    && persisted.is_err()
                    && let Some(pid) = confirmed_pid
                {
                    persisted = context
                        .reconcile_execution_resource(&lease, pid.to_string())
                        .await;
                }
                if released && persisted.is_ok() {
                    lock(&self.resource_lease).take();
                } else {
                    tracing::warn!("MCP STDIO cleanup could not be persisted");
                }
            }
            drop(self.stdin.lock().await.take());
            for task in lock(&self.tasks).drain(..) {
                task.abort();
            }
        })
    }

    fn cleanup_confirmed(&self) -> bool {
        self.child_slot().is_none()
            && lock(&self.process_group).is_none()
            && lock(&self.resource_lease).is_none()
    }
}

/// stdout 读流循环 — 逐行解码并分发（响应按 id 投递，其余走通知处理器）。
async fn read_loop(stdout: Option<ChildStdout>, shared: Arc<StdioShared>) {
    let Some(stdout) = stdout else {
        return;
    };
    let mut reader = BufReader::new(stdout);
    loop {
        let mut bytes = Vec::new();
        let read = (&mut reader)
            .take(MAX_STDIO_LINE_BYTES + 1)
            .read_until(b'\n', &mut bytes)
            .await;
        match read {
            Ok(0) | Err(_) => break,
            Ok(_) if bytes.len() as u64 > MAX_STDIO_LINE_BYTES => {
                tracing::warn!("MCP STDIO response exceeded line limit");
                break;
            }
            Ok(_) => match std::str::from_utf8(&bytes) {
                Ok(line) if !line.trim().is_empty() => dispatch_line(line, &shared),
                Ok(_) => {}
                Err(_) => break,
            },
        }
    }
    // stdout 关闭 = 再也收不到响应（进程退出或自行关流）：立刻置断连并失败掉
    // 全部等待者，而非让每个请求各等满自己的超时。
    shared.mark_disconnected("STDIO stream closed", true);
}

/// 分发一行 JSON-RPC 文本。
fn dispatch_line(line: &str, shared: &StdioShared) {
    let Ok(raw) = serde_json::from_str::<Value>(line) else {
        // 非 JSON 行（服务器把日志写进了 stdout）——丢弃并记录，绝不当成响应。
        tracing::debug!(
            bytes = line.len(),
            "Ignoring non-JSON line on MCP STDIO stdout"
        );
        return;
    };
    let Ok(message) = serde_json::from_value::<IncomingMessage>(raw.clone()) else {
        tracing::debug!(
            bytes = line.len(),
            "Ignoring malformed JSON-RPC message on MCP STDIO stdout"
        );
        return;
    };

    if let Some(id) = message.id.as_ref().filter(|_| message.method.is_none()) {
        let key = id.as_key();
        if let Some(tx) = shared.take_pending(&key) {
            let outcome = match message.error {
                Some(error) => Err(McpProtocolError::from_rpc(error)),
                None => Ok(message.result),
            };
            let _ = tx.send(outcome);
        } else {
            tracing::debug!(%id, "Unmatched STDIO response id, dropping");
        }
        return;
    }

    if message.method.is_some() {
        if let Some(handler) = shared.notification_handler() {
            handler(raw);
        }
        return;
    }
    tracing::debug!(
        bytes = line.len(),
        "Unrecognized MCP STDIO message, dropping"
    );
}

/// 抽干 stderr（防管道写满导致子进程阻塞）。
async fn drain_stderr(stderr: Option<ChildStderr>, _command: String) {
    let Some(mut stderr) = stderr else {
        return;
    };
    // Remote stderr may contain credentials; drain bounded chunks without logging contents.
    let mut buffer = [0u8; 8192];
    while let Ok(read) = stderr.read(&mut buffer).await {
        if read == 0 {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use serde_json::json;

    use super::*;
    use crate::config::{McpConfigScope, McpTransportType};
    use crate::error::{REQUEST_TIMEOUT, SERVER_NOT_INITIALIZED};

    #[tokio::test]
    async fn cancelled_close_retains_process_ownership_until_confirmed() {
        let transport =
            StdioTransport::new(&script_config("trap '' TERM; while :; do sleep 1; done"));
        transport.connect().await.unwrap();
        let pid = *lock(&transport.process_group);
        // Poll once to suspend termination while it still owns a live process group.
        let mut closing = transport.close();
        assert!(futures::poll!(&mut closing).is_pending());
        drop(closing);
        let retained = transport.child_slot().is_some() && *lock(&transport.process_group) == pid;
        // Always reap the fixture, including on the pre-fix failure path.
        if !retained && let Some(pid) = pid {
            let _ = nix::sys::signal::killpg(
                nix::unistd::Pid::from_raw(i32::try_from(pid).unwrap()),
                nix::sys::signal::Signal::SIGKILL,
            );
        }
        transport.close().await;
        assert!(retained, "cancelled close lost child/PGID ownership");
        assert!(transport.cleanup_confirmed());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dropping_transport_reaps_the_entire_owned_process_group() {
        let marker = std::env::temp_dir().join(format!("zk-mcp-drop-{}", uuid::Uuid::new_v4()));
        let script = format!("sleep 30 & printf ready > '{}'; wait", marker.display());
        let transport = StdioTransport::new(&script_config(&script));
        transport.connect().await.unwrap();
        let pid = lock(&transport.process_group).unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while !marker.exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        drop(transport);
        let group = nix::unistd::Pid::from_raw(i32::try_from(pid).unwrap());
        let gone = tokio::time::timeout(Duration::from_secs(8), async {
            while nix::sys::signal::killpg(group, None).is_ok() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .is_ok();
        if !gone {
            let _ = nix::sys::signal::killpg(group, nix::sys::signal::Signal::SIGKILL);
        }
        std::fs::remove_file(marker).unwrap();
        assert!(gone, "transport Drop left a descendant running");
    }

    /// 以 `sh -c` 脚本充当 MCP 服务器（回显 id 的最小 JSON-RPC 实现）。
    fn script_config(script: &str) -> McpServerConfig {
        McpServerConfig {
            name: "test".to_owned(),
            transport: McpTransportType::Stdio,
            command: Some("/bin/sh".to_owned()),
            args: vec!["-c".to_owned(), script.to_owned()],
            env: BTreeMap::new(),
            url: None,
            headers: BTreeMap::new(),
            scope: McpConfigScope::Local,
        }
    }

    /// 逐行读请求、抽出数字 id、按模板回写（模板内 `%s` = id，模板作为运行时
    /// 数据插入，故写单层花括号）。
    fn echo_script(response_template: &str, preamble: &str) -> String {
        format!(
            "{preamble}while IFS= read -r line; do \
             id=$(printf '%s' \"$line\" | sed -n 's/.*\"id\":\\([0-9]*\\).*/\\1/p'); \
             if [ -n \"$id\" ]; then printf '{response_template}\\n' \"$id\"; fi; done"
        )
    }

    #[tokio::test]
    async fn round_trips_request_and_dispatches_notification() {
        let script = echo_script(
            r#"{"jsonrpc":"2.0","id":%s,"result":{"tools":[]}}"#,
            r#"printf '{"jsonrpc":"2.0","method":"notifications/progress","params":{"p":1}}\n'; "#,
        );
        let transport = StdioTransport::new(&script_config(&script));
        let seen = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&seen);
        transport.set_notification_handler(Arc::new(move |value: Value| {
            assert_eq!(value["method"], json!("notifications/progress"));
            counter.fetch_add(1, Ordering::SeqCst);
        }));

        transport.connect().await.expect("connect");
        assert!(transport.is_connected());

        let result = transport
            .send_request(
                transport.next_request_id(),
                "tools/list",
                Some(json!({})),
                Duration::from_secs(5),
            )
            .await
            .expect("request");
        assert_eq!(result, Some(json!({"tools": []})));
        // 先于响应到达的通知必须走处理器，绝不被当成响应（Java 缺陷点）。
        assert_eq!(seen.load(Ordering::SeqCst), 1);

        // 第二次请求的 id 自增，仍能正确匹配。
        let second = transport
            .send_request(
                transport.next_request_id(),
                "tools/list",
                None,
                Duration::from_secs(5),
            )
            .await
            .expect("request");
        assert_eq!(second, Some(json!({"tools": []})));
        assert!(lock(&transport.shared.pending).is_empty());

        transport.close().await;
        assert!(!transport.is_connected());
    }

    #[tokio::test]
    async fn request_before_connect_is_server_not_initialized() {
        let transport = StdioTransport::new(&script_config("cat"));
        let error = transport
            .send_request(
                transport.next_request_id(),
                "tools/list",
                None,
                Duration::from_secs(1),
            )
            .await
            .expect_err("must fail");
        assert_eq!(error.code(), SERVER_NOT_INITIALIZED);
        assert_eq!(error.message(), "STDIO not connected");
    }

    #[tokio::test]
    async fn silent_server_yields_request_timeout() {
        let transport = StdioTransport::new(&script_config("cat > /dev/null"));
        transport.connect().await.expect("connect");
        let error = transport
            .send_request(
                transport.next_request_id(),
                "tools/list",
                None,
                Duration::from_millis(150),
            )
            .await
            .expect_err("must time out");
        assert_eq!(error.code(), REQUEST_TIMEOUT);
        assert_eq!(error.message(), "STDIO timeout: tools/list");
        assert!(lock(&transport.shared.pending).is_empty());
        transport.close().await;
    }

    #[tokio::test]
    async fn cancelling_request_future_removes_pending_entry() {
        let transport = Arc::new(StdioTransport::new(&script_config("cat > /dev/null")));
        transport.connect().await.expect("connect");
        let caller = Arc::clone(&transport);
        let handle = tokio::spawn(async move {
            caller
                .send_request(
                    caller.next_request_id(),
                    "tools/list",
                    None,
                    Duration::from_secs(30),
                )
                .await
        });
        for _ in 0..50 {
            if lock(&transport.shared.pending).len() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(lock(&transport.shared.pending).len(), 1);
        handle.abort();
        let _ = handle.await;
        assert!(lock(&transport.shared.pending).is_empty());
        transport.close().await;
    }

    #[tokio::test]
    async fn server_error_object_becomes_protocol_error() {
        let script = echo_script(
            r#"{"jsonrpc":"2.0","id":%s,"error":{"code":-32601,"message":"Method not found: nope"}}"#,
            "",
        );
        let transport = StdioTransport::new(&script_config(&script));
        transport.connect().await.expect("connect");
        let error = transport
            .send_request(
                transport.next_request_id(),
                "nope",
                None,
                Duration::from_secs(5),
            )
            .await
            .expect_err("must fail");
        assert_eq!(error.code(), -32601);
        assert_eq!(error.message(), "Method not found: nope");
        assert!(lock(&transport.shared.pending).is_empty());
        transport.close().await;
    }

    #[tokio::test]
    async fn spawn_failure_is_reported() {
        let mut config = script_config("cat");
        config.command = Some("zk-mcp-no-such-binary".to_owned());
        let transport = StdioTransport::new(&config);
        let error = transport.connect().await.expect_err("must fail");
        assert!(
            error
                .message()
                .starts_with("Failed to start STDIO process: "),
            "unexpected message: {}",
            error.message()
        );
        assert!(!transport.is_connected());
    }

    #[tokio::test]
    async fn process_exit_marks_transport_disconnected() {
        let transport = StdioTransport::new(&script_config("exit 0"));
        transport.connect().await.expect("connect");
        // 等 stdout EOF 被读流任务观测到。
        for _ in 0..50 {
            if !transport.is_connected() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(!transport.is_connected());
        let error = transport
            .send_request(
                transport.next_request_id(),
                "tools/list",
                None,
                Duration::from_secs(1),
            )
            .await
            .expect_err("must fail");
        assert_eq!(error.code(), SERVER_NOT_INITIALIZED);
        transport.close().await;
    }

    #[tokio::test]
    async fn process_exit_fails_and_cleans_inflight_request() {
        let transport = StdioTransport::new(&script_config("IFS= read -r line; exit 0"));
        let disconnects = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&disconnects);
        transport.set_disconnect_callback(Arc::new(move || {
            seen.fetch_add(1, Ordering::SeqCst);
        }));
        transport.connect().await.expect("connect");

        let error = transport
            .send_request(
                transport.next_request_id(),
                "tools/list",
                None,
                Duration::from_secs(5),
            )
            .await
            .expect_err("process exit must fail request");

        assert_eq!(error.code(), crate::error::INTERNAL_ERROR);
        assert!(lock(&transport.shared.pending).is_empty());
        assert_eq!(disconnects.load(Ordering::SeqCst), 1);
        transport.close().await;
    }

    #[tokio::test]
    async fn reverse_request_reaches_handler_and_response_is_writable() {
        // 服务器先发 roots/list 反向请求，再把客户端回写的响应原样打到 stderr
        // （不干扰 stdout 协议流）；这里只验证 handler 收到反向请求且写回不报错。
        let script = format!(
            "printf '{}\\n'; cat > /dev/null",
            r#"{"jsonrpc":"2.0","id":"r1","method":"roots/list"}"#
        );
        let transport = StdioTransport::new(&script_config(&script));
        let (tx, rx) = std::sync::mpsc::channel();
        transport.set_notification_handler(Arc::new(move |value: Value| {
            let _ = tx.send(value);
        }));
        transport.connect().await.expect("connect");
        let received = tokio::task::spawn_blocking(move || {
            rx.recv_timeout(Duration::from_secs(5))
                .expect("reverse request")
        })
        .await
        .expect("join");
        assert_eq!(received["method"], json!("roots/list"));
        assert_eq!(received["id"], json!("r1"));

        transport
            .send_response(RequestId::Text("r1".to_owned()), json!({"roots": []}))
            .await;
        transport.close().await;
    }

    #[tokio::test]
    async fn health_ping_defaults_to_connection_state() {
        let transport = StdioTransport::new(&script_config("cat > /dev/null"));
        assert!(!transport.send_health_ping().await);
        transport.connect().await.expect("connect");
        assert!(transport.send_health_ping().await);
        transport.close().await;
        assert!(!transport.send_health_ping().await);
    }
}
