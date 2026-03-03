use std::collections::HashMap;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, anyhow, bail};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{Mutex, broadcast, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{Duration, timeout};
use tracing::{debug, warn};

use crate::codex::protocol::{
    AccountRateLimitsReadResult, InitializeParams, InitializeResult, JsonRpcNotification,
    JsonRpcRequest, JsonRpcResponse, JsonRpcServerRequest, ServerNotification, ThreadStartParams,
    ThreadStartResult, TurnStartParams, TurnStartResult,
};

const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(45);

#[derive(Debug, Clone, Default)]
pub struct CodexSpawnOptions {
    pub yolo: bool,
}

pub struct CodexAppServer {
    child: Child,
    stdin: Arc<Mutex<ChildStdin>>,
    pending: Arc<Mutex<HashMap<u64, oneshot::Sender<JsonRpcResponse>>>>,
    notifications: broadcast::Sender<ServerNotification>,
    server_requests: broadcast::Sender<JsonRpcServerRequest>,
    next_id: AtomicU64,
    reader_task: JoinHandle<()>,
    request_timeout: Duration,
}

impl CodexAppServer {
    pub async fn spawn() -> Result<Self> {
        Self::spawn_with_options(CodexSpawnOptions::default()).await
    }

    pub async fn spawn_with_options(options: CodexSpawnOptions) -> Result<Self> {
        let mut command = Command::new("codex");
        if options.yolo {
            command.arg("--yolo");
        }
        let mut child = command
            .arg("app-server")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .context("failed to spawn `codex app-server`")?;

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| anyhow!("missing stdin pipe"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow!("missing stdout pipe"))?;

        let stdin = Arc::new(Mutex::new(stdin));
        let pending: Arc<Mutex<HashMap<u64, oneshot::Sender<JsonRpcResponse>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let (notifications, _) = broadcast::channel(1024);
        let (server_requests, _) = broadcast::channel(256);

        let reader_pending = Arc::clone(&pending);
        let reader_notifications = notifications.clone();
        let reader_server_requests = server_requests.clone();
        let reader_task = tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            loop {
                match lines.next_line().await {
                    Ok(Some(line)) => {
                        if line.trim().is_empty() {
                            continue;
                        }
                        if let Err(error) = handle_server_line(
                            &line,
                            Arc::clone(&reader_pending),
                            reader_notifications.clone(),
                            reader_server_requests.clone(),
                        )
                        .await
                        {
                            warn!("failed to process app-server line: {error:#}");
                        }
                    }
                    Ok(None) => break,
                    Err(error) => {
                        warn!("stdout read error from app-server: {error}");
                        break;
                    }
                }
            }
            debug!("app-server reader loop exited");
        });

        Ok(Self {
            child,
            stdin,
            pending,
            notifications,
            server_requests,
            next_id: AtomicU64::new(1),
            reader_task,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
        })
    }

    pub fn subscribe_notifications(&self) -> broadcast::Receiver<ServerNotification> {
        self.notifications.subscribe()
    }

    pub fn subscribe_server_requests(&self) -> broadcast::Receiver<JsonRpcServerRequest> {
        self.server_requests.subscribe()
    }

    pub async fn initialize(&self, params: InitializeParams) -> Result<InitializeResult> {
        self.request("initialize", params).await
    }

    pub async fn initialized(&self) -> Result<()> {
        self.notify("initialized", json!({})).await
    }

    pub async fn thread_start(&self, params: ThreadStartParams) -> Result<ThreadStartResult> {
        self.request("thread/start", params).await
    }

    pub async fn turn_start(&self, params: TurnStartParams) -> Result<TurnStartResult> {
        self.request("turn/start", params).await
    }

    pub async fn account_rate_limits_read(&self) -> Result<AccountRateLimitsReadResult> {
        self.request("account/rateLimits/read", json!({})).await
    }

    pub async fn respond_to_server_request(
        &self,
        request_id: u64,
        result: serde_json::Value,
    ) -> Result<()> {
        self.write_line(
            serde_json::to_string(&json!({
                "id": request_id,
                "result": result,
            }))
            .context("serialize server-request response failed")?,
        )
        .await
    }

    pub async fn shutdown(mut self) -> Result<()> {
        self.reader_task.abort();
        if self.child.try_wait()?.is_none() {
            self.child
                .kill()
                .await
                .context("failed to kill app-server process")?;
        }
        Ok(())
    }

    async fn notify<T: Serialize>(&self, method: &str, params: T) -> Result<()> {
        let payload = JsonRpcNotification {
            method: method.to_string(),
            params,
        };
        let line = serde_json::to_string(&payload).context("serialize notification failed")?;
        self.write_line(line).await
    }

    async fn write_line(&self, line: String) -> Result<()> {
        let mut stdin = self.stdin.lock().await;
        stdin
            .write_all(line.as_bytes())
            .await
            .context("failed writing notification")?;
        stdin
            .write_all(b"\n")
            .await
            .context("failed writing newline")?;
        stdin.flush().await.context("failed flushing stdin")?;
        Ok(())
    }

    async fn request<T, R>(&self, method: &str, params: T) -> Result<R>
    where
        T: Serialize,
        R: DeserializeOwned,
    {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let request = JsonRpcRequest {
            method: method.to_string(),
            id,
            params,
        };

        let serialized = serde_json::to_string(&request).context("serialize request failed")?;
        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(id, tx);

        {
            self.write_line(serialized).await?;
        }

        let response = match timeout(self.request_timeout, rx).await {
            Ok(Ok(response)) => response,
            Ok(Err(_)) => {
                self.pending.lock().await.remove(&id);
                bail!("response channel dropped for request `{method}` ({id})");
            }
            Err(_) => {
                self.pending.lock().await.remove(&id);
                bail!("request timed out for `{method}` ({id})");
            }
        };

        if let Some(error) = response.error {
            bail!(
                "json-rpc error on `{method}`: code={} message={} data={}",
                error.code,
                error.message,
                error
                    .data
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "null".to_string())
            );
        }

        let result_value = response
            .result
            .ok_or_else(|| anyhow!("missing result for `{method}`"))?;
        serde_json::from_value(result_value)
            .with_context(|| format!("failed to decode result for `{method}`"))
    }
}

impl Drop for CodexAppServer {
    fn drop(&mut self) {
        self.reader_task.abort();
        let _ = self.child.start_kill();
    }
}

async fn handle_server_line(
    line: &str,
    pending: Arc<Mutex<HashMap<u64, oneshot::Sender<JsonRpcResponse>>>>,
    notifications: broadcast::Sender<ServerNotification>,
    server_requests: broadcast::Sender<JsonRpcServerRequest>,
) -> Result<()> {
    let message: serde_json::Value =
        serde_json::from_str(line).context("invalid JSON from app-server")?;

    if message.get("id").is_some() && message.get("method").is_some() {
        let request: JsonRpcServerRequest =
            serde_json::from_value(message).context("invalid JSON-RPC server request")?;
        if server_requests.send(request).is_err() {
            debug!("no active server request subscribers");
        }
        return Ok(());
    }

    if message.get("id").is_some() {
        let response: JsonRpcResponse =
            serde_json::from_value(message).context("invalid JSON-RPC response")?;
        if let Some(sender) = pending.lock().await.remove(&response.id) {
            if sender.send(response).is_err() {
                warn!("request receiver dropped before response delivery");
            }
        } else {
            warn!("received response for unknown id");
        }
        return Ok(());
    }

    if message.get("method").is_some() {
        let notification: ServerNotification =
            serde_json::from_value(message).context("invalid JSON-RPC notification")?;
        if notifications.send(notification).is_err() {
            debug!("no active notification subscribers");
        }
        return Ok(());
    }

    warn!("ignoring unknown app-server message shape");
    Ok(())
}
