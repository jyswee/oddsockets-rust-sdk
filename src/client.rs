//! OddSockets client: real-time transport over Engine.IO v4 / Socket.IO.
//!
//! The client speaks genuine Socket.IO to the assigned worker exactly like the
//! JavaScript and Python SDKs: it performs Manager -> Worker discovery over HTTP,
//! opens a WebSocket to `/socket.io/?EIO=4&transport=websocket`, completes the
//! Engine.IO handshake, sends the Socket.IO CONNECT packet with `{apiKey, userId}`
//! in `handshake.auth`, answers server PINGs, and frames application events as
//! `42["event", payload]`. No simulation, no local echo.

use crate::channel::OddSocketsChannel;
use crate::error::{OddSocketsError, Result};
use crate::types::{
    utils, BulkMessage, BulkResult, ConnectionState, Message, OddSocketsConfig,
};
use futures_util::stream::{SplitSink, StreamExt};
use futures_util::SinkExt;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, oneshot, Mutex as AsyncMutex};
use tokio::time::{timeout, Duration};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Writer = SplitSink<WsStream, WsMessage>;

/// A callback registered via [`OddSocketsClient::on`].
type RawListener = Arc<dyn Fn(Value) + Send + Sync>;

/// Enhanced-feature broadcast events the worker delivers to OTHER members of a
/// room. Subscribe with [`OddSocketsClient::on`] (e.g. `client.on("reaction_added", ..)`).
/// These are the fire-and-forget broadcasts; the request/response acks consumed
/// by [`crate::enhanced_features::EnhancedFeatures`] methods are intentionally
/// NOT in this list.
pub const ENHANCED_BROADCAST_EVENTS: &[&str] = &[
    "reaction_added",
    "reaction_removed",
    "user_typing",
    "user_stopped_typing",
    "user_read",
    "unread_count_updated",
    "all_marked_read",
    "thread_reply",
    "thread_subscribed",
    "thread_followed",
    "thread_unfollowed",
    "thread_read_updated",
    "dm_created",
    "dm_received",
    "notification",
    "notification_read",
    "all_notifications_read",
    "notifications_cleared",
    "channel_created",
    "channel_updated",
    "user_invited",
    "user_joined_channel",
    "user_left_channel",
    "user_removed",
    // Challenge / leaderboard / achievement broadcasts.
    "challenge_progress",
    "leaderboard_rank_change",
    "challenge_complete",
    "achievement_unlock",
    "achievement_progress",
    "challenge_invited",
    "challenge_reply_received",
    "challenge_invite_cancelled",
];

/// Shared, reference-counted client state.
struct Inner {
    config: OddSocketsConfig,
    client_identifier: String,
    state: Mutex<ConnectionState>,
    writer: AsyncMutex<Option<Writer>>,
    /// Correlated request/response waiters keyed `"responseEvent:channel"`.
    pending: Mutex<HashMap<String, oneshot::Sender<Result<Value>>>>,
    /// One-shot event waiters (enhanced request/response) keyed by event name.
    once_waiters: Mutex<HashMap<String, Vec<oneshot::Sender<Value>>>>,
    /// Persistent raw event listeners keyed by event name.
    listeners: Mutex<HashMap<String, Vec<RawListener>>>,
    /// Per-channel broadcast fan-out for delivered `message` events.
    channels: Mutex<HashMap<String, broadcast::Sender<Message>>>,
    /// Completes once the Socket.IO CONNECT is acknowledged.
    connect_signal: Mutex<Option<oneshot::Sender<Result<()>>>>,
    worker_url: Mutex<Option<String>>,
    worker_id: Mutex<Option<String>>,
    /// Current minted realtime token (token-auth mode). (FEAT-2026-0824-0040)
    current_token: Mutex<Option<String>>,
    /// Epoch-millis expiry of the current minted token, if known.
    token_expires_at: Mutex<Option<i64>>,
    /// Background auto-refresh task, aborted on disconnect.
    refresh_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Channels the app subscribed, with the options sent: re-sent after every
    /// reconnect, because the worker forgets a connection's subscriptions.
    subscriptions: Mutex<HashMap<String, Value>>,
    /// Incremented per connection; a read pump only acts on its own generation.
    generation: AtomicU64,
    /// Set by disconnect(): a connection the app closed is not reconnected.
    manual_disconnect: AtomicBool,
    /// True while the background reconnect loop runs (one at a time).
    reconnecting: AtomicBool,
}

/// The main OddSockets client.
///
/// Cheap to clone: every clone shares the same underlying connection and state,
/// so a clone handed to [`crate::EnhancedFeatures`] operates on the same socket.
#[derive(Clone)]
pub struct OddSocketsClient {
    inner: Arc<Inner>,
}

impl OddSocketsClient {
    /// Creates a new client from the given configuration.
    pub async fn new(config: OddSocketsConfig) -> Result<Self> {
        config.validate()?;
        let client_identifier = config
            .user_id
            .clone()
            .unwrap_or_else(utils::generate_user_id);

        Ok(Self {
            inner: Arc::new(Inner {
                config,
                client_identifier,
                state: Mutex::new(ConnectionState::Disconnected),
                writer: AsyncMutex::new(None),
                pending: Mutex::new(HashMap::new()),
                once_waiters: Mutex::new(HashMap::new()),
                listeners: Mutex::new(HashMap::new()),
                channels: Mutex::new(HashMap::new()),
                connect_signal: Mutex::new(None),
                worker_url: Mutex::new(None),
                worker_id: Mutex::new(None),
                current_token: Mutex::new(None),
                token_expires_at: Mutex::new(None),
                refresh_handle: Mutex::new(None),
                subscriptions: Mutex::new(HashMap::new()),
                generation: AtomicU64::new(0),
                manual_disconnect: AtomicBool::new(false),
                reconnecting: AtomicBool::new(false),
            }),
        })
    }

    /// Returns the current connection state.
    pub fn get_state(&self) -> ConnectionState {
        *self.inner.state.lock().unwrap()
    }

    /// Returns true if the client is connected and ready.
    pub fn is_connected(&self) -> bool {
        self.get_state().is_connected()
    }

    /// Returns the assigned worker id, if connected.
    pub fn worker_id(&self) -> Option<String> {
        self.inner.worker_id.lock().unwrap().clone()
    }

    /// The user id this client authenticates as.
    pub fn user_id(&self) -> String {
        self.inner
            .config
            .user_id
            .clone()
            .unwrap_or_else(|| self.inner.client_identifier.clone())
    }

    /// Returns true when authenticating with a minted-token provider rather than
    /// an API key. (FEAT-2026-0824-0040)
    pub fn is_token_mode(&self) -> bool {
        self.inner.config.token_provider.is_some()
    }

    /// Connects to OddSockets: discovers a worker, opens the WebSocket, completes
    /// the Engine.IO / Socket.IO handshake and authenticates.
    pub async fn connect(&self) -> Result<()> {
        {
            let state = *self.inner.state.lock().unwrap();
            if state.is_connected() || state == ConnectionState::Connecting {
                return Ok(());
            }
        }
        *self.inner.state.lock().unwrap() = ConnectionState::Connecting;
        self.inner.manual_disconnect.store(false, Ordering::SeqCst);

        // Step 0: in token mode, mint a fresh token before discovery so the
        // worker selection and handshake carry it. (FEAT-2026-0824-0040)
        if self.is_token_mode() {
            if let Err(e) = self.resolve_token().await {
                *self.inner.state.lock().unwrap() = ConnectionState::Disconnected;
                return Err(e);
            }
        }

        let assignment = self.get_worker_assignment().await;
        let worker_url = match assignment {
            Ok(url) => url,
            Err(e) => {
                *self.inner.state.lock().unwrap() = ConnectionState::Disconnected;
                return Err(e);
            }
        };

        let ws_url = build_ws_url(&worker_url)?;
        let (ws_stream, _resp) = match connect_async(&ws_url).await {
            Ok(pair) => pair,
            Err(e) => {
                *self.inner.state.lock().unwrap() = ConnectionState::Disconnected;
                return Err(OddSocketsError::ConnectionFailed {
                    message: format!("WebSocket connect to worker failed: {}", e),
                });
            }
        };

        let (writer, reader) = ws_stream.split();
        // Retire the previous connection first so a client never holds two.
        if let Some(mut old) = self.inner.writer.lock().await.replace(writer) {
            let _ = old.send(WsMessage::Close(None)).await;
        }
        let generation = self.inner.generation.fetch_add(1, Ordering::SeqCst) + 1;

        // Arm the connect signal before the reader can complete it.
        let (tx, rx) = oneshot::channel();
        *self.inner.connect_signal.lock().unwrap() = Some(tx);

        // Spawn the read pump.
        let inner = self.inner.clone();
        tokio::spawn(async move {
            read_loop(inner, reader, generation).await;
        });

        let timeout_dur = self.inner.config.timeout.max(Duration::from_secs(15));
        match timeout(timeout_dur, rx).await {
            Ok(Ok(Ok(()))) => {
                // A new connection starts with no subscriptions on the worker:
                // send every one the app made again (none on a first connect),
                // before the client reports Connected.
                self.resubscribe_all().await;
                *self.inner.state.lock().unwrap() = ConnectionState::Connected;
                if self.is_token_mode() {
                    self.schedule_token_refresh();
                }
                Ok(())
            }
            Ok(Ok(Err(e))) => {
                *self.inner.state.lock().unwrap() = ConnectionState::Disconnected;
                Err(e)
            }
            Ok(Err(_)) | Err(_) => {
                *self.inner.state.lock().unwrap() = ConnectionState::Disconnected;
                Err(OddSocketsError::ConnectionFailed {
                    message: "Timed out waiting for Socket.IO handshake".to_string(),
                })
            }
        }
    }

    /// Disconnects from OddSockets and tears down the socket.
    pub async fn disconnect(&self) -> Result<()> {
        self.inner.manual_disconnect.store(true, Ordering::SeqCst);
        *self.inner.state.lock().unwrap() = ConnectionState::Disconnected;
        // Stop the token auto-refresh task. (FEAT-2026-0824-0040)
        if let Some(handle) = self.inner.refresh_handle.lock().unwrap().take() {
            handle.abort();
        }
        // Best-effort Socket.IO + Engine.IO close, then drop the writer.
        if let Some(mut writer) = self.inner.writer.lock().await.take() {
            let _ = writer.send(WsMessage::Text("41".to_string())).await;
            let _ = writer.send(WsMessage::Close(None)).await;
            let _ = writer.flush().await;
        }
        // Fail any outstanding waiters so callers unblock.
        let drained: Vec<_> = self.inner.pending.lock().unwrap().drain().collect();
        for (_, tx) in drained {
            let _ = tx.send(Err(OddSocketsError::ConnectionFailed {
                message: "Client disconnected".to_string(),
            }));
        }
        self.inner.once_waiters.lock().unwrap().clear();
        Ok(())
    }

    /// Returns a channel handle for the given name.
    pub fn channel(&self, name: impl Into<String>) -> OddSocketsChannel {
        OddSocketsChannel::new(name.into(), self.clone())
    }

    /// Publishes a batch of messages, one request per message.
    pub async fn publish_bulk(&self, messages: Vec<BulkMessage>) -> Result<Vec<BulkResult>> {
        let mut results = Vec::with_capacity(messages.len());
        for bulk in messages {
            let channel = self.channel(&bulk.channel);
            let options = bulk.options.unwrap_or_default();
            match channel.publish(bulk.message, options).await {
                Ok(result) => results.push(BulkResult::success(result)),
                Err(e) => results.push(BulkResult::failure(e.to_string())),
            }
        }
        Ok(results)
    }

    /// Fetches this tenant's headline usage analytics (MAU / DAU / total
    /// messages / error rate) from the manager.
    ///
    /// Requires an API key: keyless/token-only clients have no owner scope to
    /// query, so this returns an error in token mode. Tiles are returned
    /// verbatim — a metric that is not live yet comes back as `None`, never a
    /// fabricated `0`, so callers can render an em-dash.
    pub async fn get_usage_stats(&self) -> Result<crate::types::UsageStats> {
        if self.is_token_mode() || self.inner.config.api_key.is_empty() {
            return Err(OddSocketsError::InvalidConfiguration {
                message:
                    "getUsageStats requires an apiKey (keyless/token clients have no owner scope to query)"
                        .to_string(),
            });
        }

        let manager_url = crate::manager_discovery::ManagerDiscovery::new(Some(
            self.inner.config.manager_url.as_str(),
        ))?
        .discover_manager_url()
        .await?;

        let http = reqwest::Client::new();
        let resp = http
            .get(format!("{}/api/tenant/usage", manager_url))
            .header("X-API-Key", self.inner.config.api_key.as_str())
            .header("User-Agent", crate::types::constants::USER_AGENT)
            .timeout(Duration::from_secs(10))
            .send()
            .await?;

        if !resp.status().is_success() {
            return Err(OddSocketsError::HttpError {
                message: format!("Manager returned HTTP {}", resp.status().as_u16()),
                status: Some(resp.status().as_u16()),
            });
        }

        let body: Value = resp.json().await?;
        let tiles = body.get("tiles").cloned().unwrap_or(Value::Null);
        // Preserve nulls: a missing/null tile stays None, never coerced to 0.
        Ok(crate::types::UsageStats {
            mau: tiles.get("mau").and_then(Value::as_i64),
            dau: tiles.get("dau").and_then(Value::as_i64),
            total_messages: tiles.get("totalMessages").and_then(Value::as_i64),
            error_rate: tiles.get("errorRate").and_then(Value::as_f64),
            owner_scope: body
                .get("ownerScope")
                .and_then(Value::as_str)
                .map(str::to_string),
            detail: body.get("detail").and_then(Value::as_str).map(str::to_string),
            timestamp: body
                .get("timestamp")
                .and_then(Value::as_str)
                .map(str::to_string),
        })
    }

    /// Registers a persistent listener for a raw transport event.
    ///
    /// This is the public surface enhanced broadcasts (`user_typing`,
    /// `reaction_added`, ...) are delivered on.
    pub fn on<F>(&self, event: impl Into<String>, handler: F)
    where
        F: Fn(Value) + Send + Sync + 'static,
    {
        self.inner
            .listeners
            .lock()
            .unwrap()
            .entry(event.into())
            .or_default()
            .push(Arc::new(handler));
    }

    /// Emits a raw Socket.IO event to the worker (`42["event", payload]`).
    pub async fn emit(&self, event: &str, payload: Value) -> Result<()> {
        if !self.is_connected() {
            return Err(OddSocketsError::NotConnected);
        }
        let frame = format!(
            "42{}",
            serde_json::to_string(&json!([event, prune_nulls(payload)]))?
        );
        self.send_frame(frame).await
    }

    /// Waits for the next occurrence of a raw event and returns its payload.
    /// Used by enhanced request/response helpers.
    pub async fn wait_for_event(&self, event: &str) -> Result<Value> {
        let (tx, rx) = oneshot::channel();
        self.inner
            .once_waiters
            .lock()
            .unwrap()
            .entry(event.to_string())
            .or_default()
            .push(tx);
        rx.await.map_err(|_| OddSocketsError::ConnectionFailed {
            message: format!("Waiter for '{}' cancelled", event),
        })
    }

    // ---- internal request/response over the socket ------------------------

    /// Emits `event` and awaits the correlated `response_event` for `channel`.
    pub(crate) async fn request(
        &self,
        event: &str,
        payload: Value,
        response_event: &str,
        channel: &str,
        timeout_secs: u64,
    ) -> Result<Value> {
        if !self.is_connected() {
            return Err(OddSocketsError::NotConnected);
        }
        self.request_on_socket(event, payload, response_event, channel, timeout_secs)
            .await
    }

    /// Like [`Self::request`] without the Connected check: used to re-subscribe
    /// on a fresh connection before the client reports Connected.
    async fn request_on_socket(
        &self,
        event: &str,
        payload: Value,
        response_event: &str,
        channel: &str,
        timeout_secs: u64,
    ) -> Result<Value> {
        let key = format!("{}:{}", response_event, channel);
        let (tx, rx) = oneshot::channel();
        self.inner.pending.lock().unwrap().insert(key.clone(), tx);

        let frame = format!(
            "42{}",
            serde_json::to_string(&json!([event, prune_nulls(payload)]))?
        );
        if let Err(e) = self.send_frame(frame).await {
            self.inner.pending.lock().unwrap().remove(&key);
            return Err(e);
        }

        match timeout(Duration::from_secs(timeout_secs), rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(OddSocketsError::ConnectionFailed {
                message: format!("Waiter for '{}' cancelled", response_event),
            }),
            Err(_) => {
                self.inner.pending.lock().unwrap().remove(&key);
                Err(OddSocketsError::OperationTimeout {
                    operation: event.to_string(),
                    timeout_secs,
                })
            }
        }
    }

    /// Registers (or reuses) the broadcast sender for a channel and returns a
    /// fresh receiver for delivered messages.
    pub(crate) fn channel_receiver(&self, channel: &str) -> broadcast::Receiver<Message> {
        let mut channels = self.inner.channels.lock().unwrap();
        let sender = channels
            .entry(channel.to_string())
            .or_insert_with(|| broadcast::channel(256).0);
        sender.subscribe()
    }

    pub(crate) fn drop_channel(&self, channel: &str) {
        self.inner.channels.lock().unwrap().remove(channel);
        self.inner.subscriptions.lock().unwrap().remove(channel);
    }

    /// Records a successful subscription so it is re-sent after a reconnect.
    pub(crate) fn remember_subscription(&self, channel: &str, options: Value) {
        self.inner
            .subscriptions
            .lock()
            .unwrap()
            .insert(channel.to_string(), options);
    }

    async fn resubscribe_all(&self) {
        let subs: Vec<(String, Value)> = self
            .inner
            .subscriptions
            .lock()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for (channel, options) in subs {
            let payload = json!({ "channel": channel, "options": options });
            if self
                .request_on_socket("subscribe", payload, "subscribed", &channel, 10)
                .await
                .is_err()
            {
                // Not subscribed on this connection: forget it so the app's next
                // subscribe() goes through.
                self.inner.subscriptions.lock().unwrap().remove(&channel);
            }
        }
    }

    /// Reconnects with exponential backoff after a drop, up to the configured
    /// number of attempts. One loop at a time; stops if the app disconnects.
    fn spawn_reconnect(inner: Arc<Inner>) {
        if inner.reconnecting.swap(true, Ordering::SeqCst) {
            return;
        }
        tokio::spawn(async move {
            let client = OddSocketsClient { inner: inner.clone() };
            let attempts = inner.config.reconnect_attempts.max(1);
            for attempt in 1..=attempts {
                let delay = Duration::from_millis((1000u64 << (attempt - 1).min(5)).min(30_000));
                tokio::time::sleep(delay).await;
                if inner.manual_disconnect.load(Ordering::SeqCst) {
                    break;
                }
                if client.connect().await.is_ok() {
                    break;
                }
            }
            inner.reconnecting.store(false, Ordering::SeqCst);
        });
    }

    async fn send_frame(&self, frame: String) -> Result<()> {
        let mut guard = self.inner.writer.lock().await;
        let writer = guard.as_mut().ok_or(OddSocketsError::NotConnected)?;
        writer
            .send(WsMessage::Text(frame))
            .await
            .map_err(OddSocketsError::from)
    }

    /// Mints a fresh token via the configured provider and records its expiry.
    /// (FEAT-2026-0824-0040)
    async fn resolve_token(&self) -> Result<()> {
        let provider = match &self.inner.config.token_provider {
            Some(p) => p.clone(),
            None => return Ok(()),
        };
        let minted = provider.call().await?;
        if minted.token.is_empty() {
            return Err(OddSocketsError::AuthenticationFailed {
                message: "Token provider returned an empty token".to_string(),
            });
        }
        let expiry = expiry_from_token(&minted);
        *self.inner.current_token.lock().unwrap() = Some(minted.token);
        *self.inner.token_expires_at.lock().unwrap() = expiry;
        Ok(())
    }

    /// Spawns a background loop that refreshes the minted token ahead of expiry,
    /// swapping the new credential in place for the next (re)connect and emitting
    /// a `token_refreshed` event. (FEAT-2026-0824-0040)
    fn schedule_token_refresh(&self) {
        if let Some(handle) = self.inner.refresh_handle.lock().unwrap().take() {
            handle.abort();
        }
        let client = self.clone();
        let handle = tokio::spawn(async move {
            // When a refresh fails, the retry delay (Retry-After hint or 30s
            // fallback) replaces the normal lead-based delay for one pass.
            // (FEAT-2026-1004-0110)
            let mut next_delay_override: Option<u64> = None;
            loop {
                let expiry = match *client.inner.token_expires_at.lock().unwrap() {
                    Some(e) => e,
                    None => break, // no expiry info -> cannot schedule
                };
                let delay = match next_delay_override.take() {
                    Some(d) => d,
                    None => {
                        let lead = client.inner.config.token_refresh_lead_ms as i64;
                        (expiry - now_ms() - lead).max(1_000) as u64
                    }
                };
                tokio::time::sleep(Duration::from_millis(delay)).await;
                if !client.is_connected() {
                    break;
                }
                match client.resolve_token().await {
                    Ok(()) => {
                        let expires_at = *client.inner.token_expires_at.lock().unwrap();
                        dispatch(
                            &client.inner,
                            "token_refreshed",
                            json!({ "expiresAt": expires_at }),
                        );
                    }
                    Err(e) => {
                        // Retry instead of abandoning: honor the provider's
                        // Retry-After hint, fall back to 30s, and keep trying
                        // while the worker's 90s stale-while-refresh grace
                        // window is still open. (FEAT-2026-1004-0110)
                        dispatch(
                            &client.inner,
                            "error",
                            json!({ "message": format!("token refresh failed: {}", e) }),
                        );
                        dispatch(
                            &client.inner,
                            "token_refresh_failed",
                            json!({ "message": e.to_string() }),
                        );
                        let retry_sec = match &e {
                            OddSocketsError::TokenRetryAfter {
                                retry_after_seconds, ..
                            } if *retry_after_seconds > 0 => *retry_after_seconds,
                            _ => 30,
                        };
                        let retry_ms = retry_sec * 1_000;
                        if now_ms() + retry_ms as i64 >= expiry + 90_000 {
                            break; // outside the grace window -> give up
                        }
                        next_delay_override = Some(retry_ms);
                    }
                }
            }
        });
        *self.inner.refresh_handle.lock().unwrap() = Some(handle);
    }

    async fn get_worker_assignment(&self) -> Result<String> {
        let manager_url = crate::manager_discovery::ManagerDiscovery::new(Some(
            self.inner.config.manager_url.as_str(),
        ))?
        .discover_manager_url()
        .await?;

        // In token mode present the minted token instead of the API key.
        // (FEAT-2026-0824-0040)
        let credential: (&str, String) = if self.is_token_mode() {
            (
                "token",
                self.inner.current_token.lock().unwrap().clone().unwrap_or_default(),
            )
        } else {
            ("apiKey", self.inner.config.api_key.clone())
        };

        let http = reqwest::Client::new();
        let resp = http
            .get(format!("{}/api/cluster/select-worker", manager_url))
            .query(&[
                (credential.0, credential.1.as_str()),
                ("userId", self.user_id().as_str()),
                ("clientIdentifier", self.inner.client_identifier.as_str()),
            ])
            .header("User-Agent", crate::types::constants::USER_AGENT)
            .timeout(self.inner.config.timeout)
            .send()
            .await?;

        if !resp.status().is_success() {
            return Err(OddSocketsError::WorkerAssignmentFailed {
                message: format!("Manager returned HTTP {}", resp.status().as_u16()),
            });
        }

        let body: Value = resp.json().await?;
        let url = body
            .get("url")
            .and_then(Value::as_str)
            .ok_or_else(|| OddSocketsError::WorkerAssignmentFailed {
                message: "Invalid worker assignment response (no url)".to_string(),
            })?
            .to_string();

        if let Some(id) = body.get("workerId").and_then(Value::as_str) {
            *self.inner.worker_id.lock().unwrap() = Some(id.to_string());
        }
        *self.inner.worker_url.lock().unwrap() = Some(url.clone());
        Ok(url)
    }
}

// ---- read pump -----------------------------------------------------------

async fn read_loop(
    inner: Arc<Inner>,
    mut reader: futures_util::stream::SplitStream<WsStream>,
    generation: u64,
) {
    // The worker pings within pingInterval + pingTimeout (from its OPEN frame);
    // no frame for that long means the connection is gone even if no error
    // ever arrives (silent drop).
    let mut read_window: Option<Duration> = None;
    loop {
        let next = match read_window {
            Some(window) => match timeout(window, reader.next()).await {
                Ok(next) => next,
                Err(_) => break,
            },
            None => reader.next().await,
        };
        let Some(frame) = next else { break };
        let text = match frame {
            Ok(WsMessage::Text(t)) => t,
            Ok(WsMessage::Binary(_)) | Ok(WsMessage::Ping(_)) | Ok(WsMessage::Pong(_)) => continue,
            Ok(WsMessage::Close(_)) | Err(_) => break,
            Ok(_) => continue,
        };
        if text.is_empty() {
            continue;
        }

        let engine_type = text.as_bytes()[0];
        match engine_type {
            b'0' => {
                if let Ok(open) = serde_json::from_str::<Value>(&text[1..]) {
                    let pi = open.get("pingInterval").and_then(Value::as_u64).unwrap_or(0);
                    let pt = open.get("pingTimeout").and_then(Value::as_u64).unwrap_or(0);
                    if pi > 0 && pt > 0 {
                        read_window = Some(Duration::from_millis(pi + pt));
                    }
                }
                // Engine.IO OPEN -> send Socket.IO CONNECT with auth. In token
                // mode present the minted token instead of the API key so a
                // refreshed token is picked up on the next (re)connect.
                // (FEAT-2026-0824-0040)
                let token = inner.current_token.lock().unwrap().clone();
                let auth = match token {
                    Some(tok) if !tok.is_empty() => json!({
                        "token": tok,
                        "userId": inner.config.user_id,
                    }),
                    _ => json!({
                        "apiKey": inner.config.api_key,
                        "userId": inner.config.user_id,
                    }),
                };
                let connect_frame = format!("40{}", auth);
                send_raw(&inner, connect_frame).await;
            }
            b'2' => {
                // Engine.IO PING -> PONG.
                send_raw(&inner, "3".to_string()).await;
            }
            b'4' => {
                // Engine.IO MESSAGE -> Socket.IO packet.
                handle_socketio(&inner, &text[1..]).await;
            }
            b'1' => break, // Engine.IO CLOSE
            _ => {}
        }
    }

    // A pump whose connection has been replaced does nothing more.
    if inner.generation.load(Ordering::SeqCst) != generation {
        return;
    }
    *inner.state.lock().unwrap() = ConnectionState::Disconnected;
    // Unblock any pending connect waiter.
    if let Some(tx) = inner.connect_signal.lock().unwrap().take() {
        let _ = tx.send(Err(OddSocketsError::ConnectionFailed {
            message: "Socket closed before handshake completed".to_string(),
        }));
        // The connect() that armed this signal reports the failure itself.
        return;
    }
    if !inner.manual_disconnect.load(Ordering::SeqCst) {
        OddSocketsClient::spawn_reconnect(inner);
    }
}

async fn handle_socketio(inner: &Arc<Inner>, body: &str) {
    if body.is_empty() {
        return;
    }
    let sio_type = body.as_bytes()[0];
    match sio_type {
        b'0' => {
            // Socket.IO CONNECT acknowledged.
            if let Some(tx) = inner.connect_signal.lock().unwrap().take() {
                let _ = tx.send(Ok(()));
            }
        }
        b'2' => {
            // EVENT: strip optional numeric ack id, parse the JSON array.
            let json_part = body[1..].trim_start_matches(|c: char| c.is_ascii_digit());
            if let Ok(Value::Array(arr)) = serde_json::from_str::<Value>(json_part) {
                let event = arr.first().and_then(Value::as_str).unwrap_or("").to_string();
                let payload = arr.get(1).cloned().unwrap_or(Value::Null);
                dispatch(inner, &event, payload);
            }
        }
        b'4' => {
            // CONNECT_ERROR.
            if let Some(tx) = inner.connect_signal.lock().unwrap().take() {
                let _ = tx.send(Err(OddSocketsError::AuthenticationFailed {
                    message: format!("Socket.IO connect error: {}", &body[1..]),
                }));
            }
        }
        _ => {}
    }
}

fn dispatch(inner: &Arc<Inner>, event: &str, payload: Value) {
    let channel = payload
        .get("channel")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();

    // 1. Correlated request/response.
    //
    // The worker emits "history" both as the explicit get_history RESPONSE
    // (query:true) and as a fire-and-forget on-join snapshot (~10 msgs, no query
    // flag). Only the query:true response may satisfy a pending get_history
    // waiter; ignore the snapshot here so it can't resolve get_history with the
    // wrong data. BUG-2026-0727-0012.
    let is_history_snapshot =
        event == "history" && payload.get("query").and_then(Value::as_bool) != Some(true);
    if !is_history_snapshot {
        let key = format!("{}:{}", event, channel);
        if let Some(tx) = inner.pending.lock().unwrap().remove(&key) {
            let _ = tx.send(Ok(payload.clone()));
        }
    }

    // 2. Delivered messages -> per-channel broadcast fan-out.
    if event == "message" {
        if let Some(sender) = inner.channels.lock().unwrap().get(&channel) {
            let _ = sender.send(adapt_message(&payload));
        }
    }

    // 3. Worker errors fail all outstanding correlated waiters.
    if event == "error" {
        let msg = payload
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("Worker error")
            .to_string();
        let drained: Vec<_> = inner.pending.lock().unwrap().drain().collect();
        for (_, tx) in drained {
            let _ = tx.send(Err(OddSocketsError::MessageDeliveryFailed {
                message: msg.clone(),
                message_id: None,
                channel: None,
            }));
        }
    }

    // 4. One-shot event waiters (enhanced request/response).
    let waiters = inner.once_waiters.lock().unwrap().remove(event);
    if let Some(waiters) = waiters {
        for tx in waiters {
            let _ = tx.send(payload.clone());
        }
    }

    // 5. Persistent listeners (enhanced broadcasts, raw surface).
    let listeners = inner
        .listeners
        .lock()
        .unwrap()
        .get(event)
        .cloned()
        .unwrap_or_default();
    for listener in listeners {
        listener(payload.clone());
    }
}

async fn send_raw(inner: &Arc<Inner>, frame: String) {
    let mut guard = inner.writer.lock().await;
    if let Some(writer) = guard.as_mut() {
        let _ = writer.send(WsMessage::Text(frame)).await;
    }
}

// ---- helpers -------------------------------------------------------------

/// Current wall-clock time in epoch milliseconds.
fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// Resolves a minted token's expiry to epoch milliseconds, preferring the
/// explicit `exp`/`expiresAt` fields and falling back to the JWT payload.
/// (FEAT-2026-0824-0040)
fn expiry_from_token(token: &crate::types::OddSocketsToken) -> Option<i64> {
    if let Some(exp) = token.exp {
        return Some(exp * 1000);
    }
    if let Some(ref iso) = token.expires_at {
        if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(iso) {
            return Some(dt.timestamp_millis());
        }
    }
    expiry_from_jwt(&token.token)
}

/// Extracts the `exp` claim (epoch millis) from a JWT without verifying it.
fn expiry_from_jwt(jwt: &str) -> Option<i64> {
    let payload_b64 = jwt.split('.').nth(1)?;
    let payload = base64url_decode(payload_b64)?;
    let value: Value = serde_json::from_slice(&payload).ok()?;
    value.get("exp").and_then(Value::as_i64).map(|e| e * 1000)
}

/// Minimal, dependency-free base64url decoder (no padding required).
fn base64url_decode(input: &str) -> Option<Vec<u8>> {
    fn val(c: u8) -> Option<u8> {
        match c {
            b'A'..=b'Z' => Some(c - b'A'),
            b'a'..=b'z' => Some(c - b'a' + 26),
            b'0'..=b'9' => Some(c - b'0' + 52),
            b'-' => Some(62),
            b'_' => Some(63),
            _ => None,
        }
    }
    let mut out = Vec::with_capacity(input.len() * 3 / 4);
    let mut buf = 0u32;
    let mut bits = 0u32;
    for &c in input.as_bytes() {
        if c == b'=' {
            break;
        }
        let v = val(c)? as u32;
        buf = (buf << 6) | v;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
        }
    }
    Some(out)
}

/// Builds the Engine.IO WebSocket URL from an `http(s)` worker URL.
fn build_ws_url(worker_url: &str) -> Result<String> {
    let base = if let Some(rest) = worker_url.strip_prefix("https://") {
        format!("wss://{}", rest)
    } else if let Some(rest) = worker_url.strip_prefix("http://") {
        format!("ws://{}", rest)
    } else if worker_url.starts_with("ws://") || worker_url.starts_with("wss://") {
        worker_url.to_string()
    } else {
        return Err(OddSocketsError::InvalidConfiguration {
            message: format!("Unsupported worker URL scheme: {}", worker_url),
        });
    };
    let base = base.trim_end_matches('/');
    Ok(format!("{}/socket.io/?EIO=4&transport=websocket", base))
}

/// Recursively removes null-valued keys so the worker's `options = {}` default
/// (which only triggers on `undefined`, not JSON `null`) is not defeated.
fn prune_nulls(value: Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.into_iter()
                .filter(|(_, v)| !v.is_null())
                .map(|(k, v)| (k, prune_nulls(v)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.into_iter().map(prune_nulls).collect()),
        other => other,
    }
}

/// Adapts a worker `message` envelope into a strongly-typed [`Message`].
pub(crate) fn adapt_message(payload: &Value) -> Message {
    let channel = payload
        .get("channel")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let data = payload
        .get("message")
        .or_else(|| payload.get("data"))
        .cloned()
        .unwrap_or_else(|| payload.clone());
    let user_id = payload
        .get("publisher")
        .and_then(|p| p.get("userId"))
        .and_then(Value::as_str)
        .or_else(|| payload.get("userId").and_then(Value::as_str))
        .map(str::to_string);
    let id = payload
        .get("messageId")
        .or_else(|| payload.get("id"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(utils::generate_message_id);

    Message {
        id,
        channel,
        data,
        timestamp: chrono::Utc::now(),
        user_id,
        metadata: None,
    }
}

#[cfg(test)]
mod token_refresh_retry_tests {
    //! Unit proof for FEAT-2026-1004-0110: the token-refresh loop retries a
    //! failed mint honoring the provider's Retry-After hint (30s fallback)
    //! instead of abandoning, bounded by the worker's 90s stale-while-refresh
    //! grace window. Drives the REAL client refresh task.

    use super::*;
    use crate::types::{OddSocketsConfig, OddSocketsToken, TokenProvider};
    use std::sync::atomic::{AtomicUsize, Ordering};

    async fn mk_client(provider: TokenProvider) -> OddSocketsClient {
        let config = OddSocketsConfig::builder_with_token_provider(provider)
            .token_refresh_lead_ms(1_900)
            .build()
            .unwrap();
        let client = OddSocketsClient::new(config).await.unwrap();
        // The refresh loop only proceeds while connected; the loop never
        // touches the (absent) socket on the failure path under test.
        *client.inner.state.lock().unwrap() = ConnectionState::Connected;
        client
    }

    fn arm(client: &OddSocketsClient, expires_at_ms: i64) {
        *client.inner.token_expires_at.lock().unwrap() = Some(expires_at_ms);
        client.schedule_token_refresh();
    }

    fn counting(client: &OddSocketsClient, event: &str) -> Arc<AtomicUsize> {
        let n = Arc::new(AtomicUsize::new(0));
        let n2 = n.clone();
        client.on(event, move |_| {
            n2.fetch_add(1, Ordering::SeqCst);
        });
        n
    }

    /// T1: provider fails twice with Retry-After=1s, then succeeds ->
    /// 3 calls, 2 token_refresh_failed, 1 token_refreshed.
    #[tokio::test]
    async fn retries_honoring_retry_after_then_succeeds() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls2 = calls.clone();
        let provider = TokenProvider::new(move || {
            let n = calls2.fetch_add(1, Ordering::SeqCst) + 1;
            Box::pin(async move {
                if n <= 2 {
                    Err(OddSocketsError::TokenRetryAfter {
                        message: "mint 429".to_string(),
                        retry_after_seconds: 1,
                    })
                } else {
                    Ok(OddSocketsToken {
                        token: "t".to_string(),
                        exp: Some((now_ms() / 1000) + 3600),
                        ..Default::default()
                    })
                }
            })
        });
        let client = mk_client(provider).await;
        let failed = counting(&client, "token_refresh_failed");
        let refreshed = counting(&client, "token_refreshed");
        arm(&client, now_ms() + 2_000);

        tokio::time::sleep(Duration::from_millis(4_000)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 3, "provider calls");
        assert_eq!(failed.load(Ordering::SeqCst), 2, "token_refresh_failed");
        assert_eq!(refreshed.load(Ordering::SeqCst), 1, "token_refreshed");
    }

    /// T2: provider fails without a Retry-After hint -> 1 call so far and the
    /// loop re-armed on the 30s fallback (task still alive).
    #[tokio::test]
    async fn plain_failure_rearms_on_30s_fallback() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls2 = calls.clone();
        let provider = TokenProvider::new(move || {
            calls2.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Err(OddSocketsError::AuthenticationFailed {
                    message: "mint down".to_string(),
                })
            })
        });
        let client = mk_client(provider).await;
        let failed = counting(&client, "token_refresh_failed");
        arm(&client, now_ms() + 2_000);

        tokio::time::sleep(Duration::from_millis(3_000)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1, "provider calls");
        assert_eq!(failed.load(Ordering::SeqCst), 1, "token_refresh_failed");
        let alive = client
            .inner
            .refresh_handle
            .lock()
            .unwrap()
            .as_ref()
            .map(|h| !h.is_finished())
            .unwrap_or(false);
        assert!(alive, "refresh loop should be re-armed (30s fallback)");
    }

    /// T3: token expired 120s ago (outside the 90s grace window) -> 1 call,
    /// no re-arm (loop finished).
    #[tokio::test]
    async fn gives_up_outside_grace_window() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls2 = calls.clone();
        let provider = TokenProvider::new(move || {
            calls2.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Err(OddSocketsError::TokenRetryAfter {
                    message: "mint 429".to_string(),
                    retry_after_seconds: 1,
                })
            })
        });
        let client = mk_client(provider).await;
        arm(&client, now_ms() - 120_000);

        tokio::time::sleep(Duration::from_millis(3_000)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1, "provider calls");
        let finished = client
            .inner
            .refresh_handle
            .lock()
            .unwrap()
            .as_ref()
            .map(|h| h.is_finished())
            .unwrap_or(true);
        assert!(finished, "refresh loop should have given up");
    }
}

#[cfg(test)]
mod reconnect_tests {
    //! BUG-2026-1208-0060 (Rust): after the connection drops, the client
    //! reconnects on its own, its subscription comes back (exactly one copy of
    //! a later message - two live connections would deliver two), and a manual
    //! disconnect stays down. Runs against a real service when OS_KEY and
    //! MANAGER (the manager URL) are set; skipped otherwise.

    use super::*;
    use crate::types::{PublishOptions, SubscribeOptions};

    async fn mk(key: &str, manager: &str, user: &str) -> OddSocketsClient {
        let config = OddSocketsConfig::builder(key)
            .manager_url(manager)
            .user_id(user)
            .auto_connect(false)
            .build()
            .unwrap();
        let client = OddSocketsClient::new(config).await.unwrap();
        client.connect().await.unwrap();
        client
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn reconnects_after_a_drop() {
        let (Ok(key), Ok(manager)) = (std::env::var("OS_KEY"), std::env::var("MANAGER")) else {
            eprintln!("skipped: set OS_KEY and MANAGER");
            return;
        };
        let run = format!("{:x}", now_ms());
        let ch = format!("os-qa-regression-rust-drop-{run}");
        let a = mk(&key, &manager, &format!("ra{run}")).await;
        let b = mk(&key, &manager, &format!("rb{run}")).await;
        let mut got = a.channel(&ch).subscribe(SubscribeOptions::default()).await.unwrap();
        let _b_rx = b.channel(&ch).subscribe(SubscribeOptions::default()).await.unwrap();

        // The connection goes away under A (close sent from under the client).
        let gen_before = a.inner.generation.load(Ordering::SeqCst);
        if let Some(mut w) = a.inner.writer.lock().await.take() {
            let _ = w.send(WsMessage::Close(None)).await;
        }
        let mut back = false;
        for _ in 0..300 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if a.is_connected() && a.inner.generation.load(Ordering::SeqCst) > gen_before {
                back = true;
                break;
            }
        }
        println!("RESULT drop: back={back} state={:?}", a.get_state());
        assert!(back, "client reconnects after the drop");

        tokio::time::sleep(Duration::from_secs(2)).await;
        while got.try_recv().is_ok() {}
        b.channel(&ch)
            .publish(json!({"after": "drop"}), PublishOptions::default())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_secs(3)).await;
        let mut copies = 0;
        while got.try_recv().is_ok() {
            copies += 1;
        }
        println!("RESULT copies after reconnect: {copies}");
        assert_eq!(copies, 1, "one copy after the reconnect (subscription came back)");

        a.disconnect().await.unwrap();
        tokio::time::sleep(Duration::from_secs(8)).await;
        println!("RESULT manual: state={:?}", a.get_state());
        assert!(!a.is_connected(), "manual disconnect stays down");
        b.disconnect().await.unwrap();
    }
}
