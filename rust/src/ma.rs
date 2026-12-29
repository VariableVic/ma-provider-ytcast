//! Music Assistant: one lasting connection for all players, with commands and events. Either over
//! stdin and stdout, when its ytcast plugin started us, or over its websocket
//! (ws://<host>:8095/ws). Both carry the same messages, one JSON object each.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Longer than the 60 s Music Assistant itself allows for finding a song.
const CALL_TIMEOUT: Duration = Duration::from_secs(75);
const PING: Duration = Duration::from_secs(30);
const SILENCE: Duration = Duration::from_secs(90);

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

#[derive(Debug, Clone, PartialEq)]
pub enum CallError {
    /// not connected (any more); worth another try later
    Offline,
    Refused(String),
}

impl fmt::Display for CallError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            CallError::Offline => f.write_str("Music Assistant is not connected"),
            CallError::Refused(why) => f.write_str(why),
        }
    }
}

type Reply = Result<Value, CallError>;

struct Request {
    command: &'static str,
    args: Value,
    reply: oneshot::Sender<Reply>,
}

#[derive(Debug, Clone)]
pub enum Event {
    /// connected (again): what was known may be outdated
    Connected,
    Queue(Arc<str>, Arc<Value>),
    QueueTime(Arc<str>, f64),
    Player(Arc<str>, Arc<Value>),
    /// a player came or went
    Players,
}

#[derive(Clone)]
pub struct Ma {
    requests: mpsc::Sender<Request>,
    events: broadcast::Sender<Event>,
}

impl Ma {
    /// Connects in the background and keeps doing so.
    pub fn start(url: String, token: String) -> Ma {
        let (requests, rx) = mpsc::channel(64);
        let (events, _) = broadcast::channel(256);
        tokio::spawn(keep_connected(url, token, rx, events.clone()));
        Ma { requests, events }
    }

    /// Over stdin and stdout. The task ends when the other side has gone.
    pub fn stdio() -> (Ma, JoinHandle<()>) {
        let (requests, rx) = mpsc::channel(64);
        let (events, _) = broadcast::channel(256);
        let task = tokio::spawn(serve_stdio(rx, events.clone()));
        (Ma { requests, events }, task)
    }

    pub fn events(&self) -> broadcast::Receiver<Event> {
        self.events.subscribe()
    }

    pub async fn call(&self, command: &'static str, args: Value) -> Reply {
        let (reply, answer) = oneshot::channel();
        self.requests.send(Request { command, args, reply }).await.map_err(|_| CallError::Offline)?;
        match timeout(CALL_TIMEOUT, answer).await {
            Ok(r) => r.unwrap_or(Err(CallError::Offline)),
            Err(_) => Err(CallError::Refused(format!("{command}: no answer in {} s", CALL_TIMEOUT.as_secs()))),
        }
    }
}

async fn keep_connected(
    url: String,
    token: String,
    mut requests: mpsc::Receiver<Request>,
    events: broadcast::Sender<Event>,
) {
    let mut wait = 1;
    loop {
        match timeout(CONNECT_TIMEOUT, connect(&url, &token)).await {
            Ok(Ok(ws)) => {
                tracing::info!("Music Assistant connected");
                wait = 1;
                let _ = events.send(Event::Connected);
                let why = serve(ws, &mut requests, &events).await;
                tracing::warn!("Music Assistant connection lost: {why}");
            }
            Ok(Err(e)) => tracing::warn!("Music Assistant: {e}"),
            Err(_) => tracing::warn!("Music Assistant: connecting timed out"),
        }
        // answer meanwhile, so nobody hangs
        let retry = tokio::time::sleep(Duration::from_secs(wait));
        tokio::pin!(retry);
        loop {
            tokio::select! {
                _ = &mut retry => break,
                r = requests.recv() => match r {
                    Some(r) => drop(r.reply.send(Err(CallError::Offline))),
                    None => return,
                },
            }
        }
        wait = (wait * 2).min(30);
    }
}

async fn connect(url: &str, token: &str) -> Result<Ws, String> {
    let (mut ws, _) = connect_async(url).await.map_err(|e| e.to_string())?;
    let read = async |ws: &mut Ws| loop {
        match ws.next().await {
            Some(Ok(Message::Text(t))) => return serde_json::from_str::<Value>(t.as_str()).map_err(|e| e.to_string()),
            Some(Ok(Message::Close(_))) | None => return Err("closed while signing in".to_string()),
            Some(Ok(_)) => {}
            Some(Err(e)) => return Err(e.to_string()),
        }
    };
    let info = read(&mut ws).await?;
    tracing::debug!("Music Assistant {}", info["server_version"]);
    let auth = json!({"message_id": "auth", "command": "auth", "args": {"token": token}});
    ws.send(Message::text(auth.to_string())).await.map_err(|e| e.to_string())?;
    loop {
        let reply = read(&mut ws).await?;
        if reply["message_id"] != "auth" {
            continue;
        }
        return match &reply["result"] {
            Value::Null | Value::Bool(false) => Err(format!(
                "token refused: {} (tokens expire after a year; make a new one in Music Assistant)",
                reply["details"].as_str().unwrap_or("no reason given")
            )),
            _ => Ok(ws),
        };
    }
}

async fn serve_stdio(mut requests: mpsc::Receiver<Request>, events: broadcast::Sender<Event>) {
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut out = tokio::io::stdout();
    let mut open = Open::default();
    loop {
        tokio::select! {
            Some(r) = requests.recv() => {
                let line = open.add(r) + "\n";
                if out.write_all(line.as_bytes()).await.is_err() || out.flush().await.is_err() {
                    return;
                }
            }
            line = lines.next_line() => match line {
                Ok(Some(l)) => open.incoming(&l, &events),
                _ => return,
            },
        }
    }
}

/// Commands that wait for their answer. Dropping this answers them all with Offline.
#[derive(Default)]
struct Open {
    waiting: HashMap<String, (Vec<Value>, oneshot::Sender<Reply>)>,
    last_id: u64,
}

impl Open {
    /// The message to send for this command.
    fn add(&mut self, r: Request) -> String {
        self.waiting.retain(|_, (_, reply)| !reply.is_closed());
        self.last_id += 1;
        let id = self.last_id.to_string();
        let msg = json!({"message_id": id, "command": r.command, "args": r.args});
        self.waiting.insert(id, (Vec::new(), r.reply));
        msg.to_string()
    }

    fn incoming(&mut self, text: &str, events: &broadcast::Sender<Event>) {
        let Ok(mut m) = serde_json::from_str::<Value>(text) else { return };
        if let Some(e) = event(&mut m) {
            let _ = events.send(e);
        } else if let Some(id) = m["message_id"].as_str().map(str::to_string) {
            answer(&mut self.waiting, &id, m);
        }
    }
}

/// Runs until the connection breaks; returns why.
async fn serve(ws: Ws, requests: &mut mpsc::Receiver<Request>, events: &broadcast::Sender<Event>) -> String {
    let (mut tx, mut rx) = ws.split();
    let mut open = Open::default();
    let mut heard = Instant::now();
    let mut ping = tokio::time::interval(PING);
    ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = ping.tick() => {
                if heard.elapsed() > SILENCE {
                    return "no sign of life".into();
                }
                if let Err(e) = tx.send(Message::Ping(Vec::new().into())).await {
                    return e.to_string();
                }
            }
            r = requests.recv() => {
                let Some(r) = r else { return "stopping".into() };
                if let Err(e) = tx.send(Message::text(open.add(r))).await {
                    return e.to_string();
                }
            }
            m = rx.next() => {
                heard = Instant::now();
                let text = match m {
                    Some(Ok(Message::Text(t))) => t,
                    Some(Ok(Message::Close(_))) | None => return "closed".into(),
                    Some(Ok(_)) => continue,
                    Some(Err(e)) => return e.to_string(),
                };
                open.incoming(text.as_str(), events);
            }
        }
    }
}

fn answer(open: &mut HashMap<String, (Vec<Value>, oneshot::Sender<Reply>)>, id: &str, mut m: Value) {
    let Some((parts, _)) = open.get_mut(id) else { return };
    let mut result = Ok(m["result"].take());
    if !m["error_code"].is_null() {
        result = Err(CallError::Refused(format!(
            "{} (error {})",
            m["details"].as_str().unwrap_or("unknown error"),
            m["error_code"]
        )));
    } else if m["partial"] == true || !parts.is_empty() {
        // long lists come in pieces
        if let Ok(Value::Array(items)) = result {
            parts.extend(items);
        }
        if m["partial"] == true {
            return;
        }
        result = Ok(Value::Array(std::mem::take(parts)));
    }
    if let Some((_, reply)) = open.remove(id) {
        let _ = reply.send(result);
    }
}

fn event(m: &mut Value) -> Option<Event> {
    let name = m.get("event")?.as_str()?.to_string();
    let id: Arc<str> = m["object_id"].as_str().unwrap_or("").into();
    let data = m["data"].take();
    match name.as_str() {
        "queue_updated" => Some(Event::Queue(id, data.into())),
        "queue_time_updated" => Some(Event::QueueTime(id, data.as_f64()?)),
        "player_updated" => Some(Event::Player(id, data.into())),
        "player_added" | "player_removed" | "player_config_updated" => Some(Event::Players),
        _ => None,
    }
}

/// http(s)://host:port -> ws(s)://host:port/ws
pub fn ws_url(server: &str) -> String {
    let s = server.trim().trim_end_matches('/');
    let s = match s.split_once("://") {
        Some(("https" | "wss", rest)) => format!("wss://{rest}"),
        Some((_, rest)) => format!("ws://{rest}"),
        None => format!("ws://{s}"),
    };
    if s.ends_with("/ws") { s } else { format!("{s}/ws") }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls() {
        assert_eq!(ws_url("http://127.0.0.1:8095/"), "ws://127.0.0.1:8095/ws");
        assert_eq!(ws_url("https://ma.example"), "wss://ma.example/ws");
        assert_eq!(ws_url("ws://h:1/ws"), "ws://h:1/ws");
    }

    #[test]
    fn replies_in_pieces_and_errors() {
        let mut open = HashMap::new();
        let mut ask = |id: &str| {
            let (tx, rx) = oneshot::channel();
            open.insert(id.to_string(), (Vec::new(), tx));
            rx
        };
        let (mut a, mut b, mut c) = (ask("1"), ask("2"), ask("3"));
        answer(&mut open, "1", json!({"result": [1, 2], "partial": true}));
        assert!(a.try_recv().is_err());
        answer(&mut open, "2", json!({"error_code": 5, "details": "nope"}));
        answer(&mut open, "1", json!({"result": [3]}));
        answer(&mut open, "3", json!({"result": null}));
        assert_eq!(a.try_recv().unwrap(), Ok(json!([1, 2, 3])));
        assert_eq!(b.try_recv().unwrap(), Err(CallError::Refused("nope (error 5)".into())));
        assert_eq!(c.try_recv().unwrap(), Ok(Value::Null));
    }
}
