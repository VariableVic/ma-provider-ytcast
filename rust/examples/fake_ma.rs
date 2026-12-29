//! A pretend Music Assistant for tests: two players that keep time but make no sound. Songs last
//! 200 s, looking one up takes 0.3 s, and the video id "unplayable1" can not be played.
//!   cargo run --example fake_ma -- 8195      (any token but "bad" will do)
//! GET /log shows the commands it got.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::extract::State;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio::sync::broadcast;

const SONG: f64 = 200.0;

#[derive(Default)]
struct Queue {
    items: Vec<(String, String)>,
    index: Option<usize>,
    state: &'static str,
    at: f64,
    since: f64,
    volume: u64,
    ended: bool,
}

pub struct Fake {
    queues: Mutex<BTreeMap<String, Queue>>,
    log: Mutex<Vec<Value>>,
    events: broadcast::Sender<Value>,
}

fn now() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs_f64()
}

impl Queue {
    fn elapsed(&self) -> f64 {
        self.at + if self.state == "playing" { now() - self.since } else { 0.0 }
    }
    fn set(&mut self, state: &'static str, at: f64) {
        (self.state, self.at, self.since) = (state, at, now());
    }
    fn json(&self, id: &str) -> Value {
        let item = self.index.and_then(|i| self.items.get(i));
        json!({"queue_id": id, "active": true, "state": self.state, "elapsed_time": self.elapsed(),
            "elapsed_time_last_updated": now(), "ended": self.ended, "current_index": self.index,
            "current_item": item.map(|(id, uri)| json!({"queue_item_id": id, "duration": SONG, "name": uri}))})
    }
}

fn player(id: &str, q: &Queue) -> Value {
    json!({"player_id": id, "name": if id == "p1" { "Test kitchen" } else { "Test garden" }, "available": true,
        "enabled": true, "hide_in_ui": false, "volume_level": q.volume, "volume_muted": false})
}

impl Fake {
    async fn run(&self, command: &str, a: &Value) -> Result<Value, String> {
        self.log.lock().unwrap().push(json!({"command": command, "args": a}));
        let id = a["queue_id"].as_str().or(a["player_id"].as_str()).unwrap_or("").to_string();
        if command == "players/all" {
            return Ok(self.queues.lock().unwrap().iter().map(|(id, q)| player(id, q)).collect());
        }
        if command == "player_queues/play_media" {
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        let mut queues = self.queues.lock().unwrap();
        let q = queues.get_mut(&id).ok_or("no such player")?;
        let find = |q: &Queue, v: &Value| q.items.iter().position(|(i, _)| Some(i.as_str()) == v.as_str());
        match command {
            "players/get" => return Ok(player(&id, q)),
            "player_queues/get" => return Ok(q.json(&id)),
            "player_queues/items" => {
                return Ok(q.items.iter().map(|(i, u)| json!({"queue_item_id": i, "name": u})).collect());
            }
            "player_queues/play_media" => {
                let uri = a["media"].as_str().ok_or("no media")?;
                if uri.ends_with("/unplayable1") {
                    return Err("No playable items found".into());
                }
                let item = (uuid::Uuid::new_v4().simple().to_string(), uri.to_string());
                match a["option"].as_str() {
                    Some("replace") => {
                        q.items = vec![item];
                        (q.index, q.ended) = (Some(0), false);
                        q.set("playing", 0.0);
                    }
                    Some("replace_next") => {
                        q.items.truncate(q.index.map_or(0, |i| i + 1));
                        q.items.push(item);
                    }
                    _ => q.items.push(item),
                }
            }
            "player_queues/clear" => {
                (q.items, q.index) = (Vec::new(), None);
                q.set("idle", 0.0);
            }
            "player_queues/play_index" => {
                q.index = Some(find(q, &a["index"]).ok_or("no such item")?);
                q.ended = false;
                q.set("playing", a["seek_position"].as_f64().unwrap_or(0.0));
            }
            "player_queues/delete_item" => {
                let i = find(q, &a["item_id_or_index"]).ok_or("no such item")?;
                q.items.remove(i);
            }
            "player_queues/pause" => q.set("paused", q.elapsed()),
            "player_queues/play" => q.set("playing", q.at),
            "player_queues/seek" => q.set("playing", a["position"].as_f64().ok_or("no position")?),
            "player_queues/stop" => q.set("idle", 0.0),
            "players/cmd/volume_set" => q.volume = a["volume_level"].as_u64().ok_or("no volume")?,
            _ => return Err(format!("Invalid command {command}")),
        }
        self.tell(&id, q);
        Ok(Value::Null)
    }

    fn tell(&self, id: &str, q: &Queue) {
        let _ = self.events.send(json!({"event": "queue_updated", "object_id": id, "data": q.json(id)}));
        let _ = self.events.send(json!({"event": "player_updated", "object_id": id, "data": player(id, q)}));
    }

    fn next_songs(&self) {
        for (id, q) in self.queues.lock().unwrap().iter_mut() {
            if q.state == "playing" && q.elapsed() >= SONG {
                match q.index {
                    Some(i) if i + 1 < q.items.len() => {
                        q.index = Some(i + 1);
                        q.set("playing", 0.0);
                    }
                    _ => {
                        q.ended = true;
                        q.set("idle", 0.0);
                    }
                }
                self.tell(id, q);
            }
        }
    }
}

async fn client(mut ws: WebSocket, fake: Arc<Fake>) {
    let mut events = fake.events.subscribe();
    let (replies, mut answers) = tokio::sync::mpsc::unbounded_channel::<Value>();
    let _ = replies.send(json!({"server_id": "fake", "server_version": "2.11.0", "schema_version": 65}));
    loop {
        tokio::select! {
            Some(v) = answers.recv() => if ws.send(Message::text(v.to_string())).await.is_err() { return },
            Ok(e) = events.recv() => if ws.send(Message::text(e.to_string())).await.is_err() { return },
            m = ws.recv() => {
                let Some(Ok(m)) = m else { return };
                let Message::Text(t) = m else { continue };
                let r: Value = serde_json::from_str(t.as_str()).unwrap();
                let (id, command) = (r["message_id"].clone(), r["command"].as_str().unwrap().to_string());
                if command == "auth" {
                    let ok = r["args"]["token"] != "bad";
                    let _ = replies.send(if ok { json!({"message_id": id, "result": {"user": "x"}}) }
                        else { json!({"message_id": id, "error_code": 20, "details": "Invalid token"}) });
                    continue;
                }
                let (fake, replies) = (fake.clone(), replies.clone());
                tokio::spawn(async move {
                    let _ = replies.send(match fake.run(&command, &r["args"]).await {
                        Ok(v) => json!({"message_id": id, "result": v}),
                        Err(e) => json!({"message_id": id, "error_code": 1, "details": e}),
                    });
                });
            }
        }
    }
}

#[tokio::main]
async fn main() {
    let port = std::env::args().nth(1).unwrap_or("8195".into());
    let listener = tokio::net::TcpListener::bind(format!("127.0.0.1:{port}")).await.unwrap();
    serve(listener).await;
}

pub async fn serve(listener: tokio::net::TcpListener) {
    let queues = ["p1", "p2"].map(|p| (p.to_string(), Queue { state: "idle", volume: 25, ..Queue::default() }));
    let fake =
        Arc::new(Fake { queues: Mutex::new(queues.into()), log: Mutex::default(), events: broadcast::channel(256).0 });
    let songs = fake.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(200)).await;
            songs.next_songs();
        }
    });
    let app = Router::new()
        .route(
            "/ws",
            get(|up: WebSocketUpgrade, State(f): State<Arc<Fake>>| async { up.on_upgrade(|ws| client(ws, f)) }),
        )
        .route("/log", get(|State(f): State<Arc<Fake>>| async move { Json(f.log.lock().unwrap().clone()) }))
        .with_state(fake);
    axum::serve(listener, app).await.unwrap();
}
