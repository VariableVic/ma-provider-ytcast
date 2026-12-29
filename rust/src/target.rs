//! One Music Assistant player in the cast list. Idle it is only a name; a phone that connects starts a lounge
//! session, which ends a while after the last phone has gone and the music has stopped.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use serde_json::{Value, json};
use tokio::sync::{Mutex, broadcast, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until};

use crate::deck::{Deck, Loaded, News};
use crate::lounge::{Incoming, Outgoing, Session};
use crate::ma::{Event, Ma};
use crate::player::Status;

const IDLE_CLOSE: Duration = Duration::from_secs(600);
/// The app takes a volume report for a new setting and sends it back. While someone drags the
/// slider, reporting every step makes the two chase each other, so only the end result is told.
const VOLUME_SETTLE: Duration = Duration::from_secs(1);
/// The volume buttons need a quick answer: the phone shows, and counts from, what we report.
const VOLUME_BUTTON: Duration = Duration::from_millis(80);
const FAR: Duration = Duration::from_secs(24 * 3600);
const MAX_REBINDS: u32 = 8;

type Pairing = (String, oneshot::Sender<Result<()>>);

/// What all targets share.
#[derive(Clone)]
pub struct Common {
    pub ma: Ma,
    pub http: reqwest::Client,
    pub dir: PathBuf,
    /// record every lounge message; holds account names, so owner-only
    pub record: bool,
    /// only sessions listen, so that nobody listening means they are done
    pub stop: Arc<watch::Sender<bool>>,
}

pub struct Target {
    pub name: String,
    pub uuid: String,
    /// Music Assistant's id, of the player and of its queue
    id: String,
    max_volume: u8,
    ma: Ma,
    http: reqwest::Client,
    dir: PathBuf,
    record: bool,
    session: Mutex<Option<mpsc::Sender<Pairing>>>,
    stop: Arc<watch::Sender<bool>>,
}

impl Target {
    pub fn new(id: String, name: String, max_volume: u8, common: &Common) -> Target {
        // same player, same id: phones recognise it after a restart, also under another name
        let uuid = uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_URL, format!("ytcast:{id}").as_bytes()).to_string();
        let Common { ma, http, dir, record, stop } = common.clone();
        Target { name, uuid, id, max_volume, ma, http, dir, record, session: Mutex::new(None), stop }
    }

    pub async fn running(&self) -> bool {
        self.session.lock().await.as_ref().is_some_and(|s| !s.is_closed())
    }

    /// End the session, if any. The music plays on.
    pub async fn close(&self) {
        *self.session.lock().await = None;
    }

    /// Connect the phone with this pairing code, starting a session when there is none.
    pub async fn launch(self: Arc<Self>, code: String) -> Result<()> {
        // held on purpose: a second phone waits for the first one's session
        let mut slot = self.session.lock().await;
        if let Some(tx) = slot.as_ref() {
            let (done, result) = oneshot::channel();
            if tx.send((code.clone(), done)).await.is_ok()
                && let Ok(r) = result.await
            {
                return r;
            }
        }
        let begin = Instant::now();
        let (session, first) =
            Session::open(&self.http, &self.name, &self.dir.join(format!("{}.json", self.uuid))).await?;
        session.register_pairing_code(&code).await?;
        tracing::info!("{}: session open in {} ms", self.name, begin.elapsed().as_millis());
        let (tx, rx) = mpsc::channel(4);
        *slot = Some(tx);
        drop(slot);
        tokio::spawn(Connection::new(self, session).run(first, rx));
        Ok(())
    }
}

struct Connection {
    target: Arc<Target>,
    session: Session,
    deck: Deck,
    loaded: mpsc::UnboundedReceiver<Loaded>,
    events: broadcast::Receiver<Event>,
    /// connected phones: id -> name
    phones: BTreeMap<String, String>,
    idle_since: Instant,
    /// when to report the volume, while it is being changed
    volume_due: Option<Instant>,
}

impl Connection {
    fn new(target: Arc<Target>, session: Session) -> Self {
        // listening before the first question, so nothing slips in between
        let events = target.ma.events();
        let (deck, loaded) = Deck::new(&target.ma, target.id.clone(), target.name.clone(), target.max_volume);
        Connection {
            target,
            session,
            deck,
            loaded,
            events,
            phones: BTreeMap::new(),
            idle_since: Instant::now(),
            volume_due: None,
        }
    }

    /// Ask how the player is doing, for when we have missed events.
    async fn look(&mut self) -> News {
        let ma = self.target.ma.clone();
        let id = &self.target.id;
        let (player, queue) = tokio::join!(
            ma.call("players/get", json!({"player_id": id})),
            ma.call("player_queues/get", json!({"queue_id": id})),
        );
        let mut news = News::default();
        match player {
            Ok(p) => news.volume = self.deck.on_player(&p),
            Err(e) => tracing::warn!("{}: {e}", self.target.name),
        }
        if let Ok(q) = queue
            && !q.is_null()
        {
            news.playback = self.deck.on_queue(&q).playback;
        }
        news
    }

    async fn run(mut self, first: Vec<Incoming>, mut pairings: mpsc::Receiver<Pairing>) {
        let mut stop = self.target.stop.subscribe();
        let name = self.target.name.clone();
        let mut pending = first;
        let mut failures = 0;
        self.look().await;
        loop {
            let begin = Instant::now();
            match self.serve(std::mem::take(&mut pending), &mut pairings, &mut stop).await {
                Ok(()) => break,
                Err(e) => tracing::warn!("{name}: connection lost: {e:#}"),
            }
            // the music plays on meanwhile
            if begin.elapsed() > Duration::from_secs(120) {
                failures = 0;
            }
            let back = loop {
                failures += 1;
                if failures > MAX_REBINDS || *stop.borrow() {
                    break false;
                }
                tokio::time::sleep(Duration::from_secs(1 << failures.min(5))).await;
                match self.session.rebind().await {
                    Ok(m) => {
                        pending = m;
                        break true;
                    }
                    Err(e) => tracing::warn!("{name}: reconnect {failures}/{MAX_REBINDS}: {e:#}"),
                }
            };
            if !back {
                tracing::error!("{name}: giving up on this session");
                return;
            }
            tracing::info!("{name}: connected again");
        }
        let bye = Outgoing { name: "loungeScreenDisconnected", fields: vec![] };
        let _ = self.session.post(&[bye]).await;
        tracing::info!("{name}: session closed");
    }

    /// Ok: the session is done. Err: the connection broke.
    async fn serve(
        &mut self,
        first: Vec<Incoming>,
        pairings: &mut mpsc::Receiver<Pairing>,
        stop: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        // Listening is its own task: a request that is cut off halfway could lose messages.
        let (tx, mut incoming) = mpsc::channel(16);
        let poller = self.session.poller();
        let _listening = AbortOnDrop(tokio::spawn(async move {
            loop {
                let batch = poller.next().await;
                let failed = batch.is_err();
                if tx.send(batch).await.is_err() || failed {
                    return;
                }
            }
        }));
        for m in first {
            self.handle(m, true).await?;
        }
        self.report().await?;
        loop {
            let now = Instant::now();
            let due = self.deck.due().unwrap_or(now + FAR);
            let quiet = self.phones.is_empty() && matches!(self.deck.list.status, Status::Stopped | Status::Paused);
            if !quiet {
                self.idle_since = now;
            }
            tokio::select! {
                batch = incoming.recv() => {
                    for m in batch.context("listener stopped")?? {
                        self.handle(m, false).await?;
                    }
                }
                p = pairings.recv() => {
                    let Some((code, done)) = p else { return Ok(()) };
                    let _ = done.send(self.session.register_pairing_code(&code).await);
                }
                Some(l) = self.loaded.recv() => {
                    let news = self.deck.on_loaded(l);
                    self.tell(news).await?;
                }
                e = self.events.recv() => {
                    let news = match e {
                        Ok(Event::Connected) | Err(broadcast::error::RecvError::Lagged(_)) => self.look().await,
                        Ok(e) => self.deck.on_event(&e),
                        Err(broadcast::error::RecvError::Closed) => return Ok(()),
                    };
                    self.tell(news).await?;
                }
                _ = sleep_until(due) => {
                    let news = self.deck.tick();
                    self.tell(news).await?;
                }
                _ = sleep_until(self.volume_due.unwrap_or(now + FAR)) => {
                    self.volume_due = None;
                    self.post(vec![self.deck.list.volume_changed()]).await?;
                }
                _ = sleep_until(self.idle_since + IDLE_CLOSE), if quiet => return Ok(()),
                r = stop.changed() => if r.is_err() || *stop.borrow() { return Ok(()) },
            }
        }
    }

    async fn handle(&mut self, m: Incoming, first: bool) -> Result<()> {
        self.record("in", &m.name, &m.payload);
        let name = &self.target.name;
        let p = &m.payload;
        match m.name.as_str() {
            "noop" => return Ok(()),
            "loungeStatus" => return self.lounge_status(p, first).await,
            "getNowPlaying" => return self.post(vec![self.deck.list.now_playing()]).await,
            // mid-change the report follows by itself
            "getVolume" if self.volume_due.is_some() => return Ok(()),
            "getVolume" => return self.post(vec![self.deck.list.volume_changed()]).await,
            "setVolume" => {
                let wait = if self.deck.set_volume(p) { VOLUME_BUTTON } else { VOLUME_SETTLE };
                tracing::info!(
                    "{name}: volume {}{}",
                    self.deck.list.volume,
                    if self.deck.list.muted { " (muted)" } else { "" }
                );
                self.volume_due = Some(Instant::now() + wait);
                return Ok(());
            }
            "setPlaylist" => {
                self.deck.set_playlist(p);
                tracing::info!(
                    "{name}: PLAY {} ({} of {} in list {}, from {:.0} s)",
                    self.deck.list.current().unwrap_or("nothing"),
                    self.deck.list.index.map_or(0, |i| i + 1),
                    self.deck.list.ids.len(),
                    p["listId"].as_str().unwrap_or("-"),
                    self.deck.list.position()
                );
            }
            "updatePlaylist" => {
                self.deck.update_playlist(p);
                tracing::info!("{name}: list is now {} songs", self.deck.list.ids.len());
            }
            "play" => self.deck.play(),
            "pause" => self.deck.pause(),
            "stopVideo" => self.deck.stop(),
            "seekTo" => self.deck.seek(p),
            "next" => self.deck.step(1),
            "previous" => self.deck.step(-1),
            other => {
                tracing::debug!("{name}: not handled: {other}");
                return Ok(());
            }
        }
        if m.name != "setPlaylist" && m.name != "updatePlaylist" {
            tracing::info!(
                "{name}: {} -> {:?} {} at {:.0} s",
                m.name.to_uppercase(),
                self.deck.list.status,
                self.deck.list.current().unwrap_or("-"),
                self.deck.list.position()
            );
        }
        self.report().await
    }

    /// Who is connected. Only someone tapping "disconnect" stops the music; a phone that drops
    /// off the network leaves it playing.
    async fn lounge_status(&mut self, p: &Value, first: bool) -> Result<()> {
        let phones = phones(p);
        let left_on_purpose = !first && deliberate_disconnect(p, &self.phones, &phones);
        for (id, phone) in &phones {
            if !self.phones.contains_key(id) {
                tracing::info!("{}: {phone} connected", self.target.name);
            }
        }
        for (id, phone) in &self.phones {
            if !phones.contains_key(id) {
                let how = if left_on_purpose { "disconnected by the user" } else { "dropped off" };
                tracing::info!("{}: {phone} {how}", self.target.name);
            }
        }
        self.phones = phones;
        if left_on_purpose && self.phones.is_empty() {
            tracing::info!("{}: STOP at {:.0} s", self.target.name, self.deck.list.position());
            self.deck.stop();
        }
        let autoplay = Outgoing { name: "onAutoplayModeChanged", fields: vec![("autoplayMode", "UNSUPPORTED".into())] };
        self.post(vec![autoplay]).await?;
        if self.volume_due.is_none() {
            self.post(vec![self.deck.list.volume_changed()]).await?;
        }
        self.report().await
    }

    async fn tell(&mut self, news: News) -> Result<()> {
        // while someone changes the volume on the phone, that report follows by itself
        if news.volume && self.volume_due.is_none() {
            self.post(vec![self.deck.list.volume_changed()]).await?;
        }
        if news.playback {
            self.report().await?;
        }
        Ok(())
    }

    /// Tell the phones what is going on.
    async fn report(&mut self) -> Result<()> {
        self.post(vec![self.deck.list.neighbours(), self.deck.list.now_playing(), self.deck.list.state_change()]).await
    }

    async fn post(&mut self, batch: Vec<Outgoing>) -> Result<()> {
        for m in &batch {
            let fields: serde_json::Map<_, _> = m.fields.iter().map(|(k, v)| (k.to_string(), json!(v))).collect();
            self.record("out", m.name, &Value::Object(fields));
        }
        self.session.post(&batch).await
    }

    fn record(&self, direction: &str, name: &str, payload: &Value) {
        if !self.target.record || name == "noop" {
            return;
        }
        use std::os::unix::fs::OpenOptionsExt;
        let time = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0.0, |d| d.as_secs_f64());
        let line =
            json!({"time": time, "target": self.target.name, "dir": direction, "name": name, "payload": payload});
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(self.target.dir.join("messages.jsonl"));
        if let Err(e) = file.and_then(|mut f| writeln!(f, "{line}")) {
            tracing::warn!("record: {}", anyhow!(e));
        }
    }
}

struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// JSON inside a JSON string, which is how loungeStatus packs its parts.
fn nested(p: &Value, key: &str) -> Value {
    p[key].as_str().and_then(|s| serde_json::from_str(s).ok()).unwrap_or(Value::Null)
}

fn phones(p: &Value) -> BTreeMap<String, String> {
    let devices = nested(p, "devices");
    let remotes = devices.as_array().into_iter().flatten().filter(|d| d["type"] == "REMOTE_CONTROL");
    remotes
        .filter_map(|d| {
            let name = d["name"].as_str().or(d["clientName"].as_str()).unwrap_or("phone");
            Some((d["id"].as_str()?.to_string(), name.to_string()))
        })
        .collect()
}

/// `ui` is true when a person ended the connection in the app.
fn deliberate_disconnect(p: &Value, before: &BTreeMap<String, String>, after: &BTreeMap<String, String>) -> bool {
    let event = nested(p, "connectionEventDetails");
    let by_user = event["ui"] == "true" || event["ui"] == true;
    let gone = event["deviceId"].as_str().is_some_and(|id| before.contains_key(id) && !after.contains_key(id));
    by_user && gone
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status(remotes: &[&str], event: Value) -> Value {
        let mut devices: Vec<Value> =
            remotes.iter().map(|id| json!({"id": id, "name": id, "type": "REMOTE_CONTROL"})).collect();
        devices.push(json!({"id": "tv", "name": "tv", "type": "LOUNGE_SCREEN"}));
        json!({"devices": json!(devices).to_string(), "connectionEventDetails": event.to_string()})
    }

    #[test]
    fn only_a_tap_on_disconnect_counts() {
        let before = phones(&status(&["a"], Value::Null));
        assert_eq!(before.keys().collect::<Vec<_>>(), ["a"]);
        let check = |p: Value| deliberate_disconnect(&p, &before, &phones(&p));
        assert!(check(status(&[], json!({"deviceId": "a", "ui": "true"}))));
        assert!(check(status(&[], json!({"deviceId": "a", "ui": true}))));
        assert!(!check(status(&[], json!({"deviceId": "a", "ui": "false"}))));
        assert!(!check(status(&[], json!({"deviceId": "a"}))));
        assert!(!check(status(&["a"], json!({"deviceId": "a", "ui": "true"})))); // connecting
        assert!(!check(status(&[], json!({"deviceId": "other", "ui": "true"}))));
        assert!(!check(json!({})));
    }
}
