//! Plays the phone's list on one Music Assistant player and keeps the two in step.
//!
//! Music Assistant has the last word on what plays. Its reports lag behind a command, though:
//! right after "pause" one may still say "playing". So after a command we hold on to what was
//! asked (`Expect`) until a report agrees or it has taken too long.
//!
//! Nothing here waits for Music Assistant: slow work goes to small workers, so that a pause is
//! never stuck behind looking up a song.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

use crate::ma::{CallError, Event, Ma};
use crate::player::{Change, Player, Status};
use crate::queue::{Place, Queue, Tail};

/// How many songs Music Assistant gets ahead of the current one.
const AHEAD: usize = 20;
const START_TIMEOUT: Duration = Duration::from_secs(20);
const COMMAND_TIMEOUT: Duration = Duration::from_secs(4);
/// Between two songs a player may be idle for a moment.
const IDLE_SETTLE: Duration = Duration::from_secs(3);
/// After a change on the phone, the player's own volume reports are old news for a while.
const VOLUME_HOLD: Duration = Duration::from_secs(2);
const RETRY: Duration = Duration::from_secs(5);
const MAX_FAILURES: u32 = 5;

struct Load {
    generation: u64,
    index: usize,
    video: String,
    how: How,
}

#[derive(Debug, Clone, PartialEq)]
enum How {
    Start { at: f64, paused: bool },
    Add { replace_next: bool, known: HashSet<String> },
}

pub struct Loaded {
    generation: u64,
    index: usize,
    video: String,
    how: How,
    /// the id of the new queue item
    result: Result<String, CallError>,
}

struct Expect {
    item: String,
    status: Status,
    position: f64,
    until: Instant,
}

#[derive(Debug, Clone, Default)]
struct Report {
    item: Option<String>,
    state: String,
    elapsed: f64,
    updated: f64,
    duration: f64,
    active: bool,
    ended: bool,
}

/// What the phones have to hear about.
#[derive(Debug, Default, PartialEq, Clone, Copy)]
pub struct News {
    pub playback: bool,
    pub volume: bool,
}

pub struct Deck {
    pub list: Player,
    name: String,
    id: String,
    queue: Queue,
    /// raised at every fresh start, so that work for the previous one is recognised
    generation: Arc<AtomicU64>,
    starting: bool,
    adding: bool,
    retry_add: Option<Instant>,
    /// the next song added takes the place of what is lined up
    replace_next: bool,
    /// paused at a position Music Assistant does not know: `play` has to start there
    parked: bool,
    failures: u32,
    expect: Option<Expect>,
    report: Report,
    idle_due: Option<Instant>,
    volume_hold: Option<Instant>,
    /// last (volume, muted) of the player itself
    volume_seen: (Option<u8>, Option<bool>),
    loads: mpsc::UnboundedSender<Load>,
    commands: mpsc::UnboundedSender<(&'static str, Value)>,
    volume: watch::Sender<Option<u8>>,
}

fn now() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0.0, |d| d.as_secs_f64())
}

impl Deck {
    pub fn new(ma: &Ma, id: String, name: String, max_volume: u8) -> (Deck, mpsc::UnboundedReceiver<Loaded>) {
        let generation = Arc::new(AtomicU64::new(0));
        let (loads, load_rx) = mpsc::unbounded_channel();
        let (loaded_tx, loaded) = mpsc::unbounded_channel();
        let (commands, command_rx) = mpsc::unbounded_channel();
        let (volume, volume_rx) = watch::channel(None);
        // each ends when the deck goes and its channel closes
        tokio::spawn(load_songs(ma.clone(), id.clone(), generation.clone(), load_rx, loaded_tx));
        tokio::spawn(run_commands(ma.clone(), name.clone(), command_rx));
        tokio::spawn(set_volume(ma.clone(), id.clone(), volume_rx));
        let deck = Deck {
            list: Player::new(max_volume),
            name,
            id,
            queue: Queue::default(),
            generation,
            starting: false,
            adding: false,
            retry_add: None,
            replace_next: false,
            parked: false,
            failures: 0,
            expect: None,
            report: Report::default(),
            idle_due: None,
            volume_hold: None,
            volume_seen: (None, None),
            loads,
            commands,
            volume,
        };
        (deck, loaded)
    }

    fn command(&self, command: &'static str, mut args: Value) {
        args["queue_id"] = self.id.clone().into();
        let _ = self.commands.send((command, args));
    }

    fn expect(&mut self, status: Status, position: f64, timeout: Duration) {
        let item = self.list.index.and_then(|i| self.queue.item(i)).map(str::to_string);
        self.expect = item.map(|item| Expect { item, status, position, until: Instant::now() + timeout });
        self.idle_due = None;
    }

    // --- what the phone asks

    pub fn set_playlist(&mut self, p: &Value) {
        let old = self.list.index;
        self.failures = 0;
        match self.list.set_playlist(p) {
            Change::Same => self.follow(old),
            Change::Start { paused } => self.load(paused),
            Change::Stop => self.halt(),
        }
    }

    pub fn update_playlist(&mut self, p: &Value) {
        let old = self.list.index;
        if old.is_none() {
            // nothing of ours plays; the phone sends the list along when it starts something
            self.list.update_playlist(p);
            return;
        }
        match self.list.update_playlist(p) {
            Change::Stop => self.halt(),
            _ => self.follow(old),
        }
    }

    pub fn play(&mut self) {
        if self.list.status != Status::Paused {
            return;
        }
        let at = self.list.position();
        if self.starting {
            self.load(false);
        } else if let Some(item) = self.list.index.and_then(|i| self.queue.item(i)) {
            if self.parked {
                self.parked = false;
                self.command("player_queues/play_index", json!({"index": item, "seek_position": at as i64}));
            } else {
                self.command("player_queues/play", json!({}));
            }
            self.list.observe(Status::Loading, at, self.list.duration());
            self.expect(Status::Playing, at, START_TIMEOUT);
        } else {
            self.load(false);
        }
    }

    pub fn pause(&mut self) {
        if !matches!(self.list.status, Status::Playing | Status::Loading) {
            return;
        }
        self.list.pause();
        // also when starting: the previous song may still be playing
        self.command("player_queues/pause", json!({}));
        if self.starting {
            self.load(true);
        } else {
            self.expect(Status::Paused, self.list.position(), COMMAND_TIMEOUT);
        }
    }

    pub fn seek(&mut self, p: &Value) {
        let Some(to) = self.list.seek(p) else { return };
        if self.starting {
            self.load(self.list.status == Status::Paused);
        } else if self.list.status == Status::Paused {
            // Music Assistant would start playing
            self.parked = true;
        } else {
            self.command("player_queues/seek", json!({"position": to as i64}));
            self.expect(Status::Playing, to, START_TIMEOUT);
        }
    }

    /// Next or previous. Past either end nothing happens.
    pub fn step(&mut self, by: isize) {
        let mut next = self.list.index;
        loop {
            next = next.and_then(|i| i.checked_add_signed(by)).filter(|i| *i < self.list.ids.len());
            match next {
                Some(i) if self.queue.unplayable(i) => {}
                Some(i) => return self.go_to(i),
                None => return,
            }
        }
    }

    fn advance(&mut self) -> bool {
        let before = self.list.index;
        self.step(1);
        before != self.list.index
    }

    pub fn stop(&mut self) {
        if self.list.index.is_some() {
            self.list.stop();
            self.halt();
        }
    }

    /// Returns whether it was a volume button (see `Player::set_volume`).
    pub fn set_volume(&mut self, p: &Value) -> bool {
        let muted = self.list.muted;
        let button = self.list.set_volume(p);
        self.volume_hold = Some(Instant::now() + VOLUME_HOLD);
        self.volume.send_replace(Some(self.list.volume));
        if muted != self.list.muted {
            let args = json!({"player_id": self.id, "muted": self.list.muted});
            let _ = self.commands.send(("players/cmd/volume_mute", args));
        }
        button
    }

    // --- making it happen

    fn go_to(&mut self, index: usize) {
        self.list.start(index, 0.0, false);
        self.parked = false;
        match self.queue.item(index) {
            Some(item) if !self.starting => {
                self.command("player_queues/play_index", json!({"index": item}));
                self.expect(Status::Playing, 0.0, START_TIMEOUT);
            }
            _ => self.load(false),
        }
    }

    /// Have the current song looked up and started; everything lined up before is void.
    fn load(&mut self, paused: bool) {
        let Some((index, video)) = self.list.index.zip(self.list.current().map(str::to_string)) else { return };
        let at = self.list.position();
        self.list.observe(if paused { Status::Paused } else { Status::Loading }, at, 0.0);
        let generation = self.generation.fetch_add(1, Ordering::Relaxed) + 1;
        self.queue.clear();
        (self.starting, self.adding, self.replace_next, self.parked) = (true, false, false, false);
        (self.expect, self.idle_due, self.retry_add) = (None, None, None);
        let _ = self.loads.send(Load { generation, index, video, how: How::Start { at, paused } });
    }

    /// Stop Music Assistant and forget the queue. The list is already empty-handed.
    fn halt(&mut self) {
        // while a song is being looked up, our previous one may still be playing
        let ours = !self.queue.is_empty() || self.starting;
        self.release();
        // when something else plays there by now, that is none of our business
        if ours && self.report.active {
            self.command("player_queues/stop", json!({}));
        }
    }

    fn release(&mut self) {
        self.generation.fetch_add(1, Ordering::Relaxed);
        self.queue.clear();
        (self.starting, self.adding, self.replace_next, self.parked) = (false, false, false, false);
        (self.expect, self.idle_due, self.retry_add) = (None, None, None);
    }

    /// The list changed around the current song.
    fn follow(&mut self, old: Option<usize>) {
        let (Some(old), Some(new)) = (old, self.list.index) else { return };
        if self.starting {
            return; // on_loaded looks at the list as it is then
        }
        match self.queue.follow(old, new, &self.list.ids) {
            Tail::Fits => {}
            Tail::Replace => self.replace_next = true,
            Tail::Remove(items) => {
                for item in items {
                    self.command("player_queues/delete_item", json!({"item_id_or_index": item}));
                }
            }
        }
        self.fill();
    }

    /// Line up the next song, one at a time: Music Assistant gives up on a request that takes
    /// over 60 s, and this way it is clear which song an answer is about.
    fn fill(&mut self) {
        let Some(index) = self.list.index else { return };
        let next = self.queue.end();
        if self.starting || self.adding || self.retry_add.is_some() || self.queue.is_empty() || next > index + AHEAD {
            return;
        }
        let Some(video) = self.list.ids.get(next).cloned() else { return };
        self.adding = true;
        let how = How::Add { replace_next: self.replace_next, known: self.queue.items().map(str::to_string).collect() };
        let generation = self.generation.load(Ordering::Relaxed);
        let _ = self.loads.send(Load { generation, index: next, video, how });
    }

    pub fn on_loaded(&mut self, l: Loaded) -> News {
        let changed = News { playback: true, volume: false };
        if l.generation != self.generation.load(Ordering::Relaxed) {
            // Stopped while this song was being started: it may play after all.
            if matches!(l.how, How::Start { paused: false, .. }) && l.result.is_ok() && self.list.index.is_none() {
                self.command("player_queues/stop", json!({}));
            }
            // a song that came too late does not belong in what someone else plays there now
            if let (How::Add { .. }, Ok(item), false) = (&l.how, &l.result, self.starting) {
                self.command("player_queues/delete_item", json!({"item_id_or_index": item}));
            }
            return News::default();
        }
        match l.how {
            How::Start { at, paused } => {
                self.starting = false;
                match l.result {
                    Ok(item) => {
                        self.failures = 0;
                        let Some(index) = self.list.index else { return News::default() };
                        self.queue.restart(index, &l.video, item);
                        self.parked = paused;
                        if paused {
                            // reports about what played before may still come in
                            self.expect(Status::Paused, at, COMMAND_TIMEOUT);
                        } else {
                            self.expect(Status::Playing, at, START_TIMEOUT);
                        }
                        self.fill();
                        return self.check();
                    }
                    Err(e) => {
                        tracing::warn!("{}: {} does not play: {e}", self.name, l.video);
                        self.failures += 1;
                        let next = l.index + 1;
                        if matches!(e, CallError::Refused(_))
                            && !paused
                            && self.failures < MAX_FAILURES
                            && next < self.list.ids.len()
                        {
                            self.list.start(next, 0.0, false);
                            self.load(false);
                        } else {
                            self.list.stop();
                            self.release();
                        }
                    }
                }
                changed
            }
            How::Add { replace_next, .. } => {
                self.adding = false;
                // the list may have changed since
                let fits = self.queue.end() == l.index && self.list.ids.get(l.index) == Some(&l.video);
                match l.result {
                    Ok(item) if fits => {
                        if replace_next {
                            self.replace_next = false;
                        }
                        self.queue.push(&l.video, Some(item));
                    }
                    Ok(item) => {
                        self.command("player_queues/delete_item", json!({"item_id_or_index": item}));
                    }
                    Err(CallError::Offline) => self.retry_add = Some(Instant::now() + RETRY),
                    Err(e) if fits => {
                        tracing::warn!("{}: skipping {}: {e}", self.name, l.video);
                        self.queue.push(&l.video, None);
                    }
                    Err(_) => {}
                }
                self.fill();
                News::default()
            }
        }
    }

    // --- what Music Assistant says

    pub fn on_event(&mut self, e: &Event) -> News {
        match e {
            Event::Queue(id, data) if **id == *self.id => self.on_queue(data),
            Event::QueueTime(id, elapsed) if **id == *self.id => {
                (self.report.elapsed, self.report.updated) = (*elapsed, now());
                self.check()
            }
            Event::Player(id, data) if **id == *self.id => News { volume: self.on_player(data), playback: false },
            _ => News::default(),
        }
    }

    pub fn on_queue(&mut self, q: &Value) -> News {
        let number = |v: &Value| v.as_f64().unwrap_or(0.0);
        let current = &q["current_item"];
        self.report = Report {
            item: current["queue_item_id"].as_str().map(str::to_string),
            state: q["state"].as_str().unwrap_or("").to_string(),
            elapsed: number(&q["elapsed_time"]),
            updated: number(&q["elapsed_time_last_updated"]),
            duration: number(&current["duration"]),
            active: q["active"] == true,
            ended: q["ended"] == true,
        };
        self.check()
    }

    /// Bring what the phones see in line with the last report.
    fn check(&mut self) -> News {
        let quiet = News::default();
        let changed = News { playback: true, volume: false };
        if self.list.index.is_none() || self.starting {
            return quiet;
        }
        let r = self.report.clone();
        let position = r.elapsed + if r.state == "playing" { (now() - r.updated).clamp(0.0, 86_400.0) } else { 0.0 };
        let status = match r.state.as_str() {
            "playing" => Status::Playing,
            "paused" => Status::Paused,
            _ => Status::Stopped,
        };
        if let Some(e) = &self.expect {
            let agrees = r.item.as_ref() == Some(&e.item)
                && status == e.status
                && (status == Status::Paused || (position - e.position).abs() < 15.0);
            if !agrees && Instant::now() < e.until {
                return quiet;
            }
            if !agrees && !self.parked {
                tracing::warn!("{}: asked for {:?}, but Music Assistant says {:?}", self.name, e.status, r.state);
            }
            self.expect = None;
        }
        if self.parked {
            if status != Status::Playing {
                return quiet;
            }
            self.parked = false; // someone pressed play in Music Assistant
        }
        let Some(item) = &r.item else {
            return self.taken_over();
        };
        let before = self.list.index;
        match self.queue.place(item) {
            Place::At(i) => self.list.moved_to(i),
            Place::Dropped => {
                if !self.advance() {
                    self.stop();
                }
                return changed;
            }
            Place::Foreign => return self.taken_over(),
        }
        let moved = before != self.list.index;
        if moved {
            self.fill();
        }
        if status != Status::Stopped {
            self.idle_due = None;
            return News { playback: self.list.observe(status, position, r.duration) || moved, volume: false };
        }
        if r.ended {
            // the end of what Music Assistant had; the list may go on
            let more = self.list.index.is_some_and(|i| i + 1 < self.list.ids.len());
            self.idle_due = None;
            if !more || !self.advance() {
                self.list.stop();
                self.release();
            }
            return changed;
        }
        match self.idle_due {
            Some(due) if due <= Instant::now() => {
                // e.g. a long pause: Music Assistant can still go on from here
                self.idle_due = None;
                let at = if position > 0.0 { position } else { self.list.position() };
                return News { playback: self.list.observe(Status::Paused, at, r.duration), volume: false };
            }
            None if self.list.status != Status::Paused => self.idle_due = Some(Instant::now() + IDLE_SETTLE),
            _ => {}
        }
        News { playback: moved, volume: false }
    }

    fn taken_over(&mut self) -> News {
        tracing::info!("{}: something else plays now; letting go", self.name);
        self.list.stop();
        self.release();
        News { playback: true, volume: false }
    }

    /// Returns whether the volume the phones see changed.
    pub fn on_player(&mut self, p: &Value) -> bool {
        // a group has no volume of its own
        let level = p["volume_level"].as_u64().or(p["group_volume"].as_u64());
        self.volume_seen = (level.map(|v| v.min(100) as u8), p["volume_muted"].as_bool());
        self.take_volume()
    }

    fn take_volume(&mut self) -> bool {
        if self.volume_hold.is_some_and(|t| Instant::now() < t) {
            return false;
        }
        self.volume_hold = None;
        let before = (self.list.volume, self.list.muted);
        self.list.volume = self.volume_seen.0.unwrap_or(self.list.volume);
        self.list.muted = self.volume_seen.1.unwrap_or(self.list.muted);
        before != (self.list.volume, self.list.muted)
    }

    // --- time

    /// When `tick` has something to do.
    pub fn due(&self) -> Option<Instant> {
        [self.expect.as_ref().map(|e| e.until), self.idle_due, self.volume_hold, self.retry_add]
            .into_iter()
            .flatten()
            .min()
    }

    pub fn tick(&mut self) -> News {
        let now = Instant::now();
        if self.retry_add.is_some_and(|t| t <= now) {
            self.retry_add = None;
            self.fill();
        }
        let volume = self.volume_hold.is_some_and(|t| t <= now) && self.take_volume();
        let playback = (self.idle_due.is_some_and(|t| t <= now)
            || self.expect.as_ref().is_some_and(|e| e.until <= now))
            && self.check().playback;
        News { playback, volume }
    }
}

// --- the workers

async fn load_songs(
    ma: Ma,
    id: String,
    generation: Arc<AtomicU64>,
    mut loads: mpsc::UnboundedReceiver<Load>,
    done: mpsc::UnboundedSender<Loaded>,
) {
    while let Some(l) = loads.recv().await {
        if l.generation != generation.load(Ordering::Relaxed) {
            continue; // overtaken while it waited
        }
        let result = load(&ma, &id, &l.video, &l.how).await;
        let Load { generation, index, video, how } = l;
        if done.send(Loaded { generation, index, video, how, result }).is_err() {
            return;
        }
    }
}

async fn load(ma: &Ma, id: &str, video: &str, how: &How) -> Result<String, CallError> {
    // comes from the internet and ends up in a uri
    if video.is_empty() || !video.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_') {
        return Err(CallError::Refused("not a video id".into()));
    }
    let media = format!("ytmusic://track/{video}");
    let enqueue = async |option: &str| {
        let args = json!({"queue_id": id, "media": media, "option": option, "shuffle": false});
        ma.call("player_queues/play_media", args).await
    };
    let none = HashSet::new();
    match how {
        How::Start { at, paused } if *at < 3.0 && !paused => {
            enqueue("replace").await?;
            new_item(ma, id, &none).await
        }
        // Music Assistant starts a song at its beginning, unless the item is already in the queue.
        How::Start { at, paused } => {
            ma.call("player_queues/clear", json!({"queue_id": id})).await?;
            enqueue("add").await?;
            let item = new_item(ma, id, &none).await?;
            if !paused {
                let args = json!({"queue_id": id, "index": item, "seek_position": *at as i64});
                ma.call("player_queues/play_index", args).await?;
            }
            Ok(item)
        }
        How::Add { replace_next, known } => {
            enqueue(if *replace_next { "replace_next" } else { "add" }).await?;
            new_item(ma, id, known).await
        }
    }
}

/// The queue item that was just added: the last one we do not know yet.
async fn new_item(ma: &Ma, id: &str, known: &HashSet<String>) -> Result<String, CallError> {
    let items = ma.call("player_queues/items", json!({"queue_id": id, "limit": 500})).await?;
    let items = items.as_array().map(Vec::as_slice).unwrap_or_default();
    items
        .iter()
        .rev()
        .filter(|i| i["added_by_autoplay"] != true)
        .filter_map(|i| i["queue_item_id"].as_str())
        .find(|i| !known.contains(*i))
        .map(str::to_string)
        .ok_or_else(|| CallError::Refused("not in the queue afterwards".into()))
}

/// Pause, seek and the like, in the order they were given.
async fn run_commands(ma: Ma, name: String, mut commands: mpsc::UnboundedReceiver<(&'static str, Value)>) {
    while let Some((command, args)) = commands.recv().await {
        if let Err(e) = ma.call(command, args).await {
            tracing::warn!("{name}: {command}: {e}");
        }
    }
}

/// Only the latest volume counts: steps that pile up behind a slow player are skipped.
async fn set_volume(ma: Ma, id: String, mut volume: watch::Receiver<Option<u8>>) {
    while volume.changed().await.is_ok() {
        let Some(level) = *volume.borrow_and_update() else { continue };
        if let Err(e) = ma.call("players/cmd/volume_set", json!({"player_id": id, "volume_level": level})).await {
            tracing::warn!("volume: {e}");
        }
    }
}

#[cfg(test)]
#[allow(dead_code)]
#[path = "../examples/fake_ma.rs"]
mod fake_ma;

/// Against the pretend Music Assistant, over a real websocket.
#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::broadcast;

    struct Rig {
        ma: Ma,
        deck: Deck,
        loaded: mpsc::UnboundedReceiver<Loaded>,
        events: broadcast::Receiver<Event>,
    }

    impl Rig {
        async fn new() -> Rig {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}/ws", listener.local_addr().unwrap());
            tokio::spawn(fake_ma::serve(listener));
            let ma = Ma::start(url, "good".into());
            let mut events = ma.events();
            assert!(matches!(events.recv().await, Ok(Event::Connected)));
            let (deck, loaded) = Deck::new(&ma, "p1".into(), "Test".into(), 60);
            Rig { ma, deck, loaded, events }
        }

        /// Run like a connection does, until this holds.
        async fn until(&mut self, what: &str, test: impl Fn(&Deck) -> bool) {
            let end = Instant::now() + Duration::from_secs(8);
            assert!(
                self.run_until(end, test).await,
                "{what}: {:?} {:?} {}",
                self.deck.list.status,
                self.deck.list.index,
                self.deck.list.position()
            );
        }

        async fn run_until(&mut self, end: Instant, test: impl Fn(&Deck) -> bool) -> bool {
            while !test(&self.deck) {
                if Instant::now() >= end {
                    return false;
                }
                let due = self.deck.due().unwrap_or(end).min(end);
                tokio::select! {
                    Some(l) = self.loaded.recv() => drop(self.deck.on_loaded(l)),
                    e = self.events.recv() => drop(self.deck.on_event(&e.unwrap())),
                    _ = tokio::time::sleep_until(due) => drop(self.deck.tick()),
                }
            }
            true
        }

        async fn run_for(&mut self, ms: u64) {
            self.run_until(Instant::now() + Duration::from_millis(ms), |_| false).await;
        }

        async fn ask(&self, command: &'static str, args: Value) -> Value {
            self.ma.call(command, args).await.unwrap()
        }

        async fn state(&self) -> (String, f64) {
            let q = self.ask("player_queues/get", json!({"queue_id": "p1"})).await;
            (q["state"].as_str().unwrap().into(), q["elapsed_time"].as_f64().unwrap())
        }

        async fn songs(&self) -> Vec<String> {
            let items = self.ask("player_queues/items", json!({"queue_id": "p1"})).await;
            let name = |i: &Value| i["name"].as_str().unwrap().replace("ytmusic://track/", "");
            items.as_array().unwrap().iter().map(name).collect()
        }

        async fn start(ids: &str, at: &str) -> Rig {
            let mut r = Rig::new().await;
            let first = ids.split(',').next().unwrap();
            r.deck.set_playlist(&json!({"videoIds": ids, "videoId": first, "currentTime": at}));
            r.until("start", |d| d.list.status == Status::Playing).await;
            r
        }
    }

    fn filled(n: usize) -> impl Fn(&Deck) -> bool {
        move |d| d.queue.end() == n
    }

    #[tokio::test]
    async fn starts_halfway_and_lines_up_the_rest() {
        let mut r = Rig::start("a,b,unplayable1,c", "90").await;
        assert!((90.0..92.0).contains(&r.deck.list.position()));
        assert_eq!(r.deck.list.duration(), 200.0);
        r.until("filled", filled(4)).await;
        assert_eq!(r.songs().await, ["a", "b", "c"]);
        // by itself to the next one
        r.deck.seek(&json!({"newTime": "199"}));
        r.until("next song", |d| d.list.index == Some(1) && d.list.status == Status::Playing).await;
        // and past the one that can not be played
        r.deck.step(1);
        r.until("skipped", |d| d.list.index == Some(3) && d.list.status == Status::Playing).await;
        r.deck.seek(&json!({"newTime": "199"}));
        r.until("the end", |d| d.list.index.is_none()).await;
    }

    #[tokio::test]
    async fn first_song_unplayable() {
        let r = Rig::start("unplayable1,b", "0").await;
        assert_eq!(r.deck.list.current(), Some("b"));
    }

    #[tokio::test]
    async fn pause_seek_and_resume() {
        let mut r = Rig::start("a,b", "0").await;
        r.deck.pause();
        r.run_for(300).await;
        assert_eq!((r.deck.list.status, r.state().await.0.as_str()), (Status::Paused, "paused"));
        r.deck.seek(&json!({"newTime": "120"}));
        r.run_for(300).await;
        assert_eq!((r.state().await.0.as_str(), r.deck.list.position()), ("paused", 120.0));
        r.deck.play();
        r.until("resumed", |d| d.list.status == Status::Playing).await;
        assert!((119.0..122.0).contains(&r.state().await.1));
    }

    #[tokio::test]
    async fn a_paused_phone_makes_no_sound() {
        let mut r = Rig::new().await;
        r.deck
            .set_playlist(&json!({"videoIds": "a,b", "videoId": "a", "currentTime": "50", "playbackState": "PAUSED"}));
        r.until("filled", filled(2)).await;
        r.run_for(4500).await; // past the wait for old reports
        assert_eq!((r.state().await.0.as_str(), r.deck.list.status), ("idle", Status::Paused));
        r.deck.play();
        r.until("playing", |d| d.list.status == Status::Playing).await;
        assert!((50.0..52.0).contains(&r.state().await.1));
    }

    #[tokio::test]
    async fn a_changed_list_replaces_what_is_lined_up() {
        let mut r = Rig::start("a,b,c", "0").await;
        r.until("filled", filled(3)).await;
        r.deck.update_playlist(&json!({"videoIds": "a,x,c"}));
        r.until("refilled", filled(3)).await;
        assert_eq!(r.songs().await, ["a", "x", "c"]);
        r.deck.update_playlist(&json!({"videoIds": "a,x"}));
        r.run_for(200).await;
        assert_eq!(r.songs().await, ["a", "x"]);
        assert_eq!(r.deck.list.status, Status::Playing);
    }

    #[tokio::test]
    async fn stop_also_while_the_next_song_is_looked_up() {
        let mut r = Rig::start("a", "0").await;
        r.deck.set_playlist(&json!({"videoIds": "z", "videoId": "z"}));
        r.run_for(50).await;
        r.deck.stop();
        r.run_for(150).await;
        assert_eq!(r.state().await.0, "idle");
        r.run_for(600).await; // z comes in after all
        assert_eq!((r.state().await.0.as_str(), r.deck.list.status), ("idle", Status::Stopped));
    }

    #[tokio::test]
    async fn lets_go_when_something_else_starts() {
        let mut r = Rig::start("a,b", "0").await;
        r.until("filled", filled(2)).await;
        r.ask("player_queues/play_media", json!({"queue_id": "p1", "media": "x", "option": "replace"})).await;
        r.until("let go", |d| d.list.index.is_none()).await;
        r.deck.stop();
        r.run_for(200).await;
        assert_eq!((r.state().await.0.as_str(), r.songs().await), ("playing", vec!["x".to_string()]));
    }

    #[tokio::test]
    async fn volume_both_ways() {
        let mut r = Rig::new().await;
        r.deck.set_volume(&json!({"volume": "85"}));
        r.run_for(200).await;
        let level = async |r: &Rig| r.ask("players/get", json!({"player_id": "p1"})).await["volume_level"].clone();
        assert_eq!(level(&r).await, 60);
        r.ask("players/cmd/volume_set", json!({"player_id": "p1", "volume_level": 33})).await;
        r.run_for(200).await;
        assert_eq!(r.deck.list.volume, 60); // could be an echo of our own
        r.until("the knob on the device", |d| d.list.volume == 33).await;
    }
}
