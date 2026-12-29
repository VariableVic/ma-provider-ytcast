//! What the phones see: the list they sent, the current song, position and volume. It only
//! keeps the books; `deck.rs` makes Music Assistant do it and feeds back what really happens.

use std::time::Instant;

use serde_json::Value;

use crate::lounge::{Outgoing, nonce};

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Status {
    Playing = 1,
    Paused = 2,
    Loading = 3,
    Stopped = 4,
}

/// What a new list asks for.
#[derive(Debug, PartialEq)]
pub enum Change {
    /// the current song plays on
    Same,
    Start {
        paused: bool,
    },
    Stop,
}

pub struct Player {
    pub ids: Vec<String>,
    pub index: Option<usize>,
    list_id: Option<String>,
    ctt: Option<String>,
    params: Option<String>,
    cpn: String,
    pub status: Status,
    /// position at `since`
    at: f64,
    since: Instant,
    /// 0 while not known
    duration: f64,
    pub volume: u8,
    pub max_volume: u8,
    pub muted: bool,
}

/// Numbers and booleans arrive as strings most of the time.
fn text(p: &Value, key: &str) -> Option<String> {
    match &p[key] {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn number(p: &Value, key: &str) -> Option<f64> {
    text(p, key)?.parse::<f64>().ok().filter(|n| n.is_finite() && *n >= 0.0)
}

impl Default for Player {
    fn default() -> Self {
        Player {
            ids: Vec::new(),
            index: None,
            list_id: None,
            ctt: None,
            params: None,
            cpn: nonce(),
            status: Status::Stopped,
            at: 0.0,
            since: Instant::now(),
            duration: 0.0,
            volume: 0,
            max_volume: 100,
            muted: false,
        }
    }
}

impl Player {
    pub fn new(max_volume: u8) -> Player {
        Player { max_volume, ..Player::default() }
    }

    pub fn current(&self) -> Option<&str> {
        self.ids.get(self.index?).map(String::as_str)
    }

    pub fn duration(&self) -> f64 {
        self.duration
    }

    pub fn position(&self) -> f64 {
        let run = if self.status == Status::Playing { self.since.elapsed().as_secs_f64() } else { 0.0 };
        let at = self.at + run;
        if self.duration > 0.0 { at.min(self.duration) } else { at }
    }

    fn set(&mut self, status: Status, at: f64) {
        (self.status, self.at, self.since) = (status, at, Instant::now());
    }

    /// Go to a song; it is loading until Music Assistant says it plays.
    pub fn start(&mut self, index: usize, at: f64, paused: bool) {
        self.index = Some(index);
        self.cpn = nonce();
        self.duration = 0.0;
        self.set(if paused { Status::Paused } else { Status::Loading }, at);
    }

    /// Music Assistant went to another song of the list by itself.
    pub fn moved_to(&mut self, index: usize) {
        if self.index != Some(index) {
            self.start(index, 0.0, false);
        }
    }

    /// What really happens. Returns whether the phones have to hear about it: they count along
    /// themselves, so only a jump in the position matters.
    pub fn observe(&mut self, status: Status, position: f64, duration: f64) -> bool {
        let news =
            status != self.status || (position - self.position()).abs() > 2.5 || (duration - self.duration).abs() > 0.5;
        if news {
            self.duration = duration;
            self.set(status, position);
        }
        news
    }

    pub fn stop(&mut self) {
        self.index = None;
        self.duration = 0.0;
        self.set(Status::Stopped, 0.0);
    }

    pub fn pause(&mut self) {
        if self.index.is_some() {
            self.set(Status::Paused, self.position());
        }
    }

    /// Returns the new position.
    pub fn seek(&mut self, p: &Value) -> Option<f64> {
        self.index?;
        let mut to = number(p, "newTime").or_else(|| number(p, "currentTime"))?;
        if self.duration > 0.0 {
            to = to.min(self.duration - 1.0).max(0.0);
        }
        self.set(self.status, to);
        Some(to)
    }

    /// Returns whether this was a press on the phone's volume buttons.
    ///
    /// Buttons send steps, and the `volume` next to it counts from the last volume we reported:
    /// quick presses all carry the same one, so only the step is right. Sliders send where they
    /// are; the website adds a `delta` too, but unlike the buttons also `muted`.
    pub fn set_volume(&mut self, p: &Value) -> bool {
        if let Some(step) = text(p, "delta").and_then(|d| d.parse::<i16>().ok())
            && p["muted"].is_null()
        {
            self.volume = (i16::from(self.volume).saturating_add(step)).clamp(0, i16::from(self.max_volume)) as u8;
            return true;
        }
        if let Some(v) = number(p, "volume") {
            self.volume = v.min(f64::from(self.max_volume)) as u8;
        }
        if let Some(m) = text(p, "muted") {
            self.muted = m.eq_ignore_ascii_case("true");
        }
        false
    }

    fn take_list(&mut self, p: &Value) {
        self.ids = text(p, "videoIds")
            .map(|s| s.split(',').filter(|i| !i.is_empty()).map(str::to_string).collect())
            .unwrap_or_default();
        self.list_id = text(p, "listId");
        self.params = text(p, "params");
    }

    /// A new list, starting at one song.
    pub fn set_playlist(&mut self, p: &Value) -> Change {
        let before = self.current().map(str::to_string).zip(self.index);
        self.take_list(p);
        self.ctt = text(p, "ctt");
        let id = text(p, "videoId");
        if self.ids.is_empty() {
            self.ids.extend(id.clone());
        }
        let hint = number(p, "currentIndex").map(|n| n as usize);
        let index = match &id {
            Some(id) => find(&self.ids, id, hint),
            None => hint.filter(|i| *i < self.ids.len()),
        };
        match index {
            // the same song again: the phone only sent the list anew
            Some(i) if before == self.ids.get(i).cloned().zip(Some(i)) && self.status != Status::Stopped => {
                self.index = Some(i);
                Change::Same
            }
            Some(i) => {
                // a phone that connects while its own music is paused
                let paused = text(p, "playbackState").is_some_and(|s| s == "PAUSED");
                self.start(i, number(p, "currentTime").unwrap_or(0.0), paused);
                Change::Start { paused }
            }
            None => {
                self.stop();
                Change::Stop
            }
        }
    }

    /// The list changed around the current song, which plays on when it is still there.
    pub fn update_playlist(&mut self, p: &Value) -> Change {
        let (current, old) = (self.current().map(str::to_string), self.index);
        self.take_list(p);
        self.index = current.and_then(|id| find(&self.ids, &id, old));
        if self.index.is_none() {
            self.stop();
            return Change::Stop;
        }
        Change::Same
    }

    fn progress(&self) -> Vec<(&'static str, String)> {
        let duration = self.duration;
        vec![
            ("state", (self.status as u8).to_string()),
            ("currentTime", format!("{:.3}", self.position())),
            ("duration", duration.to_string()),
            ("loadedTime", duration.to_string()),
            ("seekableStartTime", "0".into()),
            ("seekableEndTime", duration.to_string()),
            ("cpn", self.cpn.clone()),
        ]
    }

    pub fn now_playing(&self) -> Outgoing {
        let mut fields = Vec::new();
        if let (Some(id), Some(index)) = (self.current(), self.index) {
            fields = self.progress();
            fields.push(("videoId", id.to_string()));
            fields.push(("currentIndex", index.to_string()));
            for (key, value) in [("listId", &self.list_id), ("ctt", &self.ctt), ("params", &self.params)] {
                fields.extend(value.clone().map(|v| (key, v)));
            }
        }
        Outgoing { name: "nowPlaying", fields }
    }

    pub fn state_change(&self) -> Outgoing {
        Outgoing { name: "onStateChange", fields: self.progress() }
    }

    pub fn neighbours(&self) -> Outgoing {
        let previous = self.index.is_some_and(|i| i > 0);
        let next = self.index.is_some_and(|i| i + 1 < self.ids.len());
        Outgoing {
            name: "onHasPreviousNextChanged",
            fields: vec![("hasPrevious", previous.to_string()), ("hasNext", next.to_string())],
        }
    }

    pub fn volume_changed(&self) -> Outgoing {
        Outgoing {
            name: "onVolumeChanged",
            fields: vec![("volume", self.volume.to_string()), ("muted", self.muted.to_string())],
        }
    }
}

/// Where `id` is in the list; when it is there more than once, the one closest to `near`.
fn find(ids: &[String], id: &str, near: Option<usize>) -> Option<usize> {
    let near = near.unwrap_or(0);
    (0..ids.len()).filter(|i| ids[*i] == id).min_by_key(|i| i.abs_diff(near))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn playing(ids: &str, id: &str, index: &str) -> Player {
        let mut p = Player::default();
        let list = json!({"listId": "L", "videoIds": ids, "videoId": id, "currentIndex": index, "currentTime": "12"});
        assert_eq!(p.set_playlist(&list), Change::Start { paused: false });
        assert_eq!(p.status, Status::Loading);
        assert!(p.observe(Status::Playing, 12.0, 100.0));
        p
    }

    #[test]
    fn starts_at_the_given_song_and_time() {
        let p = playing("a,b,c", "b", "1");
        assert_eq!((p.current(), p.index), (Some("b"), Some(1)));
        assert!(p.position() >= 12.0 && p.position() < 13.0);
        // an index that does not fit the id: the id wins
        assert_eq!(playing("a,b,c", "c", "0").index, Some(2));
        assert_eq!(playing("", "x", "0").current(), Some("x"));
    }

    #[test]
    fn the_same_song_is_not_started_again() {
        let mut p = playing("a,b", "a", "0");
        p.pause();
        // what the website really sends: the same song once more, without a time
        let again = json!({"listId": "L", "videoIds": "a,b,c", "videoId": "a", "currentIndex": "0"});
        assert_eq!(p.set_playlist(&again), Change::Same);
        assert_eq!((p.status, p.ids.len()), (Status::Paused, 3));
        assert!(p.position() >= 12.0);
    }

    #[test]
    fn a_paused_phone_hands_over_paused() {
        let mut p = Player::default();
        let list = json!({"videoId": "a", "currentTime": "174", "playbackState": "PAUSED"});
        assert_eq!(p.set_playlist(&list), Change::Start { paused: true });
        assert_eq!((p.status, p.position()), (Status::Paused, 174.0));
    }

    #[test]
    fn updates_keep_the_current_song() {
        let mut p = playing("a,b,a,c", "a", "2");
        assert_eq!(p.update_playlist(&json!({"listId": "L", "videoIds": "a,x,b,a,c"})), Change::Same);
        assert_eq!((p.index, p.status), (Some(3), Status::Playing));
        assert_eq!(p.update_playlist(&json!({"listId": "L", "videoIds": "x,b"})), Change::Stop);
        assert_eq!((p.index, p.status), (None, Status::Stopped));
        assert!(p.now_playing().fields.is_empty());
    }

    #[test]
    fn only_news_is_reported() {
        let mut p = playing("a", "a", "0");
        assert!(!p.observe(Status::Playing, 13.0, 100.0));
        assert!(p.observe(Status::Playing, 40.0, 100.0));
        assert!(p.observe(Status::Paused, 40.0, 100.0));
        assert_eq!(p.seek(&json!({"newTime": "60"})), Some(60.0));
        assert_eq!((p.position(), p.status), (60.0, Status::Paused));
        assert_eq!(p.seek(&json!({"newTime": "999"})), Some(99.0));
        assert_eq!(p.seek(&json!({"newTime": "junk"})), None);
    }

    #[test]
    fn volume_buttons_add_up_and_sliders_do_not() {
        let mut p = Player { volume: 30, max_volume: 60, ..Player::default() };
        for _ in 0..3 {
            assert!(p.set_volume(&json!({"delta": "-3", "volume": "27"})));
        }
        assert_eq!(p.volume, 21);
        p.set_volume(&json!({"delta": "-40", "volume": "0"}));
        assert_eq!(p.volume, 0);
        assert!(!p.set_volume(&json!({"delta": "4", "muted": "false", "volume": "26"})));
        assert_eq!((p.volume, p.muted), (26, false));
        // the maximum holds for both
        assert!(!p.set_volume(&json!({"volume": "85"})));
        assert_eq!(p.volume, 60);
        p.set_volume(&json!({"delta": "12", "volume": "72"}));
        assert_eq!(p.volume, 60);
        p.set_volume(&json!({"volume": "junk"}));
        assert_eq!(p.volume, 60);
    }
}
