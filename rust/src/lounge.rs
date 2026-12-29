//! The YouTube lounge, screen side: YouTube's own message channel between a phone and a TV.
//! The phone finds us over DIAL and hands us a pairing code; everything after that (play, pause,
//! queue, our status) goes through youtube.com.
//!
//! Since December 2026 a screen needs a secret (`screenIdSecret`) in every bind and pairing
//! request, otherwise YouTube answers 403. An old secret is ignored without an error, so a
//! screen is replaced after `SCREEN_MAX_AGE`.
//!
//! Protocol facts from yt-cast-receiver and vibecast (both MIT).

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::Url;
use url::form_urlencoded::Serializer;

const BASE: &str = "https://www.youtube.com/api/lounge";
const SCREEN_MAX_AGE: Duration = Duration::from_secs(7 * 24 * 3600);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
const POLL_TIMEOUT: Duration = Duration::from_secs(90);
/// YouTube Music. The plain YouTube app uses `cl`.
const THEME: &str = "m";
const APP: &str = "ytcast";

/// How YouTube knows one of our players. Never log the secret.
#[derive(Clone, Serialize, Deserialize)]
pub struct Screen {
    id: String,
    secret: String,
    device_id: String,
    created: u64,
}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

impl Screen {
    fn fresh(&self) -> bool {
        now().saturating_sub(self.created) < SCREEN_MAX_AGE.as_secs()
    }

    fn load(path: &Path) -> Option<Screen> {
        serde_json::from_slice(&std::fs::read(path).ok()?).ok()
    }

    async fn generate(http: &reqwest::Client) -> Result<Screen> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Reply {
            screen_id: String,
            screen_id_secret: String,
        }
        let url = format!("{BASE}/pairing/generate_screen_id?enable_screen_id_secret_generation=true");
        let body = send(http.get(url).timeout(REQUEST_TIMEOUT)).await.context("generate_screen_id")?;
        let r: Reply = serde_json::from_str(&body).context("generate_screen_id: no id with a secret")?;
        Ok(Screen {
            id: r.screen_id,
            secret: r.screen_id_secret,
            device_id: uuid::Uuid::new_v4().to_string(),
            created: now(),
        })
    }
}

/// One message in either direction; `payload` is null when there is none.
#[derive(Debug, Clone, PartialEq)]
pub struct Incoming {
    pub aid: u64,
    pub name: String,
    pub payload: Value,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Outgoing {
    pub name: &'static str,
    pub fields: Vec<(&'static str, String)>,
}

/// One bound session. Posts are sent one by one by the owner; `Poller` listens next to it.
pub struct Session {
    http: reqwest::Client,
    screen: Screen,
    screen_name: String,
    bound: Bound,
    rid: u64,
    ofs: usize,
}

#[derive(Clone)]
struct Bound {
    url: Url,
    sid: String,
    gsession: String,
    aid: Arc<AtomicU64>,
}

impl Bound {
    fn url(&self, rid: &str) -> Url {
        let mut url = self.url.clone();
        url.query_pairs_mut()
            .append_pair("SID", &self.sid)
            .append_pair("gsessionid", &self.gsession)
            .append_pair("RID", rid)
            .append_pair("AID", &self.aid.load(Ordering::Relaxed).to_string())
            .append_pair("zx", &nonce());
        url
    }
}

pub fn nonce() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..16].to_string()
}

async fn send(req: reqwest::RequestBuilder) -> Result<String> {
    // without_url: the query holds the token and the secret
    let resp = req.send().await.map_err(reqwest::Error::without_url)?;
    let status = resp.status();
    let body = resp.text().await.map_err(reqwest::Error::without_url)?;
    if !status.is_success() {
        let title = body.split("<TITLE>").nth(1).and_then(|t| t.split("</TITLE>").next()).unwrap_or("");
        bail!("YouTube answered {status} {title}");
    }
    Ok(body)
}

fn form(req: reqwest::RequestBuilder, body: String) -> reqwest::RequestBuilder {
    req.header("Content-Type", "application/x-www-form-urlencoded").body(body).timeout(REQUEST_TIMEOUT)
}

impl Session {
    /// Take the stored screen (or a new one), get a token and bind. Also returns the messages
    /// YouTube puts in the bind reply; it never repeats those.
    pub async fn open(http: &reqwest::Client, name: &str, store: &Path) -> Result<(Session, Vec<Incoming>)> {
        if let Some(screen) = Screen::load(store).filter(Screen::fresh) {
            match Self::bind(http, name, screen).await {
                Ok(s) => return Ok(s),
                Err(e) => tracing::warn!("{name}: stored screen not accepted, making a new one: {e:#}"),
            }
        }
        let screen = Screen::generate(http).await?;
        let opened = Self::bind(http, name, screen.clone()).await?;
        write_private(store, &serde_json::to_vec(&screen)?).with_context(|| format!("write {}", store.display()))?;
        Ok(opened)
    }

    /// Bind again after a lost connection: same screen, so the phone stays in the session.
    pub async fn rebind(&mut self) -> Result<Vec<Incoming>> {
        let (session, messages) = Self::bind(&self.http, &self.screen_name, self.screen.clone()).await?;
        *self = session;
        Ok(messages)
    }

    async fn bind(http: &reqwest::Client, name: &str, screen: Screen) -> Result<(Session, Vec<Incoming>)> {
        let body = Serializer::new(String::new()).append_pair("screen_ids", &screen.id).finish();
        let reply = send(form(http.post(format!("{BASE}/pairing/get_lounge_token_batch")), body))
            .await
            .context("get_lounge_token_batch")?;
        let reply: Value = serde_json::from_str(&reply).context("get_lounge_token_batch")?;
        let token = reply["screens"][0]["loungeToken"].as_str().context("no lounge token in the reply")?;

        let info = serde_json::json!({
            "brand": "Generic", "model": "SmartTV", "year": 0, "os": "Linux", "osVersion": "", "chipset": "",
            "clientName": "TVHTML5", "dialAdditionalDataSupportLevel": "unsupported",
            "mdxDialServerType": "MDX_DIAL_SERVER_TYPE_UNKNOWN"
        });
        let mut url = Url::parse(&format!("{BASE}/bc/bind"))?;
        url.query_pairs_mut().extend_pairs([
            ("device", "LOUNGE_SCREEN"),
            ("id", &screen.device_id),
            ("obfuscatedGaiaId", ""),
            ("name", name),
            ("app", APP),
            ("theme", THEME),
            ("capabilities", "dsp,mic,dpa,ntb"),
            ("cst", "m"),
            ("mdxVersion", "2"),
            ("loungeIdToken", token),
            ("screenIdSecret", &screen.secret),
            ("enforce_screen_id_secret_validation", "true"),
            ("deviceInfo", &info.to_string()),
            ("VER", "8"),
            ("v", "2"),
            ("t", "1"),
        ]);
        let rid = 41_000;
        let mut first = url.clone();
        first.query_pairs_mut().extend_pairs([("RID", rid.to_string().as_str()), ("CVER", "1"), ("zx", &nonce())]);
        let reply = send(form(http.post(first), "count=0".into())).await.context("bind")?;
        let mut messages = parse(&reply)?;
        let take = |name: &str| {
            messages.iter().find(|m| m.name == name).and_then(|m| match &m.payload {
                Value::Array(a) => a.first()?.as_str().map(str::to_string),
                v => v.as_str().map(str::to_string),
            })
        };
        let sid = take("c").context("bind reply without SID")?;
        let gsession = take("S").context("bind reply without gsessionid")?;
        let aid = messages.iter().map(|m| m.aid).max().unwrap_or(0);
        messages.retain(|m| m.name != "c" && m.name != "S");
        let bound = Bound { url, sid, gsession, aid: Arc::new(AtomicU64::new(aid)) };
        Ok((Session { http: http.clone(), screen, screen_name: name.into(), bound, rid, ofs: 0 }, messages))
    }

    /// Tie the phone that launched us over DIAL to this screen.
    pub async fn register_pairing_code(&self, code: &str) -> Result<()> {
        let body = Serializer::new(String::new())
            .extend_pairs([
                ("access_type", "permanent"),
                ("app", APP),
                ("pairing_code", code),
                ("screen_id", &self.screen.id),
                ("screen_name", &self.screen_name),
                ("device_id", &self.screen.device_id),
                ("screenIdSecret", &self.screen.secret),
                ("enforce_screen_id_secret_validation", "true"),
            ])
            .finish();
        send(form(self.http.post(format!("{BASE}/pairing/register_pairing_code")), body))
            .await
            .context("register_pairing_code")?;
        Ok(())
    }

    pub async fn post(&mut self, batch: &[Outgoing]) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        self.rid += 1;
        let body = encode(batch, self.ofs);
        self.ofs += batch.len();
        send(form(self.http.post(self.bound.url(&self.rid.to_string())), body)).await.context("post")?;
        Ok(())
    }

    pub fn poller(&self) -> Poller {
        Poller { http: self.http.clone(), bound: self.bound.clone() }
    }
}

/// The listening half of a session: one long request after the other.
pub struct Poller {
    http: reqwest::Client,
    bound: Bound,
}

impl Poller {
    /// The next messages; an empty list when nothing happened for a while.
    pub async fn next(&self) -> Result<Vec<Incoming>> {
        let mut url = self.bound.url("rpc");
        // CI=1: the reply ends after each batch instead of staying open
        url.query_pairs_mut().append_pair("CI", "1").append_pair("TYPE", "xmlhttp");
        let resp = self.http.get(url).timeout(POLL_TIMEOUT);
        let body = match send(resp).await {
            Err(e) if e.downcast_ref::<reqwest::Error>().is_some_and(reqwest::Error::is_timeout) => {
                return Ok(Vec::new());
            }
            r => r.context("poll")?,
        };
        let seen = self.bound.aid.load(Ordering::Relaxed);
        let messages: Vec<_> = parse(&body)?.into_iter().filter(|m| m.aid > seen).collect();
        if let Some(aid) = messages.iter().map(|m| m.aid).max() {
            self.bound.aid.store(aid, Ordering::Relaxed);
        }
        Ok(messages)
    }
}

/// `<length>\n<json>` repeated. A length is JSON too, so the body is read as a row of JSON
/// values and the lengths are skipped; whether they count bytes or characters does not matter.
fn parse(body: &str) -> Result<Vec<Incoming>> {
    let mut out = Vec::new();
    for value in serde_json::Deserializer::from_str(body).into_iter::<Value>() {
        let Value::Array(entries) = value.context("unreadable lounge reply")? else { continue };
        for entry in entries {
            // [aid, [name, payload...]]
            let (Some(aid), Some(message)) = (entry[0].as_u64(), entry[1].as_array()) else { continue };
            let Some(name) = message.first().and_then(Value::as_str) else { continue };
            let payload = match &message[1..] {
                [] => Value::Null,
                [one] => one.clone(),
                many => Value::Array(many.to_vec()),
            };
            out.push(Incoming { aid, name: name.to_string(), payload });
        }
    }
    Ok(out)
}

fn encode(batch: &[Outgoing], ofs: usize) -> String {
    let mut form = Serializer::new(String::new());
    form.append_pair("count", &batch.len().to_string()).append_pair("ofs", &ofs.to_string());
    for (i, message) in batch.iter().enumerate() {
        form.append_pair(&format!("req{i}__sc"), message.name);
        for (key, value) in &message.fields {
            form.append_pair(&format!("req{i}_{key}"), value);
        }
    }
    form.finish()
}

/// Write a file only its owner can read, whole or not at all.
pub fn write_private(path: &Path, data: &[u8]) -> Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let tmp = path.with_extension("tmp");
    let mut f = std::fs::OpenOptions::new().write(true).create(true).truncate(true).mode(0o600).open(&tmp)?;
    f.write_all(data)?;
    f.sync_all()?;
    std::fs::rename(tmp, path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_frames_whatever_the_length_counts() {
        // brackets and non-ASCII in a title, a wrong length, a message without a payload
        let body = "7\n[[4,[\"setPlaylist\",{\"title\":\"a]] é 🎵 [x\"}]],[5,[\"pause\"]]]\n14\n[[6,[\"noop\"]]]\n";
        let m = parse(body).unwrap();
        assert_eq!(
            m.iter().map(|m| (m.aid, m.name.as_str())).collect::<Vec<_>>(),
            [(4, "setPlaylist"), (5, "pause"), (6, "noop")]
        );
        assert_eq!(m[0].payload["title"], "a]] é 🎵 [x");
        assert_eq!(m[1].payload, Value::Null);
    }

    #[test]
    fn bind_reply_and_errors() {
        let m = parse("50\n[[0,[\"c\",\"SID\",\"\",8]],[1,[\"S\",\"gs\"]]]").unwrap();
        assert_eq!(m[0].payload[0], "SID");
        assert_eq!(m[1].payload, "gs");
        assert!(parse("12\n[[1,[\"cut").is_err());
        assert!(parse("").unwrap().is_empty());
    }

    #[test]
    fn encodes_a_batch() {
        let b = [
            Outgoing { name: "nowPlaying", fields: vec![] },
            Outgoing { name: "x", fields: vec![("a", "1&2".into())] },
        ];
        assert_eq!(encode(&b, 3), "count=2&ofs=3&req0__sc=nowPlaying&req1__sc=x&req1_a=1%262");
    }
}
