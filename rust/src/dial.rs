//! DIAL: the small HTTP server behind an SSDP announcement. The phone reads the player's name
//! and then "starts YouTube" on it, handing over a pairing code for the lounge.

use std::net::SocketAddrV4;
use std::sync::Arc;

use axum::Router;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::{Next, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};

use crate::target::Target;

#[derive(Clone)]
struct Dial {
    addr: SocketAddrV4,
    target: Arc<Target>,
}

pub fn location(addr: SocketAddrV4) -> String {
    format!("http://{addr}/device.xml")
}

pub fn router(addr: SocketAddrV4, target: Arc<Target>) -> Router {
    let state = Dial { addr, target };
    Router::new()
        .route("/device.xml", get(device))
        .route("/apps", get(|| async { StatusCode::NO_CONTENT }))
        .route("/apps/YouTube", get(app).post(launch))
        .route("/apps/YouTube/dial_data", post(|| async { StatusCode::NOT_IMPLEMENTED }))
        // stopping goes through the lounge
        .route("/apps/YouTube/run", axum::routing::delete(|| async { StatusCode::METHOD_NOT_ALLOWED }))
        .layer(DefaultBodyLimit::max(4096))
        .layer(from_fn_with_state(state.clone(), guard))
        .with_state(state)
}

/// Websites may not start anything here: no web origin (DIAL asks for this), and the address
/// must be ours, which stops DNS rebinding.
async fn guard(State(d): State<Dial>, req: Request, next: Next) -> Response {
    tracing::debug!("{}: {} {}", d.target.name, req.method(), req.uri());
    if !allowed(req.headers(), &d.addr.to_string()) {
        return StatusCode::FORBIDDEN.into_response();
    }
    next.run(req).await
}

fn allowed(headers: &HeaderMap, addr: &str) -> bool {
    let text = |h| headers.get(h).and_then(|v: &HeaderValue| v.to_str().ok());
    let origin = text(header::ORIGIN).unwrap_or("").to_ascii_lowercase();
    text(header::HOST) == Some(addr) && !["http:", "https:", "file:"].iter().any(|p| origin.starts_with(p))
}

fn xml(body: String) -> Response {
    ([(header::CONTENT_TYPE, "text/xml; charset=utf-8")], body).into_response()
}

async fn device(State(d): State<Dial>) -> Response {
    let mut r = xml(device_xml(&d.target.name, &d.target.uuid));
    if let Ok(v) = HeaderValue::from_str(&format!("http://{}/apps", d.addr)) {
        r.headers_mut().insert("application-url", v);
    }
    r
}

async fn app(State(d): State<Dial>) -> Response {
    xml(app_xml(d.target.running().await))
}

async fn launch(State(d): State<Dial>, body: String) -> Response {
    let (mut code, mut music) = (None, false);
    let mut seen = Vec::new();
    for (k, v) in url::form_urlencoded::parse(body.as_bytes()) {
        match &*k {
            "pairingCode" => code = Some(v.into_owned()).filter(|c| !c.is_empty()),
            // since December 2026 YouTube Music sends theme=cl with topic=music
            "theme" | "topic" => {
                music |= (k == "theme" && v == "m") || (k == "topic" && v == "music");
                seen.push(format!("{k}={v}"));
            }
            _ => seen.push(k.into_owned()),
        }
    }
    tracing::info!("{}: start from a phone ({})", d.target.name, seen.join(", "));
    let Some(code) = code else { return StatusCode::BAD_REQUEST.into_response() };
    if !music {
        tracing::warn!("{}: not YouTube Music, refused", d.target.name);
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    match d.target.clone().launch(code).await {
        Ok(()) => {
            (StatusCode::CREATED, [(header::LOCATION, format!("http://{}/apps/YouTube/run", d.addr))]).into_response()
        }
        Err(e) => {
            tracing::error!("{}: could not connect the phone: {e:#}", d.target.name);
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

fn escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

fn device_xml(name: &str, uuid: &str) -> String {
    let name = escape(name);
    format!(
        r#"<?xml version="1.0"?>
<root xmlns="urn:schemas-upnp-org:device-1-0">
  <specVersion><major>1</major><minor>0</minor></specVersion>
  <device>
    <deviceType>urn:dial-multiscreen-org:device:dial:1</deviceType>
    <friendlyName>{name}</friendlyName>
    <manufacturer>ytcast</manufacturer>
    <modelName>Music Assistant</modelName>
    <UDN>uuid:{uuid}</UDN>
    <serviceList>
      <service>
        <serviceType>urn:dial-multiscreen-org:service:dial:1</serviceType>
        <serviceId>urn:dial-multiscreen-org:serviceId:dial</serviceId>
        <controlURL>/none</controlURL>
        <eventSubURL>/none</eventSubURL>
        <SCPDURL>/none</SCPDURL>
      </service>
    </serviceList>
  </device>
</root>
"#
    )
}

fn app_xml(running: bool) -> String {
    let (state, link) = if running { ("running", "\n  <link rel=\"run\" href=\"run\"/>") } else { ("stopped", "") };
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<service xmlns="urn:dial-multiscreen-org:schemas:dial" dialVer="1.7">
  <name>YouTube</name>
  <options allowStop="false"/>
  <state>{state}</state>{link}
</service>
"#
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_escaped() {
        assert!(
            device_xml("Eten & <drinken>", "u").contains("<friendlyName>Eten &amp; &lt;drinken&gt;</friendlyName>")
        );
    }

    #[test]
    fn app_state() {
        assert!(app_xml(false).contains("<state>stopped</state>") && !app_xml(false).contains("<link"));
        assert!(app_xml(true).contains("<state>running</state>") && app_xml(true).contains("href=\"run\""));
    }

    #[test]
    fn websites_are_refused() {
        let h = |host: &str, origin: Option<&str>| {
            let mut m = HeaderMap::new();
            m.insert(header::HOST, host.parse().unwrap());
            if let Some(o) = origin {
                m.insert(header::ORIGIN, o.parse().unwrap());
            }
            allowed(&m, "10.0.0.2:8840")
        };
        assert!(h("10.0.0.2:8840", None));
        assert!(h("10.0.0.2:8840", Some("package:com.google.android.apps.youtube.music")));
        assert!(!h("10.0.0.2:8840", Some("https://evil.example")));
        assert!(!h("evil.example:8840", None));
    }
}
