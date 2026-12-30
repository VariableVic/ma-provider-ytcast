# YouTube Music Cast for Music Assistant

Cast from the YouTube Music app to any player of [Music Assistant](https://music-assistant.io).
Your players show up behind the cast button of the app, as if they were cast devices. The phone is
the remote; Music Assistant plays the songs itself, from its own YouTube Music source.

- Pick players with a checkbox in the settings of each player, as for Spotify Connect.
- Play, pause, seek, next, previous, the list of upcoming songs, and the volume (slider and
  volume buttons), with a maximum volume you set.
- Casting halfway a song goes on from there.
- Disconnecting in the app stops the music. A phone that drops off the network does not.
- When something else starts on the player, the plugin lets go of it.
- Texts in English and Dutch.

**Status: early.** It works in one home so far. It uses the unofficial protocol between the
YouTube apps and TVs, which Google can change at any time. This project is not affiliated with or
endorsed by Google or YouTube.

## What you need

- Music Assistant 2.11 with the **YouTube Music** source set up. This plugin has no access to
  YouTube Music of its own.
- A server on the same network as the phone, with host networking (as Music Assistant asks for
  anyway). It uses UDP port 1900 and one TCP port per player, from 8840.
- Linux on x86_64 or ARM64 (such as a Raspberry Pi 4 or 5 with a 64-bit system).

Only the YouTube Music app is supported, not the YouTube app.

## Install

It is in the [community catalog](https://github.com/music-assistant/community-catalog) of Music
Assistant:

1. In the settings of Music Assistant, open the Marketplace and turn on the community catalog (you
   need to be an administrator).
2. Install **YouTube Music Cast** and add it.
3. Turn on **Enable YouTube Music Cast on this player** in the settings of each player you want in
   the cast list.

Music Assistant gets the program itself from [PyPI](https://pypi.org/project/ytcast/), and offers
new versions as updates.

A player that does not show up: close the YouTube Music app completely and open it again.

## How it works

`rust/` is the program that does the work: it answers the search of the phone (SSDP and DIAL),
keeps the connection with YouTube (the "lounge") during a session, and keeps the list of the phone
and the queue of Music Assistant in step. `ytcast/` is the plugin that runs it and passes messages
over stdin and stdout, limited to the players you chose and a fixed list of commands. The program
opens no connection to Music Assistant and needs no token.

- `dial.rs`, `ssdp.rs`: how a phone finds a player
- `lounge.rs`: YouTube's side of the connection; `target.rs`: one player's session with the phones
- `deck.rs`: plays the phone's list on Music Assistant and keeps both in step; `queue.rs`: which
  queue item is which song; `player.rs`: what the phones see
- `ma.rs`: the messages with Music Assistant

It sends YouTube the names of the players you chose and what they play, as a TV does.

## Develop

`cargo test` in `rust/` runs against a pretend Music Assistant (`examples/fake_ma.rs`). For the
whole chain in a real Music Assistant, with demo players, a pretend phone and YouTube's servers, but
without sound or an account:

```sh
cd rust && cargo build --release && cd ..
mkdir -p ytcast/bin && cp rust/target/release/ytcast ytcast/bin/ytcast-linux-$(uname -m)
sh tests/in-music-assistant.sh
```

To run a version of your own, mount the folder `ytcast` in the container as `providers/ytcast` of the
package (`/app/venv/lib/python3.14/site-packages/music_assistant`; the Python version differs per
Music Assistant version). A program in `ytcast/bin` (`ytcast-linux-x86_64` or
`ytcast-linux-aarch64`, executable) goes before the one from PyPI.

A release: set the same version in `rust/Cargo.toml` and in the requirement in
`ytcast/manifest.json`, commit, and push the tag (`v` and the version) before `main`: the checks on
`main` need the package on PyPI. The build makes a pre-release; write its notes and make it a normal
release, then the catalog picks it up.

## Thanks

What [yt-cast-receiver](https://github.com/patrickkfkan/yt-cast-receiver) and
[vibecast](https://github.com/emilsvennesson/vibecast) worked out about the lounge protocol made this
possible.

## Licence

Apache-2.0
