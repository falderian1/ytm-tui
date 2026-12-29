# ytm-tui

Terminal fork of Aeri (ytm-rs 0.5.0) reusing the upstream playback backend and
YouTube Music client with a ratatui/crossterm frontend.

## Run

```bash
cargo run
```

Shares the GUI app's data dir (`~/.local/share/ytm-rs`), so an existing Aeri
sign-in works. Override with `YTM_DATA_DIR=/path cargo run ...`.

If not signed in, press `:` and enter `cookie <full youtube cookie header>`,
or sign in once with the GUI app.

## Keys

- `1`-`5`, `Tab`/`Shift+Tab` — Player, Home, Search, Library, Queue
- `/` — search; `:` — command (`cookie <header>`, `logout`, `home`, `library`, `q`)
- `j`/`k`, arrows, `PgUp`/`PgDn`, `g`/`G` — move selection
- `Enter` — play selected track/group or open card (album/playlist/artist)
- `P` — play all tracks in current album/playlist
- `Space` — pause/resume; `n`/`p` — next/prev; `R` — repeat off/all/one
- `s` — shuffle on/off; `v` — switch visualizer/lyrics in Player
- `Left`/`Right` — seek ±5s; `+`/`-` — volume
- `Esc` — back; `r` — reload; `q` — quit

Player view shows the current track, progress, visualizer (or synced lyrics),
transport/volume/mode controls, and a queue window with up to 5 previous and
5 next tracks.

Logs go to `<data dir>/ytm-tui.log`.
