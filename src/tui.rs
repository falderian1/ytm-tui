//! Terminal frontend for the ytm-rs backend.

use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crossbeam_channel::Receiver;
use crossterm::event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use ratatui::DefaultTerminal;
use ratatui::Frame;
use ratatui::layout::{Alignment, Constraint, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Clear, Gauge, List, ListItem, ListState, Paragraph, Wrap};

use crate::audio::{AudioCmd, AudioEvent, AudioHandle};
use crate::backend::{ArtistPage, Backend, Collection, Library, Req, Resp, SearchResults};
use crate::lyrics::{LyricsSet, Sync};
use crate::model::{Card, ShelfKind, Target, Track};
use crate::ytm::HomePage;

#[derive(Clone, Copy, PartialEq, Eq)]
enum View {
    Player,
    Home,
    Search,
    Library,
    Collection,
    Artist,
    Queue,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Repeat {
    Off,
    All,
    One,
}

#[derive(Clone)]
enum Row {
    Header(String),
    Track {
        track: Track,
        group: usize,
        pos: usize,
    },
    Card {
        card: Card,
    },
}

#[derive(Default)]
struct ListView {
    rows: Vec<Row>,
    groups: Vec<Vec<Track>>,
    sel: usize,
}

impl ListView {
    fn reset(&mut self) {
        self.rows.clear();
        self.groups.clear();
        self.sel = 0;
    }

    fn header(&mut self, s: impl Into<String>) {
        self.rows.push(Row::Header(s.into()));
    }

    fn tracks(&mut self, label: &str, tracks: Vec<Track>) {
        if tracks.is_empty() {
            return;
        }
        self.header(label);
        let group = self.groups.len();
        self.groups.push(tracks.clone());
        for (pos, track) in tracks.into_iter().enumerate() {
            self.rows.push(Row::Track { track, group, pos });
        }
    }

    fn cards(&mut self, label: &str, cards: Vec<Card>) {
        if cards.is_empty() {
            return;
        }
        self.header(label);
        for card in cards {
            self.rows.push(Row::Card { card });
        }
    }

    fn selectable(row: &Row) -> bool {
        !matches!(row, Row::Header(_))
    }

    fn finish(&mut self) {
        self.sel = self.rows.iter().position(Self::selectable).unwrap_or(0);
    }

    fn move_sel(&mut self, delta: isize) {
        if self.rows.is_empty() {
            return;
        }
        let mut i = self.sel as isize;
        loop {
            i += delta;
            if i < 0 || i as usize >= self.rows.len() {
                return;
            }
            if Self::selectable(&self.rows[i as usize]) {
                self.sel = i as usize;
                return;
            }
        }
    }

    fn edge(&mut self, bottom: bool) {
        let found = if bottom {
            self.rows.iter().rposition(Self::selectable)
        } else {
            self.rows.iter().position(Self::selectable)
        };
        if let Some(i) = found {
            self.sel = i;
        }
    }

    fn selected(&self) -> Option<&Row> {
        self.rows.get(self.sel)
    }
}

enum Prompt {
    None,
    Search(String),
    Command(String),
    /// Ctrl+P: every action, filtered as you type.
    Palette {
        query: String,
        sel: usize,
    },
    /// F1: the keybinds.
    Help,
}

/// One entry of the command palette (and of the `:` prompt, where it has one).
#[derive(Clone, Copy, PartialEq, Eq)]
enum CmdId {
    Search,
    PlayPause,
    Next,
    Prev,
    SeekBack,
    SeekForward,
    VolumeUp,
    VolumeDown,
    Shuffle,
    Repeat,
    Stage,
    PlayCollection,
    Reload,
    ViewPlayer,
    ViewHome,
    ViewLibrary,
    ViewQueue,
    SignIn,
    SignOut,
    Help,
    Quit,
}

const COMMANDS: &[CmdId] = &[
    CmdId::Search,
    CmdId::PlayPause,
    CmdId::Next,
    CmdId::Prev,
    CmdId::SeekBack,
    CmdId::SeekForward,
    CmdId::VolumeUp,
    CmdId::VolumeDown,
    CmdId::Shuffle,
    CmdId::Repeat,
    CmdId::Stage,
    CmdId::PlayCollection,
    CmdId::Reload,
    CmdId::ViewPlayer,
    CmdId::ViewHome,
    CmdId::ViewLibrary,
    CmdId::ViewQueue,
    CmdId::SignIn,
    CmdId::SignOut,
    CmdId::Help,
    CmdId::Quit,
];

impl CmdId {
    fn label(self) -> &'static str {
        match self {
            CmdId::Search => "Search…",
            CmdId::PlayPause => "Play / pause",
            CmdId::Next => "Next track",
            CmdId::Prev => "Previous track",
            CmdId::SeekBack => "Seek back 5s",
            CmdId::SeekForward => "Seek forward 5s",
            CmdId::VolumeUp => "Volume up",
            CmdId::VolumeDown => "Volume down",
            CmdId::Shuffle => "Toggle shuffle",
            CmdId::Repeat => "Cycle repeat (off · all · one)",
            CmdId::Stage => "Player stage: lyrics / visualizer",
            CmdId::PlayCollection => "Play the open collection",
            CmdId::Reload => "Reload this view",
            CmdId::ViewPlayer => "Go to Player",
            CmdId::ViewHome => "Go to Home",
            CmdId::ViewLibrary => "Go to Library",
            CmdId::ViewQueue => "Go to Queue",
            CmdId::SignIn => "Sign in with cookies",
            CmdId::SignOut => "Sign out",
            CmdId::Help => "Help: keys and commands",
            CmdId::Quit => "Quit",
        }
    }

    /// The key that does the same, or the `:` command that takes arguments.
    fn hint(self) -> &'static str {
        match self {
            CmdId::Search => "/",
            CmdId::PlayPause => "Space",
            CmdId::Next => "n",
            CmdId::Prev => "p",
            CmdId::SeekBack => "←",
            CmdId::SeekForward => "→",
            CmdId::VolumeUp => "+",
            CmdId::VolumeDown => "-",
            CmdId::Shuffle => "s",
            CmdId::Repeat => "R",
            CmdId::Stage => "v",
            CmdId::PlayCollection => "P",
            CmdId::Reload => "r",
            CmdId::ViewPlayer => "1",
            CmdId::ViewHome => "2",
            CmdId::ViewLibrary => "4",
            CmdId::ViewQueue => "5",
            CmdId::SignIn => ":cookie <header>",
            CmdId::SignOut => ":logout",
            CmdId::Help => "F1 · ?",
            CmdId::Quit => "q",
        }
    }
}

/// The commands whose label or hint matches what was typed, in table order.
fn palette_matches(query: &str) -> Vec<CmdId> {
    let q = query.trim().to_lowercase();
    COMMANDS
        .iter()
        .copied()
        .filter(|c| {
            q.is_empty()
                || c.label().to_lowercase().contains(&q)
                || c.hint().to_lowercase().contains(&q)
        })
        .collect()
}

struct App {
    backend: Backend,
    audio: AudioHandle,
    resp_rx: Receiver<Resp>,
    audio_rx: Receiver<AudioEvent>,
    view: View,
    back: Vec<View>,
    home: Option<HomePage>,
    home_list: ListView,
    search: Option<SearchResults>,
    search_query: String,
    search_list: ListView,
    library: Option<Library>,
    library_list: ListView,
    collection: Option<Collection>,
    coll_id: Option<String>,
    coll_is_album: Option<bool>,
    coll_load: u64,
    coll_loading: bool,
    coll_list: ListView,
    artist: Option<ArtistPage>,
    artist_id: Option<String>,
    artist_list: ListView,
    queue: Vec<Track>,
    queue_index: Option<usize>,
    /// Where the Player view's queue card cursor is, when the listener moved it (`j`/`k`).
    queue_cursor: Option<usize>,
    queue_list: ListView,
    current: Option<Track>,
    generation: u64,
    buffering: bool,
    retries: u8,
    repeat: Repeat,
    shuffle: bool,
    stage_lyrics: bool,
    spectrum_on: bool,
    lyrics: Option<LyricsSet>,
    lyrics_for: Option<String>,
    prompt: Prompt,
    status: String,
    account_name: Option<String>,
    logged_in: bool,
    quit: bool,
}

pub fn run(
    backend: Backend,
    audio: AudioHandle,
    resp_rx: Receiver<Resp>,
    audio_rx: Receiver<AudioEvent>,
) -> anyhow::Result<()> {
    let logged_in = backend.is_logged_in();
    let mut app = App {
        backend,
        audio,
        resp_rx,
        audio_rx,
        view: View::Home,
        back: Vec::new(),
        home: None,
        home_list: ListView::default(),
        search: None,
        search_query: String::new(),
        search_list: ListView::default(),
        library: None,
        library_list: ListView::default(),
        collection: None,
        coll_id: None,
        coll_is_album: None,
        coll_load: 0,
        coll_loading: false,
        coll_list: ListView::default(),
        artist: None,
        artist_id: None,
        artist_list: ListView::default(),
        queue: Vec::new(),
        queue_index: None,
        queue_cursor: None,
        queue_list: ListView::default(),
        current: None,
        generation: 0,
        buffering: false,
        retries: 0,
        repeat: Repeat::Off,
        shuffle: false,
        stage_lyrics: true,
        spectrum_on: false,
        lyrics: None,
        lyrics_for: None,
        prompt: Prompt::None,
        status: String::new(),
        account_name: None,
        logged_in,
        quit: false,
    };
    app.request_home();
    if app.logged_in {
        app.backend.request(Req::Account);
        app.backend.request(Req::Library);
    }

    let mut terminal = ratatui::init();
    let result = app.event_loop(&mut terminal);
    ratatui::restore();
    app.audio.send(AudioCmd::Stop);
    result
}

impl App {
    fn event_loop(&mut self, terminal: &mut DefaultTerminal) -> anyhow::Result<()> {
        loop {
            self.pump();
            self.sync_spectrum();
            terminal.draw(|frame| draw(frame, self))?;
            if event::poll(Duration::from_millis(50))?
                && let Event::Key(key) = event::read()?
            {
                self.on_key(key);
            }
            if self.quit {
                return Ok(());
            }
        }
    }

    fn pump(&mut self) {
        while let Ok(resp) = self.resp_rx.try_recv() {
            self.on_resp(resp);
        }
        while let Ok(ev) = self.audio_rx.try_recv() {
            self.on_audio(ev);
        }
    }

    fn sync_spectrum(&mut self) {
        let want = self.view == View::Player && self.current.is_some();
        if self.spectrum_on != want {
            self.audio.set_spectrum(want);
            self.spectrum_on = want;
        }
    }

    fn media_play(&mut self) {
        if self.current.is_none() && self.queue_index.is_none() && !self.queue.is_empty() {
            self.queue_index = Some(0);
            self.start_at(Duration::ZERO, true);
            return;
        }
        if self.current.is_some() && !self.audio.status.playing.load(Ordering::Relaxed) {
            self.audio.send(AudioCmd::Resume);
        }
    }

    fn seek_to(&mut self, at: Duration) {
        if self.current.is_none() || self.queue_index.is_none() {
            return;
        }
        if self.buffering || !self.audio.status.started(self.generation) {
            return;
        }
        let mut at = at;
        if let Some(dur) = self.audio.status.duration() {
            at = at.min(dur);
        }
        self.audio.send(AudioCmd::Seek(at));
    }

    fn say(&mut self, msg: impl Into<String>) {
        self.status = msg.into();
    }

    fn request_home(&mut self) {
        self.backend.request(Req::Home(None, false));
    }

    fn request_library(&mut self) {
        if !self.logged_in {
            self.say("Not signed in — use :cookie <cookie> or sign in with the GUI app");
            return;
        }
        self.backend.request(Req::Library);
        self.say("Loading library…");
    }

    fn rebuild_home(&mut self) {
        let Some(page) = &self.home else {
            return;
        };
        let mut list = ListView::default();
        for shelf in &page.shelves {
            match &shelf.kind {
                ShelfKind::Cards(cards) => list.cards(&shelf.title, cards.clone()),
                ShelfKind::Songs { tracks, .. } => list.tracks(&shelf.title, tracks.clone()),
            }
        }
        list.finish();
        self.home_list = list;
    }

    fn rebuild_search(&mut self) {
        let Some(results) = &self.search else {
            return;
        };
        let mut list = ListView::default();
        if let Some(card) = &results.top {
            list.header("Top result");
            list.rows.push(Row::Card { card: card.clone() });
        }
        list.tracks("Songs", results.tracks.clone());
        list.tracks("Videos", results.videos.clone());
        list.tracks("Episodes", results.episodes.clone());
        list.cards("Albums", results.albums.clone());
        list.cards("Artists", results.artists.clone());
        list.cards("Playlists", results.playlists.clone());
        list.cards("Community playlists", results.community.clone());
        list.cards("Podcasts", results.podcasts.clone());
        list.finish();
        self.search_list = list;
    }

    fn rebuild_library(&mut self) {
        let Some(lib) = &self.library else {
            return;
        };
        let mut list = ListView::default();
        list.cards("Playlists", lib.playlists.clone());
        list.cards("Albums", lib.albums.clone());
        list.cards("Podcasts", lib.podcasts.clone());
        list.cards("Artists", lib.artists.clone());
        list.finish();
        self.library_list = list;
    }

    fn rebuild_collection(&mut self) {
        let Some(coll) = &self.collection else {
            return;
        };
        let mut list = ListView::default();
        list.tracks("Tracks", coll.tracks.clone());
        list.finish();
        self.coll_list = list;
    }

    fn rebuild_artist(&mut self) {
        let Some(page) = &self.artist else {
            return;
        };
        let mut list = ListView::default();
        list.tracks("Top songs", page.top.clone());
        for shelf in &page.releases {
            list.cards(&shelf.title, shelf.cards.clone());
        }
        list.cards("Videos", page.videos.clone());
        list.cards("From your library", page.library.clone());
        list.cards("Playlists", page.playlists.clone());
        list.cards("Similar artists", page.similar.clone());
        list.finish();
        self.artist_list = list;
    }

    fn rebuild_queue_list(&mut self) {
        let mut list = ListView::default();
        for (pos, track) in self.queue.iter().enumerate() {
            list.rows.push(Row::Track {
                track: track.clone(),
                group: 0,
                pos,
            });
        }
        if let Some(i) = self.queue_index {
            list.sel = i.min(self.queue.len().saturating_sub(1));
        }
        self.queue_list = list;
        // A new queue (or a new song) puts the Player view's cursor back on what plays.
        self.queue_cursor = None;
    }

    fn list_mut(&mut self) -> Option<&mut ListView> {
        match self.view {
            View::Home => Some(&mut self.home_list),
            View::Search => Some(&mut self.search_list),
            View::Library => Some(&mut self.library_list),
            View::Collection => Some(&mut self.coll_list),
            View::Artist => Some(&mut self.artist_list),
            View::Queue => Some(&mut self.queue_list),
            View::Player => None,
        }
    }

    fn move_sel(&mut self, delta: isize) {
        if self.view == View::Player {
            self.move_queue_cursor(delta);
            return;
        }
        if let Some(list) = self.list_mut() {
            list.move_sel(delta);
        }
    }

    fn edge(&mut self, bottom: bool) {
        if self.view == View::Player {
            if self.queue.is_empty() {
                self.queue_cursor = None;
            } else {
                self.queue_cursor = Some(if bottom { self.queue.len() - 1 } else { 0 });
            }
            return;
        }
        if let Some(list) = self.list_mut() {
            list.edge(bottom);
        }
    }

    /// Moves the Player view's queue cursor, starting from the playing row when it isn't
    /// set yet, and stopping at either end.
    fn move_queue_cursor(&mut self, delta: isize) {
        let n = self.queue.len();
        if n == 0 {
            self.queue_cursor = None;
            return;
        }
        let from = match self.queue_cursor.or(self.queue_index) {
            Some(i) => i as isize,
            None if delta > 0 => -1,
            None => n as isize,
        };
        self.queue_cursor = Some((from + delta).clamp(0, n as isize - 1) as usize);
    }

    fn switch_view(&mut self, view: View) {
        self.view = view;
        match view {
            View::Search => {
                if self.search.is_none() && self.search_query.is_empty() {
                    self.prompt = Prompt::Search(String::new());
                }
            }
            View::Library => {
                if self.library.is_none() {
                    if self.logged_in {
                        self.request_library();
                    } else {
                        self.say(
                            "Not signed in — use :cookie <cookie> or sign in with the GUI app",
                        );
                    }
                }
            }
            View::Player => self.maybe_request_lyrics(),
            View::Queue => self.rebuild_queue_list(),
            _ => {}
        }
    }

    fn cycle_tab(&mut self, forward: bool) {
        let order = [
            View::Player,
            View::Home,
            View::Search,
            View::Library,
            View::Queue,
        ];
        let cur = match self.view {
            View::Player => 0,
            View::Home => 1,
            View::Search => 2,
            View::Library => 3,
            View::Queue => 4,
            View::Collection | View::Artist => self
                .back
                .last()
                .and_then(|v| match v {
                    View::Player => Some(0),
                    View::Home => Some(1),
                    View::Search => Some(2),
                    View::Library => Some(3),
                    View::Queue => Some(4),
                    _ => None,
                })
                .unwrap_or(0),
        };
        let n = order.len() as isize;
        let next = ((cur as isize + if forward { 1 } else { -1 }) % n + n) % n;
        self.switch_view(order[next as usize]);
    }

    fn submit_search(&mut self, query: String) {
        let query = query.trim().to_string();
        if query.is_empty() {
            return;
        }
        self.search_query = query.clone();
        self.search = None;
        self.search_list.reset();
        self.view = View::Search;
        self.say(format!("Searching for {query}…"));
        if self.logged_in {
            self.backend.request(Req::Search(query));
        } else {
            self.backend.request(Req::SearchSignedOut(query));
        }
    }

    fn run_command(&mut self, cmd: String) {
        let cmd = cmd.trim();
        if cmd.is_empty() {
            return;
        }
        if let Some(rest) = cmd
            .strip_prefix("cookie ")
            .or_else(|| cmd.strip_prefix("c "))
        {
            let rest = rest.trim();
            if rest.is_empty() {
                self.say("Usage: :cookie <cookie header>");
                return;
            }
            self.backend.request(Req::SetCookie(rest.to_string()));
            self.say("Cookie sent");
            return;
        }
        match cmd {
            "logout" => {
                self.backend.request(Req::Logout);
                self.say("Signed out");
            }
            "home" => {
                self.view = View::Home;
                self.request_home();
            }
            "library" => {
                self.switch_view(View::Library);
            }
            "q" | "quit" => self.quit = true,
            "login" => self.say("Sign in with the GUI app or use :cookie <cookie>"),
            "help" | "keys" => self.prompt = Prompt::Help,
            "palette" | "commands" => {
                self.prompt = Prompt::Palette {
                    query: String::new(),
                    sel: 0,
                }
            }
            "play" | "pause" => self.toggle(),
            "next" => self.next_track(),
            "prev" => self.prev_track(),
            "shuffle" => self.toggle_shuffle(),
            "repeat" => self.cycle_repeat(),
            "reload" => self.reload(),
            _ => {
                if let Some(q) = cmd.strip_prefix("search ") {
                    self.submit_search(q.to_string());
                } else {
                    self.say(format!("Unknown command: {cmd}"));
                }
            }
        }
    }

    /// What a palette entry does; the same thing as its key or `:` command.
    fn run_cmd(&mut self, id: CmdId) {
        match id {
            CmdId::Search => self.prompt = Prompt::Search(String::new()),
            CmdId::PlayPause => self.toggle(),
            CmdId::Next => self.next_track(),
            CmdId::Prev => self.prev_track(),
            CmdId::SeekBack => self.seek(-5),
            CmdId::SeekForward => self.seek(5),
            CmdId::VolumeUp => self.change_volume(0.05),
            CmdId::VolumeDown => self.change_volume(-0.05),
            CmdId::Shuffle => self.toggle_shuffle(),
            CmdId::Repeat => self.cycle_repeat(),
            CmdId::Stage => self.toggle_stage(),
            CmdId::PlayCollection => self.play_collection(),
            CmdId::Reload => self.reload(),
            CmdId::ViewPlayer => self.switch_view(View::Player),
            CmdId::ViewHome => self.switch_view(View::Home),
            CmdId::ViewLibrary => self.switch_view(View::Library),
            CmdId::ViewQueue => self.switch_view(View::Queue),
            // The header needs the cookie, so the palette opens the line for it.
            CmdId::SignIn => self.prompt = Prompt::Command("cookie ".to_string()),
            CmdId::SignOut => {
                self.backend.request(Req::Logout);
                self.say("Signed out");
            }
            CmdId::Help => self.prompt = Prompt::Help,
            CmdId::Quit => self.quit = true,
        }
    }

    fn on_key(&mut self, key: KeyEvent) {
        if key.kind == KeyEventKind::Release {
            return;
        }
        if key.modifiers.contains(KeyModifiers::CONTROL) && matches!(key.code, KeyCode::Char('c')) {
            self.quit = true;
            return;
        }
        // F1 and Ctrl+P work from anywhere, whatever is open.
        if matches!(key.code, KeyCode::F(1)) {
            self.prompt = match self.prompt {
                Prompt::Help => Prompt::None,
                _ => Prompt::Help,
            };
            return;
        }
        if key.modifiers.contains(KeyModifiers::CONTROL) && matches!(key.code, KeyCode::Char('p')) {
            self.prompt = match self.prompt {
                Prompt::Palette { .. } => Prompt::None,
                _ => Prompt::Palette {
                    query: String::new(),
                    sel: 0,
                },
            };
            return;
        }
        if !matches!(self.prompt, Prompt::None) {
            self.on_prompt_key(key);
            return;
        }
        self.on_normal_key(key);
    }

    fn on_prompt_key(&mut self, key: KeyEvent) {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        if matches!(self.prompt, Prompt::Help) {
            let close = matches!(
                key.code,
                KeyCode::Esc | KeyCode::Enter | KeyCode::Char('q') | KeyCode::Char('?')
            ) || (ctrl && matches!(key.code, KeyCode::Char('u')));
            if close {
                self.prompt = Prompt::None;
            }
            return;
        } else if matches!(self.prompt, Prompt::Palette { .. }) {
            self.on_palette_key(key);
            return;
        }
        match key.code {
            KeyCode::Enter => {
                let prompt = std::mem::replace(&mut self.prompt, Prompt::None);
                match prompt {
                    Prompt::Search(q) => self.submit_search(q),
                    Prompt::Command(c) => self.run_command(c),
                    _ => {}
                }
            }
            KeyCode::Esc => self.prompt = Prompt::None,
            KeyCode::Backspace => match &mut self.prompt {
                Prompt::Search(s) | Prompt::Command(s) => {
                    s.pop();
                }
                _ => {}
            },
            KeyCode::Char('u') if ctrl => match &mut self.prompt {
                Prompt::Search(s) | Prompt::Command(s) => s.clear(),
                _ => {}
            },
            KeyCode::Char(c) if !ctrl => match &mut self.prompt {
                Prompt::Search(s) | Prompt::Command(s) => s.push(c),
                _ => {}
            },
            _ => {}
        }
    }

    /// Typing filters, ↑↓ pick, Enter runs, Esc closes; Ctrl+U clears the line.
    fn on_palette_key(&mut self, key: KeyEvent) {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let mut run = None;
        let mut close = false;
        if let Prompt::Palette { query, sel } = &mut self.prompt {
            match key.code {
                KeyCode::Esc => close = true,
                KeyCode::Enter => run = palette_matches(query).get(*sel).copied(),
                KeyCode::Up => *sel = sel.saturating_sub(1),
                KeyCode::Down => {
                    *sel = (*sel + 1).min(palette_matches(query).len().saturating_sub(1))
                }
                KeyCode::Backspace => {
                    query.pop();
                    *sel = 0;
                }
                KeyCode::Char('u') if ctrl => {
                    query.clear();
                    *sel = 0;
                }
                KeyCode::Char(c) if !ctrl => {
                    query.push(c);
                    *sel = 0;
                }
                _ => {}
            }
        }
        if close {
            self.prompt = Prompt::None;
        }
        if let Some(id) = run {
            self.prompt = Prompt::None;
            self.run_cmd(id);
        }
    }

    fn on_normal_key(&mut self, key: KeyEvent) {
        match key.code {
            KeyCode::Char('q') => self.quit = true,
            KeyCode::Char('?') => self.prompt = Prompt::Help,
            KeyCode::Char('/') => self.prompt = Prompt::Search(String::new()),
            KeyCode::Char(':') => self.prompt = Prompt::Command(String::new()),
            KeyCode::Tab => self.cycle_tab(true),
            KeyCode::BackTab => self.cycle_tab(false),
            KeyCode::Char('1') => self.switch_view(View::Player),
            KeyCode::Char('2') => self.switch_view(View::Home),
            KeyCode::Char('3') => self.switch_view(View::Search),
            KeyCode::Char('4') => self.switch_view(View::Library),
            KeyCode::Char('5') => self.switch_view(View::Queue),
            KeyCode::Esc => {
                self.status.clear();
                if self.view == View::Player && self.queue_cursor.take().is_some() {
                    return;
                }
                if matches!(self.view, View::Collection | View::Artist) {
                    self.view = self.back.pop().unwrap_or(View::Home);
                    if self.view == View::Queue {
                        self.rebuild_queue_list();
                    }
                }
            }
            KeyCode::Char('j') | KeyCode::Down => self.move_sel(1),
            KeyCode::Char('k') | KeyCode::Up => self.move_sel(-1),
            KeyCode::PageDown | KeyCode::Char('J') => self.move_sel(10),
            KeyCode::PageUp | KeyCode::Char('K') => self.move_sel(-10),
            KeyCode::Char('g') | KeyCode::Home => self.edge(false),
            KeyCode::Char('G') | KeyCode::End => self.edge(true),
            KeyCode::Enter => self.activate(),
            KeyCode::Char(' ') => self.toggle(),
            KeyCode::Char('n') => self.next_track(),
            KeyCode::Char('p') => self.prev_track(),
            KeyCode::Char('s') => self.toggle_shuffle(),
            KeyCode::Char('v') => self.toggle_stage(),
            KeyCode::Char('+') | KeyCode::Char('=') => self.change_volume(0.05),
            KeyCode::Char('-') | KeyCode::Char('_') => self.change_volume(-0.05),
            KeyCode::Left => self.seek(-5),
            KeyCode::Right => self.seek(5),
            KeyCode::Char('r') => self.reload(),
            KeyCode::Char('R') => self.cycle_repeat(),
            KeyCode::Char('P') => self.play_collection(),
            _ => {}
        }
    }

    fn cycle_repeat(&mut self) {
        self.repeat = match self.repeat {
            Repeat::Off => Repeat::All,
            Repeat::All => Repeat::One,
            Repeat::One => Repeat::Off,
        };
        let label = match self.repeat {
            Repeat::Off => "off",
            Repeat::All => "all",
            Repeat::One => "one",
        };
        self.say(format!("Repeat: {label}"));
    }

    fn activate(&mut self) {
        if self.view == View::Player {
            if let Some(i) = self.queue_cursor.filter(|&i| i < self.queue.len()) {
                self.queue_index = Some(i);
                self.rebuild_queue_list();
                self.start_at(Duration::ZERO, true);
            }
            return;
        }
        let row = self.list_mut().and_then(|l| l.selected()).cloned();
        let Some(row) = row else { return };
        match row {
            Row::Header(_) => {}
            Row::Track { group, pos, .. } => {
                if self.view == View::Queue {
                    if pos < self.queue.len() {
                        self.queue_index = Some(pos);
                        self.rebuild_queue_list();
                        self.start_at(Duration::ZERO, true);
                    }
                } else if let Some(tracks) =
                    self.list_mut().and_then(|l| l.groups.get(group)).cloned()
                {
                    self.play_tracks(tracks, pos);
                }
            }
            Row::Card { card } => self.open_target(card.target),
        }
    }

    fn play_collection(&mut self) {
        if self.view != View::Collection {
            return;
        }
        let Some(coll) = &self.collection else { return };
        if coll.tracks.is_empty() {
            return;
        }
        self.play_tracks(coll.tracks.clone(), 0);
    }

    fn open_target(&mut self, target: Target) {
        match target {
            Target::Song(track) => {
                self.play_tracks(vec![track], 0);
            }
            Target::Album(id) => self.open_collection(id, true),
            Target::Playlist(id) => self.open_collection(id, false),
            Target::Artist(id) => self.open_artist(id),
        }
    }

    fn play_tracks(&mut self, mut tracks: Vec<Track>, start: usize) {
        if tracks.is_empty() {
            return;
        }
        let start = start.min(tracks.len() - 1);
        if self.shuffle {
            let first = tracks.remove(start);
            shuffle_tracks(&mut tracks);
            tracks.insert(0, first);
            self.queue = tracks;
            self.queue_index = Some(0);
        } else {
            self.queue = tracks;
            self.queue_index = Some(start);
        }
        self.rebuild_queue_list();
        self.view = View::Player;
        self.start_at(Duration::ZERO, true);
    }

    fn toggle_shuffle(&mut self) {
        self.shuffle = !self.shuffle;
        if self.shuffle && self.queue.len() > 1 {
            match self.queue_index {
                Some(i) if i + 1 < self.queue.len() => {
                    shuffle_tracks(&mut self.queue[i + 1..]);
                    self.rebuild_queue_list();
                }
                Some(_) => {}
                None => {
                    shuffle_tracks(&mut self.queue);
                    self.rebuild_queue_list();
                }
            }
        }
        self.say(format!(
            "Shuffle: {}",
            if self.shuffle { "on" } else { "off" }
        ));
    }

    fn toggle_stage(&mut self) {
        self.stage_lyrics = !self.stage_lyrics;
        if self.stage_lyrics {
            self.maybe_request_lyrics();
        }
        self.say(format!(
            "Player stage: {}",
            if self.stage_lyrics {
                "lyrics"
            } else {
                "visualizer"
            }
        ));
    }

    fn open_collection(&mut self, id: String, is_album: bool) {
        self.back.push(self.view);
        if self.back.len() > 16 {
            self.back.remove(0);
        }
        self.load_collection(id, is_album);
    }

    fn load_collection(&mut self, id: String, is_album: bool) {
        self.coll_load += 1;
        let load = self.coll_load;
        self.coll_id = Some(id.clone());
        self.coll_is_album = Some(is_album);
        self.coll_loading = true;
        self.collection = None;
        self.coll_list.reset();
        self.view = View::Collection;
        self.say("Loading…");
        if is_album {
            self.backend.request(Req::Album { id, load });
        } else {
            self.backend.request(Req::Playlist {
                id,
                load,
                stream: true,
            });
        }
    }

    fn open_artist(&mut self, id: String) {
        self.back.push(self.view);
        if self.back.len() > 16 {
            self.back.remove(0);
        }
        self.load_artist(id);
    }

    fn load_artist(&mut self, id: String) {
        self.artist_id = Some(id.clone());
        self.artist = None;
        self.artist_list.reset();
        self.view = View::Artist;
        self.say("Loading…");
        self.backend.request(Req::Artist(id));
    }

    fn reload(&mut self) {
        match self.view {
            View::Home => {
                self.request_home();
                self.say("Reloading home…");
            }
            View::Search => {
                let q = self.search_query.clone();
                if !q.is_empty() {
                    self.submit_search(q);
                }
            }
            View::Library => self.request_library(),
            View::Collection => {
                if let (Some(id), Some(is_album)) = (self.coll_id.clone(), self.coll_is_album) {
                    self.load_collection(id, is_album);
                }
            }
            View::Artist => {
                if let Some(id) = self.artist_id.clone() {
                    self.load_artist(id);
                }
            }
            _ => {}
        }
    }

    fn change_volume(&mut self, delta: f32) {
        let v = (self.audio.volume() + delta).clamp(0.0, 1.0);
        self.audio.set_volume(v);
        self.say(format!("Volume {:.0}%", v * 100.0));
    }

    fn toggle(&mut self) {
        if self.current.is_none() && self.queue_index.is_none() && !self.queue.is_empty() {
            self.queue_index = Some(0);
            self.start_at(Duration::ZERO, true);
            return;
        }
        if self.audio.status.playing.load(Ordering::Relaxed) {
            self.audio.send(AudioCmd::Pause);
        } else {
            self.audio.send(AudioCmd::Resume);
        }
    }

    fn seek(&mut self, delta: i64) {
        if self.current.is_none() || self.queue_index.is_none() {
            return;
        }
        if self.buffering || !self.audio.status.started(self.generation) {
            return;
        }
        let pos = self.audio.status.position();
        let dur = self.audio.status.duration();
        let target_ms = (pos.as_millis() as i64 + delta * 1000).max(0) as u64;
        let mut at = Duration::from_millis(target_ms);
        if let Some(dur) = dur {
            at = at.min(dur);
        }
        self.audio.send(AudioCmd::Seek(at));
    }

    fn next_track(&mut self) {
        self.advance(true);
    }

    fn prev_track(&mut self) {
        if self.queue.is_empty() {
            return;
        }
        if self.audio.status.position() > Duration::from_secs(3) && self.current.is_some() {
            self.audio.send(AudioCmd::Seek(Duration::ZERO));
            return;
        }
        let Some(i) = self.queue_index else { return };
        if i == 0 {
            self.audio.send(AudioCmd::Seek(Duration::ZERO));
        } else {
            self.queue_index = Some(i - 1);
            self.rebuild_queue_list();
            self.start_at(Duration::ZERO, true);
        }
    }

    fn advance(&mut self, forward: bool) {
        if self.queue.is_empty() {
            return;
        }
        let Some(i) = self.queue_index else {
            self.queue_index = Some(0);
            self.start_at(Duration::ZERO, true);
            return;
        };
        if forward {
            if i + 1 < self.queue.len() {
                self.queue_index = Some(i + 1);
                self.rebuild_queue_list();
                self.start_at(Duration::ZERO, true);
            } else if self.repeat == Repeat::All && !self.queue.is_empty() {
                self.queue_index = Some(0);
                self.rebuild_queue_list();
                self.start_at(Duration::ZERO, true);
            }
        } else if i > 0 {
            self.queue_index = Some(i - 1);
            self.rebuild_queue_list();
            self.start_at(Duration::ZERO, true);
        }
    }

    fn start_at(&mut self, at: Duration, report: bool) {
        let Some(i) = self.queue_index else { return };
        let Some(track) = self.queue.get(i).cloned() else {
            return;
        };
        self.generation += 1;
        let generation = self.generation;
        self.buffering = true;
        self.retries = 0;
        self.lyrics = None;
        self.lyrics_for = None;
        self.audio
            .status
            .wanted_gen
            .store(generation, Ordering::Relaxed);
        if let Some(d) = track.duration {
            self.audio
                .status
                .duration_ms
                .store(d as u64 * 1000, Ordering::Relaxed);
        }
        self.audio.send(AudioCmd::Stop);
        self.audio.send(AudioCmd::Warm);
        self.backend.request(Req::Play {
            video_id: track.id.clone(),
            generation,
            at,
            report,
            song_of: None,
            song: None,
        });
        self.current = Some(track);
        self.maybe_request_lyrics();
    }

    fn maybe_request_lyrics(&mut self) {
        if !self.stage_lyrics {
            return;
        }
        let Some(track) = self.current.clone() else {
            return;
        };
        if self.lyrics_for.as_deref() == Some(track.id.as_str()) {
            return;
        }
        self.lyrics_for = Some(track.id.clone());
        self.lyrics = None;
        self.backend.request(Req::Lyrics { track, edit: 0 });
    }

    fn on_audio(&mut self, ev: AudioEvent) {
        match ev {
            AudioEvent::Started { generation } => {
                if generation == self.generation {
                    self.buffering = false;
                    self.retries = 0;
                }
            }
            AudioEvent::Finished { generation } => {
                if generation == self.generation {
                    self.finished();
                }
            }
            AudioEvent::Ending { generation } => {
                if generation == self.generation {
                    self.finished();
                }
            }
            AudioEvent::Interrupted { generation, at, .. } => {
                if generation == self.generation && self.retries < 3 {
                    self.retries += 1;
                    let retries = self.retries;
                    self.start_at(at, false);
                    self.retries = retries;
                    self.say("Stream interrupted, reconnecting…");
                }
            }
            AudioEvent::Error(msg) => self.say(msg),
            _ => {}
        }
    }

    fn finished(&mut self) {
        if self.repeat == Repeat::One {
            self.start_at(Duration::ZERO, false);
            return;
        }
        let Some(i) = self.queue_index else { return };
        if i + 1 < self.queue.len() {
            self.queue_index = Some(i + 1);
            self.rebuild_queue_list();
            self.start_at(Duration::ZERO, true);
        } else if self.repeat == Repeat::All && !self.queue.is_empty() {
            self.queue_index = Some(0);
            self.rebuild_queue_list();
            self.start_at(Duration::ZERO, true);
        } else {
            self.buffering = false;
            self.say("Queue finished");
        }
    }

    fn on_resp(&mut self, resp: Resp) {
        match resp {
            Resp::Home(page) => {
                self.home = Some(page);
                self.rebuild_home();
                self.status.clear();
            }
            Resp::Search(results) => {
                if self.view == View::Search || results.query == self.search_query {
                    self.search_query = results.query.clone();
                    self.search = Some(results);
                    self.rebuild_search();
                    self.status.clear();
                }
            }
            Resp::Collection { load, c, .. } => {
                if load == self.coll_load {
                    self.coll_id = Some(c.id.clone());
                    self.collection = Some(c);
                    self.coll_loading = false;
                    self.rebuild_collection();
                    if self.view == View::Collection {
                        self.status.clear();
                    }
                }
            }
            Resp::CollectionMore {
                id, load, tracks, ..
            } => {
                if load == self.coll_load && self.coll_id.as_deref() == Some(id.as_str()) {
                    if let Some(coll) = &mut self.collection {
                        coll.tracks.extend(tracks);
                    }
                    self.rebuild_collection();
                }
            }
            Resp::Library(lib) => {
                self.library = Some(lib);
                self.rebuild_library();
                if self.view == View::Library {
                    self.status.clear();
                }
            }
            Resp::Artist(page) => {
                if self.artist_id.as_deref() == Some(page.id.as_str()) || self.view == View::Artist
                {
                    self.artist_id = Some(page.id.clone());
                    self.artist = Some(page);
                    self.rebuild_artist();
                    if self.view == View::Artist {
                        self.status.clear();
                    }
                }
            }
            Resp::PlayingAs {
                generation, song, ..
            } => {
                if generation == self.generation {
                    self.buffering = false;
                    self.retries = 0;
                    if let Some(song) = song {
                        self.current = Some(song);
                    }
                    self.maybe_request_lyrics();
                }
            }
            Resp::PlayError {
                generation, msg, ..
            } => {
                if generation == self.generation {
                    self.buffering = false;
                    self.say(format!("Play error: {msg}"));
                }
            }
            Resp::Lyrics {
                video_id, lyrics, ..
            } => {
                let matches_current = self.current.as_ref().is_some_and(|t| t.id == video_id);
                if matches_current || self.lyrics_for.as_deref() == Some(video_id.as_str()) {
                    self.lyrics = Some(lyrics);
                    self.lyrics_for = Some(video_id);
                }
            }
            Resp::Account { name, .. } => {
                self.account_name = name;
            }
            Resp::LoggedIn(on) => {
                self.logged_in = on;
                if on {
                    self.say("Signed in");
                    self.backend.request(Req::Account);
                    self.backend.request(Req::Library);
                } else {
                    self.say("Signed out");
                    self.library = None;
                    self.library_list.reset();
                }
            }
            Resp::Offline => self.say("Offline"),
            Resp::Error(msg) => self.say(msg),
            _ => {}
        }
    }
}

fn fmt_time(d: Duration) -> String {
    let secs = d.as_secs();
    format!("{}:{:02}", secs / 60, secs % 60)
}

fn fmt_track_dur(track: &Track) -> String {
    track
        .duration
        .map(|d| fmt_time(Duration::from_secs(d as u64)))
        .unwrap_or_default()
}

fn tab_index(view: View) -> Option<usize> {
    match view {
        View::Player => Some(0),
        View::Home => Some(1),
        View::Search => Some(2),
        View::Library => Some(3),
        View::Queue => Some(4),
        _ => None,
    }
}

fn draw(frame: &mut Frame, app: &App) {
    if app.view == View::Player {
        let chunks = Layout::vertical([
            Constraint::Length(1),
            Constraint::Min(6),
            Constraint::Length(1),
            Constraint::Length(1),
        ])
        .split(frame.area());
        draw_header(frame, chunks[0], app);
        draw_player_e(frame, chunks[1], app);
        draw_player_status(frame, chunks[2], app);
        draw_footer(frame, chunks[3], app);
        draw_overlay(frame, app);
        return;
    }

    let chunks = Layout::vertical([
        Constraint::Length(1),
        Constraint::Min(3),
        Constraint::Length(3),
        Constraint::Length(1),
    ])
    .split(frame.area());

    draw_header(frame, chunks[0], app);
    let body = chunks[1];
    if app.view == View::Queue {
        let title = format!("Queue — {} track(s)", app.queue.len());
        draw_list(frame, body, &title, &app.queue_list, Some(app.queue_index));
    } else if body.width >= 96 {
        let cols = Layout::horizontal([Constraint::Percentage(68), Constraint::Percentage(32)])
            .split(body);
        draw_main(frame, cols[0], app);
        draw_queue_panel(frame, cols[1], app);
    } else {
        draw_main(frame, body, app);
    }
    draw_now_playing(frame, chunks[2], app);
    draw_footer(frame, chunks[3], app);
    draw_overlay(frame, app);
}

/// The palette and the help box sit over the app, cleared under them.
fn draw_overlay(frame: &mut Frame, app: &App) {
    match &app.prompt {
        Prompt::Palette { query, sel } => draw_palette(frame, query, *sel),
        Prompt::Help => draw_help(frame),
        _ => {}
    }
}

fn draw_palette(frame: &mut Frame, query: &str, sel: usize) {
    let matches = palette_matches(query);
    let area = frame.area();
    let rows = matches.len().clamp(1, 10) as u16;
    let height = (rows + 2).min(area.height);
    let width = (area.width * 3 / 4).clamp(30, 72).min(area.width);
    let rect = Rect {
        x: area.x + (area.width - width) / 2,
        y: area.y + area.height.saturating_sub(height + 1),
        width,
        height,
    };
    frame.render_widget(Clear, rect);
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::Yellow))
        .title(" commands ")
        .title_bottom(Line::from(" ↑↓ choose · Enter run · Esc cancel ").right_aligned());
    let inner = block.inner(rect);
    frame.render_widget(block, rect);
    if matches.is_empty() {
        frame.render_widget(
            Paragraph::new(" no command matches").style(Style::default().fg(Color::DarkGray)),
            inner,
        );
        return;
    }
    let sel = sel.min(matches.len() - 1);
    let width = inner.width as usize;
    let top = sel.saturating_sub(rows as usize - 1);
    let items: Vec<ListItem> = matches
        .iter()
        .enumerate()
        .skip(top)
        .take(rows as usize)
        .map(|(i, id)| {
            let picked = i == sel;
            let label = if picked {
                Style::default().fg(Color::Black).bg(Color::Yellow)
            } else {
                Style::default()
            };
            let hint = if picked {
                label
            } else {
                Style::default().fg(Color::DarkGray)
            };
            let pad =
                width.saturating_sub(id.label().chars().count() + id.hint().chars().count() + 3);
            ListItem::new(Line::from(vec![
                Span::styled(format!(" {}", id.label()), label),
                Span::styled(" ".repeat(pad), label),
                Span::styled(format!("{} ", id.hint()), hint),
            ]))
        })
        .collect();
    frame.render_widget(List::new(items), inner);
}

const KEYBINDS: &[(&str, &str)] = &[
    ("Tab / Shift+Tab", "next / previous view"),
    ("1 2 3 4 5", "Player · Home · Search · Library · Queue"),
    ("j k  ↓ ↑", "move the selection"),
    ("J K  PgDn PgUp", "jump 10 rows"),
    ("g G  Home End", "first / last row"),
    ("Enter", "play or open the selection"),
    ("Space", "play / pause"),
    ("n / p", "next / previous track"),
    ("← / →", "seek 5 s"),
    ("+ / -", "volume up / down"),
    ("s", "shuffle"),
    ("R", "repeat: off · all · one"),
    ("v", "player stage: lyrics / visualizer"),
    ("P", "play the open collection"),
    ("r", "reload the view"),
    ("/", "search"),
    (":", "command prompt"),
    ("Ctrl+P", "command palette"),
    ("F1 ?", "this help"),
    ("Esc", "clear status · back out of a view"),
    ("q  Ctrl+C", "quit"),
    ("prompt", "Enter run · Esc cancel · Ctrl+U clear"),
    ("palette", "type to filter · ↑↓ choose · Enter run"),
    (":cookie <header>", "sign in with a Cookie header"),
    (":logout", "sign out"),
    (":search <text>", "search"),
    (":home  :library", "switch view"),
    (":help  :palette", "this box · the command palette"),
];

fn draw_help(frame: &mut Frame) {
    let area = frame.area();
    let height = (KEYBINDS.len() as u16 + 2).min(area.height.saturating_sub(2));
    let width = 62.min(area.width);
    let rect = Rect {
        x: area.x + (area.width - width) / 2,
        y: area.y + area.height.saturating_sub(height) / 2,
        width,
        height,
    };
    frame.render_widget(Clear, rect);
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::Yellow))
        .title(" keys and commands ")
        .title_bottom(Line::from(" Esc · Enter · q close ").right_aligned());
    let inner = block.inner(rect);
    frame.render_widget(block, rect);
    let inner_width = inner.width as usize;
    let key_width = KEYBINDS
        .iter()
        .map(|(k, _)| k.chars().count())
        .max()
        .unwrap_or(0)
        + 2;
    let items: Vec<ListItem> = KEYBINDS
        .iter()
        .map(|(key, what)| {
            let pad = inner_width.saturating_sub(key_width + what.chars().count());
            ListItem::new(Line::from(vec![
                Span::styled(format!(" {}", key), Style::default().fg(Color::Yellow)),
                Span::raw(" ".repeat(key_width.saturating_sub(key.chars().count() + 1) + pad)),
                Span::styled((*what).to_string(), Style::default().fg(Color::Gray)),
            ]))
        })
        .collect();
    frame.render_widget(List::new(items), inner);
}

fn draw_header(frame: &mut Frame, area: ratatui::layout::Rect, app: &App) {
    let labels = ["1 Player", "2 Home", "3 Search", "4 Library", "5 Queue"];
    let current = tab_index(app.view);
    let mut spans = vec![Span::styled(
        "aeri  ",
        Style::default()
            .fg(Color::Gray)
            .add_modifier(Modifier::BOLD),
    )];
    for (i, label) in labels.iter().enumerate() {
        if i > 0 {
            spans.push(Span::raw("  "));
        }
        let style = if current == Some(i) {
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD)
        } else {
            Style::default().fg(Color::DarkGray)
        };
        spans.push(Span::styled((*label).to_string(), style));
    }
    let mut suffix = String::new();
    match app.view {
        View::Collection => {
            suffix.push_str("  ·  Collection");
        }
        View::Artist => {
            if let Some(a) = &app.artist {
                suffix.push_str(&format!("  ·  {}", a.name));
            } else {
                suffix.push_str("  ·  Artist");
            }
        }
        _ => {}
    }
    if let Some(name) = &app.account_name {
        suffix.push_str(&format!("  ·  {name}"));
    }
    if !app.logged_in {
        suffix.push_str("  ·  signed out");
    }
    if !suffix.is_empty() {
        spans.push(Span::styled(suffix, Style::default().fg(Color::Gray)));
    }
    frame.render_widget(Paragraph::new(Line::from(spans)), area);
}

fn draw_main(frame: &mut Frame, area: ratatui::layout::Rect, app: &App) {
    match app.view {
        View::Home => {
            let title = "Home";
            if app.home.is_none() {
                draw_message(frame, area, title, "Loading home…");
            } else {
                draw_list(frame, area, title, &app.home_list, None);
            }
        }
        View::Search => {
            let title = if app.search_query.is_empty() {
                "Search".to_string()
            } else {
                format!("Search: {}", app.search_query)
            };
            if app.search.is_none() {
                draw_message(frame, area, &title, "Press / to search");
            } else {
                draw_list(frame, area, &title, &app.search_list, None);
            }
        }
        View::Library => {
            let title = "Library";
            if app.library.is_none() {
                let msg = if app.logged_in {
                    "Loading library…"
                } else {
                    "Not signed in. Use :cookie <cookie> or sign in with the GUI app."
                };
                draw_message(frame, area, title, msg);
            } else {
                draw_list(frame, area, title, &app.library_list, None);
            }
        }
        View::Collection => {
            let title = match &app.collection {
                Some(c) => {
                    if c.subtitle.is_empty() {
                        c.title.clone()
                    } else {
                        format!("{} — {}", c.title, c.subtitle)
                    }
                }
                None => "Collection".to_string(),
            };
            if app.collection.is_none() {
                let msg = if app.coll_loading {
                    "Loading…"
                } else {
                    "Nothing to show"
                };
                draw_message(frame, area, &title, msg);
            } else {
                draw_list(frame, area, &title, &app.coll_list, None);
            }
        }
        View::Artist => {
            let title = app
                .artist
                .as_ref()
                .map(|a| a.name.clone())
                .unwrap_or_else(|| "Artist".to_string());
            if app.artist.is_none() {
                draw_message(frame, area, &title, "Loading…");
            } else {
                draw_list(frame, area, &title, &app.artist_list, None);
            }
        }
        View::Queue => {}
        View::Player => {}
    }
}

fn draw_message(frame: &mut Frame, area: ratatui::layout::Rect, title: &str, msg: &str) {
    let block = Block::default()
        .borders(Borders::ALL)
        .title(title.to_string());
    frame.render_widget(
        Paragraph::new(msg.to_string())
            .wrap(Wrap { trim: true })
            .block(block),
        area,
    );
}

fn row_item(row: &Row, queue_current: Option<usize>) -> ListItem<'static> {
    match row {
        Row::Header(text) => ListItem::new(Line::from(Span::styled(
            text.clone(),
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ))),
        Row::Track { track, pos, .. } => {
            let dur = fmt_track_dur(track);
            let prefix = if queue_current == Some(*pos) {
                "▶ "
            } else {
                "♪ "
            };
            let text = if dur.is_empty() {
                format!("{prefix}{} — {}", track.title, track.artist_line())
            } else {
                format!("{prefix}{} — {}  [{dur}]", track.title, track.artist_line())
            };
            ListItem::new(Line::from(text))
        }
        Row::Card { card } => {
            let text = if card.subtitle.is_empty() {
                format!("▣ {}", card.title)
            } else {
                format!("▣ {} — {}", card.title, card.subtitle)
            };
            ListItem::new(Line::from(text))
        }
    }
}

fn draw_list(
    frame: &mut Frame,
    area: ratatui::layout::Rect,
    title: &str,
    list: &ListView,
    queue_view: Option<Option<usize>>,
) {
    let block = Block::default()
        .borders(Borders::ALL)
        .title(title.to_string());
    if list.rows.is_empty() {
        frame.render_widget(Paragraph::new("Nothing here").block(block), area);
        return;
    }
    let queue_current = match queue_view {
        Some(v) => v,
        None => None,
    };
    let items: Vec<ListItem> = list
        .rows
        .iter()
        .map(|r| {
            row_item(
                r,
                if queue_view.is_some() {
                    queue_current
                } else {
                    None
                },
            )
        })
        .collect();
    let mut state = ListState::default();
    state.select(Some(list.sel.min(list.rows.len() - 1)));
    let widget = List::new(items)
        .block(block)
        .highlight_symbol("▶ ")
        .highlight_style(
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        );
    frame.render_stateful_widget(widget, area, &mut state);
}

fn draw_queue_panel(frame: &mut Frame, area: ratatui::layout::Rect, app: &App) {
    let title = format!("Queue ({})", app.queue.len());
    let block = Block::default().borders(Borders::ALL).title(title);
    if app.queue.is_empty() {
        frame.render_widget(Paragraph::new("Queue is empty").block(block), area);
        return;
    }
    let items: Vec<ListItem> = app
        .queue
        .iter()
        .enumerate()
        .map(|(i, t)| {
            let prefix = if app.queue_index == Some(i) {
                "▶ "
            } else {
                "  "
            };
            let dur = fmt_track_dur(t);
            let text = if dur.is_empty() {
                format!("{prefix}{} — {}", t.title, t.artist_line())
            } else {
                format!("{prefix}{} — {} [{dur}]", t.title, t.artist_line())
            };
            ListItem::new(Line::from(text))
        })
        .collect();
    let mut state = ListState::default();
    state.select(app.queue_index);
    let widget = List::new(items)
        .block(block)
        .highlight_style(Style::default().fg(Color::Yellow));
    frame.render_stateful_widget(widget, area, &mut state);
}

fn draw_now_playing(frame: &mut Frame, area: ratatui::layout::Rect, app: &App) {
    let rows = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Length(1),
    ])
    .split(area);
    let playing = app.audio.status.playing.load(Ordering::Relaxed);
    let icon = if app.buffering {
        "◌"
    } else if playing {
        "▶"
    } else {
        "⏸"
    };
    let mut line = if let Some(track) = &app.current {
        vec![
            Span::styled(format!("{icon} "), Style::default().fg(Color::Green)),
            Span::styled(
                track.title.clone(),
                Style::default().add_modifier(Modifier::BOLD),
            ),
            Span::raw(format!(" — {}", track.artist_line())),
        ]
    } else {
        vec![Span::styled(
            "■ Nothing playing",
            Style::default().fg(Color::DarkGray),
        )]
    };
    let repeat_label = match app.repeat {
        Repeat::Off => "",
        Repeat::All => "  [repeat all]",
        Repeat::One => "  [repeat one]",
    };
    let shuffle_label = if app.shuffle { "  [shuffle]" } else { "" };
    line.push(Span::styled(
        format!(
            "  vol {:.0}%{shuffle_label}{repeat_label}",
            app.audio.volume() * 100.0
        ),
        Style::default().fg(Color::Gray),
    ));
    frame.render_widget(Paragraph::new(Line::from(line)), rows[0]);

    let pos = app.audio.status.position();
    let dur = app.audio.status.duration();
    let ratio = match dur {
        Some(d) if !d.is_zero() => (pos.as_secs_f64() / d.as_secs_f64()).clamp(0.0, 1.0),
        _ => 0.0,
    };
    let label = format!(
        "{} / {}",
        fmt_time(pos),
        dur.map(fmt_time).unwrap_or_else(|| "--:--".to_string())
    );
    let gauge = Gauge::default()
        .ratio(ratio)
        .label(label)
        .gauge_style(Style::default().fg(Color::Green).bg(Color::DarkGray));
    frame.render_widget(gauge, rows[1]);

    let status_line = if app.buffering {
        "Buffering…".to_string()
    } else {
        app.status.clone()
    };
    frame.render_widget(
        Paragraph::new(Line::from(Span::styled(
            status_line,
            Style::default().fg(Color::Cyan),
        ))),
        rows[2],
    );
}

fn draw_footer(frame: &mut Frame, area: ratatui::layout::Rect, app: &App) {
    let line = match &app.prompt {
        Prompt::None | Prompt::Help => Line::from(Span::styled(
            "Tab views · / search · : cmd · Ctrl+P palette · F1 help · Space pause · s shuffle · q quit",
            Style::default().fg(Color::DarkGray),
        )),
        Prompt::Search(text) => Line::from(vec![
            Span::styled("Search: ", Style::default().fg(Color::Yellow)),
            Span::raw(text.clone()),
            Span::styled("█", Style::default().fg(Color::Yellow)),
        ]),
        Prompt::Command(text) => Line::from(vec![
            Span::styled(": ", Style::default().fg(Color::Yellow)),
            Span::raw(text.clone()),
            Span::styled("█", Style::default().fg(Color::Yellow)),
        ]),
        Prompt::Palette { query, .. } => Line::from(vec![
            Span::styled("⌘ ", Style::default().fg(Color::Yellow)),
            Span::raw(query.clone()),
            Span::styled("█", Style::default().fg(Color::Yellow)),
        ]),
    };
    frame.render_widget(Paragraph::new(line), area);
}

fn shuffle_tracks<T>(items: &mut [T]) {
    if items.len() < 2 {
        return;
    }
    let mut state = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0x9e37_79b9_7f4a_7c15)
        ^ (items.as_ptr() as usize as u64);
    if state == 0 {
        state = 0x9e37_79b9_7f4a_7c15;
    }
    for i in (1..items.len()).rev() {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let j = (state as usize) % (i + 1);
        items.swap(i, j);
    }
}

/// The visualizer, demoted to one row: 24 cells, one per band.
fn sparkline(app: &App) -> Line<'static> {
    const PARTIAL: [char; 9] = [' ', '▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
    let bars = app.audio.status.spectrum();
    let cells: String = bars
        .iter()
        .map(|v| PARTIAL[((v.clamp(0.0, 1.0)) * 8.0).round() as usize])
        .collect();
    Line::from(vec![
        Span::styled(format!(" {cells}"), Style::default().fg(Color::Cyan)),
        Span::styled(
            format!("  spectrum · vol {:.0}%", app.audio.volume() * 100.0),
            Style::default().fg(Color::DarkGray),
        ),
    ])
}

/// The Player view, design E: `now playing` beside `lyrics · synced` (or the visualizer,
/// on `v`), then one full-width queue card. The visualizer is only a 24-cell row inside
/// the now-playing card. Narrow or short terminals keep the stacked player.
fn draw_player_e(frame: &mut Frame, area: ratatui::layout::Rect, app: &App) {
    if area.width < 96 || area.height < 14 {
        draw_player(frame, area, app);
        return;
    }
    let rows = Layout::vertical([Constraint::Length(9), Constraint::Min(5)]).split(area);
    let cards =
        Layout::horizontal([Constraint::Percentage(50), Constraint::Percentage(50)]).split(rows[0]);
    draw_now_playing_card(frame, cards[0], app);
    draw_stage_card(frame, cards[1], app);
    draw_queue_card(frame, rows[1], app);
}

/// The `now playing` card: title, artist · album, progress, the sparkline row, transport.
fn draw_now_playing_card(frame: &mut Frame, area: ratatui::layout::Rect, app: &App) {
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::DarkGray))
        .title("now playing");
    let inner = block.inner(area);
    frame.render_widget(block, area);
    let track = app.current.as_ref();
    let w = inner.width as usize;
    let mut lines: Vec<Line<'static>> = Vec::with_capacity(7);

    lines.push(Line::from(Span::styled(
        format!(
            " {}",
            track.map_or_else(|| "Nothing playing".to_string(), |t| t.title.clone())
        ),
        Style::default()
            .fg(Color::White)
            .add_modifier(Modifier::BOLD),
    )));
    let sub = match track {
        Some(t) => match &t.album {
            Some(a) if !a.name.is_empty() => format!(" {} · {}", t.artist_line(), a.name),
            _ => format!(" {}", t.artist_line()),
        },
        None => " Choose a track from Home, Search or Library".to_string(),
    };
    lines.push(Line::from(Span::styled(
        sub,
        Style::default().fg(Color::Gray),
    )));

    let pos = app.audio.status.position();
    let dur = app
        .audio
        .status
        .duration()
        .or_else(|| track.and_then(|t| t.duration.map(|d| Duration::from_secs(d as u64))));
    let ratio = match dur {
        Some(d) if !d.is_zero() => (pos.as_secs_f64() / d.as_secs_f64()).clamp(0.0, 1.0),
        _ => 0.0,
    };
    let elapsed = fmt_time(pos);
    let remaining = dur.map_or_else(
        || "--:--".to_string(),
        |d| format!("-{}", fmt_time(d.saturating_sub(pos))),
    );
    let bar_w = w.saturating_sub(elapsed.chars().count() + remaining.chars().count() + 4);
    let filled = ((ratio * bar_w as f64).round() as usize).min(bar_w);
    lines.push(Line::from(vec![
        Span::styled(format!(" {elapsed} "), Style::default().fg(Color::Gray)),
        Span::styled("█".repeat(filled), Style::default().fg(Color::Green)),
        Span::styled(
            "░".repeat(bar_w - filled),
            Style::default().fg(Color::DarkGray),
        ),
        Span::styled(format!(" {remaining}"), Style::default().fg(Color::Gray)),
    ]));

    lines.push(sparkline(app));

    let playing = app.audio.status.playing.load(Ordering::Relaxed);
    let play_label = if app.buffering {
        "◌ buffering"
    } else if playing {
        "⏸ pause"
    } else {
        "▶ play"
    };
    let shuffle_style = if app.shuffle {
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD)
    } else {
        Style::default().fg(Color::DarkGray)
    };
    let shuffle_label = if app.shuffle {
        "● shuffle on"
    } else {
        "○ shuffle off"
    };
    let repeat_label = match app.repeat {
        Repeat::Off => "repeat off",
        Repeat::All => "repeat all",
        Repeat::One => "repeat one",
    };
    let repeat_style = if app.repeat == Repeat::Off {
        Style::default().fg(Color::DarkGray)
    } else {
        Style::default().fg(Color::Cyan)
    };
    lines.push(Line::from(vec![
        Span::raw(" "),
        Span::styled("⏮", Style::default().fg(Color::Gray)),
        Span::raw("  "),
        Span::styled(
            play_label,
            Style::default()
                .fg(Color::Black)
                .bg(Color::White)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw("  "),
        Span::styled("⏭", Style::default().fg(Color::Gray)),
        Span::raw("   "),
        Span::styled(shuffle_label, shuffle_style),
        Span::raw("   "),
        Span::styled(repeat_label, repeat_style),
    ]));

    let format = track.map_or("", |t| if t.music_video { "video" } else { "song" });
    let last = if format.is_empty() {
        " gapless on".to_string()
    } else {
        format!(" gapless on · yt music · {format}")
    };
    lines.push(Line::from(Span::styled(
        last,
        Style::default().fg(Color::DarkGray),
    )));

    frame.render_widget(Paragraph::new(lines), inner);
}

/// The right card: synced lyrics, or the visualizer when `v` switches the stage over.
fn draw_stage_card(frame: &mut Frame, area: ratatui::layout::Rect, app: &App) {
    let title = if app.stage_lyrics {
        "lyrics · synced"
    } else {
        "visualizer"
    };
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::DarkGray))
        .title(title);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if app.stage_lyrics {
        draw_lyrics_content(frame, inner, app);
    } else {
        draw_visualizer(frame, inner, app);
    }
}

/// The one queue view: every track, the playing one marked ▶, scrolled to it.
fn draw_queue_card(frame: &mut Frame, area: ratatui::layout::Rect, app: &App) {
    let total: u32 = app.queue.iter().filter_map(|t| t.duration).sum();
    let title = if total > 0 {
        format!(
            "queue · {} tracks · {}",
            app.queue.len(),
            fmt_time(Duration::from_secs(total as u64))
        )
    } else {
        format!("queue · {} tracks", app.queue.len())
    };
    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::DarkGray))
        .title(title);
    if app.queue.is_empty() {
        frame.render_widget(
            Paragraph::new(Span::styled(
                " Queue is empty — press Enter on a track from Home, Search or Library",
                Style::default().fg(Color::DarkGray),
            ))
            .block(block),
            area,
        );
        return;
    }
    let inner_w = area.width.saturating_sub(2) as usize;
    let cursor = app.queue_cursor.filter(|&i| i < app.queue.len());
    let items: Vec<ListItem> = app
        .queue
        .iter()
        .enumerate()
        .map(|(i, t)| {
            let current = app.queue_index == Some(i);
            let dur = fmt_track_dur(t);
            let marker = if current { "▶" } else { " " };
            let left = format!(" {marker} {:02} {} — {}", i + 1, t.title, t.artist_line());
            let room = inner_w.saturating_sub(dur.chars().count() + 1);
            let left = if left.chars().count() > room {
                let mut s: String = left.chars().take(room.saturating_sub(1)).collect();
                s.push('…');
                s
            } else {
                left
            };
            let pad = room.saturating_sub(left.chars().count());
            let text = format!("{left}{}{dur}", " ".repeat(pad));
            let style = match (current, cursor.is_some()) {
                // With a cursor on the card, the playing row is cyan and the cursor's row
                // takes the yellow highlight below.
                (true, true) => Style::default()
                    .fg(Color::Cyan)
                    .add_modifier(Modifier::BOLD),
                (true, false) => Style::default()
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::BOLD),
                _ => Style::default(),
            };
            ListItem::new(Line::from(Span::styled(text, style)))
        })
        .collect();
    let mut state = ListState::default();
    state.select(
        cursor
            .or(app.queue_index)
            .or(if app.queue.is_empty() { None } else { Some(0) }),
    );
    let list = List::new(items).block(block).highlight_style(
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD),
    );
    frame.render_stateful_widget(list, area, &mut state);
}

/// The status row above the hints: what the app last said, and the `v` toggle reminder.
fn draw_player_status(frame: &mut Frame, area: ratatui::layout::Rect, app: &App) {
    let hint = "v switch visualizer / lyrics ";
    let status = if app.buffering {
        " Buffering…".to_string()
    } else if app.status.is_empty() {
        " ".to_string()
    } else {
        format!(" {}", app.status)
    };
    let hint_len = hint.chars().count() as u16;
    if area.width > hint_len + 8 {
        let cols =
            Layout::horizontal([Constraint::Min(0), Constraint::Length(hint_len)]).split(area);
        frame.render_widget(
            Paragraph::new(Span::styled(status, Style::default().fg(Color::Cyan))),
            cols[0],
        );
        frame.render_widget(
            Paragraph::new(Span::styled(hint, Style::default().fg(Color::DarkGray)))
                .alignment(Alignment::Right),
            cols[1],
        );
    } else {
        frame.render_widget(
            Paragraph::new(Span::styled(status, Style::default().fg(Color::Cyan))),
            area,
        );
    }
}

fn draw_player(frame: &mut Frame, area: ratatui::layout::Rect, app: &App) {
    let rows = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Length(2),
        Constraint::Length(1),
        Constraint::Min(6),
        Constraint::Length(3),
    ])
    .split(area);
    let track = app.current.as_ref();
    let playing = app.audio.status.playing.load(Ordering::Relaxed);

    let meta_left = if let Some(i) = app.queue_index {
        format!(
            " track {} / {} · {}",
            i + 1,
            app.queue.len(),
            if app.shuffle { "shuffled" } else { "queue" }
        )
    } else {
        " nothing playing".to_string()
    };
    let meta_right = track
        .map(|t| {
            app.audio
                .status
                .duration()
                .or_else(|| t.duration.map(|d| Duration::from_secs(d as u64)))
                .map(|d| format!("{} ", fmt_time(d)))
                .unwrap_or_default()
        })
        .unwrap_or_default();
    let meta_right_len = meta_right.chars().count();
    if meta_right_len > 0 && rows[0].width as usize > meta_right_len + 8 {
        let parts = Layout::horizontal([
            Constraint::Min(0),
            Constraint::Length(meta_right_len as u16),
        ])
        .split(rows[0]);
        frame.render_widget(
            Paragraph::new(Span::styled(
                meta_left,
                Style::default().fg(Color::DarkGray),
            )),
            parts[0],
        );
        frame.render_widget(
            Paragraph::new(Span::styled(
                meta_right,
                Style::default().fg(Color::DarkGray),
            ))
            .alignment(Alignment::Right),
            parts[1],
        );
    } else {
        frame.render_widget(
            Paragraph::new(Span::styled(
                meta_left,
                Style::default().fg(Color::DarkGray),
            )),
            rows[0],
        );
    }

    if let Some(t) = track {
        frame.render_widget(
            Paragraph::new(Span::styled(
                format!(" {}", t.title),
                Style::default()
                    .fg(Color::White)
                    .add_modifier(Modifier::BOLD),
            )),
            rows[1],
        );
        frame.render_widget(
            Paragraph::new(Span::styled(
                format!(" {}", t.artist_line()),
                Style::default().fg(Color::Gray),
            )),
            rows[2],
        );
        let album_line = t
            .album
            .as_ref()
            .map(|a| format!(" {}", a.name))
            .unwrap_or_default();
        frame.render_widget(
            Paragraph::new(Span::styled(
                album_line,
                Style::default().fg(Color::DarkGray),
            )),
            rows[3],
        );
        let format_line = format!(
            " yt music · {} · vol {:.0}%",
            if t.music_video { "video" } else { "song" },
            app.audio.volume() * 100.0
        );
        frame.render_widget(
            Paragraph::new(Span::styled(
                format_line,
                Style::default().fg(Color::DarkGray),
            )),
            rows[4],
        );
    } else {
        frame.render_widget(
            Paragraph::new(Span::styled(
                " Nothing playing",
                Style::default()
                    .fg(Color::White)
                    .add_modifier(Modifier::BOLD),
            )),
            rows[1],
        );
        frame.render_widget(
            Paragraph::new(Span::styled(
                " Choose a track from Home, Search or Library",
                Style::default().fg(Color::DarkGray),
            )),
            rows[2],
        );
    }

    let pos = app.audio.status.position();
    let dur = app
        .audio
        .status
        .duration()
        .or_else(|| track.and_then(|t| t.duration.map(|d| Duration::from_secs(d as u64))));
    let ratio = match dur {
        Some(d) if !d.is_zero() => (pos.as_secs_f64() / d.as_secs_f64()).clamp(0.0, 1.0),
        _ => 0.0,
    };
    let prog_rows = Layout::vertical([Constraint::Length(1), Constraint::Length(1)]).split(rows[5]);
    let bar_width = prog_rows[0].width.saturating_sub(2) as usize;
    let filled = ((ratio * bar_width as f64).round() as usize).min(bar_width);
    let bar_line = Line::from(vec![
        Span::raw(" "),
        Span::styled("█".repeat(filled), Style::default().fg(Color::Green)),
        Span::styled(
            "░".repeat(bar_width - filled),
            Style::default().fg(Color::DarkGray),
        ),
    ]);
    frame.render_widget(Paragraph::new(bar_line), prog_rows[0]);
    let elapsed = fmt_time(pos);
    let remaining = dur
        .map(|d| format!("-{} remaining ", fmt_time(d.saturating_sub(pos))))
        .unwrap_or_else(|| "--:-- remaining ".to_string());
    let rem_len = remaining.chars().count() as u16;
    let times =
        Layout::horizontal([Constraint::Min(0), Constraint::Length(rem_len)]).split(prog_rows[1]);
    frame.render_widget(
        Paragraph::new(Span::styled(
            format!(" {elapsed} elapsed"),
            Style::default().fg(Color::Gray),
        )),
        times[0],
    );
    frame.render_widget(
        Paragraph::new(Span::styled(remaining, Style::default().fg(Color::Gray)))
            .alignment(Alignment::Right),
        times[1],
    );

    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::DarkGray));
    let inner = block.inner(rows[7]);
    frame.render_widget(block, rows[7]);
    let stage_rows = Layout::vertical([Constraint::Length(1), Constraint::Min(1)]).split(inner);
    let viz_style = if !app.stage_lyrics {
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD)
    } else {
        Style::default().fg(Color::DarkGray)
    };
    let lyr_style = if app.stage_lyrics {
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD)
    } else {
        Style::default().fg(Color::DarkGray)
    };
    let hint = "v switch visualizer / lyrics ";
    let tabs = Line::from(vec![
        Span::raw(" "),
        Span::styled("visualizer", viz_style),
        Span::raw("  "),
        Span::styled("lyrics", lyr_style),
    ]);
    if stage_rows[0].width as usize > hint.len() + 24 {
        let head = Layout::horizontal([Constraint::Min(0), Constraint::Length(hint.len() as u16)])
            .split(stage_rows[0]);
        frame.render_widget(Paragraph::new(tabs), head[0]);
        frame.render_widget(
            Paragraph::new(Span::styled(hint, Style::default().fg(Color::DarkGray)))
                .alignment(Alignment::Right),
            head[1],
        );
    } else {
        frame.render_widget(Paragraph::new(tabs), stage_rows[0]);
    }
    if app.stage_lyrics {
        draw_lyrics_content(frame, stage_rows[1], app);
    } else {
        draw_visualizer(frame, stage_rows[1], app);
    }

    let ctl = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Length(1),
    ])
    .split(rows[8]);
    let play_label = if app.buffering {
        "◌ buffering"
    } else if playing {
        "⏸ pause"
    } else {
        "▶ play"
    };
    let play_style = Style::default()
        .fg(Color::Black)
        .bg(Color::White)
        .add_modifier(Modifier::BOLD);
    let transport = Line::from(vec![
        Span::raw(" "),
        Span::styled("⏮", Style::default().fg(Color::Gray)),
        Span::raw("  "),
        Span::styled(play_label, play_style),
        Span::raw("  "),
        Span::styled("⏭", Style::default().fg(Color::Gray)),
    ]);
    let vol = app.audio.volume().clamp(0.0, 1.0);
    let vw = 10usize;
    let vf = ((vol * vw as f32).round() as usize).min(vw);
    let vol_text = format!(" {:>3.0}% ", vol * 100.0);
    let vol_width = 4 + vw + vol_text.chars().count();
    let ctl_top = Layout::horizontal([Constraint::Min(0), Constraint::Length(vol_width as u16)])
        .split(ctl[0]);
    frame.render_widget(Paragraph::new(transport), ctl_top[0]);
    let vol_line = Line::from(vec![
        Span::styled("vol ", Style::default().fg(Color::DarkGray)),
        Span::styled("█".repeat(vf), Style::default().fg(Color::Cyan)),
        Span::styled("░".repeat(vw - vf), Style::default().fg(Color::DarkGray)),
        Span::styled(vol_text, Style::default().fg(Color::DarkGray)),
    ]);
    frame.render_widget(Paragraph::new(vol_line), ctl_top[1]);

    let shuffle_style = if app.shuffle {
        Style::default()
            .fg(Color::Yellow)
            .add_modifier(Modifier::BOLD)
    } else {
        Style::default().fg(Color::DarkGray)
    };
    let shuffle_label = if app.shuffle {
        "● shuffle on"
    } else {
        "○ shuffle off"
    };
    let repeat_label = match app.repeat {
        Repeat::Off => "repeat off",
        Repeat::All => "repeat all",
        Repeat::One => "repeat one",
    };
    let repeat_style = if app.repeat == Repeat::Off {
        Style::default().fg(Color::DarkGray)
    } else {
        Style::default().fg(Color::Cyan)
    };
    let modes = Line::from(vec![
        Span::raw(" "),
        Span::styled(shuffle_label, shuffle_style),
        Span::raw("   "),
        Span::styled(repeat_label, repeat_style),
        Span::raw("   "),
        Span::styled("gapless on", Style::default().fg(Color::DarkGray)),
        Span::raw("   "),
        Span::styled(
            if app.stage_lyrics {
                "lyrics stage"
            } else {
                "visualizer stage"
            },
            Style::default().fg(Color::DarkGray),
        ),
    ]);
    frame.render_widget(Paragraph::new(modes), ctl[1]);

    let status_line = if app.buffering {
        " Buffering…".to_string()
    } else if !app.status.is_empty() {
        format!(" {}", app.status)
    } else {
        String::new()
    };
    frame.render_widget(
        Paragraph::new(Span::styled(status_line, Style::default().fg(Color::Cyan))),
        ctl[2],
    );
}

fn draw_visualizer(frame: &mut Frame, area: ratatui::layout::Rect, app: &App) {
    if app.current.is_none() {
        frame.render_widget(
            Paragraph::new(Span::styled(
                " Nothing playing — choose a track from Home, Search or Library",
                Style::default().fg(Color::DarkGray),
            )),
            area,
        );
        return;
    }
    if area.height < 3 {
        return;
    }
    let rows = Layout::vertical([
        Constraint::Length(1),
        Constraint::Min(1),
        Constraint::Length(1),
    ])
    .split(area);
    let playing = app.audio.status.playing.load(Ordering::Relaxed);
    let head_label = if app.buffering {
        "buffering…"
    } else if playing {
        "spectrum · 48 kHz stereo"
    } else {
        "spectrum · paused"
    };
    let head = Line::from(vec![
        Span::raw(" "),
        Span::styled(head_label, Style::default().fg(Color::DarkGray)),
        Span::raw("   "),
        Span::styled(
            format!("vol {:.0}%", app.audio.volume() * 100.0),
            Style::default().fg(Color::DarkGray),
        ),
    ]);
    frame.render_widget(Paragraph::new(head), rows[0]);

    let max_h = rows[1].height.max(1) as usize;
    let width = rows[1].width.saturating_sub(2) as usize;
    let bars = app.audio.status.spectrum();
    let bar_w = if width >= 72 { 2 } else { 1 };
    let gap = if width >= 48 { 1 } else { 0 };
    let per = bar_w + gap;
    let count = if per == 0 {
        1
    } else {
        (width / per).clamp(1, bars.len())
    };
    let vals: Vec<f32> = (0..count)
        .map(|i| {
            let idx = if count == 1 {
                0
            } else {
                i * (bars.len() - 1) / (count - 1)
            };
            let v = bars[idx].clamp(0.0, 1.0);
            if playing { v } else { v * 0.25 }
        })
        .collect();
    let mut lines = Vec::with_capacity(max_h);
    for row in 0..max_h {
        let mut spans = Vec::with_capacity(count * 2 + 1);
        spans.push(Span::raw(" "));
        for &v in &vals {
            let level = (v * max_h as f32).round() as usize;
            let filled = level > 0 && row + level >= max_h;
            let style = if filled {
                if row + level == max_h || v >= 0.78 {
                    Style::default().fg(Color::Yellow)
                } else {
                    Style::default().fg(Color::Cyan)
                }
            } else {
                Style::default().fg(Color::DarkGray)
            };
            let cells = if filled {
                "█".repeat(bar_w)
            } else {
                " ".repeat(bar_w)
            };
            spans.push(Span::styled(cells, style));
            if gap > 0 {
                spans.push(Span::raw(" "));
            }
        }
        lines.push(Line::from(spans));
    }
    frame.render_widget(Paragraph::new(lines), rows[1]);

    frame.render_widget(
        Paragraph::new(Line::from(Span::styled(
            " 20 Hz · 40 · 80 · 160 · 320 · 640 · 1.2k · 2.5k · 5k · 10k · 20k",
            Style::default().fg(Color::DarkGray),
        ))),
        rows[2],
    );
}

fn draw_lyrics_content(frame: &mut Frame, area: ratatui::layout::Rect, app: &App) {
    let Some(lyrics) = &app.lyrics else {
        let msg = if app.current.is_none() {
            "Nothing playing"
        } else {
            "Loading lyrics…"
        };
        frame.render_widget(
            Paragraph::new(Span::styled(
                format!(" {msg}"),
                Style::default().fg(Color::DarkGray),
            )),
            area,
        );
        return;
    };
    let Some(source) = lyrics.sources.first() else {
        frame.render_widget(
            Paragraph::new(Span::styled(
                " No lyrics found",
                Style::default().fg(Color::DarkGray),
            )),
            area,
        );
        return;
    };
    let lines = &source.lines;
    if lines.is_empty() {
        frame.render_widget(
            Paragraph::new(Span::styled(
                " No lyrics found",
                Style::default().fg(Color::DarkGray),
            )),
            area,
        );
        return;
    }
    let pos_ms = app.audio.status.position().as_millis() as i32;
    let active = if source.sync == Sync::None {
        None
    } else {
        lines
            .iter()
            .enumerate()
            .filter(|(_, l)| !l.instrumental && !l.text.trim().is_empty())
            .rfind(|(_, l)| l.start <= pos_ms)
            .map(|(i, _)| i)
    };
    let items: Vec<ListItem> = lines
        .iter()
        .enumerate()
        .map(|(i, l)| {
            let text = if l.instrumental || l.text.trim().is_empty() {
                "♪".to_string()
            } else {
                l.text.clone()
            };
            let style = if active == Some(i) {
                Style::default()
                    .fg(Color::White)
                    .add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(Color::DarkGray)
            };
            ListItem::new(Line::from(Span::styled(format!(" {text}"), style)))
        })
        .collect();
    let mut state = ListState::default();
    state.select(active);
    let widget = List::new(items).highlight_symbol("▌ ").highlight_style(
        Style::default()
            .fg(Color::White)
            .add_modifier(Modifier::BOLD),
    );
    frame.render_stateful_widget(widget, area, &mut state);
}

fn queue_row_line(marker: &str, track: &Track, style: Style) -> Line<'static> {
    let dur = fmt_track_dur(track);
    let mut spans = vec![
        Span::styled(format!(" {marker:>3} "), style),
        Span::styled(track.title.clone(), style),
        Span::styled(format!(" — {} ", track.artist_line()), style),
    ];
    if !dur.is_empty() {
        spans.push(Span::styled(format!("[{dur}]"), style));
    }
    Line::from(spans)
}
