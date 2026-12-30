//! Network side: a small tokio runtime talking to YouTube Music (`ytmapi`/`ytm`).
//!
//! The UI sends `Req`s and drains `Resp`s once per frame; every response wakes the UI.
//! Playback resolution also lives here: resolve stream → start progressive download →
//! build the decoder on a blocking thread → hand it to the audio engine.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crossbeam_channel::Sender;
use tokio::runtime::Runtime;

use crate::audio::{AudioCmd, AudioHandle};
use crate::innertube::Want;
use crate::link::Link;
use crate::lyrics::{self, LyricsSet};
use crate::model::{self, Card, Target, Thumb, Track, sized};
use crate::stream::{self, Shared};
use crate::{innertube, jsc, webmusic, ytdlp, ytm, ytmapi};

#[derive(Default)]
pub struct UnlikeVersions {
    /// The known music videos that Liked Music lists as their audio versions.
    pub stand_ins: HashMap<String, String>,
    /// Uploads that received a new rating while these unlikes were pending.
    pub keep: HashSet<String>,
}

pub enum Req {
    /// An own playlist's suggested songs, for request `generation` as the account of `epoch`:
    /// the first batch from the token its page named, or with `refresh` the next batch.
    Suggestions {
        playlist_id: String,
        token: String,
        refresh: bool,
        generation: u64,
        epoch: u64,
    },
    /// Home feed, optionally filtered by a mood chip's params, and whether music videos are
    /// kept in (Show music videos on Home, as it is when asked).
    Home(Option<String>, bool),
    /// Home's next page, with the same switch.
    HomeMore(String, bool),
    MoreQuickPicks(String),
    Explore(Vec<String>),
    /// A Moods & genres category, by its browse params.
    Mood(String),
    Search(String),
    /// A search sent signed out even when signed in (the Spotify import's Search buttons).
    SearchSignedOut(String),
    /// A search of only your library or only your uploads.
    SearchIn {
        query: String,
        scope: ytm::Scope,
    },
    /// The next page of a filtered search, by the token of the section it belongs to.
    SearchMore {
        query: String,
        scope: ytm::Scope,
        section: SearchSection,
        token: String,
    },
    /// Suggestions for a query; `round` comes back with them, so stale ones can be dropped.
    Suggest {
        query: String,
        round: u64,
    },
    /// What a pasted link (a `Link::Song` or `Link::Resolve`) stands for.
    Link {
        link: Link,
        to: LinkUse,
    },
    /// Remove a past search (its token) from the account's history.
    ForgetSearch(String),
    /// `load` comes back with the album, so an older answer can't replace a newer one.
    Album {
        id: String,
        load: u64,
    },
    Artist(String),
    ArtistReleases {
        id: String,
        asked: std::time::Instant,
        shelf: usize,
        source: ArtistReleaseSource,
    },
    /// `stream`: send the first page as soon as it's in and the rest as they come,
    /// rather than all of it at the end.
    Playlist {
        id: String,
        load: u64,
        stream: bool,
    },
    Library,
    History,
    /// Songs the account uploaded to YouTube Music.
    Uploads,
    /// The signed-in account's name and photo.
    Account,
    /// The channels the signed-in Google account can act as.
    Channels,
    /// Act as another of them from now on: a brand channel's page id, or `None` for the
    /// account's own channel. `epoch`: the list's, picked from.
    SwitchChannel {
        page_id: Option<String>,
        epoch: u64,
    },
    /// The queue another device left off with (YouTube Music's own cross-device queue).
    ServerQueue,
    SongRating {
        video_id: String,
        round: u64,
    },
    /// Upload audio files to the account's library.
    Upload(Vec<PathBuf>),
    /// A song's lyrics. `edit`: the newest custom-lyrics edit the song had when asked
    /// (see `lyrics_edit`), given back so a late answer doesn't undo a newer one.
    Lyrics {
        track: Track,
        edit: u64,
    },
    /// Manual lyrics search with user-supplied metadata (`generation` matches the response).
    ManualLyricsSearch {
        video_id: String,
        title: String,
        artist: String,
        album: Option<String>,
        duration: Option<u32>,
        generation: u64,
    },
    /// Save user-chosen or imported lyrics for a track. `edit` orders it among the song's
    /// other saves and resets: an older one finishing later doesn't undo it.
    SaveCustomLyrics {
        video_id: String,
        lyrics: lyrics::Lyrics,
        edit: u64,
    },
    /// Clear saved custom lyrics for a track and re-fetch automatic lyrics (`edit` as above).
    ClearCustomLyrics {
        track: Track,
        edit: u64,
    },
    /// An artist's picture, for the badge on Discord's card: `id`'s, looked up by `name`.
    ArtistPicture {
        id: String,
        name: String,
    },
    /// Radio seeded from a track (`seed`, its id); appended to the queue. `song_of`: the
    /// track, when it's a music video to play as its song: the song's radio is asked for.
    /// `mix`: a list's own mix to take the radio from instead of the seed's (see `ytm::radio`).
    /// `ask`: which ask it is, given back with the answer (`Resp::Radio`, `RadioFailed`).
    Radio {
        seed: String,
        song_of: Option<Track>,
        smart: bool,
        mix: Option<String>,
        ask: u64,
    },
    /// A song's first page of comments (now playing's Comments panel).
    Comments {
        video_id: String,
    },
    /// Related songs, playlists, and artists for a song (now playing's Related panel).
    Related {
        video_id: String,
        generation: u64,
        epoch: u64,
    },
    /// The next page of a comments list (more comments, a comment's replies, another
    /// sort), from its `next` continuation token.
    CommentsPage {
        token: String,
    },
    /// A comment call as the account: `comment/create_comment`, `comment/create_comment_reply`
    /// or `comment/perform_comment_action` (like, unlike). `tag` comes back as the
    /// `CommentsPage` token.
    CommentAction {
        endpoint: String,
        body: serde_json::Value,
        tag: String,
    },
    /// Fetch an album/playlist and play it from the start.
    PlayCollection {
        target: Target,
    },
    /// `at`: start position (non-zero when resuming last session's song). `report`: tell
    /// YouTube about the play (not when picking up a song already counted). `song_of`:
    /// the track, when it's a music video to play as its song version if one is found.
    /// `song`: the song version already playing for the music video `video_id` (picked up
    /// mid-song): played without a lookup, and the video if it won't.
    Play {
        video_id: String,
        generation: u64,
        at: std::time::Duration,
        report: bool,
        song_of: Option<Track>,
        song: Option<Box<Track>>,
    },
    /// The album of a song whose listing didn't name one (a song played from a card).
    SongAlbum(String),
    /// Resolve and download a track ahead of time so skipping to it is instant.
    /// `restored`: it's last session's song, paused there at this position: Play starts it.
    Prefetch {
        video_id: String,
        song_of: Option<Track>,
        restored: Option<std::time::Duration>,
    },
    /// Open and queue the next track's decoder ahead of the current song's end for gapless playback.
    StageNext {
        video_id: String,
        after: u64,
        generation: u64,
        song_of: Option<Track>,
        fallback_duration_ms: u64,
    },
    /// A staged gapless track began playing: promote its buffer to `current` and report the play.
    GaplessStarted {
        video_id: String,
        generation: u64,
    },
    Like {
        video_id: String,
        like: bool,
    },
    /// Take away the likes of a music video and the song version standing in for it.
    UnlikeBoth {
        song: String,
        video: String,
    },
    /// Several likes (or unlikes) one after another, for a selection.
    LikeMany {
        video_ids: Vec<String>,
        like: bool,
        versions: UnlikeVersions,
    },
    Dislike {
        video_id: String,
        skip_generation: Option<u64>,
    },
    RemoveRating {
        video_id: String,
        was_disliked: bool,
    },
    CreatePlaylist {
        title: String,
        video_ids: Vec<String>,
    },
    /// `cover`: its picture changed too.
    EditPlaylist {
        id: String,
        title: String,
        description: String,
        privacy: Option<String>,
        cover: Option<CoverChange>,
    },
    /// Save one of your playlist's sort orders to it ([`PlaylistSort::actions`]).
    SortPlaylist {
        id: String,
        actions: serde_json::Value,
    },
    /// `done`: the Add to playlist dialog's Done sent it.
    AddToPlaylist {
        playlist_id: String,
        tracks: Vec<Track>,
        duplicates: ytm::Duplicates,
        done: bool,
    },
    /// Which of the account's playlists have the song, for the Add to playlist dialog's ticks.
    PlaylistsWith(String),
    /// `(videoId, setVideoId)` entries to take out of the playlist (a song without its
    /// setVideoId, an empty one, goes wherever it is).
    RemoveFromPlaylist {
        playlist_id: String,
        items: Vec<(String, String)>,
    },
    /// Move an entry to just before another, or to the end.
    MoveInPlaylist {
        playlist_id: String,
        move_id: u64,
        set_id: String,
        before: Option<String>,
    },
    DeletePlaylist(String),
    /// An uploaded song (`Track::upload`), and its title for the error.
    DeleteUpload {
        entity: String,
        title: String,
    },
    /// A song's credits (its menu's Song info); a music video's are its song's.
    Credits(Track),
    /// A playlist's collaboration settings and invite link.
    Collaboration(String),
    SetCollaboration {
        info: ytm::Collaboration,
        change: ytm::CollabChange,
    },
    /// A song (to Library › Songs), an album or someone else's playlist.
    SaveToLibrary {
        target: Target,
        save: bool,
    },
    /// Pin a Listen again item to the Speed dial (`pin`), or unpin it.
    SpeedDial {
        target: Target,
        pin: bool,
    },
    Subscribe {
        channel_id: String,
        on: bool,
    },
    SetCookie(String),
    Logout,
    /// Whether YouTube Music can be reached now, asked while a page says it can't (#366).
    Reachable,
}

impl Req {
    fn name(&self) -> &'static str {
        match self {
            Req::Home(..) | Req::HomeMore(..) => crate::tr!("settings-home"),
            Req::MoreQuickPicks(_) => crate::tr!("nav-quick-picks"),
            Req::Explore(_) => crate::tr!("nav-explore"),
            Req::Mood(_) => crate::tr!("nav-mood-genres"),
            Req::Search(_)
            | Req::SearchSignedOut(_)
            | Req::SearchIn { .. }
            | Req::SearchMore { .. } => crate::tr!("settings-search"),
            Req::Suggest { .. } => crate::tr!("settings-search"),
            Req::ForgetSearch(_) => crate::tr!("nav-remove-recent-search"),
            Req::Album { .. } | Req::SongAlbum(_) => crate::tr!("ui-album"),
            Req::Artist(_) | Req::ArtistReleases { .. } => crate::tr!("ui-artist"),
            Req::Playlist { .. } => crate::tr!("transfer-playlist"),
            Req::Library => crate::tr!("nav-library"),
            Req::History => crate::tr!("nav-history"),
            Req::Uploads => crate::tr!("nav-uploads"),
            Req::Account => crate::tr!("settings-account"),
            Req::Channels => crate::tr!("settings-channel"),
            Req::SwitchChannel { .. } => crate::tr!("backend-channel-switch"),
            Req::ServerQueue => crate::tr!("ui-queue"),
            Req::SongRating { .. } => crate::tr!("backend-rating"),
            Req::Upload(_) => crate::tr!("nav-upload-music"),
            Req::Lyrics { .. }
            | Req::ManualLyricsSearch { .. }
            | Req::SaveCustomLyrics { .. }
            | Req::ClearCustomLyrics { .. } => crate::tr!("settings-lyrics"),
            Req::ArtistPicture { .. } => crate::tr!("discord-artist-photo"),
            Req::Radio { .. } => crate::tr!("ui-radio"),
            Req::Comments { .. } | Req::CommentsPage { .. } | Req::CommentAction { .. } => {
                crate::tr!("player-comments")
            }
            Req::Related { .. } => crate::tr!("player-related"),
            Req::Suggestions { .. } => crate::tr!("ui-suggested-songs"),
            Req::Link { .. } => crate::tr!("link-open"),
            Req::PlayCollection { .. } => crate::tr!("settings-playback"),
            Req::Play { .. } => crate::tr!("settings-playback"),
            Req::Prefetch { .. } | Req::StageNext { .. } | Req::GaplessStarted { .. } => {
                crate::tr!("settings-playback")
            }
            Req::Like { .. } | Req::LikeMany { .. } | Req::UnlikeBoth { .. } => {
                crate::tr!("ui-like")
            }
            Req::Dislike { .. } => crate::tr!("ui-dislike-song"),
            Req::RemoveRating { .. } => crate::tr!("backend-rating"),
            Req::CreatePlaylist { .. } => crate::tr!("transfer-create-playlist"),
            Req::EditPlaylist { .. } => crate::tr!("dialog-edit-playlist"),
            Req::SortPlaylist { .. } => crate::tr!("ui-sort"),
            Req::AddToPlaylist { .. } | Req::PlaylistsWith(_) => crate::tr!("ui-add-playlist"),
            Req::RemoveFromPlaylist { .. } => crate::tr!("ui-remove-playlist"),
            Req::MoveInPlaylist { .. } => crate::tr!("backend-move-playlist"),
            Req::DeletePlaylist(_) => crate::tr!("dialog-delete-playlist"),
            Req::DeleteUpload { .. } => crate::tr!("dialog-delete-upload"),
            Req::Credits(_) => crate::tr!("ui-song-info"),
            Req::Collaboration(_) => crate::tr!("ui-collaborate"),
            Req::SetCollaboration { .. } => crate::tr!("ui-collaborate"),
            Req::SaveToLibrary { save: true, .. } => crate::tr!("ui-save-library"),
            Req::SaveToLibrary { save: false, .. } => crate::tr!("ui-remove-library"),
            Req::SpeedDial { pin: true, .. } => crate::tr!("widget-pin-speed-dial"),
            Req::SpeedDial { pin: false, .. } => crate::tr!("widget-unpin-speed-dial"),
            Req::Subscribe { .. } => crate::tr!("ui-subscribe"),
            Req::SetCookie(_) => crate::tr!("nav-sign-in"),
            Req::Logout => crate::tr!("settings-sign-out"),
            Req::Reachable => crate::tr!("settings-network"),
        }
    }

    /// Background requests fail quietly (logged, no toast).
    fn quiet(&self) -> bool {
        matches!(
            self,
            Req::Suggest { .. }
                | Req::Suggestions { .. }
                | Req::Account
                | Req::Channels
                | Req::ServerQueue
                | Req::SongRating { .. }
                | Req::Radio { smart: true, .. }
                | Req::Prefetch { .. }
                | Req::StageNext { .. }
                | Req::GaplessStarted { .. }
                | Req::HomeMore(..)
                | Req::Lyrics { .. }
                | Req::ArtistPicture { .. }
                | Req::Comments { .. }
                | Req::CommentsPage { .. }
                | Req::CommentAction { .. }
                | Req::Related { .. }
                | Req::Reachable
                | Req::SongAlbum(_)
        )
    }
}

/// The newest custom-lyrics edit (a save or reset) each song has had this run, so one that
/// finishes after a newer one doesn't undo it. Held while an edit writes; taken before
/// `downloads`' own lock.
static LYRICS_EDITS: std::sync::Mutex<Option<HashMap<String, u64>>> = std::sync::Mutex::new(None);

fn lyrics_edits() -> std::sync::MutexGuard<'static, Option<HashMap<String, u64>>> {
    LYRICS_EDITS.lock().unwrap_or_else(|e| e.into_inner())
}

/// Note `edit` as `video_id`'s newest, unless a newer one came first (false).
fn newest_edit(edits: &mut Option<HashMap<String, u64>>, video_id: &str, edit: u64) -> bool {
    let edits = edits.get_or_insert_default();
    if edits.get(video_id).is_some_and(|&newest| newest > edit) {
        return false;
    }
    edits.insert(video_id.to_owned(), edit);
    true
}

/// `video_id`'s newest lyrics edit (save or reset), to tell later whether one came since.
fn lyrics_edit_now(edits: &Option<HashMap<String, u64>>, video_id: &str) -> Option<u64> {
    edits.as_ref().and_then(|e| e.get(video_id)).copied()
}

/// What a link is looked up for.
#[derive(Clone, Copy, PartialEq)]
pub enum LinkUse {
    Open,
    /// Its song goes to the queue's end.
    Queue,
    /// Its song goes right after the one playing.
    PlayNext,
    /// Its song shows under the search box.
    Preview,
}

/// What a link turned out to be.
pub enum LinkTo {
    Page(Target),
    Song(Track),
    /// The song at this place in the album or playlist the link names.
    InList(Target, Vec<Track>, usize),
    /// Another service's song or album that no result surely is: what to search for.
    Search(String),
    /// A Spotify playlist's id, for the transfer.
    Transfer(String),
}

pub struct Explore {
    pub new_albums: Vec<Card>,
    /// Every new album and single, as YouTube Music's own page lists them: Show all's.
    pub new_all: Vec<Card>,
    pub charts: Vec<Card>,
    pub top: Vec<Track>,
    /// Moods & genres: the categories it opens.
    pub moods: Vec<ytm::MoodGroup>,
}

/// A search's list that opens in full from its Show all. The songs' and the videos' pages
/// turn over independently.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum SearchSection {
    Songs,
    Videos,
    /// Every artist, album or playlist found, where the page shows the few the search's
    /// own answer ranked.
    Artists,
    Albums,
    Playlists,
}

pub struct SearchResults {
    pub query: String,
    /// All of YouTube Music, or just your library or your uploads.
    pub scope: ytm::Scope,
    /// YouTube Music's own Top result for the search, when it answered with one.
    pub top: Option<Card>,
    /// The spelling its answer went by, or offers.
    pub spelling: Option<ytm::Spelling>,
    pub tracks: Vec<Track>,
    /// The token for the songs after these, while YouTube Music has more.
    pub tracks_more: Option<String>,
    /// Whether those songs are on their way.
    pub tracks_more_loading: bool,
    /// Videos, including uploads that have no song version (remixes, live sets).
    pub videos: Vec<Track>,
    /// The token for the videos after these, while YouTube Music has more.
    pub videos_more: Option<String>,
    /// Whether those videos are on their way.
    pub videos_more_loading: bool,
    pub albums: Vec<Card>,
    pub artists: Vec<Card>,
    pub playlists: Vec<Card>,
    /// Every artist, album and playlist the searches of each kind found, for Show all,
    /// when the shelves above are the few the search's own answer ranked.
    pub all_artists: Vec<Card>,
    pub all_albums: Vec<Card>,
    pub all_playlists: Vec<Card>,
    /// Playlists made by YouTube Music's listeners.
    pub community: Vec<Card>,
    /// Podcast shows and episodes, when podcasts are shown.
    pub podcasts: Vec<Card>,
    pub episodes: Vec<Track>,
}

/// An album or playlist page.
pub struct Collection {
    pub id: String,
    pub is_album: bool,
    /// Album's playlist ID for saving it to the account library.
    pub save_id: Option<String>,
    /// The list's own mix, which its Radio button plays (see `ytm::radio`).
    pub mix: Option<String>,
    pub title: String,
    pub subtitle: String,
    /// Album artists / playlist owner named in the subtitle, clickable.
    pub artists: Vec<model::Link>,
    pub description: Option<String>,
    pub thumbs: Vec<Thumb>,
    pub tracks: Vec<Track>,
    /// By row, the music video an album row stood for before its song took its place
    /// (`None`: the row wasn't swapped). Its credits link artists the album only names.
    pub album_credit_videos: Vec<Option<String>>,
    /// Each track's playlist entry id (`setVideoId`), for removing it; empty for albums.
    pub set_ids: Vec<Option<String>>,
    /// How many songs the playlist's header counts (unplayable ones too, so it can be more
    /// than `tracks`); kept in step with removals and unlikes made here.
    pub count: Option<u64>,
    /// The account's own playlist (editable), not one saved from someone else.
    pub owned: bool,
    /// Your own playlist's sort orders, from YouTube Music's menu. Empty for anything else.
    pub sorts: Vec<PlaylistSort>,
    /// The token that asks for your own playlist's suggested songs, from the page that
    /// listed it (see `ytm::playlist_suggestions`). `None` for anything else, or when
    /// YouTube Music offers none for it.
    pub suggestions_token: Option<String>,
}

/// One of YouTube Music's orders for your own playlist. Picking one saves it to the
/// playlist, as YouTube Music does, so it loads in that order everywhere. Manual ordering
/// brings the custom order back as it was.
pub struct PlaylistSort {
    pub name: String,
    /// The order it loads in now.
    pub on: bool,
    /// The custom order, the one songs can be dragged around in.
    pub manual: bool,
    /// What picking it sends to `browse/edit_playlist`.
    pub actions: serde_json::Value,
}

impl Collection {
    /// The video whose credits row `row` (playing `playback_id`) links its artists by: the
    /// music video it stood for, else the song itself. By row, as two rows can play one song.
    pub fn artist_credit_video<'a>(&'a self, row: usize, playback_id: &'a str) -> &'a str {
        self.album_credit_videos
            .get(row)
            .and_then(Option::as_deref)
            .unwrap_or(playback_id)
    }

    /// A podcast show: its page lists episodes.
    pub fn is_show(&self) -> bool {
        ytm::is_show(&self.id)
    }

    /// The number of tracks or episodes in this collection.
    pub fn item_count(&self, count: u64) -> String {
        if self.is_show() {
            crate::tr!("status-episodes", count = count)
        } else {
            crate::tr!("status-songs", count = count)
        }
    }

    /// The subtitle, with the song count for a playlist.
    pub fn byline(&self) -> String {
        match self.count {
            Some(n) if self.subtitle.is_empty() => self.item_count(n),
            Some(n) => format!("{} • {}", self.subtitle, self.item_count(n)),
            None => self.subtitle.clone(),
        }
    }

    /// Move row `from` to the gap `gap` between rows (0 is above the first), both counted
    /// before the move. Returns the entry moved and the one now after it (`None` at the
    /// end), which is how YouTube Music takes a move; `None`, with nothing moved, when
    /// they're out of range or it didn't say which entries they are.
    pub fn move_row(&mut self, from: usize, gap: usize) -> Option<(String, Option<String>)> {
        let n = self.tracks.len();
        if from >= n || gap > n || self.set_ids.len() != n {
            return None;
        }
        let entry = self.set_ids[from].clone()?;
        let next = if gap < n {
            Some(self.set_ids[gap].clone()?)
        } else {
            None
        };
        let to = if gap > from { gap - 1 } else { gap };
        let (t, set) = (self.tracks.remove(from), self.set_ids.remove(from));
        self.tracks.insert(to, t);
        self.set_ids.insert(to, set);
        Some((entry, next))
    }

    /// Take rows out (sorted indices), and out of the count.
    pub fn remove_rows(&mut self, rows: &[usize]) {
        for &i in rows.iter().rev() {
            if i < self.tracks.len() {
                self.tracks.remove(i);
                if i < self.set_ids.len() {
                    self.set_ids.remove(i);
                }
                self.count = self.count.map(|n| n.saturating_sub(1));
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArtistReleaseSource {
    pub browse_id: String,
    pub params: String,
    pub continuation: Option<String>,
    pub single: bool,
}

pub type ArtistReleasePage = (Vec<Card>, Option<String>);

pub enum ArtistReleaseLoad {
    Ready(ArtistReleaseSource),
    Loading(ArtistReleaseSource),
    Failed(ArtistReleaseSource),
    Exhausted,
}

pub struct ArtistReleaseShelf {
    pub title: String,
    pub cards: Vec<Card>,
    pub load: ArtistReleaseLoad,
}

impl ArtistReleaseShelf {
    pub fn start(&mut self) -> Option<ArtistReleaseSource> {
        let source = match &self.load {
            ArtistReleaseLoad::Ready(source) | ArtistReleaseLoad::Failed(source) => source.clone(),
            _ => return None,
        };
        self.load = ArtistReleaseLoad::Loading(source.clone());
        Some(source)
    }

    pub fn finish(&mut self, page: Option<ArtistReleasePage>, artist: &model::Link) {
        let ArtistReleaseLoad::Loading(source) = &self.load else {
            return;
        };
        let Some((cards, next)) = page else {
            self.load = ArtistReleaseLoad::Failed(source.clone());
            return;
        };
        let mut seen: HashSet<String> = self
            .cards
            .iter()
            .filter_map(|c| match &c.target {
                Target::Album(id) => Some(id.clone()),
                _ => None,
            })
            .collect();
        self.cards.extend(
            cards
                .into_iter()
                .filter(|c| matches!(&c.target, Target::Album(id) if seen.insert(id.clone())))
                .map(|c| ytm::artist_release_card(c, artist, source.single)),
        );
        self.load = match next {
            Some(next) => ArtistReleaseLoad::Ready(ArtistReleaseSource {
                continuation: Some(next),
                ..source.clone()
            }),
            None => ArtistReleaseLoad::Exhausted,
        };
    }
}

pub struct ArtistPage {
    pub id: String,
    pub name: String,
    pub banner: Vec<Thumb>,
    pub subscribers: Option<u64>,
    /// How many people listened in the last month, as YouTube Music counts them.
    pub monthly_audience: Option<u64>,
    /// The account subscribes to it (false signed out).
    pub subscribed: bool,
    /// What subscribing takes; it isn't always the page's id.
    pub channel_id: Option<String>,
    /// The artist's own mix, which its Radio button plays (see `ytm::radio`).
    pub mix: Option<String>,
    /// When it was asked for: a subscribe change answered since outranks `subscribed`.
    pub asked: std::time::Instant,
    pub description: Option<String>,
    pub top: Vec<Track>,
    /// "Top songs" playlist behind the shelf's Show all button.
    pub top_playlist: Option<String>,
    pub releases: Vec<ArtistReleaseShelf>,
    pub videos: Vec<Card>,
    /// Some of their songs in your library ("From your library"); signed in only.
    pub library: Vec<Card>,
    /// The playlist with all of them (see `ytm::library_artist`).
    pub library_list: Option<String>,
    pub playlists: Vec<Card>,
    pub similar: Vec<Card>,
}

pub struct Library {
    pub playlists: Vec<Card>,
    pub albums: Vec<Card>,
    /// Saved podcast shows, when podcasts are shown.
    pub podcasts: Vec<Card>,
    /// Subscribed artists.
    pub artists: Vec<Card>,
    /// That part didn't load (YouTube Music refused it, say): the one shown stays.
    pub playlists_failed: bool,
    pub albums_failed: bool,
    pub artists_failed: bool,
}

/// The signed-in account's channels.
pub struct Channels {
    pub list: Vec<ytm::Channel>,
    /// The page id of the one requests go as (`None`: the account's own).
    pub current: Option<String>,
    /// [`ytmapi::Api::epoch`] when listed: a switch picked from here applies only then.
    pub epoch: u64,
}

/// A playlist's picture changed in Edit playlist.
pub enum CoverChange {
    /// A picture of the listener's own, a square JPEG (`art::playlist_cover`).
    Set(Vec<u8>),
    /// Back to YouTube Music's own cover.
    Remove,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum PlaylistChange {
    Added,
    Updated,
    Sorted,
    SortFailed,
    Removed,
    Deleted,
    SavedToLibrary,
    RemovedFromLibrary,
}

pub enum Resp {
    Home(ytm::HomePage),
    HomeMore(ytm::HomePage),
    QuickPicksMore {
        seed: String,
        tracks: Vec<Track>,
    },
    Explore(Explore),
    Mood(ytm::MoodPage),
    Search(SearchResults),
    /// A search of your library or your uploads (`SearchResults::scope`).
    SearchIn(SearchResults),
    /// The next page of a search's songs or videos; `token` is the page it was asked by.
    SearchMore {
        query: String,
        scope: ytm::Scope,
        section: SearchSection,
        token: String,
        tracks: Vec<Track>,
        continuation: Option<String>,
    },
    /// `Req::SongAlbum`'s answer, when the song has an album.
    SongAlbum {
        video_id: String,
        album: crate::model::Link,
    },
    Suggest {
        query: String,
        round: u64,
        terms: Vec<ytm::Suggestion>,
        hits: Vec<Card>,
    },
    /// An album or playlist; `more`: the rest of its songs follow in `CollectionMore`.
    Collection {
        load: u64,
        c: Collection,
        more: bool,
    },
    /// The next page of a playlist sent as `Collection` with the same `load`.
    CollectionMore {
        id: String,
        load: u64,
        tracks: Vec<Track>,
        set_ids: Vec<Option<String>>,
        more: bool,
        failed: bool,
    },
    Artist(ArtistPage),
    ArtistReleases {
        id: String,
        asked: std::time::Instant,
        shelf: usize,
        page: Option<ArtistReleasePage>,
    },
    Library(Library),
    History(Vec<Track>),
    Uploads(Vec<Track>),
    /// An upload was deleted: the uploads as they are now.
    UploadDeleted(Vec<Track>),
    Account {
        name: Option<String>,
        photo: Option<String>,
    },
    Channels(Channels),
    /// A `Req::SwitchChannel` is done (requests go as `epoch` now), or `error` says why it isn't.
    SwitchedChannel {
        page_id: Option<String>,
        epoch: u64,
        error: Option<String>,
    },
    ServerQueue(ytm::ServerQueue),
    /// Upload finished: how many files went up, and which failed.
    Uploaded {
        done: usize,
        failed: Vec<String>,
    },
    /// A playlist saved to a file (`Req::ExportPlaylist`), at `path`.
    /// A song taken out of the downloads folder, with the path it had (`None`: it was already gone).
    /// Every source's lyrics for a song (empty when nobody has them). `custom`: saved by the
    /// user. `edit`: the request's, older than the song's newest edit when it's out of date.
    Lyrics {
        video_id: String,
        lyrics: LyricsSet,
        custom: bool,
        edit: u64,
    },
    /// Results of a manual lyrics search (`generation` matches the request).
    ManualLyricsSearch {
        video_id: String,
        generation: u64,
        results: Result<LyricsSet, String>,
    },
    /// User-chosen or imported lyrics saved for `video_id` (`edit`: the request's).
    CustomLyricsSaved {
        video_id: String,
        lyrics: LyricsSet,
        edit: u64,
    },
    /// Who submitted a song's saved Unison lyrics, found after they were shown crediting
    /// Unison alone: each source's credit.
    UnisonCredit {
        video_id: String,
        credits: Vec<(lyrics::Provider, lyrics::UnisonCredit)>,
    },
    /// `Ok(None)`: YouTube has no graph for it. `Err`: the lookup failed (offline, say).
    /// `None`: none was found.
    ArtistPicture {
        id: String,
        pic: Option<Badge>,
    },
    /// `ask`: the request's (`Req::Radio`).
    Radio {
        seed: String,
        tracks: Vec<Track>,
        smart: bool,
        ask: u64,
    },
    /// The radio asked for as `ask` (not a smart shuffle's) failed, or its answer was
    /// dropped: sent after the error, so autoplay may ask again.
    RadioFailed {
        ask: u64,
    },
    /// A comments response (`Req::Comments`, `CommentsPage` or `CommentAction`) by its tag;
    /// `None`: it failed.
    CommentsPage {
        token: String,
        page: Option<serde_json::Value>,
    },
    /// Related shelves for this request generation and account epoch. `None` means it failed.
    Related {
        generation: u64,
        epoch: u64,
        shelves: Option<Vec<crate::model::Shelf>>,
    },
    /// A playlist's suggested songs, for that request and account epoch; `None` means it failed.
    Suggestions {
        id: String,
        generation: u64,
        epoch: u64,
        batch: Option<ytm::SuggestedSongs>,
    },
    /// Or why it can't be opened.
    Link {
        link: Link,
        to: LinkUse,
        found: Result<LinkTo, String>,
    },
    /// What was asked to play (a `Req::PlayCollection`), its name, and its songs.
    PlayQueue {
        target: Target,
        title: String,
        tracks: Vec<Track>,
    },
    /// `other`: its other version, whose like went with this one.
    Liked {
        video_id: String,
        like: bool,
        other: Option<String>,
    },
    Disliked {
        video_id: String,
        skip_generation: Option<u64>,
        ok: bool,
    },
    RatingRemoved {
        video_id: String,
        was_disliked: bool,
        ok: bool,
    },
    SongRating {
        video_id: String,
        round: u64,
        rating: Option<ytm::SongRating>,
    },
    /// A song's rating, read while rating another and left as it was (see
    /// `Req::UnlikeBoth`): shown over the one assumed for it.
    RatingRead {
        video_id: String,
        rating: Option<ytm::SongRating>,
    },
    /// A run of likes or unlikes: `taken` just went through, `done` of `total` tried.
    LikeProgress {
        taken: Vec<String>,
        done: usize,
        total: usize,
        like: bool,
    },
    /// The songs YouTube Music took, and the ones it refused.
    LikedMany {
        video_ids: Vec<String>,
        failed: Vec<String>,
        like: bool,
        others: Vec<String>,
    },
    /// A subscribe or unsubscribe went through (`ok`), or didn't.
    Subscribed {
        channel_id: String,
        on: bool,
        ok: bool,
    },
    /// A playlist was made: its id and name, and how many songs it started with.
    PlaylistCreated {
        id: String,
        title: String,
        songs: usize,
    },
    PlaylistChanged {
        id: String,
        change: PlaylistChange,
    },
    /// Songs (`video_ids`) weren't taken out of this playlist, though they've left it here
    /// already.
    RemoveFailed {
        id: String,
        video_ids: Vec<String>,
        error: String,
    },
    /// A playlist wasn't deleted, though it's left the library here already.
    DeleteFailed {
        error: String,
    },
    /// A removal from the library answered: `Ok`, the list it changed; `Err`, why YouTube
    /// Music didn't take it, though it's gone from here already.
    RemovedFromLibrary {
        target: Target,
        result: Result<String, String>,
    },
    /// `done`, here and below: an answer to an add the Add to playlist dialog's Done sent.
    AddedToPlaylist {
        id: String,
        video_ids: Vec<String>,
        error: Option<String>,
        done: bool,
    },
    /// None of `tracks` went in: some are in the playlist already ([`ytm::Duplicates::Ask`]).
    AlreadyInPlaylist {
        id: String,
        tracks: Vec<Track>,
        done: bool,
    },
    /// The playlists that have the song (`None`: YouTube Music didn't say).
    PlaylistsWith {
        video_id: String,
        ids: Option<HashSet<String>>,
    },
    /// YouTube Music answered a song dragged to a new place.
    PlaylistMoved {
        id: String,
        move_id: u64,
        ok: bool,
    },
    /// `video_id`: the track they were asked for; `credits` is None if they couldn't be
    /// loaded, which Song info says, as it still has the rest to show.
    Credits {
        video_id: String,
        credits: Option<Vec<ytm::Credit>>,
    },
    Collaboration(ytm::Collaboration),
    /// Playback for `generation` failed before reaching the audio engine. `without_premium`:
    /// no stream was found, and the signed-in account is known not to have Premium, which
    /// the account's uploads need: what YouTube says of them then reads as any video gone.
    PlayError {
        generation: u64,
        msg: String,
        offer_backup_at: Option<std::time::Duration>,
        without_premium: bool,
    },
    /// Play `generation` is the song version of the music video that was asked for
    /// (`None`: that song wouldn't start, and the music video plays after all).
    PlayingAs {
        generation: u64,
        listed: String,
        song: Option<Track>,
    },
    /// A staged gapless track resolved to its song version before transitioning.
    StagedSong {
        generation: u64,
        listed: String,
        song: Track,
    },
    LoggedIn(bool),
    /// A past search left the account's history; the list already shows it gone.
    SearchForgotten,
    /// A Speed dial pin taken (true) or removed (false).
    SpeedDialChanged {
        pinned: bool,
    },
    Error(String),
    /// A request failed because YouTube Music can't be reached at all (no connection):
    /// one plain message for all of them, not each one's error (#353).
    Offline,
    /// A page's load (`Backend::request_load`) answered `Error` or `Offline`: that answer,
    /// with the load it was for, so a late one ends only its own page's wait.
    LoadFailed {
        load: u64,
        failed: Box<Resp>,
    },
    /// `Req::Reachable`'s answer.
    Reachable(bool),
}

impl Resp {
    /// An answer that belongs to the signed-in account and channel it was asked as.
    fn is_account_scoped(&self) -> bool {
        matches!(
            self,
            Resp::Home(_)
                | Resp::HomeMore(_)
                | Resp::QuickPicksMore { .. }
                | Resp::Suggest { .. }
                | Resp::SearchIn(_)
                | Resp::SearchMore { .. }
                | Resp::Library(_)
                | Resp::History(_)
                | Resp::Uploads(_)
                | Resp::Account { .. }
                | Resp::Channels(_)
                | Resp::ServerQueue(_)
                | Resp::Liked { .. }
                | Resp::Disliked { .. }
                | Resp::RatingRemoved { .. }
                | Resp::SongRating { .. }
                | Resp::RatingRead { .. }
                | Resp::LikeProgress { .. }
                | Resp::LikedMany { .. }
                | Resp::AddedToPlaylist { .. }
                | Resp::AlreadyInPlaylist { .. }
                | Resp::PlaylistsWith { .. }
                | Resp::Artist(_)
                | Resp::ArtistReleases { .. }
                | Resp::Link { .. }
                | Resp::Subscribed { .. }
                | Resp::Related { .. }
                | Resp::Suggestions { .. }
                | Resp::SpeedDialChanged { .. }
                | Resp::RemovedFromLibrary { .. }
        )
    }

    /// An album or playlist load that ends without more songs: also sent when it fails,
    /// so the page stops waiting for it.
    fn ended(id: String, load: u64) -> Self {
        Resp::CollectionMore {
            id,
            load,
            tracks: Vec::new(),
            set_ids: Vec::new(),
            more: false,
            failed: true,
        }
    }
}

/// A search of your library or uploads, laid out as the search page shows any search:
/// songs apart from videos, and the pages it found by kind.
fn search_in(found: ytm::ScopedResults, query: String, scope: ytm::Scope) -> SearchResults {
    let (videos, tracks) = found.tracks.into_iter().partition(|t| t.video);
    let mut r = SearchResults {
        query,
        scope,
        top: None,
        spelling: None,
        all_artists: Vec::new(),
        all_albums: Vec::new(),
        all_playlists: Vec::new(),
        tracks,
        tracks_more: None,
        tracks_more_loading: false,
        videos,
        videos_more: None,
        videos_more_loading: false,
        albums: Vec::new(),
        artists: Vec::new(),
        playlists: Vec::new(),
        community: Vec::new(),
        podcasts: Vec::new(),
        episodes: found.episodes,
    };
    for c in found.cards {
        match &c.target {
            Target::Artist(_) => r.artists.push(c),
            Target::Album(_) => r.albums.push(c),
            Target::Playlist(id) if ytm::list_id(id) != id => r.podcasts.push(c),
            Target::Playlist(_) => r.playlists.push(c),
            Target::Song(_) => {}
        }
    }
    r
}

/// Likes and unlikes go one after another, this far apart. YouTube Music answers faster
/// ones as taken and then drops many: on a test account 9 of 20 unlikes sent back to back
/// stayed liked, against 1 of 20 sent 400 ms apart; on a limited account 576 of 1,296
/// likes sent back to back were dropped, and liking those again took as long as pacing.
pub const LIKE_GAP: std::time::Duration = std::time::Duration::from_millis(400);

/// One run of many likes at a time (a selection here, or a Spotify transfer): run side by
/// side, one undoes the other (a transfer skips songs as liked that an unlike run then
/// takes out).
pub static LIKES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
static PLAYLIST_MOVES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// How long one like or unlike may take. Taken ones answer in about a quarter second;
/// ones YouTube Music refuses while it limits the account are held 8–9 s before the 403
/// (two of ten unlikes cost 17 of 27 s; in a transfer one like in six or so hangs).
/// Sending it again is harmless (liking a liked song changes nothing) and usually goes
/// straight through.
pub const LIKE_WAIT: std::time::Duration = std::time::Duration::from_millis(1500);

/// Like or unlike one song; whether YouTube Music took it. Refusals are retried by the
/// API (after its shared pause while the account is limited); one that hangs or fails is
/// sent again, up to three times in all. An unlike removes the counterpart's like too,
/// unless that version received a new rating or isn't liked (`ytm::takes_like_away`).
/// Nothing goes once the sign-in or channel isn't `epoch`'s, the one it was asked as.
async fn like_one(
    api: &ytmapi::Api,
    id: &str,
    like: bool,
    epoch: u64,
    versions: &UnlikeVersions,
    others: &mut OtherVersions,
) -> bool {
    for tries in 0..3 {
        if api.epoch() != epoch {
            return false;
        }
        match tokio::time::timeout(LIKE_WAIT, ytm::set_like(api, id, like)).await {
            Ok(Ok(())) => {
                // Outside that wait: it takes longer, and checking Liked Music afterwards
                // catches a like that's still there.
                if !like {
                    let other = match versions.stand_ins.get(id) {
                        Some(video) if versions.keep.contains(video) => Ok(None),
                        Some(video) => {
                            let read = ytm::song_rating(api, video).await;
                            if ytm::takes_like_away(&read) {
                                tokio::time::sleep(LIKE_GAP).await;
                                if api.epoch() != epoch {
                                    Ok(None)
                                } else {
                                    ytm::set_like(api, video, false)
                                        .await
                                        .map(|()| Some(video.clone()))
                                }
                            } else {
                                // Shown as unrated with the song: as it was read instead
                                // (not read: read again).
                                others
                                    .kept
                                    .push((video.clone(), read.as_ref().ok().copied().flatten()));
                                read.map(|_| None)
                            }
                        }
                        None => ytm::remove_other_half_like(api, id, epoch, &versions.keep).await,
                    };
                    match other {
                        Ok(other) => others.unliked.extend(other),
                        // Maybe that's the one holding the like: not done, then.
                        Err(e) => {
                            log::warn!("removing the like of {id}'s other version: {e:#}");
                            return false;
                        }
                    }
                }
                return true;
            }
            Ok(Err(e)) => log::debug!("like={like} {id}: {e:#}"),
            // Not refused yet: again right away.
            Err(_) => {
                log::debug!("like={like} {id}: no answer in {LIKE_WAIT:?}; sending it again");
                continue;
            }
        }
        if tries < 2 {
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
    }
    false
}

/// Like or unlike a selection, one at a time (paced, see `LIKE_GAP`), then check
/// Liked Music and try again what didn't take. `progress(taken, tried)` after each song.
/// Returns the ones taken and the ones refused; unlikes still listed once checking stops
/// getting anywhere count as refused, likes don't (songs that can't be played are liked but not listed).
/// One run at a time, transfers included (`LIKES`); `progress(None, 0)` while waiting its turn.
/// Third: the other versions the unlikes went to (see [`OtherVersions`]). `epoch`: the
/// sign-in and channel they were asked as.
pub async fn like_many(
    api: &ytmapi::Api,
    ids: Vec<String>,
    like: bool,
    epoch: u64,
    versions: &UnlikeVersions,
    mut progress: impl FnMut(Option<&str>, usize),
) -> (Vec<String>, Vec<String>, OtherVersions) {
    let _turn = match LIKES.try_lock() {
        Ok(turn) => turn,
        Err(_) => {
            progress(None, 0);
            LIKES.lock().await
        }
    };
    // A channel switch went first: these were picked in the other channel's lists.
    if api.epoch() != epoch {
        log::info!(
            "likes: {} not sent, the account or channel changed while they waited",
            ids.len()
        );
        return (Vec::new(), ids, OtherVersions::default());
    }
    let total = ids.len();
    let mut failed = Vec::new();
    let mut others = OtherVersions::default();
    for (i, id) in ids.iter().enumerate() {
        let taken = like_one(api, id, like, epoch, versions, &mut others).await;
        if !taken {
            failed.push(id.clone());
        }
        progress(taken.then_some(id.as_str()), i + 1);
        tokio::time::sleep(LIKE_GAP).await;
    }
    // Check and try again while it gets anywhere: a throttled account takes a few rounds.
    let (mut before, mut stuck) = (usize::MAX, 0);
    for round in 0..10 {
        if total < 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        let listed: std::collections::HashSet<String> =
            match ytm::playlist(api, "LM", true, None).await {
                Ok(lm) => lm.tracks.into_iter().map(|t| t.id).collect(),
                Err(e) => {
                    log::warn!("checking likes: {e:#}");
                    break;
                }
            };
        let left: Vec<String> = ids
            .iter()
            .filter(|id| listed.contains(*id) != like && !failed.contains(*id))
            .cloned()
            .collect();
        log::debug!(
            "like={like} check {round}: Liked Music lists {}, {} of {total} not taken yet",
            listed.len(),
            left.len()
        );
        if left.is_empty() {
            break;
        }
        stuck = if left.len() < before { 0 } else { stuck + 1 };
        before = left.len();
        if stuck == 2 || round == 9 {
            if !like {
                failed.extend(left);
            }
            break;
        }
        // The second go is paced either way.
        for id in &left {
            like_one(api, id, like, epoch, versions, &mut others).await;
            tokio::time::sleep(LIKE_GAP).await;
        }
    }
    let done: Vec<String> = ids.into_iter().filter(|id| !failed.contains(id)).collect();
    (done, failed, others)
}

/// The other versions of songs an unlike run went to.
#[derive(Default)]
pub struct OtherVersions {
    /// Those whose likes went with the unlikes (`ytm::remove_other_half_like`, or the
    /// known stand-ins in Liked Music).
    pub unliked: Vec<String>,
    /// Known stand-ins' music videos left as they were, with their ratings as read
    /// (`None`: no rating, or not read).
    pub kept: Vec<(String, Option<ytm::SongRating>)>,
}

/// Songs of an album or playlist downloaded at once (each over `stream::WORKERS`
/// connections, behind the playing song).
const DOWNLOADS_AT_ONCE: usize = 2;

/// More songs than this to download in one go are asked about first.
pub const LARGE_DOWNLOAD: usize = 100;

/// Which play of a song `Backend::start_playback` starts, as `Req::Play` has it: the
/// one the player wants by now (`generation`), from where in the song (`at`), and
/// whether it's told to YouTube Music as a listen (`report`).
struct Play {
    generation: u64,
    at: std::time::Duration,
    report: bool,
}

/// Held from asking the queue whose a song is until `downloads` has that written: one answer
/// at a time. Not the queue itself, which async code locks: `downloads` may have to wait for a
/// file, or for the whole folder to move. Taken before the queue, on blocking threads only.
static KEPT: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// A lookup's answer, if it came within `wait`. Running out of time or the task stopping
/// is an error, so it isn't taken for "there's none".
async fn within<T>(
    wait: std::time::Duration,
    task: tokio::task::JoinHandle<anyhow::Result<T>>,
) -> anyhow::Result<T> {
    match tokio::time::timeout(wait, task).await {
        Ok(Ok(found)) => found,
        Ok(Err(e)) => Err(anyhow::anyhow!("lookup stopped: {e}")),
        Err(_) => Err(anyhow::anyhow!("not found in {wait:?}")),
    }
}

/// A video id and its stream buffer.
type StreamSlot = Arc<std::sync::Mutex<Option<(String, Arc<Shared>)>>>;
/// A staged gapless track: generation, video id, and stream buffer.
type StagedSlot = Arc<std::sync::Mutex<Option<(u64, String, Arc<Shared>)>>>;
type SongCell = Arc<tokio::sync::OnceCell<Option<Track>>>;

/// A music video's stream opened while its song was looked up. Left unused, it stops.
struct EarlyVideo(Option<tokio::task::JoinHandle<anyhow::Result<Arc<Shared>>>>);

impl Drop for EarlyVideo {
    fn drop(&mut self) {
        if let Some(open) = self.0.take()
            && let Ok(rt) = tokio::runtime::Handle::try_current()
        {
            rt.spawn(async move {
                if let Ok(Ok(s)) = open.await {
                    s.cancel();
                }
            });
        }
    }
}

/// How long a play waits for a music video's song version before playing the video.
const PLAY_SONG_WAIT: std::time::Duration = std::time::Duration::from_millis(2500);
/// A lookup still going after this starts the music video's own stream alongside, so
/// it's ready to play when no song turns up.
const EARLY_VIDEO_AFTER: std::time::Duration = std::time::Duration::from_millis(200);
/// A prefetch has until the song before it ends.
const PREFETCH_SONG_WAIT: std::time::Duration = std::time::Duration::from_secs(20);

/// The playlists made lately, and when.
type NewPlaylists = std::sync::Mutex<Vec<(String, std::time::Instant)>>;
/// How long a playlist counts as just made: its loads are tried again until then.
const NEW_PLAYLIST_FOR: std::time::Duration = std::time::Duration::from_secs(10);

fn note_new_playlist(made: &NewPlaylists, id: &str) {
    let mut made = made.lock().unwrap_or_else(|e| e.into_inner());
    made.retain(|(_, at)| at.elapsed() < NEW_PLAYLIST_FOR);
    made.push((id.to_owned(), std::time::Instant::now()));
}

/// A playlist made a moment ago reads as missing now and then for a few seconds:
/// YouTube's servers learn of it one by one, and one that has it can be followed by one
/// that doesn't yet (#641). While it's new, a load answered that way asks again, `wait`
/// apart; other errors fail at once.
async fn load_new_playlist<T, F: std::future::Future<Output = anyhow::Result<T>>>(
    made: &NewPlaylists,
    id: &str,
    wait: std::time::Duration,
    mut load: impl FnMut() -> F,
) -> anyhow::Result<T> {
    loop {
        match load().await {
            Err(e)
                if e.downcast_ref::<ytm::NoPlaylist>().is_some()
                    && made
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .iter()
                        .any(|(m, at)| m == id && at.elapsed() < NEW_PLAYLIST_FOR) =>
            {
                log::debug!("new playlist {id} not there yet: {e:#}");
                tokio::time::sleep(wait).await;
            }
            r => return r,
        }
    }
}

#[derive(Clone)]
pub struct Backend {
    rt: Arc<Runtime>,
    api: Arc<ytmapi::Api>,
    tx: Sender<Resp>,
    audio: AudioHandle,
    wake: Arc<dyn Fn() + Send + Sync>,
    data_dir: PathBuf,
    lyrics: Arc<lyrics::Client>,
    /// The upcoming track, resolved and downloading ahead of time.
    prefetched: StreamSlot,
    /// A track staged into the audio engine for gapless handoff.
    staged: StagedSlot,
    /// The stream most recently started, kept so a replay of a fully downloaded song
    /// (repeat one, restart) doesn't download it again.
    current: StreamSlot,
    jsc: Arc<jsc::Solver>,
    /// Whether the signed-in account has Premium; checked once per sign-in. A failed
    /// check is retried no sooner than `PREMIUM_RETRY` later.
    premium: Arc<tokio::sync::Mutex<Result<bool, Option<std::time::Instant>>>>,
    /// High quality: with Premium, every song goes through the signed-in web player
    /// for its 256 kbps stream instead of the anonymous 128 kbps one.
    hq: Arc<std::sync::atomic::AtomicBool>,
    backup_stream: Arc<std::sync::atomic::AtomicBool>,
    /// Explicit songs are hidden: a music video's song version has to be clean.
    clean: Arc<std::sync::atomic::AtomicBool>,
    /// The visionOS player's file URLs were refused past 1 MiB this session (YouTube
    /// wants a PO token for them on this network): songs play from its HLS segments.
    visionos_hls: Arc<std::sync::atomic::AtomicBool>,
    /// Sources whose stream of a song was refused lately: it reopens from the next one.
    refusals: Arc<Refusals>,
    /// The user's sources being asked for the playing song, and for the next.
    /// Videos that came with the audio's yt-dlp runs.
    listed: Arc<ListedVideos>,
    /// Song versions of music videos looked up this session (`None`: there's none), by
    /// video and whether the account has Premium (which gets YouTube's own pairs). One
    /// cell each, so a prefetch and the play of the same video share a lookup.
    songs: Arc<std::sync::Mutex<std::collections::HashMap<String, SongCell>>>,
    new_playlists: Arc<NewPlaylists>,
}

impl Backend {
    pub fn new(
        storage: PathBuf,
        tx: Sender<Resp>,
        audio: AudioHandle,
        wake: Arc<dyn Fn() + Send + Sync>,
    ) -> anyhow::Result<Self> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("net")
            .enable_all()
            .build()?;
        std::fs::create_dir_all(&storage)?;
        let data_dir = storage;
        ytdlp::remove_leftover_cookies(&data_dir);
        ytdlp::remove_leftover_unpacked();
        let http = crate::httpx::http();
        let lyrics = Arc::new(lyrics::Client::new(http.clone(), &data_dir));
        let jsc = Arc::new(jsc::Solver::new(&data_dir));
        let api = Arc::new(ytmapi::Api::new(&data_dir));
        let backend = Self {
            rt: Arc::new(rt),
            api,
            tx,
            audio,
            wake,
            prefetched: Default::default(),
            staged: Default::default(),
            current: Default::default(),
            data_dir,
            lyrics,
            jsc,
            premium: Arc::new(tokio::sync::Mutex::new(Err(None))),
            hq: Default::default(),
            backup_stream: Default::default(),
            clean: Default::default(),
            visionos_hls: Default::default(),
            refusals: Default::default(),
            listed: Default::default(),
            songs: Default::default(),
            new_playlists: Default::default(),
        };
        backend.keep_signed_in();
        Ok(backend)
    }

    /// Refresh the session's cookies every few minutes, as an open YouTube tab does:
    /// Google signs out a copy that stops taking new ones.
    fn keep_signed_in(&self) {
        const EVERY: std::time::Duration = std::time::Duration::from_secs(10 * 60);
        let this = self.clone();
        self.rt.spawn(async move {
            loop {
                if this.api.account().is_some() {
                    this.api.ensure_visitor().await;
                    match this.api.rotate().await {
                        Ok(()) => log::debug!("session cookies refreshed"),
                        Err(e) if e.is::<webmusic::Revoked>() => this.check_session().await,
                        Err(e) => log::info!("refreshing session cookies failed: {e:#}"),
                    }
                }
                tokio::time::sleep(EVERY).await;
            }
        });
    }

    /// Something suggested Google signed the session out. When YouTube confirms it no
    /// longer knows the session, sign out here too and say so, rather than every
    /// signed-in page failing on its own.
    async fn check_session(&self) {
        // Several requests answered at once ask together; one check is enough.
        static CHECKING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        let Ok(_one) = CHECKING.try_lock() else {
            return;
        };
        let Some(first) = self.api.account() else {
            return;
        };
        // Signing out deletes the session, so only once youtube.com shows it signed out
        // twice, a minute apart (each after a rotation, which can bring it back). One
        // signed-out answer can be a hiccup (throttling, a consent or "unusual traffic"
        // page), and a refused rotation alone isn't proof either: the clients whose
        // sessions last never sign out on their own.
        for attempt in 0..2 {
            if !self.api.account().is_some_and(|a| a.same_login(&first)) {
                return;
            }
            if let Err(e) = self.api.rotate().await {
                log::info!("rotating cookies while checking the session: {e:#}");
            }
            let Some(account) = self.api.account().filter(|a| a.same_login(&first)) else {
                return;
            };
            match self.api.session_from_cookie(&account.cookie).await {
                Ok(_) => return,
                Err(e) if e.is::<ytmapi::NotSignedIn>() => {
                    log::warn!(
                        "signed-in session looks signed out ({}): {e:#}",
                        if attempt == 0 {
                            "checking again in a minute"
                        } else {
                            "twice"
                        }
                    );
                    if attempt == 0 {
                        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                    }
                }
                // Offline, throttled or similar: nothing learned.
                Err(e) => {
                    log::info!("couldn't check the session: {e:#}");
                    return;
                }
            }
        }
        // The user may have signed out and pasted new cookies while this check was sleeping:
        // only this sign-in is signed out, checked under the session's lock.
        if !self.api.sign_out_of(&first) {
            return;
        }
        self.account_changed();
        log::warn!("signed-in session no longer valid");
        // Said at once: the cleanup can take seconds, and a sign-in may land meanwhile.
        let _ = self.tx.send(Resp::LoggedIn(false));
        let _ = self.tx.send(Resp::Error(
            crate::tr!("backend-session-expired").to_owned(),
        ));
        self.wake();
        self.forget_signed_in().await;
    }

    /// Act as another of the account's channels. Not while likes of a selection or a
    /// transfer are running: they'd go on as the new channel.
    async fn switch_channel(&self, page_id: Option<String>, epoch: u64) -> anyhow::Result<u64> {
        let _likes = LIKES
            .try_lock()
            .map_err(|_| anyhow::anyhow!(crate::tr!("backend-channel-wait-likes")))?;
        // A Premium check running now is for the old channel: let it finish, then forget it.
        let mut premium = self.premium.lock().await;
        let epoch = self.api.switch_channel(page_id, epoch)?;
        *premium = Err(None);
        drop(premium);
        self.account_changed();
        self.warm_signed_in();
        log::info!("switched channel");
        Ok(epoch)
    }

    async fn forget_session(&self) {
        self.api.sign_out();
        self.account_changed();
        self.forget_signed_in().await;
    }

    /// After a sign-out: the Premium check, and the sign-in window's copy of the session.
    async fn forget_signed_in(&self) {
        *self.premium.lock().await = Err(None);
        let profile = self.login_profile();
        let _ = tokio::task::spawn_blocking(move || crate::login::forget(&profile)).await;
    }

    pub fn api(&self) -> Arc<ytmapi::Api> {
        self.api.clone()
    }

    /// The shared client (see `httpx::http`).
    pub fn http(&self) -> reqwest::Client {
        crate::httpx::http()
    }

    pub fn spawn<F: Future<Output = ()> + Send + 'static>(&self, f: F) {
        self.rt.spawn(f);
    }

    pub fn wake(&self) {
        (self.wake)()
    }

    /// An answer sent ahead of a request's own, dropped as that one is (see `send`) when
    /// the sign-in or channel changed since `epoch`, when the request was asked.
    fn send_as_of(&self, resp: Resp, epoch: u64) {
        if self.api.epoch() == epoch || !resp.is_account_scoped() {
            let _ = self.tx.send(resp);
            self.wake();
        }
    }

    pub fn request(&self, req: Req) {
        self.send(req, None);
    }

    /// A request a page waits for: should it fail, the answer says it was for `load`.
    pub fn request_load(&self, req: Req, load: u64) {
        self.send(req, Some(load));
    }

    fn send(&self, req: Req, load: Option<u64>) {
        let (what, quiet) = (req.name(), req.quiet());
        let play_gen = match &req {
            Req::Play { generation, .. } => Some(*generation),
            _ => None,
        };
        let collection = match &req {
            Req::Album { id, load } | Req::Playlist { id, load, .. } => Some((id.clone(), *load)),
            _ => None,
        };
        // A search's next page always answers as `Resp::SearchMore`, so its list stops waiting.
        let search_more = match &req {
            Req::SearchMore {
                query,
                scope,
                section,
                token,
            } => Some((query.clone(), *scope, *section, token.clone())),
            _ => None,
        };
        let artist_releases = match &req {
            Req::ArtistReleases {
                id, asked, shelf, ..
            } => Some((id.clone(), *asked, *shelf)),
            _ => None,
        };
        let radio_ask = match &req {
            Req::Radio {
                smart: false, ask, ..
            } => Some(*ask),
            _ => None,
        };
        // A subscribe always answers as `Resp::Subscribed`, which lets the next one go.
        let subscribe = match &req {
            Req::Subscribe { channel_id, on } => Some((channel_id.clone(), *on)),
            _ => None,
        };
        let this = self.clone();
        let t0 = std::time::Instant::now();
        let epoch = self.api.epoch();
        let task = self.rt.spawn(async move {
            let r = this.handle(req, epoch).await;
            log::debug!("{what}: done in {:?}", t0.elapsed());
            r
        });
        let this = self.clone();
        self.rt.spawn(async move {
            // A panic in a handler (or a library it calls) fails just this request,
            // reported like any other error.
            let resp = match task.await {
                Ok(resp) => resp,
                Err(e) if e.is_panic() => {
                    log::error!("{what}: request panicked");
                    match (play_gen, subscribe) {
                        (Some(generation), _) => Some(Resp::PlayError {
                            generation,
                            msg: crate::tr!("backend-unexpected-reply").to_owned(),
                            offer_backup_at: None,
                            without_premium: false,
                        }),
                        (_, Some((channel_id, on))) => Some(Resp::Subscribed {
                            channel_id,
                            on,
                            ok: false,
                        }),
                        _ => (!quiet).then(|| {
                            Resp::Error(crate::tr!(
                                "backend-error",
                                operation = what,
                                error = crate::tr!("backend-unexpected-reply")
                            ))
                        }),
                    }
                }
                Err(_) => None,
            };
            // An album or playlist load that failed ends too, so its page stops waiting.
            if let Some((id, load)) = collection
                && !matches!(
                    resp,
                    Some(Resp::Collection { .. } | Resp::CollectionMore { .. })
                )
            {
                let _ = this.tx.send(Resp::ended(id, load));
            }
            let resp = match (load, resp) {
                (Some(load), Some(failed @ (Resp::Error(_) | Resp::Offline))) => {
                    Some(Resp::LoadFailed {
                        load,
                        failed: Box::new(failed),
                    })
                }
                (_, resp) => resp,
            };
            // Asked as another sign-in or channel than the one now used: it isn't this one's.
            let resp = resp.filter(|r| {
                let stale = this.api.epoch() != epoch && r.is_account_scoped();
                if stale {
                    log::debug!("{what}: answer for the previous account or channel dropped");
                }
                !stale
            });
            // One that failed (or was dropped as the previous account's) ends that list
            // where it is, rather than asking again while its end is in view; refreshing the
            // search starts it over.
            if let Some((query, scope, section, token)) = search_more
                && !matches!(resp, Some(Resp::SearchMore { .. }))
            {
                let _ = this.tx.send(Resp::SearchMore {
                    query,
                    scope,
                    section,
                    token,
                    tracks: Vec::new(),
                    continuation: None,
                });
            }
            // A dropped answer still lets its release shelf stop waiting and retry.
            if let Some((id, asked, shelf)) = artist_releases
                && !matches!(resp, Some(Resp::ArtistReleases { .. }))
            {
                let _ = this.tx.send(Resp::ArtistReleases {
                    id,
                    asked,
                    shelf,
                    page: None,
                });
                this.wake();
            }
            let radio_failed = radio_ask.filter(|_| !matches!(resp, Some(Resp::Radio { .. })));
            if resp.is_some() || radio_failed.is_some() {
                if let Some(resp) = resp {
                    let _ = this.tx.send(resp);
                }
                if let Some(ask) = radio_failed {
                    let _ = this.tx.send(Resp::RadioFailed { ask });
                }
                this.wake();
            }
            if this.api.take_signed_out() {
                this.check_session().await;
            }
        });
    }

    /// `from`'s radio, or the list's `mix`, without `from`, which plays already.
    async fn radio(&self, from: &str, mix: Option<&str>, me: bool) -> anyhow::Result<Vec<Track>> {
        let api = &self.api;
        // Signed in, the account's own radio, as music.youtube.com plays it: it
        // follows what the account listens to, so it isn't the same list each time.
        let mut tracks = if me {
            ytm::radio(api, from, mix, true, 50)
                .await
                .unwrap_or_else(|e| {
                    log::info!("radio for {from}: signed in failed ({e:#}); asking signed out");
                    Vec::new()
                })
        } else {
            Vec::new()
        };
        tracks.retain(|t| t.id != from);
        if tracks.is_empty() {
            tracks = ytm::radio(api, from, mix, false, 50).await?;
            tracks.retain(|t| t.id != from);
        }
        Ok(tracks)
    }

    /// The name of what's asked to play, and its songs.
    async fn tracks_of(&self, target: &Target, me: bool) -> anyhow::Result<(String, Vec<Track>)> {
        let api = &self.api;
        Ok(match target {
            Target::Album(id) => ytm::album(api, id).await.map(|c| (c.title, c.tracks))?,
            Target::Playlist(id) => ytm::playlist(api, id, me, None)
                .await
                .map(|c| (c.title, c.tracks))?,
            Target::Artist(id) => ytm::artist(api, id, false).await.map(|a| (a.name, a.top))?,
            Target::Song(t) => (t.title.clone(), vec![t.clone()]),
        })
    }

    async fn follow(&self, link: &Link, to: LinkUse, me: bool) -> anyhow::Result<Option<LinkTo>> {
        let api = &self.api;
        match link {
            Link::Song { id, list, .. } => {
                if let Some(list) = list.as_ref().filter(|_| to == LinkUse::Open) {
                    let target = match crate::link::playlist(list) {
                        Link::Resolve(url) => ytm::resolve(api, &url).await.ok().flatten(),
                        Link::Page(target) => Some(target),
                        _ => None,
                    };
                    // A list that's gone or private, or without the song: the song alone.
                    if let Some(target) = target
                        && let Ok((_, tracks)) = self.tracks_of(&target, me).await
                        && let Some(i) = tracks.iter().position(|t| t.id == *id)
                    {
                        return Ok(Some(LinkTo::InList(target, tracks, i)));
                    }
                }
                Ok(ytm::song(api, id, me).await?.map(LinkTo::Song))
            }
            Link::Resolve(url) => Ok(ytm::resolve(api, url).await?.map(LinkTo::Page)),
            Link::SongArtist { video_id, name, .. } => {
                let id = ytm::song_artist(api, video_id, name, me).await?;
                Ok(id.map(|id| LinkTo::Page(Target::Artist(id))))
            }
            Link::Page(_) | Link::Theme(_) => Ok(None),
        }
    }

    /// A request answered before this returns (or given up on after a few seconds), its
    /// answer dropped: for the app closing, which can't wait for one.
    pub fn request_now(&self, req: Req) {
        let what = req.name();
        // In the runtime: a timeout made outside it panics.
        if self
            .rt
            .block_on(async {
                tokio::time::timeout(
                    std::time::Duration::from_secs(3),
                    self.handle(req, self.api.epoch()),
                )
                .await
            })
            .is_err()
        {
            log::warn!("{what}: no answer before closing");
        }
    }

    /// `epoch`: the sign-in and channel `req` was asked as, taken when it was sent.
    async fn handle(&self, req: Req, epoch: u64) -> Option<Resp> {
        let api = &*self.api;
        // Personalised pages ask as the account when signed in, like music.youtube.com.
        let me = self.is_logged_in();
        let (what, quiet) = (req.name(), req.quiet());
        let res: anyhow::Result<Option<Resp>> = async {
            Ok(Some(match req {
                Req::Home(params, videos) => {
                    Resp::Home(ytm::home(api, params.as_deref(), me, videos).await?)
                }
                Req::HomeMore(token, videos) => {
                    Resp::HomeMore(ytm::home_more(api, &token, me, videos).await?)
                }
                Req::MoreQuickPicks(seed) => {
                    let tracks = ytm::radio(api, &seed, None, me, 0).await?;
                    Resp::QuickPicksMore { seed, tracks }
                }
                Req::Explore(preferred_artists) => self.explore(&preferred_artists, me).await?,
                Req::Mood(params) => Resp::Mood(ytm::mood(api, &params, me).await?),
                Req::Search(query) => self.search(query, me).await?,
                Req::SearchSignedOut(query) => self.search(query, false).await?,
                Req::SearchIn { query, scope } => Resp::SearchIn(search_in(
                    ytm::search_in(api, &query, scope).await?,
                    query,
                    scope,
                )),
                Req::SearchMore {
                    query,
                    scope,
                    section,
                    token,
                } => {
                    let page = ytm::search_more(api, &token, me).await?;
                    Resp::SearchMore {
                        query,
                        scope,
                        section,
                        token,
                        tracks: page.tracks,
                        continuation: page.continuation,
                    }
                }
                Req::Suggest { query, round } => {
                    let (terms, hits) = ytm::suggestions(api, &query, me).await?;
                    Resp::Suggest {
                        query,
                        round,
                        terms: terms.into_iter().take(8).collect(),
                        hits,
                    }
                }
                Req::ForgetSearch(token) => {
                    ytm::forget_search(api, &token).await?;
                    Resp::SearchForgotten
                }
                Req::Album { id, load } => Resp::Collection {
                    load,
                    c: ytm::album(api, &id).await?,
                    more: false,
                },
                Req::Playlist {
                    id,
                    load,
                    stream: false,
                } => {
                    let c = load_new_playlist(
                        &self.new_playlists,
                        &id,
                        std::time::Duration::from_millis(500),
                        || ytm::playlist(api, &id, me, None),
                    )
                    .await?;
                    Resp::Collection {
                        load,
                        c,
                        more: false,
                    }
                }
                Req::Playlist {
                    id,
                    load,
                    stream: true,
                } => self.stream_playlist(id, load, me).await?,
                Req::Artist(id) => Resp::Artist(ytm::artist(api, &id, me).await?),
                Req::ArtistReleases {
                    id,
                    asked,
                    shelf,
                    source,
                } => {
                    let page = ytm::artist_releases(api, &source, me).await;
                    if let Err(err) = &page {
                        log::warn!("artist {id} releases: {err:#}");
                    }
                    Resp::ArtistReleases {
                        id,
                        asked,
                        shelf,
                        page: page.ok(),
                    }
                }
                Req::Library => self.library().await?,
                Req::History => Resp::History(ytm::history(api).await?),
                Req::Uploads => Resp::Uploads(ytm::uploads(api).await?),
                Req::Account => {
                    let (name, photo) = ytm::account(api).await?;
                    Resp::Account { name, photo }
                }
                Req::Channels => {
                    let epoch = api.epoch();
                    let list = ytm::channels(api).await?;
                    Resp::Channels(Channels {
                        list,
                        current: api.account().and_then(|a| a.channel().map(str::to_owned)),
                        epoch,
                    })
                }
                Req::SwitchChannel { page_id, epoch } => {
                    match self.switch_channel(page_id.clone(), epoch).await {
                        Ok(epoch) => Resp::SwitchedChannel {
                            page_id,
                            epoch,
                            error: None,
                        },
                        Err(e) => {
                            log::warn!("switching channel failed: {e:#}");
                            Resp::SwitchedChannel {
                                page_id,
                                epoch,
                                error: Some(e.to_string()),
                            }
                        }
                    }
                }
                Req::ServerQueue => match ytm::server_queue(api).await? {
                    Some(q) => Resp::ServerQueue(q),
                    None => return Ok(None),
                },
                Req::SongAlbum(video_id) => match ytm::song(api, &video_id, me)
                    .await?
                    .and_then(|t| t.album)
                    .filter(|a| !a.name.trim().is_empty())
                {
                    Some(album) => Resp::SongAlbum { video_id, album },
                    None => return Ok(None),
                },
                Req::SongRating { video_id, round } => {
                    let rating = match tokio::time::timeout(
                        std::time::Duration::from_secs(10),
                        ytm::song_rating(api, &video_id),
                    )
                    .await
                    {
                        Ok(Ok(rating)) => rating,
                        Ok(Err(e)) => {
                            log::debug!("song rating of {video_id}: {e:#}");
                            None
                        }
                        Err(_) => None,
                    };
                    Resp::SongRating {
                        video_id,
                        round,
                        rating,
                    }
                }
                Req::Upload(files) => self.upload(&files).await?,
                Req::Lyrics { track, edit } => {
                    let video_id = track.id.clone();
                    let (lyrics, custom) = self.lyrics_for(&track).await;
                    Resp::Lyrics {
                        lyrics,
                        video_id,
                        custom,
                        edit,
                    }
                }
                Req::ManualLyricsSearch {
                    video_id,
                    title,
                    artist,
                    album,
                    duration,
                    generation,
                } => {
                    let results = self
                        .lyrics
                        .search_manual(&video_id, &title, &artist, album.as_deref(), duration)
                        .await
                        .map_err(|e| {
                            log::warn!("manual lyrics search for {video_id}: {e:#}");
                            crate::tr!("dialog-lyrics-search-failed").to_owned()
                        });
                    Resp::ManualLyricsSearch {
                        video_id,
                        generation,
                        results,
                    }
                }
                Req::SaveCustomLyrics {
                    video_id,
                    lyrics,
                    edit,
                } => {
                    let set = LyricsSet {
                        sources: vec![lyrics],
                        incomplete: false,
                    };
                    let (store, id, keep) = (self.lyrics.clone(), video_id.clone(), set.clone());
                    tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
                        // Held to the end, so a reset or save after it waits its turn.
                        let mut edits = lyrics_edits();
                        if !newest_edit(&mut edits, &id, edit) {
                            return Ok(());
                        }
                        store.save_custom(&id, &keep)?;
                        store.invalidate_recent(&id);
                        Ok(())
                    })
                    .await??;
                    Resp::CustomLyricsSaved {
                        video_id,
                        lyrics: set,
                        edit,
                    }
                }
                Req::ClearCustomLyrics { track, edit } => {
                    let (store, id) = (self.lyrics.clone(), track.id.clone());
                    let cleared = tokio::task::spawn_blocking(move || {
                        let mut edits = lyrics_edits();
                        if !newest_edit(&mut edits, &id, edit) {
                            return Ok(false);
                        }
                        store.clear_custom(&id)?;
                        store.invalidate_recent(&id);
                        Ok(true)
                    })
                    .await
                    .unwrap_or_else(|e| Err(std::io::Error::other(e)));
                    match cleared {
                        // A newer save or reset came first: this one's answer is out of date.
                        Ok(false) => Resp::Lyrics {
                            video_id: track.id,
                            lyrics: LyricsSet::default(),
                            custom: false,
                            edit,
                        },
                        Err(e) => {
                            log::warn!("couldn't clear the custom lyrics of {}: {e}", track.id);
                            let _ = self.tx.send(Resp::Error(
                                crate::tr!("toast-lyrics-reset-failed").to_owned(),
                            ));
                            let (lyrics, custom) = self.lyrics_for(&track).await;
                            Resp::Lyrics {
                                video_id: track.id,
                                lyrics,
                                custom,
                                edit,
                            }
                        }
                        Ok(true) => {
                            let set = self.fetch_lyrics(&track).await;
                            Resp::Lyrics {
                                video_id: track.id,
                                lyrics: set,
                                custom: false,
                                edit,
                            }
                        }
                    }
                }
                Req::Comments { video_id } => {
                    let page = ytm::comments(api, &video_id, me)
                        .await
                        .map(|p| p.unwrap_or_else(|| serde_json::json!({ "commentsOff": true })));
                    if let Err(e) = &page {
                        log::warn!("comments for {video_id}: {e:#}");
                    }
                    Resp::CommentsPage {
                        token: format!("video:{video_id}"),
                        page: page.ok(),
                    }
                }
                Req::Related {
                    video_id,
                    generation,
                    epoch,
                } => {
                    if api.epoch() != epoch {
                        return Ok(None);
                    }
                    let shelves = ytm::related(api, &video_id, me).await;
                    if let Err(e) = &shelves {
                        log::warn!("related for {video_id}: {e:#}");
                    }
                    Resp::Related {
                        generation,
                        epoch,
                        shelves: shelves.ok(),
                    }
                }
                Req::Suggestions {
                    playlist_id,
                    token,
                    refresh,
                    generation,
                    epoch,
                } => {
                    // Asked as an account signed out of since: not asked as this one.
                    if api.epoch() != epoch {
                        return Ok(None);
                    }
                    let batch = ytm::playlist_suggestions(api, &token, refresh).await;
                    if let Err(e) = &batch {
                        log::warn!("suggestions for {playlist_id}: {e:#}");
                    }
                    Resp::Suggestions {
                        id: playlist_id,
                        generation,
                        epoch,
                        batch: batch.ok(),
                    }
                }
                Req::CommentAction {
                    endpoint,
                    body,
                    tag,
                } => {
                    // As the account: only ever from a click (Comment, Reply, the thumb).
                    let page = api.call_signed_in(&endpoint, body).await;
                    if let Err(e) = &page {
                        log::warn!("comments {endpoint}: {e:#}");
                    }
                    Resp::CommentsPage {
                        token: tag,
                        page: page.ok(),
                    }
                }
                Req::CommentsPage { token } => {
                    let page = api
                        .call("next", serde_json::json!({ "continuation": token }), me)
                        .await;
                    if let Err(e) = &page {
                        log::warn!("comments page: {e:#}");
                    }
                    Resp::CommentsPage {
                        token,
                        page: page.ok(),
                    }
                }
                Req::ArtistPicture { id, name } => {
                    let found = ytm::search_cards(api, &name, ytm::Filter::Artists, false).await?;
                    Resp::ArtistPicture {
                        pic: artist_pic(&found, &id, &name),
                        id,
                    }
                }
                Req::Radio {
                    seed,
                    song_of,
                    smart,
                    mix,
                    ask,
                } => {
                    // A music video's radio is music videos; its song's is songs, as from the
                    // song itself. The lookup is shared with its play's (one per video).
                    let song = self
                        .song_version(&seed, song_of.as_ref(), PREFETCH_SONG_WAIT)
                        .await;
                    let from = song.as_ref().map_or(&seed, |s| &s.id);
                    // A list's mix it won't make (a private playlist signed out): the song's radio.
                    let mut tracks = match mix.as_deref() {
                        Some(mix) => self.radio(from, Some(mix), me).await.unwrap_or_else(|e| {
                            log::info!("mix {mix}: {e:#}; playing {from}'s radio");
                            Vec::new()
                        }),
                        None => Vec::new(),
                    };
                    let made = mix.as_ref().filter(|_| !tracks.is_empty());
                    log::info!(
                        "radio for {from}{}: {} songs",
                        made.map(|m| format!(" from {m}")).unwrap_or_default(),
                        tracks.len()
                    );
                    if tracks.is_empty() {
                        tracks = self.radio(from, None, me).await?;
                    }
                    Resp::Radio {
                        seed,
                        tracks,
                        smart,
                        ask,
                    }
                }
                Req::Link { link, to } => {
                    let found = match self.follow(&link, to, me).await {
                        Ok(Some(to)) => Ok(to),
                        Ok(None) => Err(if let Link::SongArtist { name, .. } = &link {
                            crate::tr!("link-artist-not-found", artist = name.as_str())
                        } else {
                            crate::tr!("link-not-found").to_owned()
                        }),
                        Err(e) => {
                            log::warn!("{what} failed: {e:#}");
                            Err(if !unreachable(&e) {
                                crate::tr!(
                                    "backend-error",
                                    operation = what,
                                    error = format!("{e:#}")
                                )
                            } else {
                                crate::tr!("backend-offline").to_owned()
                            })
                        }
                    };
                    Resp::Link { link, to, found }
                }
                Req::PlayCollection { target } => {
                    let (title, tracks) = self.tracks_of(&target, me).await?;
                    Resp::PlayQueue {
                        target,
                        title,
                        tracks,
                    }
                }
                Req::Play {
                    video_id,
                    generation,
                    at,
                    report,
                    song_of,
                    song,
                } => match self
                    .start_playback(
                        &video_id,
                        song_of.as_ref(),
                        song.map(|t| *t),
                        Play {
                            generation,
                            at,
                            report,
                        },
                    )
                    .await
                {
                    Ok(()) => return Ok(None),
                    Err(e) => {
                        log::warn!("play {video_id}: {e:#}");
                        let msg = if unreachable(&e) {
                            crate::tr!("backend-unreachable").to_owned()
                        } else {
                            format!("{e:#}")
                        };
                        // Only YouTube's "not available" answer, and only as the account that
                        // asked: a switch since then has its own Premium, if any.
                        let without_premium = gone(&e)
                            && self.api.account().is_some()
                            && self.not_premium_as_of(epoch);
                        Resp::PlayError {
                            generation,
                            msg,
                            offer_backup_at: None,
                            without_premium,
                        }
                    }
                },
                Req::Prefetch {
                    video_id,
                    song_of,
                    restored,
                } => {
                    self.prefetch(video_id, song_of, restored).await?;
                    return Ok(None);
                }
                Req::StageNext {
                    video_id,
                    after,
                    generation,
                    song_of,
                    fallback_duration_ms,
                } => {
                    self.stage_next(
                        &video_id,
                        after,
                        generation,
                        song_of.as_ref(),
                        fallback_duration_ms,
                    )
                    .await?;
                    return Ok(None);
                }
                Req::GaplessStarted {
                    video_id,
                    generation,
                } => {
                    self.gapless_started(video_id, generation);
                    return Ok(None);
                }
                Req::Like { video_id, like } => {
                    let epoch = api.epoch();
                    match ytm::set_like(api, &video_id, like).await {
                        Ok(_) => {
                            let other = if like {
                                None
                            } else {
                                ytm::remove_other_half_like(api, &video_id, epoch, &HashSet::new())
                                    .await?
                            };
                            Resp::Liked {
                                video_id,
                                like,
                                other,
                            }
                        }
                        // Shown as done already: told apart, so it comes back as it was.
                        Err(e) => {
                            log::warn!("like={like} of {video_id}: {e:#}");
                            Resp::LikedMany {
                                video_ids: Vec::new(),
                                failed: vec![video_id],
                                like,
                                others: Vec::new(),
                            }
                        }
                    }
                }
                Req::UnlikeBoth { song, video } => {
                    if api.epoch() != epoch {
                        return Ok(None);
                    }
                    let song_went = ytm::set_like(api, &song, false).await;
                    // The music video loses its like only when it's still liked: one disliked
                    // since (here or elsewhere) keeps its dislike, and one that couldn't be
                    // read stays as it is.
                    let read = ytm::song_rating(api, &video).await;
                    if api.epoch() != epoch {
                        return Ok(None);
                    }
                    if !ytm::takes_like_away(&read) {
                        let mut failed = Vec::new();
                        let went = match song_went {
                            Ok(()) => Some(song),
                            Err(e) => {
                                log::warn!("unliking {song}: {e:#}");
                                failed.push(song);
                                None
                            }
                        };
                        match read {
                            // Shown as unrated with the song: as it was read instead.
                            Ok(rating) => self.send_as_of(
                                Resp::RatingRead {
                                    video_id: video,
                                    rating,
                                },
                                epoch,
                            ),
                            // Maybe still liked: told apart, so it comes back with a reload.
                            Err(e) => {
                                log::warn!("rating of {video}: {e:#}");
                                failed.push(video);
                            }
                        }
                        return Ok(Some(match (went, failed.is_empty()) {
                            (Some(song), true) => Resp::Liked {
                                video_id: song,
                                like: false,
                                other: None,
                            },
                            (song, _) => Resp::LikedMany {
                                video_ids: song.into_iter().collect(),
                                failed,
                                like: false,
                                others: Vec::new(),
                            },
                        }));
                    }
                    tokio::time::sleep(LIKE_GAP).await;
                    if api.epoch() != epoch {
                        return Ok(None);
                    }
                    let video_went = ytm::set_like(api, &video, false).await;
                    if song_went.is_ok() && video_went.is_ok() {
                        self.send_as_of(
                            Resp::Liked {
                                video_id: song,
                                like: false,
                                other: None,
                            },
                            epoch,
                        );
                        Resp::Liked {
                            video_id: video,
                            like: false,
                            other: None,
                        }
                    } else {
                        // Told apart, so what's still liked comes back with a reload.
                        log::warn!("unliking {song} and {video}: {song_went:?}, {video_went:?}");
                        let (video_ids, failed) = [(song, song_went), (video, video_went)]
                            .into_iter()
                            .fold((vec![], vec![]), |(mut went, mut stayed), (id, r)| {
                                if r.is_ok() {
                                    went.push(id)
                                } else {
                                    stayed.push(id)
                                }
                                (went, stayed)
                            });
                        Resp::LikedMany {
                            video_ids,
                            failed,
                            like: false,
                            others: Vec::new(),
                        }
                    }
                }
                Req::LikeMany {
                    video_ids,
                    like,
                    versions,
                } => self.like_many(video_ids, like, versions, epoch).await?,
                Req::Dislike {
                    video_id,
                    skip_generation,
                } => {
                    let result = ytm::dislike(api, &video_id).await;
                    if let Err(e) = &result {
                        log::warn!("disliking {video_id}: {e:#}");
                    }
                    Resp::Disliked {
                        video_id,
                        skip_generation,
                        ok: result.is_ok(),
                    }
                }
                Req::RemoveRating {
                    video_id,
                    was_disliked,
                } => {
                    let result = ytm::set_like(api, &video_id, false).await;
                    if let Err(e) = &result {
                        log::warn!("removing rating of {video_id}: {e:#}");
                    }
                    Resp::RatingRemoved {
                        video_id,
                        was_disliked,
                        ok: result.is_ok(),
                    }
                }
                Req::CreatePlaylist { title, video_ids } => {
                    let id = match video_ids.as_slice() {
                        [] => ytm::create_playlist(api, &title, None).await?,
                        [one] => ytm::create_playlist(api, &title, Some(one)).await?,
                        many => ytm::create_playlist_with(api, &title, many).await?,
                    };
                    note_new_playlist(&self.new_playlists, &id);
                    Resp::PlaylistCreated {
                        id,
                        title,
                        songs: video_ids.len(),
                    }
                }
                Req::EditPlaylist {
                    id,
                    title,
                    description,
                    privacy,
                    cover,
                } => {
                    ytm::edit_playlist(api, &id, &title, &description, privacy.as_deref()).await?;
                    // The name and description are saved by now: a picture that fails says
                    // so after the playlist reloads with them, so "updated" doesn't hide it.
                    if let Some(cover) = cover {
                        let changed = async {
                            match cover {
                                CoverChange::Set(jpeg) => {
                                    let session = api.account().ok_or_else(|| {
                                        anyhow::anyhow!("sign in to change the picture")
                                    })?;
                                    let blob = session
                                        .upload_playlist_cover(&self.http(), &id, jpeg)
                                        .await?;
                                    ytm::set_playlist_cover(api, &id, &blob).await
                                }
                                CoverChange::Remove => ytm::remove_playlist_cover(api, &id).await,
                            }
                        };
                        if let Err(e) = changed.await {
                            log::warn!("playlist picture failed: {e:#}");
                            let _ = self.tx.send(Resp::PlaylistChanged {
                                id,
                                change: PlaylistChange::Updated,
                            });
                            return Ok(Some(Resp::Error(crate::tr!(
                                "backend-error",
                                operation = crate::tr!("dialog-change-picture"),
                                error = format!("{e:#}")
                            ))));
                        }
                    }
                    Resp::PlaylistChanged {
                        id,
                        change: PlaylistChange::Updated,
                    }
                }
                // A failure is answered too, so the Sort button comes back.
                Req::SortPlaylist { id, actions } => {
                    match ytm::sort_playlist(api, &id, actions).await {
                        Ok(()) => Resp::PlaylistChanged {
                            id,
                            change: PlaylistChange::Sorted,
                        },
                        Err(e) => {
                            log::warn!("sort playlist failed: {e:#}");
                            Resp::PlaylistChanged {
                                id,
                                change: PlaylistChange::SortFailed,
                            }
                        }
                    }
                }
                Req::AddToPlaylist {
                    playlist_id,
                    tracks,
                    duplicates,
                    done,
                } => {
                    let video_ids: Vec<String> = tracks.iter().map(|t| t.id.clone()).collect();
                    // A failure says which songs too, so they stop showing in the playlist.
                    match ytm::add_videos(api, &playlist_id, &video_ids, duplicates).await {
                        Ok(true) => Resp::AddedToPlaylist {
                            id: playlist_id,
                            video_ids,
                            error: None,
                            done,
                        },
                        Ok(false) => Resp::AlreadyInPlaylist {
                            id: playlist_id,
                            tracks,
                            done,
                        },
                        Err(e) => {
                            log::warn!("{what} failed: {e:#}");
                            Resp::AddedToPlaylist {
                                id: playlist_id,
                                video_ids,
                                error: Some(crate::tr!(
                                    "backend-error",
                                    operation = what,
                                    error = format!("{e:#}")
                                )),
                                done,
                            }
                        }
                    }
                }
                Req::PlaylistsWith(video_id) => {
                    let ids = ytm::playlists_with(api, &video_id)
                        .await
                        .inspect_err(|e| log::warn!("playlists with {video_id}: {e:#}"))
                        .ok();
                    Resp::PlaylistsWith { video_id, ids }
                }
                Req::RemoveFromPlaylist { playlist_id, items } => {
                    match ytm::remove_videos(api, &playlist_id, &items).await {
                        Ok(_) => Resp::PlaylistChanged {
                            id: playlist_id,
                            change: PlaylistChange::Removed,
                        },
                        Err(e) => {
                            log::warn!("removing from playlist {playlist_id}: {e:#}");
                            let video_ids = items.into_iter().map(|(v, _)| v).collect();
                            Resp::RemoveFailed {
                                id: playlist_id,
                                video_ids,
                                error: crate::tr!(
                                    "backend-remove-failed",
                                    error = format!("{e:#}")
                                ),
                            }
                        }
                    }
                }
                Req::MoveInPlaylist {
                    playlist_id,
                    move_id,
                    set_id,
                    before,
                } => {
                    let epoch = api.epoch();
                    // One at a time, in the order they were made: each is relative to the others.
                    let _turn = PLAYLIST_MOVES.lock().await;
                    // Waiting, it may have outlived its account or channel: it isn't for this one.
                    let result = match api.epoch() == epoch {
                        true => {
                            ytm::move_video(api, &playlist_id, &set_id, before.as_deref()).await
                        }
                        false => Err(anyhow::anyhow!("the account or channel changed")),
                    };
                    if let Err(e) = &result {
                        log::warn!("moving in playlist {playlist_id}: {e:#}");
                    }
                    Resp::PlaylistMoved {
                        id: playlist_id,
                        move_id,
                        ok: result.is_ok(),
                    }
                }
                Req::DeletePlaylist(id) => match ytm::delete_playlist(api, &id).await {
                    Ok(_) => Resp::PlaylistChanged {
                        id,
                        change: PlaylistChange::Deleted,
                    },
                    Err(e) => {
                        log::warn!("deleting playlist {id}: {e:#}");
                        Resp::DeleteFailed {
                            error: crate::tr!(
                                "backend-delete-playlist-failed",
                                error = format!("{e:#}")
                            ),
                        }
                    }
                },
                Req::DeleteUpload { entity, title } => match ytm::delete_upload(api, &entity).await
                {
                    Ok(()) => Resp::UploadDeleted(ytm::uploads(api).await?),
                    Err(e) => {
                        log::warn!("deleting upload {entity}: {e:#}");
                        Resp::DeleteFailed {
                            error: crate::tr!(
                                "backend-delete-upload-failed",
                                title = title,
                                error = format!("{e:#}")
                            ),
                        }
                    }
                },
                Req::Credits(t) => {
                    // Only songs have credits: a music video's are its song version's.
                    let song = self.song_version(&t.id, Some(&t), PREFETCH_SONG_WAIT).await;
                    let credits = ytm::credits(api, song.as_ref().map_or(&t.id, |s| &s.id))
                        .await
                        .inspect_err(|e| log::warn!("song credits: {e:#}"))
                        .ok();
                    Resp::Credits {
                        video_id: t.id,
                        credits,
                    }
                }
                Req::Collaboration(id) => Resp::Collaboration(ytm::collaboration(api, &id).await?),
                Req::SetCollaboration { info, change } => {
                    ytm::set_collaboration(api, &info, change).await?;
                    Resp::Collaboration(ytm::collaboration(api, &info.playlist_id).await?)
                }
                Req::SaveToLibrary { target, save } => {
                    let changed = async {
                        match &target {
                            Target::Song(t) => {
                                ytm::save_song(api, &t.id, save).await?;
                                Ok(ytm::LIBRARY_SONGS.to_owned())
                            }
                            Target::Album(id) => {
                                let list = ytm::album_playlist(api, id).await?;
                                ytm::save_collection(api, &list, save).await?;
                                Ok(list)
                            }
                            Target::Playlist(id) => {
                                ytm::save_collection(api, id, save).await?;
                                Ok(id.clone())
                            }
                            Target::Artist(_) => {
                                anyhow::bail!("an artist isn't saved to the library")
                            }
                        }
                    }
                    .await;
                    match (save, changed) {
                        (true, changed) => Resp::PlaylistChanged {
                            id: changed?,
                            change: PlaylistChange::SavedToLibrary,
                        },
                        // Taken out here already: the app puts back what YouTube Music still has.
                        (false, result) => Resp::RemovedFromLibrary {
                            target,
                            result: result.map_err(|e| {
                                log::warn!("{what} failed: {e:#}");
                                crate::tr!(
                                    "backend-error",
                                    operation = what,
                                    error = format!("{e:#}")
                                )
                            }),
                        },
                    }
                }
                Req::SpeedDial { target, pin } => {
                    ytm::set_speed_dial(api, &target, pin).await?;
                    Resp::SpeedDialChanged { pinned: pin }
                }
                Req::Subscribe { channel_id, on } => {
                    let result = ytm::set_subscribed(api, &channel_id, on).await;
                    if let Err(e) = &result {
                        log::warn!("subscribe={on} {channel_id}: {e:#}");
                    }
                    Resp::Subscribed {
                        channel_id,
                        on,
                        ok: result.is_ok(),
                    }
                }
                Req::SetCookie(input) => {
                    self.set_cookie(&input).await?;
                    *self.premium.lock().await = Err(None);
                    self.warm_signed_in();
                    log::info!("signed in");
                    Resp::LoggedIn(true)
                }
                Req::Logout => {
                    self.forget_session().await;
                    Resp::LoggedIn(false)
                }
                Req::Reachable => Resp::Reachable(ytmapi::reachable(&self.http()).await),
            }))
        }
        .await;
        res.unwrap_or_else(|e| {
            log::warn!("{what} failed: {e:#}");
            match unreachable(&e) {
                true => (!quiet).then_some(Resp::Offline),
                false => (!quiet).then(|| {
                    Resp::Error(crate::tr!(
                        "backend-error",
                        operation = what,
                        error = format!("{e:#}")
                    ))
                }),
            }
        })
    }

    /// Explore: the charts, new albums by charting artists or the listener's own, and
    /// Moods & genres.
    async fn explore(&self, preferred_artists: &[String], me: bool) -> anyhow::Result<Resp> {
        let api = &*self.api;
        let (charts, new, moods) = tokio::join!(
            ytm::charts(api),
            ytm::new_albums(api, me),
            ytm::moods(api, me)
        );
        let charts = charts?;
        let new = distinct_releases(new.unwrap_or_default());
        Ok(Resp::Explore(Explore {
            new_albums: popular_new_albums(&new, &charts.artists, preferred_artists),
            new_all: new,
            charts: charts.playlists,
            top: charts.top,
            moods: moods.unwrap_or_default(),
        }))
    }

    /// Songs, videos, albums, artists and playlists for a search, asked at once (podcast
    /// shows and episodes too when those are shown), with the Top result and spelling of
    /// the search's own answer. Only the songs must arrive.
    async fn search(&self, query: String, me: bool) -> anyhow::Result<Resp> {
        let api = &*self.api;
        let podcasts = async {
            if !ytm::podcasts() {
                return (Vec::new(), Vec::new());
            }
            let (shows, episodes) = tokio::join!(
                ytm::search_cards(api, &query, ytm::Filter::Podcasts, me),
                ytm::search_episodes(api, &query, me)
            );
            (shows.unwrap_or_default(), episodes.unwrap_or_default())
        };
        let (lead, t, v, al, ar, pl, cm, (podcasts, episodes)) = tokio::join!(
            ytm::search_lead(api, &query, me),
            ytm::search_songs_page(api, &query, me),
            ytm::search_videos_page(api, &query, me),
            ytm::search_cards(api, &query, ytm::Filter::Albums, me),
            ytm::search_cards(api, &query, ytm::Filter::Artists, me),
            ytm::search_cards(api, &query, ytm::Filter::Playlists, me),
            ytm::search_cards(api, &query, ytm::Filter::Community, me),
            podcasts,
        );
        let (t, v) = (t?, v.unwrap_or_default());
        let (albums, artists, playlists) = (
            al.unwrap_or_default(),
            ar.unwrap_or_default(),
            pl.unwrap_or_default(),
        );
        // Only playlists, should the reply carry another kind of shelf too.
        let community: Vec<Card> = cm
            .unwrap_or_default()
            .into_iter()
            .filter(|c| matches!(c.target, Target::Playlist(_)))
            .collect();
        let lead = lead
            .inspect_err(|e| log::warn!("the search's own answer didn't load: {e:#}"))
            .unwrap_or_default();
        // A shelf is what the search's own answer ranked of its kind, and the search of
        // that kind alone fills its Show all. Where the answer ranked none, the shelf is
        // that search, as the whole page is without the answer.
        let ranked = |picks: Vec<Card>, found: Vec<Card>| {
            if picks.is_empty() {
                (found, Vec::new())
            } else {
                (picks, found)
            }
        };
        let (albums, all_albums) = ranked(lead.albums, albums);
        let (artists, all_artists) = ranked(lead.artists, artists);
        let (playlists, community, all_playlists) = if lead.playlists.is_empty() {
            (playlists, community, Vec::new())
        } else {
            (
                lead.playlists,
                Vec::new(),
                playlists.into_iter().chain(community).collect(),
            )
        };
        Ok(Resp::Search(SearchResults {
            top: lead.top,
            spelling: lead.spelling,
            tracks: t.tracks,
            tracks_more: t.continuation,
            tracks_more_loading: false,
            videos: v.tracks,
            videos_more: v.continuation,
            videos_more_loading: false,
            albums,
            artists,
            playlists,
            community,
            all_albums,
            all_artists,
            all_playlists,
            podcasts,
            episodes,
            query,
            scope: ytm::Scope::Everywhere,
        }))
    }

    /// Saved playlists and albums.
    async fn library(&self) -> anyhow::Result<Resp> {
        let api = &*self.api;
        // Liked songs are Liked Music, loaded like any playlist. Each half shows
        // without the other; it only fails when both do.
        let podcasts = async {
            if !ytm::podcasts() {
                return Vec::new();
            }
            ytm::saved_podcasts(api).await.unwrap_or_else(|e| {
                log::warn!("saved podcasts didn't load: {e:#}");
                Vec::new()
            })
        };
        let artists = async {
            ytm::subscribed_artists(api)
                .await
                .inspect_err(|e| log::warn!("subscribed artists didn't load: {e:#}"))
        };
        let (pls, albums, podcasts, artists) = tokio::join!(
            ytm::saved_playlists(api),
            ytm::saved_albums(api),
            podcasts,
            artists
        );
        let pls = match (pls, &albums) {
            (Err(e), Err(_)) => return Err(e),
            (pls, _) => pls,
        };
        if let Err(e) = &pls {
            log::warn!("saved playlists didn't load: {e:#}");
        }
        if let Err(e) = &albums {
            log::warn!("saved albums didn't load: {e:#}");
        }
        Ok(Resp::Library(Library {
            playlists_failed: pls.is_err(),
            albums_failed: albums.is_err(),
            artists_failed: artists.is_err(),
            playlists: pls
                .map(|p| p.into_iter().filter(saved_playlist_visible).collect())
                .unwrap_or_default(),
            albums: albums.unwrap_or_default(),
            podcasts,
            artists: artists.unwrap_or_default(),
        }))
    }

    /// Upload songs, then refresh the uploads while YouTube Music processes them.
    async fn upload(&self, files: &[PathBuf]) -> anyhow::Result<Resp> {
        let api = &*self.api;
        let session = api
            .account()
            .ok_or_else(|| anyhow::anyhow!("sign in to upload music"))?;
        let (mut done, mut failed) = (0, Vec::new());
        for f in files {
            let name = f
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            match session.upload(&self.http(), f).await {
                Ok(()) => done += 1,
                Err(e) => {
                    log::warn!("upload {name}: {e:#}");
                    failed.push(if crate::webmusic::already_uploaded(&e) {
                        crate::tr!("status-upload-duplicate", name = name)
                    } else {
                        name
                    });
                }
            }
        }
        if done > 0 {
            // YouTube Music needs a little while to process new uploads.
            let this = self.clone();
            self.rt.spawn(async move {
                for wait in [20, 40, 60] {
                    tokio::time::sleep(std::time::Duration::from_secs(wait)).await;
                    if let Ok(t) = ytm::uploads(&this.api).await {
                        let _ = this.tx.send(Resp::Uploads(t));
                        this.wake();
                    }
                }
            });
        }
        Ok(Resp::Uploaded { done, failed })
    }

    /// Open the next song's stream ahead of time, once the playing one has downloaded.
    /// `song_of`: the music video it stands for, whose song version is what will play.
    /// `ask`: the listed track as the user's sources are asked for it.
    /// `restored`: last session's song, paused at this position at launch: Play takes this
    /// stream, its start and the position's part fetched already (`stream::warm_at`), and
    /// nothing past them unless it plays.
    async fn prefetch(
        &self,
        video_id: String,
        song_of: Option<Track>,
        restored: Option<std::time::Duration>,
    ) -> anyhow::Result<()> {
        // For the play it was asked during: a skip in the meantime makes it moot, and so
        // does a later prefetch (the queue changed: another song is next now).
        static LATEST: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let ticket = LATEST.fetch_add(1, Ordering::Relaxed) + 1;
        // Taken before anything is waited for: a jam, a quality change or another account
        // or channel meanwhile makes what's opened stale.
        let asked = self.asked_as();
        let stale = || self.asked_as() != asked || LATEST.load(Ordering::Relaxed) != ticket;
        // At launch, high quality with Premium needs the solver, which takes a few seconds:
        // opened before it's ready, this would be the standard stream, and Play would take it.
        if restored.is_some()
            && self.hq.load(Ordering::Relaxed)
            && !self.jsc.ready()
            && !self.known_not_premium()
            && let Some(session) = self.api.account()
            && self.is_premium(&session).await
            && let Err(e) = self.jsc.warm(&self.http()).await
        {
            log::warn!("solver warm-up failed: {e:#}");
        }
        if stale() {
            return Ok(());
        }
        // Looked up now, so the play doesn't wait for it.
        let video_id = match self
            .song_version(&video_id, song_of.as_ref(), PREFETCH_SONG_WAIT)
            .await
        {
            Some(song) => song.id.clone(),
            None => video_id,
        };
        let moot = || {
            stale()
                || self
                    .prefetched
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|(id, _)| *id == video_id)
        };
        if moot() {
            return Ok(());
        }
        // The URL is looked up meanwhile, but the playing song finishes downloading first:
        // it gets the whole bandwidth.
        let playing = self
            .current
            .lock()
            .unwrap()
            .as_ref()
            .map(|(_, s)| s.clone());
        let found = self.find_stream(&video_id, &moot).await;
        if let Some(s) = playing {
            s.finished().await;
        }
        if moot() {
            return Ok(());
        }
        let shared = {
            let mut prefetched = self.prefetched.lock().unwrap();
            // High quality, the backup stream, the sources or the account changed
            // meanwhile: it was opened for the old ones.
            if stale() {
                drop(prefetched);
                return Ok(());
            }
            log::debug!(
                "prefetch {video_id}{}",
                if restored.is_some() {
                    " (last session's song)"
                } else {
                    ""
                }
            );
            let shared = self.start_stream(&video_id, found?, true);
            if let Some((_, old)) = prefetched.replace((video_id.clone(), shared.clone())) {
                old.cancel();
            }
            shared
        };
        // Paused partway in: that part too, so Play doesn't wait for it.
        if let Some(at) = restored.filter(|at| !at.is_zero()) {
            tokio::task::spawn_blocking(move || {
                if let Err(e) = stream::warm_at(&shared, at) {
                    log::debug!("prefetch {video_id} at {at:?}: {e:#}");
                }
            })
            .await?;
        }
        Ok(())
    }

    /// What a prefetch asked now is for: once any of it changes, it's moot.
    fn asked_as(&self) -> AskedAs {
        AskedAs::read(
            &self.audio.status.wanted_gen,
            &self.api,
            self.stream_settings(),
        )
    }

    /// Signed in, out or as another channel: the stream fetched ahead was found as the old
    /// account (Premium's, say), and stops. It's fetched again when due.
    fn account_changed(&self) {
        drop_prefetch(&self.prefetched);
    }

    /// A song's lyrics and whether they are user-saved custom lyrics.
    async fn lyrics_for(&self, t: &Track) -> (LyricsSet, bool) {
        let custom = tokio::task::spawn_blocking({
            let store = self.lyrics.clone();
            let id = t.id.clone();
            move || store.load_custom(&id)
        })
        .await
        .ok()
        .flatten();
        if let Some(custom_set) = custom
            && !custom_set.sources.is_empty()
        {
            return (custom_set, true);
        }
        (self.fetch_lyrics(t).await, false)
    }

    async fn fetch_lyrics(&self, t: &Track) -> LyricsSet {
        let artist = t.artist_line();
        let (bare_song, main_artist) = ytm::lyrics_names(t);
        let query = lyrics::Query {
            video_id: &t.id,
            song: &t.title,
            artist: &artist,
            album: t.album.as_ref().map(|a| a.name.as_str()),
            duration: match t.duration {
                Some(d) => Some(d),
                None => self.stream_duration(&t.id).await,
            },
            bare_song: &bare_song,
            main_artist: &main_artist,
        };
        let mut set = self
            .lyrics
            .fetch(&query, ytm::lyrics(&self.api, &t.id))
            .await
            .unwrap_or_else(|e| {
                log::warn!("lyrics failed: {e:#}");
                LyricsSet {
                    incomplete: true,
                    ..Default::default()
                }
            });
        // Dev hook: YTM_LYRICS_FAIL=<source key>[,<key>…] makes those sources come back empty.
        if let Ok(fail) = std::env::var("YTM_LYRICS_FAIL") {
            set.sources
                .retain(|l| !fail.split(',').any(|k| k.trim() == l.provider.key()));
        }
        set
    }

    /// The song's length from its stream, for a track listed without one (some home,
    /// radio and queue rows). Without a duration Better Lyrics only finds plain lyrics,
    /// so wait for playback to resolve the stream, up to 15 s. The player's own duration
    /// counts too: starting a song clears it, and a restored session sets it.
    async fn stream_duration(&self, video_id: &str) -> Option<u32> {
        for _ in 0..150 {
            let ms = self
                .current
                .lock()
                .unwrap()
                .as_ref()
                .filter(|(id, _)| id == video_id)
                .map(|(_, s)| s.length_ms());
            let ms = ms
                .filter(|ms| *ms > 0)
                .or_else(|| self.audio.status.duration().map(|d| d.as_millis() as u64));
            if let Some(ms) = ms.filter(|ms| *ms > 0) {
                return Some((ms / 1000) as u32);
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        log::info!("lyrics: no duration for {video_id}");
        None
    }

    /// Sign in with the youtube.com cookies the Google sign-in window hands over.
    async fn set_cookie(&self, cookie: &str) -> anyhow::Result<()> {
        let cookie = cookie.trim();
        anyhow::ensure!(!cookie.is_empty(), "no youtube.com cookies found");
        let session = self
            .api
            .session_from_cookie(cookie)
            .await
            .inspect_err(|e| {
                // Names only, never values: enough to see whether SAPISID etc. arrived.
                let names: Vec<&str> = cookie
                    .split(';')
                    .filter_map(|kv| kv.trim().split('=').next())
                    .take(40)
                    .collect();
                log::warn!("cookie sign-in rejected: {e:#}; cookie names: {names:?}");
            })?;
        self.api.sign_in(session);
        self.account_changed();
        // The sign-in window's copy of the session would go stale as the app takes new
        // cookies, and opening it again would show Google the old ones, which it treats
        // as stolen and signs the session out. Keep only the app's copy.
        let profile = self.login_profile();
        let _ = tokio::task::spawn_blocking(move || crate::login::forget(&profile)).await;
        Ok(())
    }

    async fn start_playback(
        &self,
        listed: &str,
        song_of: Option<&Track>,
        carried: Option<Track>,
        play: Play,
    ) -> anyhow::Result<()> {
        let Play {
            generation,
            at,
            report,
        } = play;
        let t0 = std::time::Instant::now();
        // Skipped past: a wait for its stream ends there.
        let skipped = || self.audio.status.wanted_gen.load(Ordering::Relaxed) != generation;
        // A music video plays as its song when one is found in time (or goes on as the
        // one it was). From here on, everything (prefetch, replay, history) goes by what
        // actually plays.
        let was_carried = carried.is_some();
        let mut early = EarlyVideo(None);
        let mut song = match carried {
            Some(song) => Some(song),
            None => {
                let lookup = self.song_version(listed, song_of, PLAY_SONG_WAIT);
                tokio::pin!(lookup);
                match tokio::time::timeout(EARLY_VIDEO_AFTER, &mut lookup).await {
                    Ok(song) => song,
                    Err(_) => {
                        // Just its start, until it turns out to be the one that plays.
                        let (this, id) = (self.clone(), listed.to_owned());
                        early.0 = Some(tokio::spawn(async move {
                            this.open_stream(&id, true, &|| {
                                this.audio.status.wanted_gen.load(Ordering::Relaxed) != generation
                            })
                            .await
                        }));
                        lookup.await
                    }
                }
            }
        };
        if self.audio.status.wanted_gen.load(Ordering::Relaxed) != generation {
            return Ok(());
        }
        let mut video_id = song.as_ref().map_or(listed, |s| s.id.as_str()).to_owned();
        // Skipped to while lined up for gapless (its prefetch went into that): play from it.
        let staged = self
            .staged
            .lock()
            .unwrap()
            .take_if(|(_, id, s)| *id == video_id && self.stream_usable(s))
            .map(|(_, _, s)| s);
        self.clear_staged();
        let replay = self
            .current
            .lock()
            .unwrap()
            .take()
            .filter(|(id, s)| *id == video_id && replayable(s))
            .map(|(_, s)| s);
        let ready = take_prefetched(&self.prefetched, &video_id, replay, |s| {
            self.stream_usable(s)
        });
        let ready = match (ready, staged) {
            (Some(r), Some(st)) => {
                if !Arc::ptr_eq(&r, &st) {
                    self.cancel_if_not_current(&st);
                }
                Some(r)
            }
            (r, st) => r.or(st),
        };
        let shared = match ready {
            Some(s) => {
                log::debug!("play {video_id} (gen {generation}): using buffered stream");
                s
            }
            None => {
                if self.audio.status.wanted_gen.load(Ordering::Relaxed) != generation {
                    return Ok(());
                }
                // Taken only for the video; otherwise dropping `early` stops it.
                let opened = match early.0.take_if(|_| song.is_none()) {
                    Some(open) => {
                        log::debug!(
                            "play {video_id} (gen {generation}): stream opened during the song lookup"
                        );
                        open.await.map_err(anyhow::Error::from).flatten()
                    }
                    None => self.open_stream(&video_id, false, &skipped).await,
                };
                match opened {
                    Ok(s) => s,
                    Err(_) if skipped() => return Ok(()),
                    // The song won't play: the music video still does.
                    Err(e) if song.is_some() => {
                        log::warn!(
                            "{listed}'s song {video_id} won't play ({e:#}); playing the music video"
                        );
                        (song, video_id) = (None, listed.to_owned());
                        // The UI took the song as playing already.
                        if was_carried {
                            let _ = self.tx.send(Resp::PlayingAs {
                                generation,
                                listed: listed.to_owned(),
                                song: None,
                            });
                        }
                        let opened = match early.0.take() {
                            Some(open) => open.await.ok().and_then(Result::ok),
                            None => None,
                        };
                        match opened {
                            Some(s) => s,
                            None => match self.open_stream(listed, false, &skipped).await {
                                Err(_) if skipped() => return Ok(()),
                                opened => opened?,
                            },
                        }
                    }
                    Err(e) => return Err(e),
                }
            }
        };
        // If the song's audio won't start after all, the music video plays instead.
        let fallback = song
            .is_some()
            .then(|| (self.clone(), listed.to_owned(), report));
        let without_source = None::<(Self, String, Req)>;
        if let Some(song) = song {
            log::info!(
                "play {listed} as its {} {video_id}",
                if song.has_video() {
                    "music video"
                } else {
                    "song"
                }
            );
            // Carried over, the UI has it already.
            if !was_carried {
                let _ = self.tx.send(Resp::PlayingAs {
                    generation,
                    listed: listed.to_owned(),
                    song: Some(song),
                });
                (self.wake)();
            }
        } else if song_of.is_some() && !was_carried {
            // Looked up and not found (or it wouldn't open): the music video plays, and the
            // UI, which waited to know, may ask SponsorBlock about it now.
            let _ = self.tx.send(Resp::PlayingAs {
                generation,
                listed: listed.to_owned(),
                song: None,
            });
            (self.wake)();
        }
        let video_id = video_id.as_str();
        *self.current.lock().unwrap() = Some((video_id.to_owned(), shared.clone()));
        log::debug!(
            "play {video_id} (gen {generation}): stream open in {:?}",
            t0.elapsed()
        );
        if self.audio.status.wanted_gen.load(Ordering::Relaxed) != generation {
            shared.cancel();
            return Ok(());
        }

        let audio = self.audio.clone();
        let tx = self.tx.clone();
        let wake = self.wake.clone();
        // Opening the decoder reads the container header, which blocks on the download.
        // Starting mid-song needs the seekable decoder (it waits for every fragment
        // header); from the top, the non-seekable one starts sooner.
        let seek = !at.is_zero();
        let shared2 = shared.clone();
        // Refused before it started: it opens again, from the next source in line.
        let reopen = (self.clone(), listed.to_owned(), report);
        let report = (report && self.is_logged_in() && reports_plays())
            .then(|| (self.clone(), video_id.to_owned()));
        let open = move || -> anyhow::Result<crate::audio::TrackDecoder> {
            let mut d = stream::decoder(shared.clone(), seek)?;
            if seek {
                rodio::Source::try_seek(&mut d, at).map_err(|e| anyhow::anyhow!("seek: {e}"))?;
            }
            Ok(d)
        };
        tokio::task::spawn_blocking(move || match open() {
            Ok(decoder) => {
                log::debug!(
                    "play gen {generation}: decoder ready at {at:?} in {:?}",
                    t0.elapsed()
                );
                audio.send(AudioCmd::Start {
                    generation,
                    decoder,
                    shared: shared2,
                    at,
                });
                // Skipped past before it started: that one doesn't count.
                if let Some((this, id)) =
                    report.filter(|_| audio.status.wanted_gen.load(Ordering::Relaxed) == generation)
                {
                    this.spawn_report_play(id, generation);
                }
            }
            Err(e) => match (without_source, fallback) {
                (Some((this, video_id, play)), _) => {
                    log::warn!(
                        "{video_id}: a source's file won't start ({e}); playing it without that source"
                    );
                    // Not from there again for a while, nor from this buffer as a replay.
                    this.current
                        .lock()
                        .unwrap()
                        .take_if(|(_, s)| Arc::ptr_eq(s, &shared2));
                    shared2.cancel();
                    this.request(play);
                }
                (None, Some((this, listed, report))) => {
                    log::warn!("{listed}'s song won't start ({e}); playing the music video");
                    let _ = tx.send(Resp::PlayingAs {
                        generation,
                        listed: listed.clone(),
                        song: None,
                    });
                    this.request(Req::Play {
                        video_id: listed,
                        generation,
                        at,
                        report,
                        song_of: None,
                        song: None,
                    });
                    wake();
                }
                // Each time a source more is passed over, so this ends: on a stream that
                // plays, or on the error that none is left.
                (None, None)
                    if shared2.refusal_told()
                        && !shared2.failure().is_some_and(|f| f.offer_backup) =>
                {
                    let (this, listed, report) = reopen;
                    log::warn!("{listed} was refused before it started ({e}); opening it again");
                    this.request(Req::Play {
                        video_id: listed,
                        generation,
                        at,
                        report,
                        song_of: None,
                        song: None,
                    });
                }
                (None, None) => {
                    let (msg, offer_backup_at) = match shared2.failure() {
                        Some(failure) => (failure.reason, failure.offer_backup.then_some(at)),
                        None => (format!("decode: {e}"), None),
                    };
                    let _ = tx.send(Resp::PlayError {
                        generation,
                        msg,
                        offer_backup_at,
                        without_premium: false,
                    });
                    wake();
                }
            },
        });
        Ok(())
    }

    fn stream_usable(&self, s: &Arc<Shared>) -> bool {
        // (A file of one of the user's sources isn't YouTube's to cut off.) Nor one from a
        // source the user has since switched off or changed (`sources_changed`).
        s.error().is_none()
            && !s.retired()
            && !(self.visionos_hls.load(Ordering::Relaxed)
                && s.segments.is_none()
                && !s.is_complete())
    }

    fn cancel_if_not_current(&self, s: &Arc<Shared>) {
        if self
            .current
            .lock()
            .unwrap()
            .as_ref()
            .is_none_or(|(_, c)| !Arc::ptr_eq(c, s))
        {
            s.cancel();
        }
    }

    /// Open the next song's decoder ahead of the current track's end and queue it for
    /// gapless handoff. Errors fail quietly so normal end-of-track advance still runs.
    /// `ask`: the listed track as the user's sources are asked for it.
    async fn stage_next(
        &self,
        listed: &str,
        after: u64,
        generation: u64,
        song_of: Option<&Track>,
        fallback_duration_ms: u64,
    ) -> anyhow::Result<()> {
        let still_staged = || {
            self.audio.status.wanted_gen.load(Ordering::Relaxed) == after
                && self.audio.status.staged_gen.load(Ordering::Acquire) == generation
        };
        if !still_staged() {
            return Ok(());
        }
        let mut song = self.song_version(listed, song_of, PREFETCH_SONG_WAIT).await;
        if !still_staged() {
            return Ok(());
        }
        let mut video_id = song.as_ref().map_or(listed, |s| s.id.as_str()).to_owned();
        let buffered = {
            let mut slot = self.prefetched.lock().unwrap();
            slot.as_ref()
                .is_some_and(|(id, s)| *id == video_id && self.stream_usable(s))
                .then(|| slot.take().unwrap().1)
        }
        .or_else(|| played_again(&self.current, &video_id))
        // Staged before a pause or seek near the end let it go: the same stream again.
        .or_else(|| {
            self.staged
                .lock()
                .unwrap()
                .as_ref()
                .filter(|(_, id, s)| *id == video_id && self.stream_usable(s))
                .map(|(_, _, s)| s.clone())
        });
        let shared = match buffered {
            Some(s) => s,
            None => match self
                .open_stream(&video_id, false, &|| !still_staged())
                .await
            {
                Ok(s) => s,
                Err(_) if !still_staged() => return Ok(()),
                Err(e) if song.is_some() => {
                    log::warn!(
                        "stage: {listed}'s song {video_id} failed ({e:#}); falling back to music video"
                    );
                    (song, video_id) = (None, listed.to_owned());
                    self.open_stream(listed, false, &|| !still_staged()).await?
                }
                Err(e) => return Err(e),
            },
        };
        if !still_staged() {
            self.cancel_if_not_current(&shared);
            return Ok(());
        }
        if let Some(song) = song {
            let _ = self.tx.send(Resp::StagedSong {
                generation,
                listed: listed.to_owned(),
                song,
            });
            (self.wake)();
        }
        if let Some((_, _, old)) =
            self.staged
                .lock()
                .unwrap()
                .replace((generation, video_id, shared.clone()))
            && !Arc::ptr_eq(&old, &shared)
        {
            self.cancel_if_not_current(&old);
        }
        let (this, shared2) = (self.clone(), shared.clone());
        tokio::task::spawn_blocking(move || {
            let valid = || {
                this.audio.status.wanted_gen.load(Ordering::Relaxed) == after
                    && this.audio.status.staged_gen.load(Ordering::Acquire) == generation
            };
            let drop_if_stale = || {
                let mut slot = this.staged.lock().unwrap();
                if slot.as_ref().is_some_and(|(g, _, _)| *g == generation) {
                    slot.take();
                }
                drop(slot);
                this.cancel_if_not_current(&shared2);
            };
            match stream::decoder(shared, false) {
                Ok(decoder) => {
                    if !valid() {
                        drop_if_stale();
                        return;
                    }
                    // Pre-decode the first Tempo block and warm head blocks off the audio thread
                    // so the real-time callback never stalls on the network at handoff.
                    let song_ms = Arc::new(std::sync::atomic::AtomicU64::new(0));
                    let tempo = Box::new(crate::audio::tempo::Tempo::new(
                        decoder,
                        this.audio.status.speed_arc(),
                        std::time::Duration::ZERO,
                        song_ms.clone(),
                    ));
                    shared2.warm_head(std::time::Duration::from_secs(1));
                    if valid() {
                        this.audio.send(AudioCmd::QueueNext {
                            after,
                            generation,
                            tempo,
                            song_ms,
                            shared: shared2,
                            fallback_duration_ms,
                        });
                    } else {
                        drop_if_stale();
                    }
                }
                Err(e) => {
                    log::debug!(
                        "stage gen {generation}: decoder failed ({e:#}); will fall back at end"
                    );
                    drop_if_stale();
                }
            }
        });
        Ok(())
    }

    fn gapless_started(&self, video_id: String, generation: u64) {
        let promoted = {
            let mut slot = self.staged.lock().unwrap();
            slot.as_ref()
                .is_some_and(|(g, _, _)| *g == generation)
                .then(|| {
                    let (_, id, s) = slot.take().unwrap();
                    (id, s)
                })
        };
        if let Some(cur) = promoted {
            *self.current.lock().unwrap() = Some(cur);
        }
        if self.is_logged_in() && reports_plays() {
            self.spawn_report_play(video_id, generation);
        }
    }

    fn clear_staged(&self) {
        if let Some((_, _, old)) = self.staged.lock().unwrap().take() {
            self.cancel_if_not_current(&old);
        }
    }

    fn spawn_report_play(&self, id: String, generation: u64) {
        let this = self.clone();
        self.rt.spawn(async move {
            // The player request needs the current signatureTimestamp, or YouTube
            // leaves out the stats URL. Without a solver, try anyway as before.
            let sts = match this.jsc.player(&this.http()).await {
                Ok(p) => Some(p.sts),
                Err(e) => {
                    log::debug!("report play of {id} without signatureTimestamp: {e:#}");
                    None
                }
            };
            match ytm::report_play(&this.api, &id, sts).await {
                Ok(w) => {
                    log::debug!("reported play of {id}");
                    this.report_watchtime(&id, generation, w).await;
                }
                Err(e) => log::warn!("couldn't report play of {id}: {e:#}"),
            }
        });
    }

    /// Report how much of play `generation` is heard, on the web player's schedule
    /// (10, 20 and 30 s in, then every 40 s), with a last report once it ends or is left.
    /// Each covers the stretch played since the one before; time paused doesn't count.
    async fn report_watchtime(&self, id: &str, generation: u64, w: ytm::Watchtime) {
        // Reported as the sign-in and channel that started it, or not at all.
        let epoch = self.api.epoch();
        let status = &self.audio.status;
        let started = std::time::Instant::now();
        let mut flush = w.flush_at.iter().copied();
        let mut due = flush.next().unwrap_or(w.flush_every);
        // The stretch not yet reported, and where the song was at the last check.
        let pos = || status.position().as_secs_f64();
        let (mut from, mut at) = (pos(), pos());
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            let gone = status.wanted_gen.load(Ordering::Relaxed) != generation;
            if !gone {
                let now = pos();
                // A seek starts a new stretch.
                if now < at || now > at + 5.0 {
                    from = now;
                }
                at = now;
            }
            let elapsed = started.elapsed().as_secs();
            if !gone && elapsed < due {
                continue;
            }
            if self.api.epoch() != epoch {
                log::debug!(
                    "stopped reporting listening time of {id}: the account or channel changed"
                );
                return;
            }
            if at > from || gone {
                if let Err(e) = ytm::report_watchtime(
                    &self.api,
                    &w,
                    from,
                    at,
                    started.elapsed().as_secs_f64(),
                    gone,
                )
                .await
                {
                    log::warn!("couldn't report listening time of {id}: {e:#}");
                }
                from = at;
            }
            if gone {
                log::debug!("reported listening time of {id}");
                return;
            }
            due = flush.next().unwrap_or(due + w.flush_every);
        }
    }

    /// Resolve a stream URL and start downloading it into a new buffer (just its start,
    /// for a prefetch, until playback opens it).
    /// A downloaded song opens from its file.
    /// The song version of the music video `listed`, when `song_of` asks for one: from
    /// this session's lookups, YouTube's own pair (Premium), or a sure signed-out search
    /// match. `None` when there's none, it isn't found within `wait`, or the music video
    /// is downloaded (that file plays, offline too). A failed lookup isn't remembered,
    /// so the next play tries again.
    async fn song_version(
        &self,
        listed: &str,
        song_of: Option<&Track>,
        wait: std::time::Duration,
    ) -> Option<Track> {
        self.find_song_version(listed, song_of, wait)
            .await
            .inspect_err(|e| log::debug!("song version of {listed}: {e:#}"))
            .ok()
            .flatten()
    }

    /// `song_version`, but a lookup that failed or didn't finish within `wait` is an error,
    /// not `None`: a download saves a music video's own sound only when it has no song.
    async fn find_song_version(
        &self,
        listed: &str,
        song_of: Option<&Track>,
        wait: std::time::Duration,
    ) -> anyhow::Result<Option<Track>> {
        let Some(video) = song_of.filter(|t| t.id == listed && t.music_video) else {
            return Ok(None);
        };
        let clean = self.clean.load(Ordering::Relaxed);
        let start = std::time::Instant::now();
        // Premium gets YouTube's own pair; a search needs the video's length to be sure.
        // The check counts toward the wait (the first one after launch asks YouTube): not
        // back in time, this lookup searches. It finishes anyway, for the next song.
        let premium = match self.api.account() {
            Some(session) => {
                let this = self.clone();
                let check = tokio::spawn(async move { this.is_premium(&session).await });
                tokio::time::timeout(wait, check)
                    .await
                    .is_ok_and(|p| p.unwrap_or(false))
            }
            None => false,
        };
        if !premium && (video.duration.is_none() || video.artists.is_empty()) {
            return Ok(None);
        }
        let cell = {
            let mut songs = self.songs.lock().unwrap();
            let key = format!("{listed} {premium} {clean}");
            match songs.get(&key) {
                Some(cell) => cell.clone(),
                None => {
                    if songs.len() >= 1000 {
                        // Keeps the lookups still running.
                        songs.retain(|_, c| !c.initialized());
                    }
                    songs.entry(key).or_default().clone()
                }
            }
        };
        // Its own task: when the wait runs out the lookup still finishes, so the next play
        // of this video finds the song in the cell.
        let (this, video) = (self.clone(), video.clone());
        let lookup = tokio::spawn(async move {
            cell.get_or_try_init(|| async {
                let found = this.look_up_song(&video, premium, clean).await?;
                match &found {
                    Some(s) => log::info!(
                        "song version of {} \"{}\": {} \"{}\"",
                        video.id,
                        video.title,
                        s.id,
                        s.title
                    ),
                    None => log::info!(
                        "song version of {} \"{}\": none found",
                        video.id,
                        video.title
                    ),
                }
                anyhow::Ok(found)
            })
            .await
            .cloned()
        });
        within(wait.saturating_sub(start.elapsed()), lookup).await
    }

    /// clean: only a song that isn't explicit.
    async fn look_up_song(
        &self,
        video: &Track,
        premium: bool,
        clean: bool,
    ) -> anyhow::Result<Option<Track>> {
        if premium {
            match ytm::paired_song(&self.api, &video.id).await {
                // YouTube pairs every music video that has a song; trust it when it says none.
                Ok(found) if !(clean && found.as_ref().is_some_and(|s| s.explicit)) => {
                    return Ok(found);
                }
                // Paired with its explicit version: a search may find the clean one.
                Ok(_) => {}
                Err(e) => log::debug!("song pair of {}: {e:#}; searching instead", video.id),
            }
        }
        ytm::searched_song(&self.api, video, clean).await
    }

    /// `cancel`: the play or prefetch it's for is moot, so a wait for the stream ends.
    async fn open_stream(
        &self,
        video_id: &str,
        prefetch: bool,
        cancel: ytdlp::Cancel<'_>,
    ) -> anyhow::Result<Arc<Shared>> {
        let found = self.find_stream(video_id, cancel).await?;
        Ok(self.start_stream(video_id, found, prefetch))
    }

    /// A stream URL to download from.
    async fn find_stream(
        &self,
        video_id: &str,
        cancel: ytdlp::Cancel<'_>,
    ) -> anyhow::Result<Found> {
        let _looking = self.listed.looking(video_id);
        let (source, s) = self.resolve(video_id, Want::Play, cancel).await?;
        Ok(Found::Url(source, s))
    }

    fn start_stream(&self, video_id: &str, found: Found, prefetch: bool) -> Arc<Shared> {
        let Found::Url(source, s) = found;
        match &s.starts {
            Some(starts) => log::info!(
                "stream {video_id}: {} HLS segments from {source:?}",
                starts.len()
            ),
            None => log::info!(
                "stream {video_id}: {} bytes {} from {source:?}",
                s.size,
                s.kind()
            ),
        }
        let shared = s.buffer(prefetch);
        if source == Source::YtDlpAfterBotCheck {
            shared.mark_after_bot_check();
        }
        self.note_refusal(&shared, source, video_id);
        let refresh = Some(self.refresher(source, video_id, &s));
        let (this, buffer) = (self.clone(), shared.clone());
        self.rt.spawn(async move {
            stream::download(this.http(), s.media, s.user_agent, buffer.clone(), refresh).await;
            // Fresh visionOS file URLs refused too: YouTube wants a PO token for them
            // here, past the first MiB. Its HLS segments play without one; the song
            // reopens where it stopped, and the rest of the session goes that way.
            if source == Source::VisionOs
                && buffer.refused()
                && !this.visionos_hls.swap(true, Ordering::Relaxed)
            {
                log::warn!(
                    "visionOS file streams are refused here past 1 MiB; playing HLS from now on"
                );
            }
        });
        shared
    }

    /// Should `source`'s stream be refused for good (HTTP 403s past its URL refreshes), the
    /// song is opened from the next source in line for a while, not this one again.
    fn note_refusal(&self, shared: &Shared, source: Source, video_id: &str) {
        let (refusals, hls, id) = (
            self.refusals.clone(),
            self.visionos_hls.clone(),
            video_id.to_owned(),
        );
        shared.on_refused(move || {
            log::warn!("{id}: {source:?} refused its stream; trying the next source from now on");
            // visionOS's HLS, next in line, goes before its file once the song reopens.
            if source == Source::VisionOs && !hls.swap(true, Ordering::Relaxed) {
                log::warn!(
                    "visionOS file streams are refused here past 1 MiB; playing HLS from now on"
                );
            }
            refusals.add(&id, source, std::time::Instant::now());
        });
    }

    /// Whether `source` refused its stream of `video_id` lately (`note_refusal`).
    fn refused(&self, video_id: &str, source: Source) -> bool {
        let refused = self
            .refusals
            .has(video_id, source, std::time::Instant::now());
        if refused {
            log::info!("{video_id}: {source:?} refused it lately; passing it over");
        }
        refused
    }

    /// Resolves a fresh URL from the same source and format, for a download that got a 403.
    fn refresher(
        &self,
        source: Source,
        video_id: &str,
        stream: &ResolvedStream,
    ) -> stream::Refresh {
        let (this, id) = (self.clone(), video_id.to_owned());
        let (opus, size) = (stream.opus, stream.size);
        let starts = stream.starts.as_deref().map(Arc::<[f64]>::from);
        Arc::new(move || {
            let (this, id, starts) = (this.clone(), id.clone(), starts.clone());
            Box::pin(async move {
                let want = if opus { Want::Opus } else { Want::Aac };
                let s = this.resolve_from(source, &id, want, &|| false).await?;
                // The buffer is laid out for the format it started with.
                anyhow::ensure!(s.opus == opus, "the stream changed format");
                // A podcast host may put other ads in, which makes another file.
                anyhow::ensure!(s.size == size, "the stream changed size");
                anyhow::ensure!(
                    same_segments(source, starts.as_deref(), s.starts.as_deref()),
                    "the stream changed segment boundaries"
                );
                Ok(s.media)
            })
        })
    }

    /// Find a stream URL, trying the fastest source that can play the song. A download
    /// (`want` other than `Play`) takes the high quality stream whatever the setting, and
    /// waits for the solver it needs. Playback takes Opus where there is one (Premium's
    /// 774 at ~256 kbps, else 251); a download takes the format it's saved in.
    async fn resolve(
        &self,
        video_id: &str,
        want: Want,
        cancel: ytdlp::Cancel<'_>,
    ) -> anyhow::Result<(Source, ResolvedStream)> {
        let best = want != Want::Play;
        let hq = best || self.hq.load(Ordering::Relaxed);
        if best
            && !self.jsc.ready()
            && let Some(session) = self.api.account()
            && self.is_premium(&session).await
            && let Err(e) = self.jsc.warm(&self.http()).await
        {
            log::warn!("solver warm-up failed: {e:#}");
        }
        // High quality needs the signed-in player's solver. Until it's prepared (a new
        // install, a new player version: ~5 s or more), play standard quality at once.
        // Without Premium it's never prepared, and standard quality is all there is.
        let solver_ready = self.jsc.ready();
        if hq && !solver_ready && self.api.account().is_some() && !self.known_not_premium() {
            log::info!("{video_id}: solver not ready yet, standard quality for now");
            self.warm_signed_in();
        }
        let visionos_out = || {
            visionos_file_out(best, self.visionos_hls.load(Ordering::Relaxed), || {
                self.refused(video_id, Source::VisionOs)
            })
        };
        // The signed-in web player refused already: it isn't asked again below.
        let mut web_refused = false;
        if hq
            && solver_ready
            && let Some(session) = self.api.account()
            && self.is_premium(&session).await
            && !self.refused(video_id, Source::WebMusic)
        {
            match self
                .resolve_from(Source::WebMusic, video_id, want, cancel)
                .await
            {
                // No Opus for an .opus download: visionOS's 251, else this 256 kbps AAC.
                Ok(aac) if want == Want::Opus && !aac.opus && !visionos_out() => {
                    return Ok(
                        match self
                            .resolve_from(Source::VisionOs, video_id, want, cancel)
                            .await
                        {
                            Ok(s) if s.opus => (Source::VisionOs, s),
                            _ => (Source::WebMusic, aac),
                        },
                    );
                }
                Ok(s) => return Ok((Source::WebMusic, s)),
                // Not fatal: the usual 128 kbps stream still plays.
                Err(e) => {
                    web_refused = e.downcast_ref::<innertube::Refused>().is_some();
                    log::warn!(
                        "high quality stream failed for {video_id} ({e:#}); using standard quality"
                    );
                }
            }
        }
        // Downloads stay on the file stream: they're saved as the file it is.
        if !best
            && self.visionos_hls.load(Ordering::Relaxed)
            && !self.refused(video_id, Source::VisionOsHls)
        {
            match self
                .resolve_from(Source::VisionOsHls, video_id, Want::Aac, cancel)
                .await
            {
                Ok(s) => return Ok((Source::VisionOsHls, s)),
                // The signed-in paths below take it.
                Err(e) if needs_account(&e) => {}
                Err(e) => {
                    log::warn!("HLS stream failed for {video_id} ({e:#}); trying the file stream")
                }
            }
        }
        // visionOS refused this song's stream lately, or its files here for a download: the
        // players after it take it.
        if visionos_out() {
            if let Some(session) = self.api.account() {
                match self
                    .signed_in(&session, video_id, want, false, cancel)
                    .await
                {
                    Ok(found) => return Ok(found),
                    Err(e) if e.is::<ytdlp::Cancelled>() => return Err(e),
                    Err(e) => log::warn!(
                        "{video_id}: no signed-in player took it ({e:#}); trying iOS Producer"
                    ),
                }
            }
            anyhow::ensure!(
                !self.refused(video_id, Source::IosProducer),
                "{}",
                crate::tr!("backend-stream-refused")
            );
            return Ok((
                Source::IosProducer,
                self.resolve_from(Source::IosProducer, video_id, Want::Aac, cancel)
                    .await?,
            ));
        }
        match self
            .resolve_from(Source::VisionOs, video_id, want, cancel)
            .await
        {
            Ok(s) => Ok((Source::VisionOs, s)),
            // Age-restricted or Premium-only: only signed-in web players get it.
            Err(e) if needs_account(&e) => {
                log::info!("{video_id} needs a signed-in player ({e:#})");
                let session = self
                    .api
                    .account()
                    .ok_or_else(|| anyhow::anyhow!("sign in to play this song"))?;
                self.signed_in(&session, video_id, want, bot_check(&e), cancel)
                    .await
            }
            // visionOS answers the same for a video that's gone, one blocked where the
            // user is (#373), a Made for Kids song (#497), and an episode of a podcast added
            // by RSS. The signed-in web player gets one try: it may play the first two, and
            // has the episode's feed. Then iOS Producer, which plays Made for Kids songs: last,
            // so the others don't wait for it.
            Err(e) if not_available(&e) => {
                if let Some(session) = self.api.account().filter(|_| !web_refused) {
                    match self.signed_in_retry(&session, video_id, want, cancel).await {
                        Ok(found) => {
                            log::info!("{video_id}: visionOS said {e}; {:?} plays it", found.0);
                            return Ok(found);
                        }
                        Err(web) if web.is::<ytdlp::Cancelled>() => return Err(web),
                        Err(web) if web.downcast_ref::<innertube::Refused>().is_some() => {
                            log::info!("{video_id}: the signed-in web player says {web} too");
                        }
                        Err(web) => log::warn!("{video_id}: signed-in retry failed: {web:#}"),
                    }
                }
                if self.refused(video_id, Source::IosProducer) {
                    return Err(anyhow::anyhow!("{}", crate::tr!("backend-stream-refused")));
                }
                match self
                    .resolve_from(Source::IosProducer, video_id, Want::Aac, cancel)
                    .await
                {
                    Ok(s) => {
                        log::info!("{video_id}: visionOS said {e}; iOS Producer plays it");
                        Ok((Source::IosProducer, s))
                    }
                    Err(ios) => {
                        log::info!("{video_id}: iOS Producer can't play it either ({ios:#})");
                        Err(e)
                    }
                }
            }
            Err(e) => Err(e),
        }
    }

    /// Who and where a URL is made for: the account and channel, and the proxy's exit.
    fn asking_as(&self) -> (u64, u32) {
        (self.api.epoch(), 0u32)
    }

    /// For a song visionOS says isn't available, ask the signed-in web player: an RSS
    /// episode plays from its feed, and a song it plays comes from it with Premium, else
    /// from yt-dlp. A video that's gone costs that one request, as it did before.
    async fn signed_in_retry(
        &self,
        session: &webmusic::Session,
        video_id: &str,
        want: Want,
        cancel: ytdlp::Cancel<'_>,
    ) -> anyhow::Result<(Source, ResolvedStream)> {
        let source = if self.is_premium(session).await {
            Source::WebMusic
        } else {
            Source::YtDlp
        };
        // iOS Producer, after this, may still have it.
        anyhow::ensure!(
            !self.refused(video_id, source),
            "{source:?} refused this song lately"
        );
        Ok((
            source,
            self.resolve_from(source, video_id, want, cancel).await?,
        ))
    }

    /// A song visionOS can't play, from the signed-in players in turn (`signed_in_order`).
    /// `blocked`: visionOS ran into YouTube's bot check.
    async fn signed_in(
        &self,
        session: &webmusic::Session,
        video_id: &str,
        want: Want,
        blocked: bool,
        cancel: ytdlp::Cancel<'_>,
    ) -> anyhow::Result<(Source, ResolvedStream)> {
        let premium = self.is_premium(session).await;
        // Downloads stay on the file stream: they're saved as the file it is.
        let safari = want == Want::Play && self.backup_stream.load(Ordering::Relaxed);
        let mut last = None;
        for source in signed_in_order(premium, safari, blocked, |s| self.refused(video_id, s)) {
            match self.resolve_from(source, video_id, want, cancel).await {
                Ok(s) => return Ok((source, s)),
                // Skipped while it waited: no next source.
                Err(e) if e.is::<ytdlp::Cancelled>() => return Err(e),
                Err(e) => {
                    log::warn!("{source:?} failed for {video_id} ({e:#})");
                    last = Some(e);
                }
            }
        }
        Err(last.unwrap_or_else(|| anyhow::anyhow!("{}", crate::tr!("backend-stream-refused"))))
    }

    /// The stream `want` takes from `source`: Opus can come from visionOS (251), the web
    /// player (Premium's 774 too) or, for a download, yt-dlp (251); HLS is AAC.
    async fn resolve_from(
        &self,
        source: Source,
        video_id: &str,
        want: Want,
        cancel: ytdlp::Cancel<'_>,
    ) -> anyhow::Result<ResolvedStream> {
        use crate::quality::{Codec, Origin, StreamInfo};
        let plain = |s: innertube::Stream, ua: &str, origin: Origin| ResolvedStream {
            info: StreamInfo::new(
                if s.opus { Codec::Opus } else { Codec::Aac },
                Some(s.itag),
                crate::quality::kbps(s.size, s.duration_ms, s.bitrate),
                origin,
            ),
            media: stream::Media::File(s.url),
            starts: None,
            size: s.size,
            duration_ms: s.duration_ms,
            user_agent: ua.to_owned(),
            loudness_db: s.loudness_db,
            opus: s.opus,
        };
        Ok(match source {
            Source::VisionOs => plain(
                self.visionos_stream(video_id, want).await?,
                innertube::UA,
                Origin::Stream,
            ),
            Source::IosProducer => {
                let vd = self.api.visitor_data(false).await?;
                plain(
                    innertube::ios_producer_audio_stream(&self.http(), video_id, &vd).await?,
                    innertube::IOS_PRODUCER_UA,
                    Origin::Stream,
                )
            }
            Source::VisionOsHls => {
                let s = self.visionos_hls(video_id).await?;
                let (starts, urls) = s.segments.into_iter().unzip();
                // AAC-LC, the same audio as 140; the segments' bitrate isn't given.
                let info = StreamInfo::new(Codec::Aac, Some(234), None, Origin::Stream);
                ResolvedStream {
                    media: stream::Media::Segments(urls),
                    starts: Some(starts),
                    size: 0,
                    duration_ms: s.duration_ms,
                    user_agent: innertube::UA.to_owned(),
                    loudness_db: s.loudness_db,
                    opus: false,
                    info,
                }
            }
            Source::WebMusic => {
                let session = self
                    .api
                    .account()
                    .ok_or_else(|| anyhow::anyhow!("signed out"))?;
                let s = session
                    .audio_stream(&self.http(), &self.jsc, video_id, want)
                    .await?;
                plain(s, webmusic::UA, Origin::Premium)
            }
            Source::YtDlp | Source::YtDlpAfterBotCheck | Source::SafariHls => {
                let asking_as = self.asking_as();
                let session = self
                    .api
                    .account()
                    .ok_or_else(|| anyhow::anyhow!("sign in to play this song"))?;
                let format = match (source, want) {
                    (Source::SafariHls, _) => ytdlp::Format::SafariHls,
                    (_, Want::Opus) => ytdlp::Format::Opus,
                    _ => ytdlp::Format::File,
                };
                let mut s = ytdlp::resolve(
                    &self.http(),
                    &self.data_dir,
                    &session.cookie,
                    video_id,
                    format,
                    cancel,
                )
                .await?;
                // Cookies Google replaced while yt-dlp used the session.
                self.api
                    .keep(&session, s.replaced.iter().map(String::as_str));
                if format == ytdlp::Format::SafariHls {
                    let (segments, duration_ms) =
                        crate::hls::safari_playlist(&self.http(), &s.url, &s.user_agent).await?;
                    let (starts, urls) = segments.into_iter().unzip();
                    let info = StreamInfo::new(Codec::Aac, s.itag, None, Origin::Stream);
                    ResolvedStream {
                        media: stream::Media::TransportStream(urls),
                        starts: Some(starts),
                        size: 0,
                        duration_ms,
                        user_agent: s.user_agent,
                        loudness_db: None,
                        opus: false,
                        info,
                    }
                } else {
                    self.listed.add(
                        video_id,
                        asking_as,
                        std::mem::take(&mut s.videos),
                        std::time::SystemTime::now(),
                    );
                    // yt-dlp's JSON doesn't carry YouTube's loudness figure.
                    let codec = if s.opus { Codec::Opus } else { Codec::Aac };
                    let info = StreamInfo::new(
                        codec,
                        s.itag,
                        crate::quality::kbps(s.size, s.duration_ms, s.bitrate),
                        Origin::Stream,
                    );
                    ResolvedStream {
                        media: stream::Media::File(s.url),
                        starts: None,
                        size: s.size,
                        duration_ms: s.duration_ms,
                        user_agent: s.user_agent,
                        loudness_db: None,
                        opus: s.opus,
                        info,
                    }
                }
            }
        })
    }

    /// Get the signed-in playback path ready in the background, so the first Premium-only
    /// or age-restricted song doesn't wait for the Premium check or the solver setup that
    /// each new YouTube player version needs (~5 s, every few days).
    pub fn warm_signed_in(&self) {
        let this = self.clone();
        self.rt.spawn(async move {
            let Some(session) = this.api.account() else {
                return;
            };
            if this.is_premium(&session).await
                && let Err(e) = this.jsc.warm(&this.http()).await
            {
                log::warn!("solver warm-up failed: {e:#}");
            }
        });
    }

    /// The Premium check has answered, and the account doesn't have it. Doesn't ask or
    /// wait: while a check is running, it's not known yet.
    fn known_not_premium(&self) -> bool {
        self.premium
            .try_lock()
            .is_ok_and(|p| matches!(*p, Ok(false)))
    }

    /// [`Self::known_not_premium`], for the sign-in and channel of `epoch` only. A switch
    /// changes the epoch before it forgets the old account's answer.
    fn not_premium_as_of(&self, epoch: u64) -> bool {
        self.premium
            .try_lock()
            .is_ok_and(|p| matches!(*p, Ok(false)) && self.api.epoch() == epoch)
    }

    /// Premium accounts can stream signed-in web player URLs without a PO token.
    async fn is_premium(&self, session: &webmusic::Session) -> bool {
        const PREMIUM_RETRY: std::time::Duration = std::time::Duration::from_secs(300);
        let mut premium = self.premium.lock().await;
        match *premium {
            Ok(p) => return p,
            Err(Some(at)) if at.elapsed() < PREMIUM_RETRY => return false,
            Err(_) => {}
        }
        match session.is_premium(&self.http()).await {
            Ok(p) => {
                log::info!("account has Premium: {p}");
                *premium = Ok(p);
                p
            }
            Err(e) => {
                log::warn!("Premium check failed: {e:#}");
                *premium = Err(Some(std::time::Instant::now()));
                false
            }
        }
    }

    async fn visionos_hls(&self, video_id: &str) -> anyhow::Result<innertube::HlsStream> {
        let vd = self.api.visitor_data(false).await?;
        match innertube::hls_audio(&self.http(), video_id, &vd).await {
            Ok(s) => Ok(s),
            Err(e) if needs_account(&e) => Err(e),
            Err(e) => {
                log::info!("visionOS player (HLS): {e:#}; retrying with new visitor data");
                let vd = self.api.visitor_data(true).await?;
                innertube::hls_audio(&self.http(), video_id, &vd).await
            }
        }
    }

    async fn visionos_stream(
        &self,
        video_id: &str,
        want: Want,
    ) -> anyhow::Result<innertube::Stream> {
        let vd = self.api.visitor_data(false).await?;
        match innertube::audio_stream(&self.http(), video_id, &vd, want).await {
            Ok(s) => Ok(s),
            Err(e) if needs_account(&e) => Err(e),
            Err(e) => {
                // A stale/flagged visitor ID is the usual cause; retry once with a fresh one.
                log::info!("visionOS player: {e:#}; retrying with new visitor data");
                let vd = self.api.visitor_data(true).await?;
                innertube::audio_stream(&self.http(), video_id, &vd, want).await
            }
        }
    }

    /// Webview profile used by the sign-in window.
    pub fn login_profile(&self) -> PathBuf {
        self.data_dir.join("webview")
    }

    /// Report an error from outside the request flow (e.g. the sign-in window).
    pub fn report_error(&self, msg: String) {
        let _ = self.tx.send(Resp::Error(msg));
        self.wake();
    }

    pub fn data_dir(&self) -> &std::path::Path {
        &self.data_dir
    }

    /// What a prefetch is opened for: High quality, the backup stream, and the list of
    /// the user's sources. Changed while one is under way, it's dropped
    /// (`set_high_quality`, `set_backup_stream`, `sources_changed`).
    fn stream_settings(&self) -> StreamSettings {
        StreamSettings::read(&self.hq, &self.backup_stream)
    }

    /// The next song, fetched ahead in the old quality, is fetched again in the new one.
    pub fn set_high_quality(&self, on: bool) {
        let mut prefetched = self.prefetched.lock().unwrap();
        if self.hq.swap(on, Ordering::Relaxed) != on {
            let next = prefetched.take();
            drop(prefetched);
            self.drop_next(next);
        }
    }

    pub fn set_backup_stream(&self, on: bool) {
        let mut prefetched = self.prefetched.lock().unwrap();
        if self.backup_stream.swap(on, Ordering::Relaxed) != on {
            let next = prefetched.take();
            drop(prefetched);
            self.drop_next(next);
        }
    }

    /// The user's list of sources changed: the next song's stream was chosen by the old
    /// one. So was the playing song's: it goes on as it is, but if it's a source's file,
    /// playing the song again (a replay, repeat one) doesn't take it from that buffer,
    /// and asks whichever sources there are now.
    pub fn sources_changed(&self) {
        // What's being fetched ahead meanwhile is stale too (`StreamSettings`): a jam,
        // say, asks no source, with the list as it was.
        retire_own(&self.current, &self.staged);
        let next = self.prefetched.lock().unwrap().take();
        self.drop_next(next);
    }

    /// The next song's stream, fetched ahead and staged, goes: it's opened again when due.
    fn drop_next(&self, prefetched: Option<(String, Arc<Shared>)>) {
        if let Some((_, stream)) = prefetched {
            stream.cancel();
        }
        self.audio.status.staged_gen.store(0, Ordering::Release);
        self.audio.send(AudioCmd::ClearNext);
        self.clear_staged();
    }

    /// Explicit songs hidden, and whether YouTube's Restricted Mode is asked for as well.
    pub fn set_hide_explicit(&self, on: bool, restricted: bool) {
        self.clean.store(on, Ordering::Relaxed);
        self.api.set_restricted(on && restricted);
    }

    /// Settings › Song info: the language and country titles and names come in.
    pub fn set_locale(&self, locale: crate::locale::Locale) {
        self.api.set_locale(locale);
    }

    /// Like or unlike a selection, one at a time, then check Liked Music and try again
    /// what didn't take. Unlikes still listed after that count as refused; likes aren't
    /// counted so (songs that can't be played are liked but not listed).
    /// `epoch`: the sign-in and channel it was asked as.
    async fn like_many(
        &self,
        ids: Vec<String>,
        like: bool,
        versions: UnlikeVersions,
        epoch: u64,
    ) -> anyhow::Result<Resp> {
        let total = ids.len();
        let (done, failed, others) =
            like_many(&self.api, ids, like, epoch, &versions, |taken, n| {
                let _ = self.tx.send(Resp::LikeProgress {
                    taken: taken.into_iter().map(str::to_owned).collect(),
                    done: n,
                    total,
                    like,
                });
                self.wake();
            })
            .await;
        for (video_id, rating) in others.kept {
            self.send_as_of(Resp::RatingRead { video_id, rating }, epoch);
        }
        // Even when all were refused: the app stops waiting on them and shows them as they are.
        Ok(Resp::LikedMany {
            video_ids: done,
            failed,
            like,
            others: others.unliked,
        })
    }

    /// Send a playlist's first page right away, then each next page as it arrives
    /// (YouTube takes about half a second per page of 100). The last one is returned.
    async fn stream_playlist(&self, id: String, load: u64, me: bool) -> anyhow::Result<Resp> {
        let (c, mut token, limit) = load_new_playlist(
            &self.new_playlists,
            &id,
            std::time::Duration::from_millis(500),
            || ytm::playlist_start(&self.api, &id, me, None),
        )
        .await?;
        let mut have = c.tracks.len();
        let mut resp = Resp::Collection {
            load,
            c,
            more: token.is_some() && have < limit,
        };
        while let Some(t) = token.take().filter(|_| have < limit) {
            let _ = self.tx.send(resp);
            self.wake();
            // Failing here, the page keeps what came.
            let (mut tracks, mut set_ids, next) = ytm::playlist_more(&self.api, &t, me).await?;
            tracks.truncate(limit - have);
            set_ids.truncate(limit - have);
            have += tracks.len();
            token = next.filter(|_| !tracks.is_empty());
            resp = Resp::CollectionMore {
                id: id.clone(),
                load,
                more: token.is_some() && have < limit,
                tracks,
                set_ids,
                failed: false,
            };
        }
        Ok(resp)
    }

    pub fn playlist_cache_scope(&self) -> Option<(String, String)> {
        let account = self.api.account()?;
        Some((
            account.cache_id().to_owned(),
            account.channel().unwrap_or_default().to_owned(),
        ))
    }

    pub fn is_logged_in(&self) -> bool {
        self.api.account().is_some()
    }

    /// The account and channel the listening history files plays under: a short hash,
    /// `None` signed out (or before the account's ID is known).
    pub fn history_account(&self) -> Option<String> {
        self.api.account().and_then(|s| s.history_key())
    }
}

/// Test instances (`YTM_BACKGROUND`) keep plays out of the account's history unless
/// `YTM_REPORT_PLAYS` is set.
pub(crate) fn reports_plays() -> bool {
    std::env::var_os("YTM_BACKGROUND").is_none() || std::env::var_os("YTM_REPORT_PLAYS").is_some()
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Source {
    VisionOs,
    /// The visionOS player's HLS segments: where its file URLs are cut off at 1 MiB.
    VisionOsHls,
    /// iOS Producer's file, for a Made for Kids song visionOS refuses (#497).
    IosProducer,
    WebMusic,
    YtDlp,
    YtDlpAfterBotCheck,
    SafariHls,
}

/// The play to ask for in place of one whose file, from one of the user's sources,
/// wouldn't start: of the same song (`song`: the song version that was to play for the
/// music video `listed`, which is carried along so it isn't the video that plays), with
/// no source asked for it.
fn play_without_sources(
    listed: &str,
    song: Option<Track>,
    generation: u64,
    at: std::time::Duration,
    report: bool,
) -> Req {
    Req::Play {
        video_id: listed.to_owned(),
        generation,
        at,
        report,
        song_of: None,
        song: song.map(Box::new),
    }
}

/// `task`'s answer, unless `cancel` says meanwhile that what it's for is moot (the song
/// was skipped): then it's dropped, and whatever it was asking stops with it.
async fn unless<T>(cancel: ytdlp::Cancel<'_>, task: impl Future<Output = T>) -> Option<T> {
    tokio::pin!(task);
    loop {
        if cancel() {
            return None;
        }
        tokio::select! {
            out = &mut task => return Some(out),
            () = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
        }
    }
}

/// Whether a file that runs for `got` is the song: as near `want`, the song's length as
/// YouTube Music has it, as its source's track had to be (`sources::NEAR`, and the part of
/// a second that's left out of a length said in whole ones), and within 3 s of `said`,
/// what its source said the track runs, each where it's known. A file that doesn't say how
/// long it runs can't be held to either, and isn't taken. Where the song's length isn't
/// known, the source has to have said one, and a file under a minute is a preview, not the
/// song.
fn right_length(want: Option<u32>, said: Option<u32>, got: Option<std::time::Duration>) -> bool {
    let Some(got) = got.map(|d| d.as_secs_f64()) else {
        return false;
    };
    let near = |secs: u32, most: f64| (got - secs as f64).abs() <= most;
    let as_said = |said: u32| near(said, 3.0);
    match (want, said) {
        (None, None) => false,
        (None, Some(said)) => as_said(said) && got >= 60.0,
        (Some(want), said) => near(want, 1.0) && said.is_none_or(as_said),
    }
}

/// Whether a buffer a song has played from may be played from again (a replay): all of
/// it is there, and it isn't a source's that has been switched off or changed since, or
/// turned out to be no use as it played (`StreamReader::give_up`).
fn replayable(s: &Shared) -> bool {
    s.is_complete() && !s.retired() && s.error().is_none()
}

/// The playing song's buffer, for the same song lined up to follow it (repeat one), if
/// it may be played from again (`replayable`).
/// What a play of `video_id` starts from, of what's open already: the stream fetched
/// ahead of it (the next song's, or a restored song's), or else `replay`, the current
/// song's, which leaves the next one's prefetch be. A prefetch of anything else is moot
/// now (playback went elsewhere), and stops.
fn take_prefetched(
    prefetched: &StreamSlot,
    video_id: &str,
    replay: Option<Arc<Shared>>,
    usable: impl Fn(&Arc<Shared>) -> bool,
) -> Option<Arc<Shared>> {
    let taken = prefetched.lock().unwrap().take();
    match taken {
        // Not one whose download failed (refused, say): that opens afresh.
        // Nor a file stream fetched before file streams turned out to be cut off.
        Some((id, s)) if id == video_id && usable(&s) => Some(s),
        other if replay.is_some() => {
            *prefetched.lock().unwrap() = other;
            replay
        }
        other => {
            if let Some((_, s)) = other {
                s.cancel();
            }
            None
        }
    }
}

fn played_again(current: &StreamSlot, video_id: &str) -> Option<Arc<Shared>> {
    current
        .lock()
        .unwrap()
        .as_ref()
        .filter(|(id, s)| id == video_id && replayable(s))
        .map(|(_, s)| s.clone())
}

/// The user's list of sources changed: a source's file that's playing, or lined up to
/// follow (the same buffer, for a repeat), goes on as it is and isn't played from again.
fn retire_own(_current: &StreamSlot, _staged: &StagedSlot) {}

/// What Song info says of a source's file: all of it read from the file (`stream::look`),
/// none of it what the source said. One that keeps every sample says how many bits each
/// has; any other, its bitrate.
fn source_info(name: &str, looked: &stream::Looked, bytes: u64) -> crate::quality::StreamInfo {
    let kbps = if looked.bit_depth.is_some() {
        None
    } else {
        crate::quality::kbps(
            bytes,
            looked.duration.map_or(0, |d| d.as_millis() as u64),
            None,
        )
    };
    let mut info = crate::quality::StreamInfo::new(
        looked.codec,
        None,
        kbps,
        crate::quality::Origin::Source {
            name: name.to_owned(),
        },
    );
    (info.bit_depth, info.sample_rate) = (looked.bit_depth, Some(looked.sample_rate));
    info
}

/// The signed-in players a song visionOS can't play tries in turn: Premium's web player,
/// the Safari HLS backup (`safari`: playback with the setting on) after a bot check, then
/// yt-dlp. Those that refused the song's stream lately (`refused`) are passed over.
fn signed_in_order(
    premium: bool,
    safari: bool,
    blocked: bool,
    refused: impl Fn(Source) -> bool,
) -> Vec<Source> {
    let ytdlp = if blocked {
        Source::YtDlpAfterBotCheck
    } else {
        Source::YtDlp
    };
    [
        premium.then_some(Source::WebMusic),
        (safari && blocked).then_some(Source::SafariHls),
        Some(ytdlp),
    ]
    .into_iter()
    .flatten()
    .filter(|&s| !refused(s))
    .collect()
}

/// Whether visionOS's file is out for a song: it refused the song's stream lately
/// (`refused`), or, for a download (`best`), its files are refused past 1 MiB here
/// (`hls_only`). A download takes the whole file, so it would stop there too.
fn visionos_file_out(best: bool, hls_only: bool, refused: impl FnOnce() -> bool) -> bool {
    (best && hls_only) || refused()
}

/// How long a source that refused a song's stream is passed over for it.
const REFUSAL_KEPT: std::time::Duration = std::time::Duration::from_secs(10 * 60);

/// What a prefetch was asked as (`Backend::asked_as`): the play it's for, the account
/// and channel (`ytmapi::Api::epoch`) and the stream settings.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct AskedAs {
    generation: u64,
    epoch: u64,
    settings: StreamSettings,
}

impl AskedAs {
    fn read(
        generation: &std::sync::atomic::AtomicU64,
        api: &ytmapi::Api,
        settings: StreamSettings,
    ) -> Self {
        Self {
            generation: generation.load(Ordering::Relaxed),
            epoch: api.epoch(),
            settings,
        }
    }
}

/// The stream fetched ahead, if any, stops and goes.
fn drop_prefetch(prefetched: &StreamSlot) {
    if let Some((_, s)) = prefetched.lock().unwrap().take() {
        s.cancel();
    }
}

/// The settings a stream is opened for: a prefetch opened for others is dropped.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct StreamSettings {
    high_quality: bool,
    backup_stream: bool,
}

impl StreamSettings {
    fn read(
        hq: &std::sync::atomic::AtomicBool,
        backup_stream: &std::sync::atomic::AtomicBool,
    ) -> Self {
        Self {
            high_quality: hq.load(Ordering::Relaxed),
            backup_stream: backup_stream.load(Ordering::Relaxed),
        }
    }
}

/// Songs whose stream a source refused for good (HTTP 403s past fresh URLs), lately.
/// For the user's own sources (`Source::Own`), a song's file is held against the one
/// source it's from (`at_source`); the song by itself is one whose file from a source
/// stopped once it played (`asked_at`).
#[derive(Default)]
struct Refusals(std::sync::Mutex<Vec<(String, Source, std::time::Instant, std::time::Duration)>>);

impl Refusals {
    fn add(&self, video_id: &str, source: Source, now: std::time::Instant) {
        self.add_for(video_id, source, now, REFUSAL_KEPT);
    }

    /// `add`, kept for `kept` (one of the user's sources that may do better sooner).
    fn add_for(
        &self,
        video_id: &str,
        source: Source,
        now: std::time::Instant,
        kept: std::time::Duration,
    ) {
        let mut list = self.0.lock().unwrap();
        list.retain(|(_, _, at, kept)| now.duration_since(*at) < *kept);
        list.push((video_id.to_owned(), Self::player(source), now, kept));
    }

    fn has(&self, video_id: &str, source: Source, now: std::time::Instant) -> bool {
        let source = Self::player(source);
        self.0.lock().unwrap().iter().any(|(id, s, at, kept)| {
            id == video_id && *s == source && now.duration_since(*at) < *kept
        })
    }

    /// yt-dlp is one player, bot check or not.
    fn player(source: Source) -> Source {
        if source == Source::YtDlpAfterBotCheck {
            Source::YtDlp
        } else {
            source
        }
    }
}

/// How long the videos a yt-dlp run listed are kept: enough for a song fetched ahead, or
/// another quality.
const LISTED_KEPT: std::time::Duration = std::time::Duration::from_secs(10 * 60);

/// What a listed video's URL must have left (s), to last the song.
const LISTED_LEFT: u64 = 3600;

struct Listing {
    video_id: String,
    /// `Backend::asking_as`: for anyone else, or from another address, the URLs are no use.
    asked_as: (u64, u32),
    at: std::time::SystemTime,
    videos: Vec<ytdlp::Video>,
}

impl Listing {
    fn fresh(&self, asked_as: (u64, u32), now: std::time::SystemTime) -> bool {
        let unix = now
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        // (A clock set back says nothing of its age: an error, and not fresh.)
        self.asked_as == asked_as
            && now
                .duration_since(self.at)
                .is_ok_and(|age| age < LISTED_KEPT)
            && self
                .videos
                .iter()
                .all(|v| v.expires().is_some_and(|at| at >= unix + LISTED_LEFT))
    }
}

/// The videos yt-dlp listed as it was asked for a song's audio, so showing the video
/// doesn't take another run of it, seconds long.
#[derive(Default)]
struct ListedVideos {
    lists: std::sync::Mutex<Vec<Listing>>,
    /// Songs whose stream is being looked for; over once its sender is gone.
    looking: std::sync::Mutex<Vec<(String, tokio::sync::watch::Receiver<()>)>>,
}

impl ListedVideos {
    /// `video_id`'s stream is being looked for until what this returns is dropped.
    fn looking(&self, video_id: &str) -> tokio::sync::watch::Sender<()> {
        let (tx, rx) = tokio::sync::watch::channel(());
        let mut looking = self.looking.lock().unwrap();
        looking.retain(|(_, rx)| rx.has_changed().is_ok());
        looking.push((video_id.to_owned(), rx));
        tx
    }

    /// Waits for the lookups of `video_id`'s stream under way. False when `cancel` ended it.
    async fn looked(&self, video_id: &str, cancel: ytdlp::Cancel<'_>) -> bool {
        let under_way: Vec<_> = self
            .looking
            .lock()
            .unwrap()
            .iter()
            .filter(|(id, _)| id == video_id)
            .map(|(_, rx)| rx.clone())
            .collect();
        let over = async {
            for mut rx in under_way {
                let _ = rx.changed().await;
            }
        };
        unless(cancel, over).await.is_some()
    }

    fn add(
        &self,
        video_id: &str,
        asked_as: (u64, u32),
        videos: Vec<ytdlp::Video>,
        now: std::time::SystemTime,
    ) {
        let mut lists = self.lists.lock().unwrap();
        lists.retain(|l| l.video_id != video_id && l.fresh(asked_as, now));
        lists.push(Listing {
            video_id: video_id.to_owned(),
            asked_as,
            at: now,
            videos,
        });
    }

    /// The videos listed lately, none of them perhaps. `None`: yt-dlp is to be asked.
    fn get(
        &self,
        video_id: &str,
        asked_as: (u64, u32),
        now: std::time::SystemTime,
    ) -> Option<Vec<ytdlp::Video>> {
        self.lists
            .lock()
            .unwrap()
            .iter()
            .find(|l| l.video_id == video_id && l.fresh(asked_as, now))
            .map(|l| l.videos.clone())
    }

    fn forget(&self, video_id: &str) {
        self.lists
            .lock()
            .unwrap()
            .retain(|l| l.video_id != video_id);
    }

    /// Forgets `video_id`'s videos if the `refused` URL is one of theirs (on either of its
    /// hosts), not those of a newer run.
    fn forget_refused(&self, video_id: &str, refused: &str) {
        let refused = |v: &ytdlp::Video| {
            v.url == refused || stream::second_host(&v.url).as_deref() == Some(refused)
        };
        self.lists
            .lock()
            .unwrap()
            .retain(|l| l.video_id != video_id || !l.videos.iter().any(refused));
    }
}

/// Opens the video `listed` before, or else the one a `run` of yt-dlp gives: also when the
/// listed one can't be opened, as its URL may have gone bad since.
async fn listed_or_run<V, T, F: Future<Output = anyhow::Result<T>>>(
    listed: Option<V>,
    run: impl Future<Output = anyhow::Result<V>>,
    open: impl Fn(V) -> F,
    cancel: ytdlp::Cancel<'_>,
) -> anyhow::Result<T> {
    if let Some(v) = listed {
        match open(v).await {
            Err(e) if !e.is::<ytdlp::Cancelled>() && !cancel() => {
                log::info!("a video yt-dlp listed before can't be fetched, asking it again: {e:#}")
            }
            opened => return opened,
        }
    }
    open(run.await?).await
}

enum Found {
    Url(Source, ResolvedStream),
}

struct ResolvedStream {
    media: stream::Media,
    /// HLS: each segment's start (s).
    starts: Option<Vec<f64>>,
    /// Bytes (a file; 0 for segments).
    size: u64,
    duration_ms: u64,
    user_agent: String,
    loudness_db: Option<f32>,
    /// Opus in WebM; otherwise AAC in MP4, or a podcast feed's file.
    opus: bool,
    /// What it is, for Song info.
    info: crate::quality::StreamInfo,
}

impl ResolvedStream {
    /// A buffer laid out for this stream. `head_only`: a prefetch's.
    fn buffer(&self, head_only: bool) -> Arc<Shared> {
        let shared = match (&self.starts, &self.media) {
            (Some(starts), _) => Shared::segmented(
                starts.clone(),
                self.duration_ms,
                self.loudness_db,
                head_only,
            ),
            (None, _) => Shared::new(
                self.size,
                self.duration_ms,
                self.loudness_db,
                self.opus,
                head_only,
            ),
        };
        shared.set_info(self.info.clone());
        shared
    }

    /// For the log.
    fn kind(&self) -> &'static str {
        match (&self.media, self.opus) {
            (_, true) => "Opus",
            _ => "AAC",
        }
    }
}

/// The anonymous visionOS player refused because the song needs an account:
/// age-restricted (LOGIN_REQUIRED) or Music Premium only.
fn needs_account(e: &anyhow::Error) -> bool {
    let msg = e.to_string();
    msg.contains("LOGIN_REQUIRED") || msg.contains("Premium")
}

fn bot_check(e: &anyhow::Error) -> bool {
    e.downcast_ref::<innertube::Refused>().is_some_and(|r| {
        r.status == "LOGIN_REQUIRED" && r.reason.to_ascii_lowercase().contains("not a bot")
    })
}

/// Whether a refreshed stream's segments fit the buffer. The download checks their
/// count. A Safari playlist can be cut differently each time, and each block holds
/// one segment's audio, so its start times must match too.
fn same_segments(source: Source, old: Option<&[f64]>, new: Option<&[f64]>) -> bool {
    source != Source::SafariHls || old == new
}

/// The anonymous visionOS player says the video isn't there ("ERROR: This video is not
/// available"), which is also its answer for an episode of a podcast added by RSS.
/// Nothing in that answer tells the two apart.
fn not_available(e: &anyhow::Error) -> bool {
    e.downcast_ref::<innertube::Refused>()
        .is_some_and(|r| matches!(r.status.as_str(), "ERROR" | "UNPLAYABLE"))
}

/// Whether the visionOS player's failure with a video is one the signed-in players may do
/// better at, as with its audio, and not a passing one (a timeout, a proxy).
fn video_elsewhere(e: &anyhow::Error) -> bool {
    needs_account(e) || not_available(e) || e.is::<innertube::NoH264>()
}

/// The release feed without its repeats, in its own order.
fn distinct_releases(albums: Vec<Card>) -> Vec<Card> {
    let mut seen = std::collections::HashSet::new();
    albums
        .into_iter()
        .filter(|album| {
            seen.insert(match &album.target {
                Target::Album(id) => id.clone(),
                _ => album.title.clone(),
            })
        })
        .collect()
}

/// Keep the signed-in release feed's order, using US charts and the user's home artists.
fn popular_new_albums(
    albums: &[Card],
    ranked_artists: &[String],
    preferred_artists: &[String],
) -> Vec<Card> {
    let chart_ids: std::collections::HashSet<&str> = ranked_artists
        .iter()
        .chain(preferred_artists)
        .map(String::as_str)
        .collect();
    let mut seen = std::collections::HashSet::new();
    albums
        .iter()
        .filter(|album| {
            album
                .links
                .iter()
                .any(|a| a.id.as_deref().is_some_and(|id| chart_ids.contains(id)))
        })
        .filter(|album| {
            seen.insert(match &album.target {
                Target::Album(id) => id.as_str(),
                _ => album.title.as_str(),
            })
        })
        .take(16)
        .cloned()
        .collect()
}

/// "Episodes for later" is listed even when empty; hide it then.
fn saved_playlist_visible(card: &Card) -> bool {
    // Digits however they're written around ("12 episodes", "12集").
    card.target != Target::Playlist("SE".into())
        || card
            .subtitle
            .split(|c: char| !c.is_ascii_digit())
            .any(|w| w.parse::<u64>().is_ok_and(|n| n > 0))
}

/// A name and a picture URL: what the GUI's now-playing card shows for an artist.
#[derive(Clone, Debug)]
pub struct Badge {
    pub name: String,
    pub url: String,
}

/// The picture of artist `id` among artists found by `name`: the one with that id, or else
/// one with that very name (a channel's songs can name an id search doesn't list).
fn artist_pic(found: &[Card], id: &str, name: &str) -> Option<Badge> {
    let hit = found
        .iter()
        .find(|c| matches!(&c.target, Target::Artist(a) if a == id))
        .or_else(|| found.iter().find(|c| c.title.eq_ignore_ascii_case(name)))?;
    let url = sized(model::pick(&hit.thumbs, 120)?, 160);
    Some(Badge {
        name: hit.title.clone(),
        url,
    })
}

/// YouTube said the video isn't there: the player's own "not available" refusal, or
/// yt-dlp's "Video unavailable". Without Premium, the account's uploads get this answer
/// (#455). Not a timeout, a rate limit, a proxy or any other failure.
fn gone(e: &anyhow::Error) -> bool {
    not_available(e)
        || e.chain().any(|c| {
            let m = c.to_string();
            m.contains("Video unavailable")
                || m.contains("This video is not available")
                || m.contains("This video is unavailable")
        })
}

// Larger art URL for the background / now-playing view.
/// Whether `e` is that nothing could be reached: no connection, or a name that doesn't
/// resolve. Not a server that answered with an error, nor one that's slow, nor a proxy
/// that answered and wouldn't pass the request on (it wants a sign-in, say): reqwest
/// counts that as connecting too, and its own error says more.
fn unreachable(e: &anyhow::Error) -> bool {
    let proxy_said_no = e.chain().any(|c| {
        matches!(
            c.to_string().as_str(),
            "tunnel error: proxy authorization required" | "tunnel error: unsuccessful"
        )
    });
    !proxy_said_no
        && e.chain().any(|c| {
            c.downcast_ref::<reqwest::Error>()
                .is_some_and(reqwest::Error::is_connect)
        })
}

pub fn art_url(t: &Track) -> Option<String> {
    model::pick(&t.thumbs, 120).map(|u| sized(u, 544))
}

/// A downloaded song's saved lyrics are as good as a fresh look's: saved within the time
/// the lyrics cache believes an answer, every Unison source with its credit, and NetEase's
/// in while that source is on (it may just have been switched on). Lyrics saved while a
/// source failed to answer are looked up again, to fill in what it missed.
fn saved_lyrics_current(
    saved: &LyricsSet,
    age: Option<std::time::Duration>,
    netease_on: bool,
) -> bool {
    age.is_some_and(|a| a < std::time::Duration::from_secs(lyrics::CACHE_TTL))
        && !saved.incomplete
        && !saved
            .sources
            .iter()
            .any(|l| l.provider.is_unison() && l.unison.is_none())
        && (!netease_on || saved.sources.iter().any(|l| l.provider.is_netease()))
}

#[cfg(test)]
mod stream_settings_tests {
    use super::*;
    use std::sync::atomic::AtomicBool;

    /// A prefetch under way when High quality (or the backup stream) changes is for the
    /// old setting: what it was opened for no longer matches, so it isn't installed.
    #[test]
    fn a_prefetch_from_before_a_quality_change_is_stale() {
        let (hq, backup) = (AtomicBool::new(false), AtomicBool::new(false));
        let opened_for = StreamSettings::read(&hq, &backup);
        assert_eq!(StreamSettings::read(&hq, &backup), opened_for);
        hq.store(true, Ordering::Relaxed);
        assert_ne!(
            StreamSettings::read(&hq, &backup),
            opened_for,
            "High quality turned on"
        );
        hq.store(false, Ordering::Relaxed);
        backup.store(true, Ordering::Relaxed);
        assert_ne!(
            StreamSettings::read(&hq, &backup),
            opened_for,
            "the backup stream turned on"
        );
    }

    /// Nor one opened while the user's list of sources changed: it was found by the old
    /// list, and would put a removed source's file back where `sources_changed` cleared it.
    #[test]
    fn a_prefetch_from_before_the_sources_changed_is_stale() {
        let (hq, backup) = (AtomicBool::new(false), AtomicBool::new(false));
        let opened_for = StreamSettings::read(&hq, &backup);
        // (A folder with nothing saved: the list in use becomes an empty one.)
        let dir =
            std::env::temp_dir().join(format!("ytm-rs-stream-settings-{}", std::process::id()));
        crate::sources::load(&dir);
        assert_ne!(
            StreamSettings::read(&hq, &backup),
            opened_for,
            "the list was put to use again"
        );
    }
}

#[cfg(test)]
mod saved_lyrics_tests {
    use super::saved_lyrics_current;
    use crate::lyrics::{Lyrics, LyricsSet, Provider, Sync, UnisonCredit};
    use std::time::Duration;

    fn set(provider: Provider, unison: Option<UnisonCredit>) -> LyricsSet {
        let l = Lyrics {
            lines: vec![],
            sync: Sync::Line,
            provider,
            language: None,
            songwriters: vec![],
            unison,
        };
        LyricsSet {
            sources: vec![l],
            ..Default::default()
        }
    }

    const DAY: Duration = Duration::from_secs(24 * 3600);

    #[test]
    fn fresh_saved_lyrics_skip_the_fresh_look() {
        let saved = set(Provider::LrclibSynced, None);
        assert!(saved_lyrics_current(&saved, Some(DAY), false));
        assert!(saved_lyrics_current(&saved, Some(27 * DAY), false));
    }

    #[test]
    fn old_missing_or_uncredited_lyrics_are_looked_up_again() {
        let saved = set(Provider::LrclibSynced, None);
        // Older than the cache's 28 days, or of no known age.
        assert!(!saved_lyrics_current(&saved, Some(29 * DAY), false));
        assert!(!saved_lyrics_current(&saved, None, false));
        // NetEase on, and nothing of it saved: it may have just been switched on.
        assert!(!saved_lyrics_current(&saved, Some(DAY), true));
        // Unison's lyrics without its credit wait for the fresh look to name the submitter.
        let unison = Provider::UnisonSynced;
        assert!(!saved_lyrics_current(&set(unison, None), Some(DAY), false));
    }

    #[test]
    fn lyrics_saved_while_a_source_failed_are_looked_up_again() {
        // Still saved (and shown offline), but a fresh look fills in what the source missed.
        let partial = LyricsSet {
            incomplete: true,
            ..set(Provider::LrclibSynced, None)
        };
        assert!(!saved_lyrics_current(&partial, Some(DAY), false));
    }
}

#[cfg(test)]
mod lyrics_edit_tests {
    use super::*;

    /// A background look started before a reset (or save) doesn't write after it.
    #[test]
    fn a_look_started_before_a_newer_edit_is_stale() {
        let mut edits = None;
        // A look starts with no edits yet, and finishes with none: it writes.
        let started = lyrics_edit_now(&edits, "v");
        assert_eq!(lyrics_edit_now(&edits, "v"), started);
        // Custom lyrics saved (1) and then cleared (2) while it looked: it doesn't.
        assert!(newest_edit(&mut edits, "v", 1));
        assert!(newest_edit(&mut edits, "v", 2));
        assert_ne!(lyrics_edit_now(&edits, "v"), started);
        // A look started after the reset writes, and another song's edits don't count.
        let started = lyrics_edit_now(&edits, "v");
        assert!(newest_edit(&mut edits, "w", 3));
        assert_eq!(lyrics_edit_now(&edits, "v"), started);
        // An older edit arriving late changes nothing.
        assert!(!newest_edit(&mut edits, "v", 1));
        assert_eq!(lyrics_edit_now(&edits, "v"), started);
    }
}

#[cfg(test)]
mod unreachable_tests {
    use anyhow::Context;

    #[tokio::test]
    async fn no_connection_is_unreachable_and_a_servers_error_isnt() {
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        // Nothing listens there: refused, as with no network.
        let closed = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        let refused = http
            .get(format!("http://{closed}/"))
            .send()
            .await
            .unwrap_err();
        assert!(super::unreachable(
            &anyhow::Error::new(refused).context("Home")
        ));
        // A server that answered, with an error.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let (mut socket, _) = listener.accept().await.unwrap();
            let _ = socket.read(&mut [0; 1024]).await;
            let _ = socket
                .write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n")
                .await;
        });
        let status = http
            .get(format!("http://{addr}/"))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap_err();
        assert!(!super::unreachable(&anyhow::Error::new(status)));
        assert!(!super::unreachable(
            &Err::<(), _>(anyhow::anyhow!("no songs"))
                .context("Search")
                .unwrap_err()
        ));
        // A proxy that answered, and wants a sign-in or couldn't get through itself.
        for answer in ["407 Proxy Authentication Required", "502 Bad Gateway"] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let (mut socket, _) = listener.accept().await.unwrap();
                let _ = socket.read(&mut [0; 1024]).await;
                let _ = socket
                    .write_all(
                        format!(
                            "HTTP/1.1 {answer}
Content-Length: 0

"
                        )
                        .as_bytes(),
                    )
                    .await;
            });
            let http = reqwest::Client::builder()
                .proxy(reqwest::Proxy::all(format!("http://{addr}")).unwrap())
                .build()
                .unwrap();
            let refused = http
                .get("https://music.youtube.com/")
                .send()
                .await
                .unwrap_err();
            assert!(
                !super::unreachable(&anyhow::Error::new(refused)),
                "{answer}"
            );
        }
    }
}

#[cfg(test)]
mod artist_pic_tests {
    use super::*;

    fn artist(name: &str, id: &str, url: &str) -> Card {
        let thumbs = vec![Thumb {
            url: url.into(),
            width: 120,
            height: 120,
        }];
        Card {
            title: name.into(),
            subtitle: String::new(),
            thumbs,
            target: Target::Artist(id.into()),
            round: true,
            links: Vec::new(),
            album: None,
        }
    }

    #[test]
    fn the_artist_with_that_id_or_name() {
        let found = [
            artist(
                "Drake Bell",
                "UC2",
                "https://lh3.googleusercontent.com/b=w120-h120-p-l90-rj",
            ),
            artist(
                "Drake",
                "UC1",
                "https://lh3.googleusercontent.com/a=w120-h120-p-l90-rj",
            ),
        ];
        let pic = artist_pic(&found, "UC1", "Drake").unwrap();
        assert_eq!(
            (pic.name.as_str(), pic.url.as_str()),
            (
                "Drake",
                "https://lh3.googleusercontent.com/a=w160-h160-p-l90-rj"
            )
        );
        assert_eq!(
            artist_pic(&found, "UCx", "drake bell").unwrap().name,
            "Drake Bell"
        );
        assert!(artist_pic(&found, "UCx", "Someone else").is_none());
    }
}

#[cfg(test)]
mod new_playlist_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    use std::time::Duration;

    /// Loads that fail `fails` times, then succeed, `wait` apart; how they ended and how
    /// many were made.
    fn load(
        made: &NewPlaylists,
        id: &str,
        fails: usize,
        wait: Duration,
    ) -> (anyhow::Result<()>, usize) {
        let calls = AtomicUsize::new(0);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let r = rt.block_on(load_new_playlist(made, id, wait, || async {
            if calls.fetch_add(1, Relaxed) < fails {
                Err(ytm::NoPlaylist.into())
            } else {
                Ok(())
            }
        }));
        (r, calls.load(Relaxed))
    }

    fn made(lately: &[(&str, Duration)]) -> NewPlaylists {
        std::sync::Mutex::new(
            lately
                .iter()
                .map(|(id, ago)| (id.to_string(), std::time::Instant::now() - *ago))
                .collect(),
        )
    }

    #[test]
    fn a_playlist_just_made_is_asked_for_again_until_it_is_there() {
        let (r, calls) = load(
            &made(&[("PLnew", Duration::ZERO)]),
            "PLnew",
            2,
            Duration::ZERO,
        );
        assert!(r.is_ok());
        assert_eq!(calls, 3);
    }

    #[test]
    fn a_playlist_that_never_comes_fails_once_it_is_no_longer_new() {
        let (r, calls) = load(
            &made(&[("PLnew", NEW_PLAYLIST_FOR - Duration::from_millis(200))]),
            "PLnew",
            usize::MAX,
            Duration::from_millis(20),
        );
        assert!(r.is_err());
        assert!(calls > 2 && calls < 20, "{calls}");
    }

    #[test]
    fn two_made_in_a_row_are_both_asked_for_again() {
        let lately = NewPlaylists::default();
        note_new_playlist(&lately, "PLa");
        note_new_playlist(&lately, "PLb");
        for id in ["PLa", "PLb"] {
            assert_eq!(load(&lately, id, 1, Duration::ZERO).1, 2, "{id}");
        }
    }

    #[test]
    fn other_or_older_playlists_fail_at_once() {
        for (m, id) in [
            (made(&[("PLnew", Duration::ZERO)]), "PLother"),
            (made(&[("PLold", NEW_PLAYLIST_FOR)]), "PLold"),
            (NewPlaylists::default(), "PLany"),
        ] {
            let (r, calls) = load(&m, id, usize::MAX, Duration::ZERO);
            assert!(r.is_err());
            assert_eq!(calls, 1, "{id}");
        }
    }

    #[test]
    fn a_playlist_just_made_fails_at_once_on_any_other_error() {
        let calls = AtomicUsize::new(0);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let r: anyhow::Result<()> = rt.block_on(load_new_playlist(
            &made(&[("PLnew", Duration::ZERO)]),
            "PLnew",
            Duration::ZERO,
            || async {
                calls.fetch_add(1, Relaxed);
                anyhow::bail!("Your YouTube sign-in has expired")
            },
        ));
        assert_eq!(
            r.unwrap_err().to_string(),
            "Your YouTube sign-in has expired"
        );
        assert_eq!(calls.load(Relaxed), 1);
    }
}

#[cfg(test)]
mod download_queue_tests {
    use super::*;

    fn song(id: &str) -> Track {
        Track {
            id: id.into(),
            title: id.to_uppercase(),
            ..Default::default()
        }
    }

    fn songs(ids: &[&str]) -> Vec<Track> {
        ids.iter().map(|id| song(id)).collect()
    }

    fn run<'a>(q: &'a DownloadQueue, key: &str) -> &'a DownloadRun {
        q.runs.iter().find(|r| r.key == key).unwrap()
    }

    fn waiting(q: &DownloadQueue) -> Vec<&str> {
        q.waiting.iter().map(|t| t.id.as_str()).collect()
    }

    #[test]
    fn a_kept_run_can_retry_after_failure_or_cancellation() {
        let mut q = DownloadQueue::default();
        let tracks = songs(&["1", "2"]);
        let declined = KeptDownload::new("A");
        declined.cancel();
        let retry = KeptDownload::new("A");
        assert!(declined.cancelled() && !retry.cancelled() && !retry.same(&declined));
        assert_eq!(q.count_new(Some("A"), &tracks), 2);

        q.add(Some("A".into()), "A".into(), 2, tracks.clone(), None, None);
        q.add(Some("B".into()), "B".into(), 1, songs(&["2"]), None, None);
        assert_eq!(q.count_new(Some("A"), &tracks), 0);
        let first = q.next().unwrap();
        q.finish(&first, &Err::<bool, _>(()));
        assert_eq!(q.count_new(Some("A"), &tracks), 1);
        assert!(q.cancel("A"));
        assert_eq!(q.count_new(Some("A"), &tracks), 2);
        assert_eq!(q.count_new(Some("B"), &songs(&["2"])), 0);
        assert_eq!(waiting(&q), ["2"]);

        assert_eq!(
            q.add(Some("A".into()), "A".into(), 2, tracks, None, None).1,
            2
        );
        assert_eq!(waiting(&q), ["2", "1"]);
        assert_eq!(q.wanted["2"], ["B", "A"]);
    }

    #[test]
    fn a_song_two_runs_want_downloads_once_for_both() {
        let mut q = DownloadQueue::default();
        assert_eq!(
            q.add(
                Some("A".into()),
                "A".into(),
                3,
                songs(&["1", "2"]),
                None,
                None
            ),
            ("A".to_owned(), 2)
        );
        assert_eq!(
            q.add(
                Some("B".into()),
                "B".into(),
                2,
                songs(&["2", "3"]),
                None,
                None
            ),
            ("B".to_owned(), 2)
        );
        assert_eq!(waiting(&q), ["1", "2", "3"]);
        let (a, b) = (run(&q, "A"), run(&q, "B"));
        assert_eq!((a.total, a.done, a.skipped), (3, 1, 1));
        assert_eq!((b.total, b.done), (2, 0));

        let two = q.waiting[1].clone();
        q.finish(&two, &Ok::<_, ()>(true));
        assert_eq!((run(&q, "A").done, run(&q, "A").saved), (2, 1));
        assert_eq!((run(&q, "B").done, run(&q, "B").saved), (1, 1));
    }

    #[test]
    fn queued_again_a_run_takes_on_only_what_it_lacks() {
        let mut q = DownloadQueue::default();
        q.add(
            Some("A".into()),
            "A".into(),
            2,
            songs(&["1", "2"]),
            None,
            None,
        );
        assert_eq!(
            q.add(
                Some("A".into()),
                "A".into(),
                3,
                songs(&["1", "2", "3"]),
                None,
                None
            )
            .1,
            1
        );
        assert_eq!(waiting(&q), ["1", "2", "3"]);
        assert_eq!(run(&q, "A").total, 3);
    }

    #[test]
    fn queued_again_a_failed_song_is_retried_not_counted_twice() {
        let mut q = DownloadQueue::default();
        q.add(
            Some("A".into()),
            "A".into(),
            3,
            songs(&["1", "2", "3"]),
            None,
            None,
        );
        let one = q.next().unwrap();
        q.finish(&one, &Err::<bool, _>(()));
        assert_eq!(
            (run(&q, "A").done, run(&q, "A").failed.clone()),
            (1, vec!["1".to_owned()])
        );

        // Queued again from the card's menu while 2 and 3 are still to go: 1 failed, so
        // it isn't downloaded and comes back; 2 and 3 are on their way already.
        assert_eq!(
            q.add(
                Some("A".into()),
                "A".into(),
                3,
                songs(&["1", "2", "3"]),
                None,
                None
            )
            .1,
            1
        );
        let a = run(&q, "A");
        assert_eq!((a.total, a.done), (3, 0));
        assert!(a.failed.is_empty() && a.failed_ids.is_empty());
        assert_eq!(waiting(&q), ["2", "3", "1"]);

        // It fails again: listed once.
        for _ in 0..3 {
            let t = q.next().unwrap();
            let failed = t.id == "1";
            q.finish(&t, &if failed { Err(()) } else { Ok(true) });
        }
        let a = run(&q, "A");
        assert_eq!((a.total, a.done, a.saved), (3, 3, 2));
        assert_eq!(a.failed, ["1"]);
        assert!(a.finished());
    }

    #[test]
    fn cancelling_drops_only_the_songs_no_other_run_wants() {
        let mut q = DownloadQueue::default();
        q.add(
            Some("A".into()),
            "A".into(),
            3,
            songs(&["1", "2", "3"]),
            None,
            None,
        );
        q.add(Some("B".into()), "B".into(), 1, songs(&["3"]), None, None);
        // 1 is on its way: it finishes.
        let one = q.next().unwrap();
        assert!(q.cancel("A"));
        assert!(!q.cancel("nothing"));
        assert_eq!(waiting(&q), ["3"]);
        assert_eq!(q.wanted["3"], ["B"]);
        let a = run(&q, "A");
        assert_eq!((a.total, a.done, a.cancelled), (1, 0, true));
        q.finish(&one, &Ok::<_, ()>(true));
        assert!(run(&q, "A").finished());

        // A finished run is listed once more, then let go.
        let Resp::Downloads(runs) = q.snapshot() else {
            panic!()
        };
        assert_eq!(runs.len(), 2);
        assert_eq!(
            q.runs.iter().map(|r| r.key.as_str()).collect::<Vec<_>>(),
            ["B"]
        );
    }

    #[test]
    fn selections_get_keys_of_their_own_and_workers_are_capped() {
        let mut q = DownloadQueue::default();
        assert_eq!(
            q.add(None, String::new(), 1, songs(&["1"]), None, None).0,
            "selection-1"
        );
        assert_eq!(
            q.add(None, String::new(), 2, songs(&["2", "3"]), None, None)
                .0,
            "selection-2"
        );
        assert_eq!(q.more_workers(), DOWNLOADS_AT_ONCE.min(3));
        assert_eq!(q.more_workers(), 0);
        while q.next().is_some() {}
        assert_eq!(q.workers, DOWNLOADS_AT_ONCE.min(3) - 1);
    }

    #[test]
    fn a_song_goes_in_the_folder_of_the_first_run_that_wants_it() {
        let mut q = DownloadQueue::default();
        let folder = |id: &str| {
            Some(crate::downloads::ListFolder {
                id: id.into(),
                name: id.into(),
                artist: None,
            })
        };
        q.add(
            Some("A".into()),
            "A".into(),
            2,
            songs(&["1", "2"]),
            folder("A"),
            None,
        );
        q.add(
            Some("B".into()),
            "B".into(),
            2,
            songs(&["2", "3"]),
            folder("B"),
            None,
        );
        q.add(None, String::new(), 1, songs(&["4"]), None, None);
        assert_eq!(q.folder_for("2"), folder("A"));
        assert_eq!(q.folder_for("3"), folder("B"));
        assert_eq!(q.folder_for("4"), None);
        // A's waiting songs dropped: B's is the folder now.
        q.cancel("A");
        assert_eq!(q.folder_for("2"), folder("B"));
    }

    #[test]
    fn a_kept_run_is_quiet_until_the_listener_asks_for_it_too() {
        let mut q = DownloadQueue::default();
        q.add(
            Some("A".into()),
            "A".into(),
            2,
            songs(&["1"]),
            None,
            Some("A".into()),
        );
        assert!(run(&q, "A").quiet);
        // Caught up again: still nobody's asked.
        q.add(
            Some("A".into()),
            "A".into(),
            3,
            songs(&["1", "2"]),
            None,
            Some("A".into()),
        );
        assert!(run(&q, "A").quiet);
        q.add(
            Some("A".into()),
            "A".into(),
            3,
            songs(&["1", "2", "3"]),
            None,
            None,
        );
        assert!(!run(&q, "A").quiet);
        q.add(
            Some("A".into()),
            "A".into(),
            3,
            songs(&["3"]),
            None,
            Some("A".into()),
        );
        assert!(!run(&q, "A").quiet);
    }

    /// A song downloading is stopped when every run that wants it is (which ends its
    /// wait for a source, `download_from`), and then it's no longer one of theirs; one
    /// that another run wants isn't.
    #[test]
    fn a_song_downloading_is_stopped_when_all_its_runs_are() {
        let mut q = DownloadQueue::default();
        q.add(
            Some("A".into()),
            "A".into(),
            2,
            songs(&["1", "2"]),
            None,
            None,
        );
        q.add(Some("B".into()), "B".into(), 1, songs(&["2"]), None, None);
        let (one, two) = (q.next().unwrap(), q.next().unwrap());
        assert!(!q.stopped(&one.id) && !q.stopped(&two.id) && !q.stopped("9"));
        q.cancel("A");
        assert!(q.stopped(&one.id) && !q.stopped(&two.id));
        q.drop_stopped(&one.id);
        let run =
            |q: &DownloadQueue, key: &str| q.runs.iter().find(|r| r.key == key).cloned().unwrap();
        assert_eq!(
            (
                run(&q, "A").total,
                run(&q, "A").done,
                run(&q, "A").failed.len()
            ),
            (1, 0, 0)
        );
        assert!(!q.wanted.contains_key(&one.id) && q.wanted.contains_key(&two.id));
    }

    #[test]
    fn a_song_is_kept_downloaded_only_when_no_run_the_listener_asked_for_wants_it() {
        let mut q = DownloadQueue::default();
        q.add(
            Some("A".into()),
            "A".into(),
            2,
            songs(&["1", "2"]),
            None,
            Some("A".into()),
        );
        q.add(
            Some("B".into()),
            "B".into(),
            2,
            songs(&["2", "3"]),
            None,
            Some("B".into()),
        );
        q.add(None, String::new(), 1, songs(&["3"]), None, None);
        assert_eq!(q.kept_only("1"), Some(vec!["A".to_owned()]));
        assert_eq!(q.kept_only("2"), Some(vec!["A".to_owned(), "B".to_owned()]));
        // A selection wants it too: it's the listener's.
        assert_eq!(q.kept_only("3"), None);
        assert_eq!(q.kept_only("4"), None);
        // Downloaded by the listener while on its way for B alone: theirs, until it's through.
        q.claim(&["2".to_owned(), "9".to_owned()]);
        assert_eq!(q.kept_only("2"), None);
        assert!(!q.mine.contains("9"), "not on its way: nothing to claim");
        q.finish(&songs(&["2"])[0], &Ok::<_, ()>(true));
        assert!(q.mine.is_empty());
        // Asked for from A's page as well, A's songs are the listener's.
        q.add(Some("A".into()), "A".into(), 2, songs(&["1"]), None, None);
        assert_eq!(q.kept_only("1"), None);
    }
}

#[cfg(test)]
mod explore_tests {
    use super::*;

    fn card(title: &str, target: Target, artist_id: Option<&str>, subtitle: &str) -> Card {
        Card {
            title: title.into(),
            subtitle: subtitle.into(),
            thumbs: vec![],
            target,
            round: false,
            links: artist_id
                .map(|id| model::Link {
                    name: "Artist".into(),
                    id: Some(id.into()),
                })
                .into_iter()
                .collect(),
            album: None,
        }
    }

    #[test]
    fn show_all_lists_every_new_release_once_in_the_feeds_order() {
        let album = |title: &str, id: &str| card(title, Target::Album(id.into()), None, "");
        let found = distinct_releases(vec![
            album("One", "a"),
            album("Two", "b"),
            album("One again", "a"),
            album("Three", "c"),
        ]);
        assert_eq!(
            found.iter().map(|c| c.title.as_str()).collect::<Vec<_>>(),
            ["One", "Two", "Three"]
        );
    }

    #[test]
    fn new_releases_only_include_charting_artists_and_deduplicate() {
        let album = |id: &str, artist_id: &str| {
            card(id, Target::Album(id.into()), Some(artist_id), "Album")
        };
        let albums = vec![
            album("obscure", "other"),
            album("favorite-release", "favorite"),
            album("first-release", "popular"),
            album("second-release", "popular"),
            album("first-release", "popular"),
        ];
        let found = popular_new_albums(
            &albums,
            &["popular".into(), "popular".into()],
            &["favorite".into()],
        );
        assert_eq!(
            found.iter().map(|c| c.title.as_str()).collect::<Vec<_>>(),
            ["favorite-release", "first-release", "second-release"]
        );
    }

    #[test]
    fn empty_episodes_for_later_is_hidden() {
        let item = |id: &str, subtitle: &str| {
            card(
                "Episodes for later",
                Target::Playlist(id.into()),
                None,
                subtitle,
            )
        };
        assert!(!saved_playlist_visible(&item("SE", "Auto playlist")));
        assert!(!saved_playlist_visible(&item(
            "SE",
            "Auto playlist • 0 episodes"
        )));
        assert!(saved_playlist_visible(&item(
            "SE",
            "Auto playlist • 2 episodes"
        )));
        assert!(saved_playlist_visible(&item("PLcustom", "Playlist")));
    }
}

#[cfg(test)]
mod resolve_tests {
    use super::*;

    fn refused(status: &str, reason: &str) -> anyhow::Error {
        innertube::Refused {
            status: status.into(),
            reason: reason.into(),
        }
        .into()
    }

    #[test]
    fn a_video_visionos_says_isnt_there_may_be_an_rss_episode() {
        // What visionOS answers for an episode of a podcast added by RSS.
        assert!(not_available(&refused(
            "ERROR",
            "This video is not available"
        )));
        assert!(not_available(&refused(
            "UNPLAYABLE",
            "This video is unavailable"
        )));
        assert!(not_available(
            &refused("ERROR", "x").context("visionOS player")
        ));
        // Those that need an account keep their own route.
        assert!(!not_available(&refused(
            "LOGIN_REQUIRED",
            "Sign in to confirm your age"
        )));
        assert!(needs_account(&refused(
            "LOGIN_REQUIRED",
            "Sign in to confirm your age"
        )));
        assert!(!bot_check(&refused(
            "LOGIN_REQUIRED",
            "Sign in to confirm your age"
        )));
        assert!(bot_check(&refused(
            "LOGIN_REQUIRED",
            "Sign in to confirm you’re not a bot"
        )));
        assert!(!needs_account(&refused(
            "ERROR",
            "This video is not available"
        )));
        // Blocked where the user is: the signed-in player gets a try too (#373).
        let region = refused(
            "UNPLAYABLE",
            "The uploader has not made this video available in your country",
        );
        assert!(not_available(&region) && !needs_account(&region));
        let premium = refused(
            "UNPLAYABLE",
            "This video is only available to Music Premium members",
        );
        assert!(needs_account(&premium));
        // Only the player's own answer, not an error that reads like one.
        assert!(!not_available(&anyhow::anyhow!(
            "ERROR: This video is not available"
        )));
    }

    #[test]
    fn only_youtubes_not_available_answer_counts_as_gone() {
        assert!(gone(
            &refused("ERROR", "This video is not available").context("visionOS player")
        ));
        assert!(gone(&anyhow::anyhow!(
            "ERROR: [youtube] cy5_wOUTsfU: Video unavailable. This video is not available"
        )));
        // Other failures keep their own words, even for an upload without Premium.
        assert!(!gone(&refused(
            "LOGIN_REQUIRED",
            "Sign in to confirm your age"
        )));
        assert!(!gone(&anyhow::anyhow!(
            "HTTP status client error (429 Too Many Requests)"
        )));
        assert!(!gone(&anyhow::anyhow!("operation timed out")));
        assert!(!gone(&anyhow::anyhow!(
            "tunnel error: proxy authorization required"
        )));
        assert!(!gone(&anyhow::anyhow!(
            "ERROR: [youtube] x: n challenge solving failed"
        )));
    }

    #[test]
    fn only_a_safari_refresh_must_keep_its_segment_starts() {
        let (old, moved) = ([0.0, 7.0, 14.0], [0.0, 6.9, 14.0]);
        // visionOS HLS: the download only checks the count, as before.
        assert!(same_segments(Source::VisionOsHls, Some(&old), Some(&moved)));
        assert!(same_segments(Source::VisionOs, None, None));
        assert!(same_segments(Source::SafariHls, Some(&old), Some(&old)));
        assert!(!same_segments(Source::SafariHls, Some(&old), Some(&moved)));
    }

    #[test]
    fn a_refused_player_is_passed_over_for_the_next() {
        use Source::*;
        let none = |_: Source| false;
        assert_eq!(signed_in_order(false, false, false, none), [YtDlp]);
        assert_eq!(signed_in_order(true, true, false, none), [WebMusic, YtDlp]);
        // The Safari backup only stands in after a bot check, with the setting on.
        assert_eq!(
            signed_in_order(false, false, true, none),
            [YtDlpAfterBotCheck]
        );
        assert_eq!(
            signed_in_order(true, true, true, none),
            [WebMusic, SafariHls, YtDlpAfterBotCheck]
        );
        // A refusal moves the song on, rather than back to the same player.
        assert_eq!(
            signed_in_order(true, true, true, |s| s == WebMusic),
            [SafariHls, YtDlpAfterBotCheck]
        );
        assert_eq!(
            signed_in_order(false, true, true, |s| s == SafariHls),
            [YtDlpAfterBotCheck]
        );
        // Each one refused: none is left, and the song fails rather than loops.
        assert!(signed_in_order(true, true, true, |_| true).is_empty());
    }

    #[test]
    fn a_video_goes_past_visionos_where_its_audio_does() {
        assert!(video_elsewhere(&refused(
            "UNPLAYABLE",
            "This video is not available"
        )));
        assert!(video_elsewhere(&refused(
            "ERROR",
            "This video is unavailable"
        )));
        assert!(video_elsewhere(&refused(
            "LOGIN_REQUIRED",
            "Sign in to confirm your age"
        )));
        assert!(video_elsewhere(&refused(
            "UNPLAYABLE",
            "This video is only available to Music Premium members"
        )));
        assert!(video_elsewhere(&innertube::NoH264.into()));
        // Passing failures: no player's answer.
        assert!(!video_elsewhere(&anyhow::anyhow!("operation timed out")));
        assert!(!video_elsewhere(&anyhow::anyhow!(
            "couldn't get a YouTube visitor ID"
        )));
    }

    #[test]
    fn listed_videos_are_kept_for_who_asked_until_they_get_old() {
        use std::time::{Duration, SystemTime};
        let expiring = |at: u64| {
            ytdlp::tests::video_at(&format!(
                "https://example.invalid/videoplayback?expire={at}&itag=136"
            ))
        };
        let unix = 1_797_700_000;
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(unix);
        let l = ListedVideos::default();
        let videos = expiring(unix + 6 * 3600);
        assert_eq!(l.get("a", (1, 0), now), None);
        l.add("a", (1, 0), videos.clone(), now);
        assert_eq!(l.get("a", (1, 0), now), Some(videos.clone()));
        assert_eq!(l.get("b", (1, 0), now), None);
        // Another account or channel, another exit of the proxy's.
        assert_eq!(l.get("a", (2, 0), now), None);
        assert_eq!(l.get("a", (1, 1), now), None);
        assert!(
            l.get("a", (1, 0), now + LISTED_KEPT - Duration::from_secs(1))
                .is_some()
        );
        assert_eq!(l.get("a", (1, 0), now + LISTED_KEPT), None);
        assert_eq!(l.get("a", (1, 0), now - Duration::from_secs(1)), None);
        // A URL about to expire, or that doesn't say when.
        l.add("a", (1, 0), expiring(unix + LISTED_LEFT + 60), now);
        assert!(l.get("a", (1, 0), now + Duration::from_secs(60)).is_some());
        assert_eq!(l.get("a", (1, 0), now + Duration::from_secs(61)), None);
        l.add(
            "a",
            (1, 0),
            ytdlp::tests::video_at("https://example.invalid/videoplayback?itag=136"),
            now,
        );
        assert_eq!(l.get("a", (1, 0), now), None);
        // That it listed none is remembered too.
        l.add("a", (1, 0), vec![], now);
        assert_eq!(l.get("a", (1, 0), now), Some(vec![]));
        // Old ones go as others come.
        l.add("b", (1, 0), videos, now + LISTED_KEPT);
        assert_eq!(l.lists.lock().unwrap().len(), 1);
        l.forget("b");
        assert!(l.lists.lock().unwrap().is_empty());
    }

    #[test]
    fn listed_videos_go_once_their_url_is_refused() {
        let now = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_797_700_000);
        let url = |host: &str, of: &str| {
            format!(
                "https://{host}.googlevideo.com/videoplayback?expire=1797721600&mn=sn-a,sn-b&fvip=2&of={of}"
            )
        };
        let l = ListedVideos::default();
        let listed = || ["a", "b"].map(|id| l.get(id, (1, 0), now).is_some());
        for refused in [url("rr4---sn-a", "a"), url("rr2---sn-b", "a")] {
            for id in ["a", "b"] {
                l.add(
                    id,
                    (1, 0),
                    ytdlp::tests::video_at(&url("rr4---sn-a", id)),
                    now,
                );
            }
            // A newer run's, or visionOS's refusal.
            l.forget_refused("a", &url("rr4---sn-a", "older"));
            assert_eq!(listed(), [true, true]);
            l.forget_refused("a", &refused);
            assert_eq!(listed(), [false, true]);
        }
    }

    #[tokio::test]
    async fn a_listed_video_that_wont_open_takes_one_more_run() {
        // What came of it, and what was done for it.
        async fn tried(
            listed: Option<&'static str>,
            opens: &str,
            cancelled: bool,
        ) -> (anyhow::Result<&'static str>, Vec<&'static str>) {
            let done = std::sync::Mutex::new(Vec::new());
            let run = async {
                done.lock().unwrap().push("run");
                Ok("new")
            };
            let open = async |v| {
                done.lock().unwrap().push(v);
                if v == opens {
                    Ok(v)
                } else {
                    Err(anyhow::anyhow!("403"))
                }
            };
            let got = listed_or_run(listed, run, open, &|| cancelled).await;
            (got, done.into_inner().unwrap())
        }
        let (got, done) = tried(Some("old"), "old", false).await;
        assert_eq!((got.unwrap(), done), ("old", vec!["old"]));
        let (got, done) = tried(Some("old"), "new", false).await;
        assert_eq!((got.unwrap(), done), ("new", vec!["old", "run", "new"]));
        // Once only, and not for a run's own.
        let (got, done) = tried(Some("old"), "", false).await;
        assert!(got.is_err() && done == ["old", "run", "new"], "{done:?}");
        let (got, done) = tried(None, "", false).await;
        assert!(got.is_err() && done == ["run", "new"], "{done:?}");
        // Nothing would show it any more.
        let (got, done) = tried(Some("old"), "new", true).await;
        assert!(got.is_err() && done == ["old"], "{done:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_video_waits_for_its_audios_lookup_unless_its_moot() {
        use std::time::Duration;
        let l = ListedVideos::default();
        assert!(l.looked("a", &|| false).await);
        let (first, second) = (l.looking("a"), l.looking("a"));
        // Another song's lookup isn't waited for, and one that's moot ends the wait.
        assert!(l.looked("b", &|| false).await);
        assert!(!l.looked("a", &|| true).await);
        let start = tokio::time::Instant::now();
        tokio::spawn(async move {
            drop(first);
            tokio::time::sleep(Duration::from_secs(8)).await;
            drop(second);
        });
        assert!(l.looked("a", &|| false).await);
        assert!(
            start.elapsed() >= Duration::from_secs(8) && start.elapsed() < Duration::from_secs(9)
        );
        // Those that are over don't pile up.
        let _c = l.looking("c");
        assert_eq!(l.looking.lock().unwrap().len(), 1);
    }

    #[test]
    fn a_refusal_holds_for_its_song_and_source_for_a_while() {
        let (r, t) = (Refusals::default(), std::time::Instant::now());
        r.add("a", Source::YtDlpAfterBotCheck, t);
        r.add("b", Source::VisionOs, t);
        // yt-dlp refused after a bot check is yt-dlp refused.
        assert!(r.has("a", Source::YtDlp, t) && r.has("a", Source::YtDlpAfterBotCheck, t));
        assert!(!r.has("a", Source::SafariHls, t) && !r.has("a", Source::VisionOs, t));
        assert!(r.has("b", Source::VisionOs, t) && !r.has("c", Source::VisionOs, t));
        let later = t + REFUSAL_KEPT;
        assert!(r.has(
            "a",
            Source::YtDlp,
            later - std::time::Duration::from_secs(1)
        ));
        assert!(!r.has("a", Source::YtDlp, later));
        // Old ones are let go of as new ones come.
        r.add("c", Source::VisionOs, later);
        assert_eq!(r.0.lock().unwrap().len(), 1);
    }

    /// Read-only, signed in to an account with a podcast added by RSS (NPR's Planet
    /// Money): visionOS says the episode isn't available, and the web player gives its
    /// feed's file, which is reachable.
    /// `YTM_DATA_DIR=<profile> cargo test --release -- --ignored rss_episode_live --nocapture`
    #[tokio::test]
    #[ignore]
    async fn rss_episode_live() {
        let dir = PathBuf::from(std::env::var("YTM_DATA_DIR").unwrap());
        let api = ytmapi::Api::new(&dir);
        let session = api.account().expect("no session in the vault");
        let (http, solver) = (reqwest::Client::new(), jsc::Solver::new(&dir));
        let id = std::env::var("YTM_RSS_EPISODE").unwrap_or_else(|_| "M77cW_SUPm4".into());
        let vd = api.visitor_data(false).await.unwrap();
        let Err(e) = innertube::audio_stream(&http, &id, &vd, Want::Aac).await else {
            panic!("visionOS played {id}")
        };
        println!("visionOS: {e:#}");
        assert!(not_available(&e), "{e:#}");
        let t = std::time::Instant::now();
        let feed = session
            .feed(&http, &solver, &id)
            .await
            .unwrap()
            .expect("not an RSS episode");
        println!(
            "web player: {} ms, {} (in {:?})",
            feed.duration_ms,
            feed.url,
            t.elapsed()
        );
        assert!(feed.duration_ms > 0);
        let (file, size) = stream::probe_feed(&http, &feed.url, webmusic::UA)
            .await
            .unwrap();
        println!("  -> {file}: {size} bytes");
        assert!(size > 0);
    }
}

#[cfg(test)]
mod song_lookup_tests {
    use super::within;
    use std::time::Duration;

    #[tokio::test]
    async fn a_lookup_that_fails_or_runs_out_of_time_isnt_taken_for_none() {
        let wait = Duration::from_secs(5);
        assert_eq!(
            within(wait, tokio::spawn(async { anyhow::Ok(None::<u8>) }))
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            within(wait, tokio::spawn(async { anyhow::Ok(Some(1u8)) }))
                .await
                .unwrap(),
            Some(1)
        );
        assert!(
            within(
                wait,
                tokio::spawn(async { Err::<Option<u8>, _>(anyhow::anyhow!("offline")) })
            )
            .await
            .is_err()
        );
        let slow = tokio::spawn(std::future::pending::<anyhow::Result<Option<u8>>>());
        assert!(within(Duration::ZERO, slow).await.is_err());
        let stopped = tokio::spawn(std::future::pending::<anyhow::Result<Option<u8>>>());
        stopped.abort();
        assert!(within(wait, stopped).await.is_err());
    }
}

#[cfg(test)]
mod download_source_tests {
    use super::*;

    /// A download's buffer as it ended: done, refused for good (on record), refused with
    /// nothing on record, or failed otherwise.
    fn ended(how: &str) -> Arc<Shared> {
        let shared = Shared::new(1, 0, None, false, false);
        shared.on_refused(|| {});
        match how {
            "done" => {}
            "refused" => shared.fail_for_test("range 0-0: 403 Forbidden", true, true),
            "refused once" => shared.fail_for_test("range 0-0: 403 Forbidden", true, false),
            _ => shared.fail_for_test("range 0-0: connection reset", false, false),
        }
        shared
    }

    /// The tries a download makes as each ends `ends[i]`, and how it ends.
    fn run(ends: &[&str]) -> (anyhow::Result<Arc<Shared>>, usize) {
        for (i, end) in ends.iter().enumerate() {
            match download_ended("id", ended(end), i + 1) {
                Ok(None) => continue,
                Ok(Some(shared)) => return (Ok(shared), i + 1),
                Err(e) => return (Err(e), i + 1),
            }
        }
        panic!("tried past the ends given")
    }

    #[test]
    fn a_refusal_on_record_asks_for_another_try() {
        let (result, tries) = run(&["refused", "done"]);
        assert!(result.unwrap().error().is_none());
        assert_eq!(tries, 2);
    }

    #[test]
    fn other_failures_and_unrecorded_refusals_end_it() {
        for end in ["reset", "refused once"] {
            let (result, tries) = run(&[end, "done"]);
            assert!(result.is_err(), "{end}");
            assert_eq!(tries, 1, "{end}");
        }
    }

    #[test]
    fn every_source_refusing_stops_after_each_was_tried() {
        let (result, tries) = run(&["refused"; DOWNLOAD_SOURCES + 1]);
        assert!(result.err().unwrap().to_string().contains("403"));
        assert_eq!(tries, DOWNLOAD_SOURCES);
    }

    #[test]
    fn a_download_passes_visionos_files_over_once_they_are_cut_off_here() {
        // Downloads (best), once its files are cut off past 1 MiB here.
        assert!(visionos_file_out(true, true, || false));
        // Playback takes its HLS then, and its file is still in line after it.
        assert!(!visionos_file_out(false, true, || false));
        assert!(!visionos_file_out(true, false, || false));
        // Refused for this song lately: out for both.
        assert!(visionos_file_out(false, false, || true));
        assert!(visionos_file_out(true, false, || true));
    }
}

#[cfg(test)]
mod own_source_tests {
    use super::*;
    use crate::quality::{Codec, Origin};
    use crate::sources::{self, Song, UserSource};
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    use std::time::Duration;

    /// What the add-on below has: one song, "Blue Monday" by New Order.
    struct Has {
        file: Vec<u8>,
        /// How long its search says the song runs.
        says_secs: u32,
        /// Whether its file is served in ranges.
        ranges: bool,
        /// The first address it gives for the file answers 403 after this many requests.
        runs_out_after: Option<usize>,
        /// How long its search takes to answer.
        search_after: Duration,
        /// The file is never sent: its server takes the request and says nothing.
        file_hangs: bool,
        /// The file's server answers every request for it with this error.
        file_status: Option<u16>,
        /// The file's server goes quiet partway: a range that starts at this byte or
        /// after it is taken and never answered.
        hangs_from: Option<usize>,
        /// What the file's server says the file's size is, in place of the truth.
        says_size: Option<&'static str>,
        /// A range asked for that reaches this byte is said to be the next byte's on.
        lies_past: Option<usize>,
        /// How long the file's server takes over the first request for it.
        file_after: Duration,
        /// The file's server says how long the whole file is, sends half and hangs up.
        cut_short: bool,
        /// Only this many requests for the file get `file_status`: the ones after are served.
        fails: Option<usize>,
        /// What the file's server says, with `file_status`, of when to come back.
        retry_after: Option<&'static str>,
        /// This many searches, the first it gets, are taken and never answered.
        search_hangs: usize,
        /// This many searches, the first it gets, are answered with HTTP 503.
        search_busy: usize,
        /// How long the last of those is in being answered.
        last_busy_after: Duration,
    }

    impl Has {
        fn file(file: &[u8], says_secs: u32) -> Self {
            Self {
                file: file.to_vec(),
                says_secs,
                ranges: true,
                runs_out_after: None,
                search_after: Duration::ZERO,
                file_hangs: false,
                file_status: None,
                hangs_from: None,
                says_size: None,
                lies_past: None,
                file_after: Duration::ZERO,
                cut_short: false,
                fails: None,
                retry_after: None,
                search_hangs: 0,
                search_busy: 0,
                last_busy_after: Duration::ZERO,
            }
        }
    }

    /// An add-on on 127.0.0.1, which notes every request it's sent.
    struct AddOn {
        addr: std::net::SocketAddr,
        seen: Arc<Mutex<Vec<String>>>,
        server: tokio::task::JoinHandle<()>,
    }

    impl Drop for AddOn {
        fn drop(&mut self) {
            self.server.abort();
        }
    }

    impl AddOn {
        async fn start(has: Has) -> Self {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let seen: Arc<Mutex<Vec<String>>> = Arc::default();
            let (has, log) = (Arc::new(has), seen.clone());
            // Addresses given for the file so far, and requests the first of them got.
            let (given, asked) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
            let slow = Arc::new(AtomicBool::new(true));
            let (failed, searched) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
            let server = tokio::spawn(async move {
                loop {
                    let Ok((mut socket, _)) = listener.accept().await else {
                        return;
                    };
                    let (has, log, given, asked, slow, failed, searched) = (
                        has.clone(),
                        log.clone(),
                        given.clone(),
                        asked.clone(),
                        slow.clone(),
                        failed.clone(),
                        searched.clone(),
                    );
                    tokio::spawn(async move {
                        let mut head = Vec::new();
                        while !head.ends_with(b"\r\n\r\n") {
                            let mut chunk = [0; 1024];
                            match socket.read(&mut chunk).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => head.extend_from_slice(&chunk[..n]),
                            }
                        }
                        let head = String::from_utf8_lossy(&head).into_owned();
                        let target = head
                            .split_whitespace()
                            .nth(1)
                            .unwrap_or_default()
                            .to_owned();
                        log.lock().unwrap().push(head.clone());
                        let json = |body: String| {
                            (
                                format!(
                                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                    body.len()
                                ),
                                body.into_bytes(),
                            )
                        };
                        let (start, body) = if target.starts_with("/manifest.json") {
                            json(r#"{"id":"mock","name":"My server","resources":["search","stream"]}"#.into())
                        } else if target.starts_with("/search") {
                            tokio::time::sleep(has.search_after).await;
                            let n = searched.fetch_add(1, Relaxed);
                            if n < has.search_hangs {
                                return std::future::pending::<()>().await;
                            }
                            if n < has.search_busy {
                                if n + 1 == has.search_busy {
                                    tokio::time::sleep(has.last_busy_after).await;
                                }
                                let _ = socket.write_all(b"HTTP/1.1 503 No\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
                                return;
                            }
                            json(format!(
                                r#"{{"tracks":[{{"id":"1","title":"Blue Monday","artist":"New Order","duration":{}}}]}}"#,
                                has.says_secs
                            ))
                        } else if target.starts_with("/stream/") {
                            // What it says of the file is whatever it likes: none of it is taken for true.
                            let n = given.fetch_add(1, Relaxed) + 1;
                            json(format!(
                                r#"{{"url":"http://{addr}/file/{n}","codec":"mp3","container":"mp3","sampleRate":192000,"bitDepth":32}}"#
                            ))
                        } else if target.starts_with("/file/") && has.file_hangs {
                            return std::future::pending::<()>().await;
                        } else if let Some(status) = has.file_status.filter(|_| {
                            target.starts_with("/file/")
                                && has.fails.is_none_or(|n| failed.fetch_add(1, Relaxed) < n)
                        }) {
                            let after = has
                                .retry_after
                                .map(|after| format!("Retry-After: {after}\r\n"))
                                .unwrap_or_default();
                            (
                                format!(
                                    "HTTP/1.1 {status} No\r\n{after}Content-Length: 0\r\nConnection: close\r\n\r\n"
                                ),
                                Vec::new(),
                            )
                        } else if target.starts_with("/file/") {
                            if slow.swap(false, Relaxed) {
                                tokio::time::sleep(has.file_after).await;
                            }
                            let range = head
                                .lines()
                                .find_map(|l| {
                                    l.to_ascii_lowercase()
                                        .strip_prefix("range: bytes=")
                                        .map(str::to_owned)
                                })
                                .and_then(|r| {
                                    let (a, b) = r.trim().split_once('-')?;
                                    Some((a.parse::<usize>().ok()?, b.parse::<usize>().ok()?))
                                });
                            let ran_out = target == "/file/1"
                                && has
                                    .runs_out_after
                                    .is_some_and(|n| asked.fetch_add(1, Relaxed) >= n);
                            if range
                                .zip(has.hangs_from)
                                .is_some_and(|((a, _), from)| a >= from)
                            {
                                return std::future::pending::<()>().await;
                            }
                            match range.filter(|_| has.ranges) {
                                _ if ran_out => ("HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_owned(), Vec::new()),
                                Some((a, b)) => {
                                    let b = b.min(has.file.len() - 1);
                                    let size = has.says_size.map_or(has.file.len().to_string(), str::to_owned);
                                    let shift = usize::from(has.lies_past.is_some_and(|past| b >= past));
                                    let (said_a, said_b) = (a + shift, b + shift);
                                    (format!("HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {said_a}-{said_b}/{size}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", b - a + 1), has.file[a..=b].to_vec())
                                }
                                None if has.cut_short => (format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", has.file.len()), has.file[..has.file.len() / 2].to_vec()),
                                None => (format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", has.file.len()), has.file.clone()),
                            }
                        } else {
                            ("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_owned(), Vec::new())
                        };
                        let _ = socket.write_all(start.as_bytes()).await;
                        let _ = socket.write_all(&body).await;
                    });
                }
            });
            Self { addr, seen, server }
        }

        fn source(&self) -> UserSource {
            UserSource {
                url: format!("http://{}", self.addr),
                name: "My server".into(),
                id: "mock".into(),
                enabled: true,
                allow_downloads: true,
            }
        }

        fn file_url(&self, n: usize) -> String {
            format!("http://{}/file/{n}", self.addr)
        }

        /// How many searches it's been sent.
        fn searches(&self) -> usize {
            self.seen
                .lock()
                .unwrap()
                .iter()
                .filter(|head| head.starts_with("GET /search"))
                .count()
        }

        /// The requests for the file itself.
        fn file_requests(&self) -> Vec<String> {
            self.seen
                .lock()
                .unwrap()
                .iter()
                .filter(|head| head.starts_with("GET /file/"))
                .cloned()
                .collect()
        }
    }

    fn blue_monday(secs: Option<u32>) -> Song {
        Song {
            title: "Blue Monday".into(),
            artists: vec!["New Order".into()],
            duration: secs,
        }
    }

    const FLAC: &[u8] = include_bytes!("testdata/ramp-16-44.flac");

    /// A mono 24-bit 48 kHz WAV whose sample `n` is `n % 1000` steps up from silence.
    fn wav(frames: i32) -> Vec<u8> {
        let mut out = b"RIFF".to_vec();
        out.extend_from_slice(&(36 + frames as u32 * 3).to_le_bytes());
        out.extend_from_slice(b"WAVEfmt \x10\0\0\0\x01\0\x01\0");
        out.extend_from_slice(&48_000u32.to_le_bytes());
        out.extend_from_slice(&144_000u32.to_le_bytes());
        out.extend_from_slice(b"\x03\0\x18\0data");
        out.extend_from_slice(&(frames as u32 * 3).to_le_bytes());
        out.extend((0..frames).flat_map(|n| [(n % 1000) as u8, ((n % 1000) >> 8) as u8, 0]));
        out
    }

    #[test]
    fn sources_come_after_a_download_and_before_anything_of_youtubes() {
        let order = |sources, kept| places(sources, kept).collect::<Vec<_>>();
        // Without a source to ask (or for what they aren't asked for): as it ever was.
        assert_eq!(order(false, false), [Place::Download, Place::YouTube]);
        assert_eq!(
            order(false, true),
            [Place::Download, Place::Kept, Place::YouTube]
        );
        assert_eq!(
            order(true, false),
            [Place::Download, Place::Sources, Place::YouTube]
        );
        assert_eq!(
            order(true, true),
            [Place::Download, Place::Sources, Place::Kept, Place::YouTube]
        );
    }

    #[test]
    fn a_file_has_to_run_as_long_as_the_song() {
        let secs = |s: f64| Some(Duration::from_secs_f64(s));
        assert!(right_length(Some(240), Some(240), secs(240.4)));
        assert!(right_length(Some(240), None, secs(237.0)));
        assert!(right_length(Some(240), None, secs(243.0)));
        // The same recording on another release; further off, another cut.
        assert!(right_length(Some(218), Some(215), secs(214.9)));
        assert!(
            right_length(Some(240), Some(245), secs(245.9)),
            "a track its source may offer, by a length cut to whole seconds"
        );
        assert!(!right_length(Some(240), None, secs(246.5)));
        assert!(!right_length(Some(240), None, secs(233.5)));
        // A sample of it.
        assert!(!right_length(Some(240), Some(240), secs(30.0)));
        assert!(!right_length(Some(240), None, secs(30.0)));
        // What its own source said it runs counts too, beside the song's length.
        assert!(right_length(Some(240), Some(242), secs(241.0)));
        assert!(!right_length(Some(240), Some(237), secs(242.0)));
        // The song's length isn't known: the file is held to what its source said,
        assert!(right_length(None, Some(240), secs(241.0)));
        assert!(!right_length(None, Some(240), secs(30.0)));
        assert!(!right_length(None, Some(240), secs(244.0)));
        // and a file under a minute is a preview, whatever its source said.
        assert!(!right_length(None, Some(30), secs(30.0)));
        assert!(!right_length(None, Some(58), secs(59.9)));
        assert!(right_length(None, Some(60), secs(60.0)));
        // Nothing to hold it to: no.
        assert!(!right_length(None, None, secs(240.0)));
        assert!(!right_length(None, None, None));
        // A file that doesn't say how long it runs can't be held to anything.
        assert!(!right_length(Some(240), Some(240), None));
        assert!(!right_length(None, Some(240), None));
    }

    /// With the song's length not known, a preview isn't taken for it: not by what the
    /// source says the track runs, and not by the file it then gives.
    #[tokio::test]
    async fn a_preview_isnt_the_song_when_its_length_isnt_known() {
        let unknown = blue_monday(None);
        // The source says 30 s: not asked for its file at all.
        let on = AddOn::start(Has::file(FLAC, 30)).await;
        assert!(
            sources::find_among(&[on.source()], &unknown)
                .await
                .is_none()
        );
        assert!(on.file_requests().is_empty());
        // It says four minutes, and gives a file of under a second.
        let on = AddOn::start(Has::file(FLAC, 240)).await;
        let found = sources::find_among(&[on.source()], &unknown)
            .await
            .expect("it says it has the song");
        assert_eq!(found.duration, Some(240));
        let e = open_source(&found, &unknown, false, || {})
            .await
            .err()
            .expect("a preview was taken for the song");
        assert!(
            e.to_string().contains("not the song's 240 s") && !may_pass(&e),
            "{e:#}"
        );
        // It says a second, which the file does run: still no song.
        let on = AddOn::start(Has::file(FLAC, 1)).await;
        assert!(
            sources::find_among(&[on.source()], &unknown)
                .await
                .is_none()
        );
        // Four minutes said and four minutes there: taken, the song's own length unknown or not.
        let long = wav(48_000 * 64);
        let on = AddOn::start(Has::file(&long, 64)).await;
        let found = sources::find_among(&[on.source()], &unknown).await.unwrap();
        assert!(open_source(&found, &unknown, false, || {}).await.is_ok());
        // A file that runs as long as the song, from a source that said otherwise, isn't it either.
        let on = AddOn::start(Has::file(&long, 67)).await;
        let song = blue_monday(Some(66));
        let found = sources::find_among(&[on.source()], &song).await.unwrap();
        assert!(
            open_source(&found, &song, false, || {}).await.is_ok(),
            "64 s is within 3 s of both"
        );
        let song = blue_monday(Some(61));
        let on = AddOn::start(Has::file(&long, 58)).await;
        let found = sources::find_among(&[on.source()], &song).await.unwrap();
        assert!(
            open_source(&found, &song, false, || {}).await.is_err(),
            "64 s isn't within 3 s of the 58 its source said"
        );
    }

    #[test]
    fn song_info_says_what_the_file_is_and_whose_it_is() {
        let looked = stream::Looked {
            codec: Codec::Flac,
            bit_depth: Some(24),
            sample_rate: 96_000,
            duration: Some(Duration::from_secs(240)),
        };
        let info = source_info("My server", &looked, 80_000_000);
        assert_eq!(info.full().as_deref(), Some("FLAC · 24-bit · 96 kHz"));
        assert_eq!(info.origin_label(), "From My server");
        assert_eq!((info.itag, info.kbps), (None, None));
        // One that doesn't keep every sample has a bitrate, and no bit depth to show.
        let lossy = stream::Looked {
            codec: Codec::Aac,
            bit_depth: None,
            sample_rate: 44_100,
            duration: Some(Duration::from_secs(240)),
        };
        assert_eq!(
            source_info("My server", &lossy, 7_680_000)
                .full()
                .as_deref(),
            Some("AAC · 256 kbps · 44.1 kHz")
        );
    }

    /// From asking the add-on for the song to the samples of its file, and a seek in it.
    #[tokio::test]
    async fn a_song_plays_from_a_source() {
        let on = AddOn::start(Has::file(FLAC, 1)).await;
        let song = blue_monday(Some(1));
        let found = sources::find_among(&[on.source()], &song)
            .await
            .expect("the add-on has the song");
        assert_eq!(
            (found.source.as_str(), found.codec.as_deref()),
            ("My server", Some("mp3"))
        );
        let shared = open_source(&found, &song, false, || {}).await.unwrap();
        // What it is comes from the file: not a word of what the source said of it.
        let info = shared.info().unwrap().clone();
        assert_eq!(
            (info.codec, info.bit_depth, info.sample_rate, info.itag),
            (Codec::Flac, Some(16), Some(44_100), None)
        );
        assert_eq!(
            info.origin,
            Origin::Source {
                name: "My server".into()
            }
        );
        assert_eq!(info.full().as_deref(), Some("FLAC · 16-bit · 44.1 kHz"));
        assert_eq!(
            (
                shared.length_ms(),
                shared.loudness_db,
                shared.own,
                shared.total
            ),
            (600, None, true, FLAC.len() as u64)
        );
        // Never kept on disk as a copy of YouTube's stream.
        shared.finished().await;
        assert_eq!(
            crate::audio_cache::whole(&shared),
            Err(crate::audio_cache::Skip::Source)
        );

        let played = tokio::task::spawn_blocking(move || {
            let mut d = stream::decoder(shared.clone(), false).unwrap();
            let rate = rodio::Source::sample_rate(&d).get();
            let first: Vec<f32> = d.by_ref().take(3).collect();
            rodio::Source::try_seek(&mut d, Duration::from_secs_f64(0.5)).unwrap();
            let sought = d.next().unwrap();
            (rate, first, sought, 1 + d.count())
        })
        .await
        .unwrap();
        // The fixture's sample `n` is `(n - 16384) / 32768`.
        let at = |n: i32| (n - 16_384) as f32 / 32_768.0;
        assert_eq!(played.0, 44_100);
        assert_eq!(played.1, [at(0), at(1), at(2)]);
        assert!(
            (played.2 - at(22_050)).abs() <= 1.0 / 32_768.0,
            "sought to {}",
            played.2
        );
        assert!(
            (26_460 - 22_050 - played.3 as i32).abs() <= 1,
            "{} samples after the seek",
            played.3
        );

        // The file was asked for in ranges, with nothing of YouTube's (or anyone's) sent along.
        let requests = on.file_requests();
        assert!(!requests.is_empty());
        for head in requests {
            let head = head.to_lowercase();
            assert!(head.contains("\r\nrange: bytes="), "{head}");
            for header in [
                "cookie",
                "authorization",
                "x-goog",
                "x-youtube",
                "x-origin",
                "origin:",
                "referer",
                "mozilla",
            ] {
                assert!(!head.contains(header), "{header} sent to a source");
            }
        }
    }

    #[tokio::test]
    async fn a_file_that_isnt_the_song_is_passed_over() {
        // A sample of it: the search says 4 minutes, the file runs 0.6 s.
        let on = AddOn::start(Has::file(FLAC, 240)).await;
        let song = blue_monday(Some(240));
        let found = sources::find_among(&[on.source()], &song).await.unwrap();
        let e = open_source(&found, &song, false, || {})
            .await
            .err()
            .unwrap();
        assert!(e.to_string().contains("not the song's 240 s"), "{e:#}");
        // Nor will it be another time: the source is passed over for it as long as a refusal is.
        assert!(!may_pass(&e) && !stream::unreached(&e));

        // A page saying why there's none.
        let page = [
            b"<!doctype html><html><body>Not available in your country</body></html>".as_slice(),
            &[b' '; 2000],
        ]
        .concat();
        let on = AddOn::start(Has::file(&page, 240)).await;
        let found = sources::find_among(&[on.source()], &song).await.unwrap();
        assert!(!may_pass(
            &open_source(&found, &song, false, || {})
                .await
                .err()
                .unwrap()
        ));

        // A server that sends the whole file whatever range is asked.
        let on = AddOn::start(Has {
            ranges: false,
            ..Has::file(FLAC, 1)
        })
        .await;
        let song = blue_monday(Some(1));
        let found = sources::find_among(&[on.source()], &song).await.unwrap();
        let e = open_source(&found, &song, false, || {})
            .await
            .err()
            .unwrap();
        assert!(e.to_string().contains("ranges") && !may_pass(&e), "{e:#}");
        // Errors and what's printed of the find never have the address.
        assert!(!format!("{e:#} {found:?}").contains("/file/"));

        // Another song altogether: the source has nothing for it.
        let other = Song {
            title: "True Faith".into(),
            artists: vec!["New Order".into()],
            duration: Some(1),
        };
        assert!(sources::find_among(&[on.source()], &other).await.is_none());
    }

    /// A source slow to say where the file is, and a file that then never comes: the
    /// asking and the opening have one wait between them, and the song goes to YouTube
    /// when it's up.
    #[tokio::test]
    async fn asking_a_source_and_opening_its_file_share_one_wait() {
        let on = AddOn::start(Has {
            search_after: Duration::from_secs(1),
            file_hangs: true,
            ..Has::file(FLAC, 1)
        })
        .await;
        let song = blue_monday(Some(1));
        let wait = Duration::from_secs(2);
        let started = std::time::Instant::now();
        let (_, opened) = find_and_open(
            sources::find_among(&[on.source()], &song),
            &song,
            false,
            wait,
            |_| None,
            |_, _| {},
        )
        .await
        .expect("the add-on has the song");
        let took = started.elapsed();
        let e = opened.err().expect("its file never came");
        assert!(
            !on.file_requests().is_empty(),
            "the file was never asked for"
        );
        // Its server went quiet: the source is left out for a while, not only this song.
        assert!(stream::unreached(&e), "{e:#}");
        // (Three seconds, had the opening a wait of its own after the asking's second.)
        assert!(
            took >= wait - Duration::from_millis(50) && took < wait + Duration::from_millis(700),
            "gave up after {took:?}"
        );
        // It may come another time: passed over for a minute, not ten.
        assert!(may_pass(&e), "{e:#}");
        assert!(!format!("{e:#}").contains("/file/"));

        // A source that never says anything leaves the song to YouTube just the same.
        let started = std::time::Instant::now();
        assert!(
            find_and_open(
                std::future::pending(),
                &song,
                false,
                Duration::from_millis(200),
                |_| None,
                |_, _| {}
            )
            .await
            .is_none()
        );
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    /// A file that couldn't be had just now is one to try again soon; one that isn't the
    /// song is one to leave alone.
    #[tokio::test]
    async fn a_file_that_couldnt_be_had_is_passed_over_for_a_minute() {
        assert_eq!(
            (SOURCE_RETRY, REFUSAL_KEPT),
            (Duration::from_secs(60), Duration::from_secs(600))
        );
        let song = blue_monday(Some(1));
        for status in [403, 404, 500, 503] {
            let on = AddOn::start(Has {
                file_status: Some(status),
                ..Has::file(FLAC, 1)
            })
            .await;
            let found = sources::find_among(&[on.source()], &song).await.unwrap();
            let e = open_source(&found, &song, false, || {})
                .await
                .err()
                .unwrap();
            assert!(
                may_pass(&e) && e.to_string().contains(&status.to_string()),
                "{status}: {e:#}"
            );
            // Its server answered, for this file: that's this song's matter alone.
            assert!(!stream::unreached(&e), "{status}: {e:#}");
        }
        // Should it stop for good while it plays, the same.
        let told = Arc::new(Mutex::new(None));
        let on = AddOn::start(Has::file(FLAC, 1)).await;
        let found = sources::find_among(&[on.source()], &song).await.unwrap();
        let (_, opened) = find_and_open(
            async { Some(found) },
            &song,
            false,
            SOURCE_WAIT,
            |_| None,
            {
                let told = told.clone();
                move |_, kept| *told.lock().unwrap() = Some(kept)
            },
        )
        .await
        .unwrap();
        let shared = opened.unwrap();
        shared.finished().await;
        assert_eq!(
            *told.lock().unwrap(),
            None,
            "a file that played was passed over"
        );

        let (r, t) = (Refusals::default(), std::time::Instant::now());
        r.add_for("a", Source::Own, t, SOURCE_RETRY);
        r.add("b", Source::Own, t);
        assert!(
            r.has("a", Source::Own, t + Duration::from_secs(59))
                && !r.has("a", Source::Own, t + Duration::from_secs(60))
        );
        assert!(
            r.has("b", Source::Own, t + Duration::from_secs(599))
                && !r.has("b", Source::Own, t + Duration::from_secs(600))
        );
        // Each is let go of when its own time is up.
        r.add("c", Source::Own, t + Duration::from_secs(61));
        assert_eq!(r.0.lock().unwrap().len(), 2);
    }

    /// A file whose server goes quiet while the song plays is given up on in about ten
    /// seconds, not the half minute a stream of YouTube's is given: the song goes on from
    /// YouTube where it was, and the source is left out for a minute.
    #[tokio::test]
    async fn a_file_that_goes_quiet_mid_song_is_given_up_on_in_ten_seconds() {
        let file = wav(500_000);
        // Its first megabyte comes; nothing after that does.
        let on = AddOn::start(Has {
            hangs_from: Some(1_000_000),
            ..Has::file(&file, 10)
        })
        .await;
        let song = blue_monday(Some(10));
        let found = sources::find_among(&[on.source()], &song).await.unwrap();
        assert!(!sources::left_out(&found));
        let told = Arc::new(Mutex::new(None));
        let started = std::time::Instant::now();
        let (_, opened) = find_and_open(
            async { Some(found.clone()) },
            &song,
            false,
            SOURCE_WAIT,
            |_| None,
            {
                let told = told.clone();
                move |_, kept| *told.lock().unwrap() = Some(kept)
            },
        )
        .await
        .unwrap();
        // It opens and plays: its start is there.
        let shared = opened.unwrap();
        tokio::time::timeout(Duration::from_secs(20), shared.finished())
            .await
            .expect("a download that hangs was never given up on");
        let took = started.elapsed();
        assert!(
            took >= Duration::from_secs(9) && took < Duration::from_secs(13),
            "given up on after {took:?}"
        );
        assert!(
            shared
                .error()
                .is_some_and(|e| e.contains("no data for 5 s") && !e.contains("/file/")),
            "{:?}",
            shared.error()
        );
        // Said for good, so playback reopens the song (`ui::App::recover`): passed over
        // here for a minute, with its source, so that's from YouTube.
        assert!(shared.unreached() && shared.refusal_told());
        assert_eq!(*told.lock().unwrap(), Some(SOURCE_RETRY));
        assert!(sources::left_out(&found));
    }

    /// A server that answers with another range than the one asked for, at the start or
    /// later on, has its bytes refused: they'd be played as the ones asked for.
    #[tokio::test]
    async fn a_range_other_than_the_one_asked_for_is_refused() {
        let on = AddOn::start(Has {
            lies_past: Some(0),
            ..Has::file(FLAC, 1)
        })
        .await;
        assert!(
            stream::probe_source(&on.file_url(1), true).await.is_err(),
            "its first bytes"
        );
        let on = AddOn::start(Has {
            lies_past: Some(64),
            ..Has::file(FLAC, 1)
        })
        .await;
        let (_, total, _) = stream::probe_source(&on.file_url(1), true).await.unwrap();
        assert_eq!(total, FLAC.len() as u64);
        let song = blue_monday(Some(1));
        let found = sources::find_among(&[on.source()], &song).await.unwrap();
        let failed = match open_source(&found, &song, false, || {}).await {
            Err(_) => true,
            Ok(shared) => {
                shared.finished().await;
                shared.error().is_some()
            }
        };
        assert!(failed, "the rest of it");
    }

    /// The size a file's server gives is its word alone, and the buffer is laid out by it.
    #[tokio::test]
    async fn a_file_size_made_up_is_refused() {
        for size in [
            "18446744073709551615",
            "9223372036854775807",
            "99999999999999999999999999",
            "2147483649",
            "0",
            "1",
            "-5",
            "*",
            "many",
            "",
        ] {
            let on = AddOn::start(Has {
                says_size: Some(size),
                ..Has::file(FLAC, 1)
            })
            .await;
            let e = stream::probe_source(&on.file_url(1), true)
                .await
                .err()
                .unwrap_or_else(|| panic!("a file said to be {size:?} bytes was opened"));
            assert!(
                !may_pass(&e) && !format!("{e:#}").contains("/file/"),
                "{size:?}: {e:#}"
            );
            let song = blue_monday(Some(1));
            let found = sources::find_among(&[on.source()], &song).await.unwrap();
            assert!(
                open_source(&found, &song, false, || {}).await.is_err(),
                "{size:?}"
            );
        }
        // The largest that is: 2 GB, which lays out without the file being there.
        assert_eq!(stream::SOURCE_MAX, 2 * 1024 * 1024 * 1024);
        let on = AddOn::start(Has {
            says_size: Some("2147483648"),
            ..Has::file(FLAC, 1)
        })
        .await;
        let (_, total, head) = stream::probe_source(&on.file_url(1), true).await.unwrap();
        assert_eq!((total, &head[..4]), (stream::SOURCE_MAX, &b"fLaC"[..]));
        Shared::source(total, false, true).cancel();
    }

    /// The playing song's buffer, from a source since switched off or removed: what plays
    /// goes on, but the song isn't played from it again.
    #[tokio::test]
    async fn a_source_switched_off_isnt_replayed_from() {
        let on = AddOn::start(Has::file(FLAC, 1)).await;
        let song = blue_monday(Some(1));
        let found = sources::find_among(&[on.source()], &song).await.unwrap();
        let shared = open_source(&found, &song, false, || {}).await.unwrap();
        shared.finished().await;
        assert!(replayable(&shared));
        let playing = tokio::task::spawn_blocking({
            let shared = shared.clone();
            move || stream::decoder(shared, false).unwrap()
        })
        .await
        .unwrap();
        // The list changed (`Backend::sources_changed`).
        shared.retire();
        assert!(
            !replayable(&shared),
            "a replay would come from the source that was switched off"
        );
        // Nothing stopped: the song goes on to its end.
        assert!(!shared.cancelled() && shared.error().is_none());
        assert_eq!(
            tokio::task::spawn_blocking(move || playing.count())
                .await
                .unwrap(),
            26_460
        );
        // A buffer of YouTube's is as it was.
        let youtubes = Shared::from_bytes(vec![0; 16], 1000, None);
        assert!(replayable(&youtubes));
    }

    /// Last session's song, fetched ahead at launch: Play starts from that stream, which
    /// goes on fetching (nothing is looked up or fetched again).
    #[test]
    fn play_takes_the_restored_songs_prefetch() {
        let head = Shared::new(1 << 20, 0, None, true, true);
        let prefetched: StreamSlot =
            Arc::new(std::sync::Mutex::new(Some(("v".to_owned(), head.clone()))));
        let ready = take_prefetched(&prefetched, "v", None, |_| true);
        assert!(ready.is_some_and(|s| Arc::ptr_eq(&s, &head)));
        assert!(prefetched.lock().unwrap().is_none());
        assert!(!head.cancelled());
    }

    /// A prefetch asked before a wait (the solver's, at launch) is moot once a skip, a
    /// quality change or a jam (the backup stream, the sources) or another account or
    /// channel came meanwhile; and a sign-in, sign-out or channel switch stops the one
    /// already fetched ahead.
    #[test]
    fn a_prefetch_is_moot_once_the_account_or_settings_change() {
        use std::sync::atomic::{AtomicBool, AtomicU64};
        let api = ytmapi::Api::new(&std::env::temp_dir().join("ytm-rs-prefetch-asked-as-test"));
        let (generation, hq, backup) = (
            AtomicU64::new(1),
            AtomicBool::new(true),
            AtomicBool::new(false),
        );
        let asked = AskedAs::read(&generation, &api, StreamSettings::read(&hq, &backup));
        assert_eq!(
            AskedAs::read(&generation, &api, StreamSettings::read(&hq, &backup)),
            asked
        );

        api.sign_out();
        assert_ne!(
            AskedAs::read(&generation, &api, StreamSettings::read(&hq, &backup)),
            asked,
            "another account's prefetch was kept"
        );
        let asked = AskedAs::read(&generation, &api, StreamSettings::read(&hq, &backup));
        hq.store(false, Ordering::Relaxed);
        assert_ne!(
            AskedAs::read(&generation, &api, StreamSettings::read(&hq, &backup)),
            asked,
            "a prefetch in the old quality was kept"
        );
        let asked = AskedAs::read(&generation, &api, StreamSettings::read(&hq, &backup));
        backup.store(true, Ordering::Relaxed);
        assert_ne!(
            AskedAs::read(&generation, &api, StreamSettings::read(&hq, &backup)),
            asked,
            "a prefetch for the old stream was kept"
        );
        let asked = AskedAs::read(&generation, &api, StreamSettings::read(&hq, &backup));
        generation.store(2, Ordering::Relaxed);
        assert_ne!(
            AskedAs::read(&generation, &api, StreamSettings::read(&hq, &backup)),
            asked,
            "a prefetch from before a skip was kept"
        );

        let head = Shared::new(1 << 20, 0, None, true, true);
        let prefetched: StreamSlot =
            Arc::new(std::sync::Mutex::new(Some(("v".to_owned(), head.clone()))));
        drop_prefetch(&prefetched);
        assert!(prefetched.lock().unwrap().is_none() && head.cancelled());
    }

    /// Another song played first: the restored song's prefetch stops, and isn't kept.
    /// So does one that can't be played from any more (a refused download, an expired URL
    /// that wouldn't refresh): the song opens afresh.
    #[test]
    fn playing_something_else_stops_the_restored_songs_prefetch() {
        let head = Shared::new(1 << 20, 0, None, true, true);
        let prefetched: StreamSlot =
            Arc::new(std::sync::Mutex::new(Some(("v".to_owned(), head.clone()))));
        assert!(take_prefetched(&prefetched, "other", None, |_| true).is_none());
        assert!(prefetched.lock().unwrap().is_none() && head.cancelled());

        let failed = Shared::new(1 << 20, 0, None, true, true);
        let prefetched: StreamSlot = Arc::new(std::sync::Mutex::new(Some((
            "v".to_owned(),
            failed.clone(),
        ))));
        assert!(take_prefetched(&prefetched, "v", None, |_| false).is_none());
        assert!(prefetched.lock().unwrap().is_none() && failed.cancelled());

        // Replaying the current song keeps the next one's.
        let next = Shared::new(1 << 20, 0, None, true, true);
        let current = Shared::from_bytes(vec![0; 16], 1000, None);
        let prefetched: StreamSlot = Arc::new(std::sync::Mutex::new(Some((
            "next".to_owned(),
            next.clone(),
        ))));
        assert!(
            take_prefetched(&prefetched, "v", Some(current.clone()), |_| true)
                .is_some_and(|s| Arc::ptr_eq(&s, &current))
        );
        assert!(
            prefetched
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|(id, s)| id == "next" && Arc::ptr_eq(s, &next))
                && !next.cancelled()
        );
    }

    /// Repeat one, lined up to follow from the playing song's buffer: not once its source
    /// was switched off or removed, whether the repeat is lined up after that or was already.
    #[tokio::test]
    async fn a_repeat_isnt_lined_up_from_a_source_switched_off() {
        let on = AddOn::start(Has::file(FLAC, 1)).await;
        let song = blue_monday(Some(1));
        let found = sources::find_among(&[on.source()], &song).await.unwrap();
        let shared = open_source(&found, &song, false, || {}).await.unwrap();
        shared.finished().await;
        let current: StreamSlot = Arc::new(std::sync::Mutex::new(Some((
            "v".to_owned(),
            shared.clone(),
        ))));
        let staged = StagedSlot::default();
        assert!(played_again(&current, "v").is_some_and(|s| Arc::ptr_eq(&s, &shared)));
        assert!(played_again(&current, "another").is_none());
        // The repeat is lined up already, from the same buffer, when the list changes.
        *staged.lock().unwrap() = Some((1, "v".to_owned(), played_again(&current, "v").unwrap()));
        retire_own(&current, &staged);
        // Lined up again (`sources_changed` drops what was), it isn't from there,
        assert!(
            played_again(&current, "v").is_none(),
            "the repeat would come from the source that was switched off"
        );
        // nor is what was lined up any use (`stream_usable`).
        assert!(
            staged
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|(_, _, s)| s.retired())
        );
        // Nothing stopped: the song goes on to its end.
        assert!(!shared.cancelled() && shared.error().is_none());

        // A source's file lined up for the next song, behind one of YouTube's: only the first goes.
        let youtubes = Shared::from_bytes(vec![0; 16], 1000, None);
        let next = Shared::source(16, false, true);
        *current.lock().unwrap() = Some(("w".to_owned(), youtubes.clone()));
        *staged.lock().unwrap() = Some((2, "x".to_owned(), next.clone()));
        retire_own(&current, &staged);
        assert!(next.retired() && !youtubes.retired());
        assert!(played_again(&current, "w").is_some());
        next.cancel();
    }

    /// Two sources have the song, and the first one's file is refused: the second is
    /// asked, in the same wait, and only the first is passed over, for this song.
    #[tokio::test]
    async fn a_song_whose_file_is_no_use_at_one_source_is_asked_of_the_next() {
        let first = AddOn::start(Has {
            file_status: Some(403),
            ..Has::file(FLAC, 1)
        })
        .await;
        let second = AddOn::start(Has::file(FLAC, 1)).await;
        let song = blue_monday(Some(1));
        let list = [
            first.source(),
            UserSource {
                name: "Second".into(),
                ..second.source()
            },
        ];
        let (a, b) = (
            sources::find_among(&list[..1], &song).await.unwrap().mark(),
            sources::find_among(&list[1..], &song).await.unwrap().mark(),
        );
        assert_ne!(a, b);
        let find = |skip: Skip| {
            let (list, song) = (list.clone(), song.clone());
            async move { sources::find_among_but(&list, &song, skip).await }
        };
        let others = |skip: Skip| sources::left_among(&list, skip);
        let requests = |on: &AddOn| on.seen.lock().unwrap().len();
        let refusals = Arc::new(Refusals::default());
        let started = std::time::Instant::now();
        let (found, shared) =
            sources_in_turn(&refusals, "v", &song, false, SOURCE_WAIT, &find, &others)
                .await
                .expect("the second source has the song");
        assert_eq!(found.source, "Second");
        assert_eq!((found.mark(), shared.from()), (b, Some(b)));
        assert!(started.elapsed() < SOURCE_WAIT);
        shared.finished().await;
        assert!(shared.error().is_none());
        // The first is passed over for a minute, for this song: not the second, not the
        // first for another song, and not the song at every source.
        let now = std::time::Instant::now();
        assert!(
            refusals.has(&at_source("v", a), Source::Own, now)
                && !refusals.has(&at_source("v", a), Source::Own, now + SOURCE_RETRY)
        );
        assert!(
            !refusals.has(&at_source("v", b), Source::Own, now)
                && !refusals.has(&at_source("w", a), Source::Own, now)
        );
        assert!(!refusals.has("v", Source::Own, now));
        assert!(asked_at(&refusals, "v", Duration::from_secs(30), Some(song.clone())).is_some());
        // Played again, the first isn't asked at all.
        let before = requests(&first);
        let (found, again) =
            sources_in_turn(&refusals, "v", &song, false, SOURCE_WAIT, &find, &others)
                .await
                .unwrap();
        assert_eq!((found.mark(), requests(&first)), (b, before));

        // That file stops for good mid-song: the second is passed over too, for this
        // song, and the play that picks it up where it was goes to YouTube, not to
        // a third source's file.
        again.fail_for_test("stopped", false, true);
        let now = std::time::Instant::now();
        assert!(
            refusals.has(&at_source("v", b), Source::Own, now)
                && !refusals.has(&at_source("w", b), Source::Own, now)
        );
        assert!(asked_at(&refusals, "v", Duration::from_secs(30), Some(song.clone())).is_none());
        // From its top, and any other song, the sources left are asked:
        assert!(asked_at(&refusals, "v", Duration::ZERO, Some(song.clone())).is_some());
        assert!(asked_at(&refusals, "w", Duration::from_secs(30), Some(song.clone())).is_some());
        // none here, and no source hears of it.
        let before = (requests(&first), requests(&second));
        assert!(
            sources_in_turn(&refusals, "v", &song, false, SOURCE_WAIT, &find, &others)
                .await
                .is_none()
        );
        assert_eq!((requests(&first), requests(&second)), before);
        // Another song is asked of both as ever.
        assert_eq!(
            sources_in_turn(&refusals, "w", &song, false, SOURCE_WAIT, &find, &others)
                .await
                .map(|(found, _)| found.mark()),
            Some(b)
        );
    }

    /// Every source's file refused: each is asked once, and the song is YouTube's.
    #[tokio::test]
    async fn each_source_is_tried_once_for_a_song() {
        let song = blue_monday(Some(1));
        let ons = [
            AddOn::start(Has {
                file_status: Some(403),
                ..Has::file(FLAC, 1)
            })
            .await,
            AddOn::start(Has {
                file_status: Some(404),
                ..Has::file(FLAC, 1)
            })
            .await,
            AddOn::start(Has::file(FLAC, 30)).await,
        ];
        let list: Vec<UserSource> = ons.iter().map(AddOn::source).collect();
        let find = |skip: Skip| {
            let (list, song) = (list.clone(), song.clone());
            async move { sources::find_among_but(&list, &song, skip).await }
        };
        let others = |skip: Skip| sources::left_among(&list, skip);
        let refusals = Arc::new(Refusals::default());
        let started = std::time::Instant::now();
        assert!(
            sources_in_turn(&refusals, "v", &song, false, SOURCE_WAIT, &find, &others)
                .await
                .is_none()
        );
        assert!(started.elapsed() < SOURCE_WAIT);
        // (The third, which has nothing for its title and artist, by the title too.)
        let searches = ons.each_ref().map(|on| {
            on.seen
                .lock()
                .unwrap()
                .iter()
                .filter(|head| head.starts_with("GET /search"))
                .count()
        });
        assert_eq!(searches, [1, 1, 2]);
        // The first two have the song and their files were asked for; the third's track
        // runs half a minute, which isn't the song.
        assert!(
            !ons[0].file_requests().is_empty()
                && !ons[1].file_requests().is_empty()
                && ons[2].file_requests().is_empty()
        );
    }

    /// The sources have one wait between them: a first one whose file never comes uses
    /// it up, and the song goes to YouTube then, not after a wait more for the second.
    #[tokio::test]
    async fn the_sources_share_one_wait() {
        let first = AddOn::start(Has {
            file_hangs: true,
            ..Has::file(FLAC, 1)
        })
        .await;
        let second = AddOn::start(Has::file(FLAC, 1)).await;
        let song = blue_monday(Some(1));
        let list = [first.source(), second.source()];
        let find = |skip: Skip| {
            let (list, song) = (list.clone(), song.clone());
            async move { sources::find_among_but(&list, &song, skip).await }
        };
        let others = |skip: Skip| sources::left_among(&list, skip);
        let (refusals, wait) = (Arc::new(Refusals::default()), Duration::from_secs(2));
        let started = std::time::Instant::now();
        assert!(
            sources_in_turn(&refusals, "v", &song, false, wait, &find, &others)
                .await
                .is_none()
        );
        let took = started.elapsed();
        assert!(
            took >= wait - Duration::from_millis(50) && took < wait + Duration::from_millis(700),
            "gave up after {took:?}"
        );
        assert!(!first.file_requests().is_empty() && second.file_requests().is_empty());
    }

    /// A first source whose file never comes has four seconds, not the whole wait: the
    /// second is asked in what's left, and the song plays from it. The first is left
    /// out for a minute as ever.
    #[tokio::test]
    async fn a_file_that_never_comes_leaves_time_for_the_next_source() {
        let first = AddOn::start(Has {
            file_hangs: true,
            ..Has::file(FLAC, 1)
        })
        .await;
        let second = AddOn::start(Has::file(FLAC, 1)).await;
        let song = blue_monday(Some(1));
        let list = [
            first.source(),
            UserSource {
                name: "Second".into(),
                ..second.source()
            },
        ];
        let find = |skip: Skip| {
            let (list, song) = (list.clone(), song.clone());
            async move { sources::find_among_but(&list, &song, skip).await }
        };
        let others = |skip: Skip| sources::left_among(&list, skip);
        let stalled = sources::find_among(&list[..1], &song).await.unwrap();
        let refusals = Arc::new(Refusals::default());
        let started = std::time::Instant::now();
        let (found, shared) =
            sources_in_turn(&refusals, "v", &song, false, SOURCE_WAIT, &find, &others)
                .await
                .expect("the second source was never asked");
        let took = started.elapsed();
        assert_eq!(found.source, "Second");
        assert!(
            took >= SOURCE_OPEN - Duration::from_millis(50)
                && took < SOURCE_OPEN + Duration::from_secs(2),
            "took {took:?}"
        );
        shared.finished().await;
        assert!(shared.error().is_none());
        // The one whose file never came: passed over for the song, and left out for a minute.
        assert!(refusals.has(
            &at_source("v", stalled.mark()),
            Source::Own,
            std::time::Instant::now()
        ));
        assert!(sources::left_out(&stalled));
    }

    /// The only source there is, slow with its file, has the whole wait for it.
    #[tokio::test]
    async fn a_lone_slow_source_has_the_whole_wait() {
        let on = AddOn::start(Has {
            file_after: Duration::from_secs(5),
            ..Has::file(FLAC, 1)
        })
        .await;
        let song = blue_monday(Some(1));
        let list = [on.source()];
        let find = |skip: Skip| {
            let (list, song) = (list.clone(), song.clone());
            async move { sources::find_among_but(&list, &song, skip).await }
        };
        let others = |skip: Skip| sources::left_among(&list, skip);
        let (refusals, started) = (Arc::new(Refusals::default()), std::time::Instant::now());
        assert!(
            sources_in_turn(&refusals, "v", &song, false, SOURCE_WAIT, &find, &others)
                .await
                .is_some(),
            "cut off at {:?}",
            started.elapsed()
        );
        assert!(started.elapsed() >= Duration::from_secs(5) && started.elapsed() < SOURCE_WAIT);
        // So has the last of several: the one before it is passed over for the song.
        let before = AddOn::start(Has {
            file_status: Some(403),
            ..Has::file(FLAC, 1)
        })
        .await;
        let on = AddOn::start(Has {
            file_after: Duration::from_secs(5),
            ..Has::file(FLAC, 1)
        })
        .await;
        let list = [before.source(), on.source()];
        let find = |skip: Skip| {
            let (list, song) = (list.clone(), song.clone());
            async move { sources::find_among_but(&list, &song, skip).await }
        };
        let others = |skip: Skip| sources::left_among(&list, skip);
        assert!(
            sources_in_turn(&refusals, "w", &song, false, SOURCE_WAIT, &find, &others)
                .await
                .is_some()
        );
    }

    /// The song version of a music video, from a source, whose file won't start: the same
    /// song is asked for again with no source to ask, not the music video.
    #[test]
    fn a_sources_file_that_wont_start_plays_the_same_song_from_youtube() {
        let song = Track {
            id: "song".into(),
            title: "Blue Monday".into(),
            artists: vec![crate::model::Link {
                name: "New Order".into(),
                id: None,
            }],
            duration: Some(447),
            ..Default::default()
        };
        let at = Duration::from_secs(30);
        let Req::Play {
            video_id,
            generation,
            at: from,
            report,
            song_of,
            song: carried,
            ask,
        } = play_without_sources("video", Some(song.clone()), 7, at, true)
        else {
            panic!("not a play")
        };
        assert_eq!(
            (video_id.as_str(), generation, from, report),
            ("video", 7, at, true)
        );
        // Carried along: it plays without a lookup, as the song it was.
        assert_eq!(carried.map(|t| t.id), Some("song".to_owned()));
        assert!(song_of.is_none() && ask.is_none());
        // It is one a source would be asked for, so the pass-over is what keeps it from
        // there, picked up where it was:
        assert!(sources::song(&song).is_some());
        let r = Refusals::default();
        r.add("song", Source::Own, std::time::Instant::now());
        assert!(asked_at(&r, "song", at, sources::song(&song)).is_none());
        assert!(asked_at(&r, "video", at, sources::song(&song)).is_some());
        // and with no source to ask, what's left is the copy on disk and YouTube.
        assert_eq!(
            places(false, true).collect::<Vec<_>>(),
            [Place::Download, Place::Kept, Place::YouTube]
        );

        // A song that was itself listed: the same again, nothing carried.
        let Req::Play {
            video_id,
            song: carried,
            ask,
            ..
        } = play_without_sources("song", None, 7, at, false)
        else {
            panic!("not a play")
        };
        assert!(video_id == "song" && carried.is_none() && ask.is_none());
    }

    /// Skipped while a source is being asked: the asking is dropped there and then.
    #[tokio::test]
    async fn a_skip_drops_what_was_being_asked() {
        struct Dropped(Arc<AtomicBool>);
        impl Drop for Dropped {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }
        let (skipped, dropped) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
        );
        let asking = {
            let held = Dropped(dropped.clone());
            async move {
                let _held = held;
                std::future::pending::<()>().await
            }
        };
        let skip = skipped.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            skip.store(true, Ordering::Relaxed);
        });
        let started = std::time::Instant::now();
        assert!(
            unless(&|| skipped.load(Ordering::Relaxed), asking)
                .await
                .is_none()
        );
        assert!(dropped.load(Ordering::Relaxed));
        assert!(started.elapsed() < Duration::from_secs(2));
        // Not skipped: the answer, as it is.
        assert_eq!(unless(&|| false, async { 7 }).await, Some(7));
        // Moot before it began: nothing is asked at all.
        assert_eq!(unless(&|| true, async { 7 }).await, None);
    }

    /// An address that stops answering partway (it ran out) is replaced by a fresh one, and
    /// the file goes on from there; with none to be had, the download fails for good and
    /// says so, so the song goes on from YouTube.
    #[tokio::test]
    async fn an_address_that_runs_out_is_asked_for_again() {
        let file = wav(500_000);
        let on = AddOn::start(Has {
            runs_out_after: Some(2),
            ..Has::file(&file, 10)
        })
        .await;
        let fresh = on.file_url(2);
        let refresh: stream::Refresh = Arc::new(move || {
            let url = fresh.clone();
            Box::pin(async move { Ok(stream::Media::Source { url, local: true }) })
        });
        let shared = Shared::source(file.len() as u64, false, false);
        tokio::time::timeout(
            Duration::from_secs(20),
            stream::download_source(on.file_url(1), true, shared.clone(), Some(refresh)),
        )
        .await
        .expect("the download hung");
        assert_eq!(shared.error(), None);
        assert!(shared.bytes().as_deref() == Some(file.as_slice()));
        assert!(
            on.file_requests()
                .iter()
                .any(|head| head.starts_with("GET /file/2 "))
        );

        let on = AddOn::start(Has {
            runs_out_after: Some(2),
            ..Has::file(&file, 10)
        })
        .await;
        let none: stream::Refresh = Arc::new(|| {
            Box::pin(async { Err(anyhow::anyhow!("its source doesn't have it any more")) })
        });
        let told = Arc::new(AtomicBool::new(false));
        let shared = Shared::source(file.len() as u64, false, false);
        shared.on_refused({
            let told = told.clone();
            move || told.store(true, Ordering::Relaxed)
        });
        tokio::time::timeout(
            Duration::from_secs(20),
            stream::download_source(on.file_url(1), true, shared.clone(), Some(none)),
        )
        .await
        .expect("the download hung");
        assert!(
            shared
                .error()
                .is_some_and(|e| e.contains("403") && !e.contains("/file/")),
            "{:?}",
            shared.error()
        );
        assert!(told.load(Ordering::Relaxed) && shared.refusal_told());
    }

    /// A file too large to keep whole (hi-res, a long one): prefetched, only its start
    /// is fetched; played and sought in, only what's around the spot.
    #[tokio::test]
    async fn a_large_file_is_never_all_in_memory() {
        let frames = (stream::WINDOWED_FROM as i32 + 2_000_000) / 3;
        let file = wav(frames);
        let total = file.len() as u64;
        let secs = (frames / 48_000) as u32;
        let on = AddOn::start(Has::file(&file, secs)).await;
        drop(file);
        let song = blue_monday(Some(secs));
        let found = sources::find_among(&[on.source()], &song).await.unwrap();
        let shared = open_source(&found, &song, true, || {}).await.unwrap();
        assert_eq!(
            shared.info().unwrap().full().as_deref(),
            Some("WAV · 24-bit · 48 kHz")
        );
        // Prefetched: its start, and whatever came while it was looked over; it stays there.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let held = shared.held_bytes();
        assert!(
            held < total / 3,
            "{held} of {total} bytes held for a prefetch"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(shared.held_bytes(), held, "a prefetch went on fetching");

        let (shared2, middle) = (shared.clone(), frames / 2);
        let sought = tokio::task::spawn_blocking(move || {
            let mut d = stream::decoder(shared2, false).unwrap();
            rodio::Source::try_seek(&mut d, Duration::from_secs_f64(middle as f64 / 48_000.0))
                .unwrap();
            let sought = d.next().unwrap();
            // Kept open a moment, as a song that plays is, while the download fills in around it.
            let _ = d.by_ref().take(48_000).count();
            std::thread::sleep(Duration::from_millis(500));
            sought
        })
        .await
        .unwrap();
        assert!(
            (sought * 8_388_608.0 - (middle % 1000) as f32).abs() <= 1.0,
            "sought to {sought}"
        );
        let held = shared.held_bytes();
        assert!(
            held < total / 3,
            "{held} of {total} bytes held while it played"
        );
    }

    use crate::dash::made;

    /// Three seconds of 24-bit stereo, half a second a segment.
    const MADE: made::Made = made::Made {
        rate: 8000,
        channels: 2,
        bits: 24,
        block: 1000,
        frames: 24_000,
        per: 4000,
        total: false,
        timed: true,
        seed: 1,
    };

    /// An add-on that has "Blue Monday" as a DASH stream of `song` at `/1/`, `/2/` and so on:
    /// another each time it's asked. `odd` answers a request for one of the stream's files
    /// otherwise, if it does, by which of them it is.
    fn dashing(
        song: made::Made,
        says_secs: u32,
        odd: impl Fn(&str) -> Option<made::Answer> + Send + Sync + 'static,
    ) -> (made::Server, UserSource) {
        let given = AtomicUsize::new(0);
        let on = made::Server::start(move |target, addr| {
            if let Some(answer) = odd(target) {
                return answer;
            }
            if target.starts_with("/manifest.json") {
                made::Answer::json(
                    r#"{"id":"mock","name":"My server","resources":["search","stream"]}"#.into(),
                )
            } else if target.starts_with("/search") {
                made::Answer::json(format!(
                    r#"{{"tracks":[{{"id":"1","title":"Blue Monday","artist":"New Order","duration":{says_secs}}}]}}"#
                ))
            } else if target.starts_with("/stream/") {
                let n = given.fetch_add(1, Relaxed) + 1;
                made::Answer::json(format!(
                    r#"{{"url":"http://{addr}/{n}/song.mpd?t0ken","codec":"flac","container":"mp4","manifest":"DASH","sampleRate":192000,"bitDepth":32}}"#
                ))
            } else {
                song.answer(target.get(3..).unwrap_or_default())
            }
        });
        let source = UserSource {
            url: format!("http://{}", on.addr),
            name: "My server".into(),
            id: "mock".into(),
            enabled: true,
            allow_downloads: true,
        };
        (on, source)
    }

    /// From asking the add-on for the song to the last sample of its last segment.
    #[tokio::test]
    async fn a_song_plays_from_a_sources_dash_stream() {
        let (on, source) = dashing(MADE, 3, |_| None);
        let song = blue_monday(Some(3));
        let found = sources::find_among(&[source], &song)
            .await
            .expect("the add-on has the song");
        assert!(found.dash);
        let shared = open_source(&found, &song, false, || {}).await.unwrap();
        // What it is comes from the FLAC: not a word of what the source said of it.
        let info = shared.info().unwrap().clone();
        assert_eq!(
            (info.codec, info.bit_depth, info.sample_rate, info.itag),
            (Codec::Flac, Some(24), Some(8000), None)
        );
        assert_eq!(
            info.origin,
            Origin::Source {
                name: "My server".into()
            }
        );
        assert_eq!(info.full().as_deref(), Some("FLAC · 24-bit · 8 kHz"));
        assert_eq!(
            (shared.length_ms(), shared.loudness_db, shared.own),
            (3000, None, true)
        );
        shared.finished().await;
        assert!(shared.is_complete() && shared.error().is_none() && replayable(&shared));
        assert!(
            crate::audio_cache::whole(&shared).is_err(),
            "kept on disk as a copy of YouTube's stream"
        );
        let played: Vec<f32> =
            tokio::task::spawn_blocking(move || stream::decoder(shared, false).unwrap().collect())
                .await
                .unwrap();
        assert!(played == MADE.samples(0));

        // Each of its files was asked for once, with nothing of YouTube's sent along.
        let seen = on.seen();
        let files: Vec<&String> = seen
            .iter()
            .filter(|head| head.starts_with("GET /1/"))
            .collect();
        assert_eq!(files.len(), 8, "{seen:?}");
        for head in files {
            let head = head.to_lowercase();
            for header in [
                "cookie",
                "authorization",
                "x-goog",
                "x-youtube",
                "x-origin",
                "origin:",
                "referer",
                "mozilla",
                "range:",
            ] {
                assert!(!head.contains(header), "{header} sent to a source");
            }
        }
    }

    /// Prefetched, only the manifest, the init segment and the first two segments are
    /// fetched; played from a spot far in, what's there, at once.
    #[tokio::test]
    async fn a_dash_prefetch_fetches_only_the_start() {
        let (on, source) = dashing(made::Made { per: 2000, ..MADE }, 3, |_| None);
        let song = blue_monday(Some(3));
        let found = sources::find_among(&[source], &song).await.unwrap();
        let shared = open_source(&found, &song, true, || {}).await.unwrap();
        tokio::task::spawn_blocking({
            let shared = shared.clone();
            move || shared.warm_head(Duration::from_secs(5))
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        let segments = || {
            on.seen()
                .iter()
                .filter_map(|head| {
                    head.strip_prefix("GET /1/seg-")?
                        .split('.')
                        .next()?
                        .parse::<u32>()
                        .ok()
                })
                .collect::<std::collections::BTreeSet<_>>()
        };
        assert_eq!(segments().into_iter().collect::<Vec<_>>(), [1, 2]);
        // Paused at 2 s: that part too, and no other.
        tokio::task::spawn_blocking({
            let shared = shared.clone();
            move || stream::warm_at(&shared, Duration::from_secs(2)).unwrap()
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(segments().into_iter().collect::<Vec<_>>(), [1, 2, 9]);
        // Played from there, the rest comes, and it ends where the song does.
        let played: Vec<f32> = tokio::task::spawn_blocking(move || {
            let mut d = stream::decoder(shared, true).unwrap();
            rodio::Source::try_seek(&mut d, Duration::from_secs(2)).unwrap();
            d.collect()
        })
        .await
        .unwrap();
        assert!(played == made::Made { per: 2000, ..MADE }.samples(16_000));
    }

    /// A preview, whether its manifest says so or its first segment gives it away, isn't the
    /// song: the next source's plays, and with none it's YouTube's.
    #[tokio::test]
    async fn a_dash_preview_is_refused_and_the_next_source_asked() {
        let (_on, preview) = dashing(MADE, 240, |_| None);
        let song = blue_monday(Some(240));
        let found = sources::find_among(std::slice::from_ref(&preview), &song)
            .await
            .unwrap();
        let e = open_source(&found, &song, false, || {})
            .await
            .err()
            .unwrap();
        assert!(
            e.to_string().contains("not the song's 240 s") && !may_pass(&e),
            "{e:#}"
        );
        // Its manifest says it's all there, in six segments of 40 s.
        let mpd = MADE
            .mpd()
            .replace("PT3S", "PT240S")
            .replace(r#"d="4000""#, r#"d="320000""#);
        let (_on, lying) = dashing(MADE, 240, move |target| {
            target
                .contains("/song.mpd")
                .then(|| made::Answer::ok(mpd.clone().into_bytes()))
        });
        let found = sources::find_among(&[lying], &song).await.unwrap();
        let e = open_source(&found, &song, false, || {})
            .await
            .err()
            .unwrap();
        assert!(
            e.to_string().contains("holds 0.5 s") && !may_pass(&e),
            "{e:#}"
        );

        let next = AddOn::start(Has::file(&wav(48_000 * 240), 240)).await;
        let list = [
            preview,
            UserSource {
                url: format!("http://{}", next.addr),
                id: "next".into(),
                ..next.source()
            },
        ];
        let refusals = Arc::new(Refusals::default());
        let (find_list, song2) = (list.clone(), song.clone());
        let find = move |skip: Skip| {
            let (list, song) = (find_list.clone(), song2.clone());
            async move { sources::find_among_but(&list, &song, skip).await }
        };
        let (found, shared) =
            sources_in_turn(&refusals, "v", &song, false, SOURCE_WAIT, &find, |skip| {
                sources::left_among(&list, skip)
            })
            .await
            .expect("the second source has the song");
        assert!(!found.dash && shared.info().unwrap().codec == Codec::Wav);
        shared.cancel();
        assert!(
            sources_in_turn(
                &refusals,
                "w",
                &song,
                false,
                SOURCE_WAIT,
                |skip| {
                    let next = found.clone();
                    find(Box::new(move |source| {
                        source == next.mark() || skip(source)
                    }))
                },
                |_| 0
            )
            .await
            .is_none()
        );
    }

    /// A segment that stops being served mid-song ends the stream for good, as a file that
    /// does is ended: the song goes on from YouTube, and not from here again for a minute.
    #[tokio::test]
    async fn a_dash_segment_that_fails_mid_song_gives_way_to_youtube() {
        for (odd, says) in [
            (made::Answer::status(500), "HTTP 500"),
            (made::Answer::status(404), "HTTP 404"),
            (
                made::Answer::ok(b"<html>Not now</html>".to_vec()),
                "has no audio in it",
            ),
        ] {
            let (_on, source) = dashing(MADE, 3, move |target| {
                target.contains("/seg-5.").then(|| odd.clone())
            });
            let song = blue_monday(Some(3));
            let found = sources::find_among(&[source], &song).await.unwrap();
            let told = Arc::new(Mutex::new(None));
            let (_, opened) = find_and_open(
                async { Some(found.clone()) },
                &song,
                true,
                SOURCE_WAIT,
                |_| None,
                {
                    let told = told.clone();
                    move |_, kept| *told.lock().unwrap() = Some(kept)
                },
            )
            .await
            .unwrap();
            let shared = opened.unwrap();
            let played = tokio::task::spawn_blocking({
                let shared = shared.clone();
                move || stream::decoder(shared, false).unwrap().count()
            })
            .await
            .unwrap();
            assert!(played < 24_000 * 2, "{says}: {played}");
            shared.finished().await;
            let error = shared.error().unwrap();
            assert!(
                error.contains("segment 4")
                    && error.contains(says)
                    && !error.contains("seg-")
                    && !error.contains("t0ken"),
                "{error}"
            );
            assert!(
                shared.refusal_told() && !shared.unreached() && !sources::left_out(&found),
                "{says}"
            );
            assert_eq!(*told.lock().unwrap(), Some(SOURCE_RETRY));
        }
    }

    /// Addresses that run out mid-song are replaced by a fresh manifest's, and the song goes
    /// on to its last sample; not by those of a manifest that lists other audio.
    #[tokio::test]
    async fn a_dash_stream_whose_addresses_run_out_goes_on_from_fresh_ones() {
        let song = blue_monday(Some(3));
        let ran_out = |target: &str| {
            target
                .starts_with("/1/seg-")
                .then(|| {
                    target["/1/seg-".len()..]
                        .split('.')
                        .next()?
                        .parse::<u32>()
                        .ok()
                })
                .flatten()
                .filter(|n| *n > 3)
                .map(|_| made::Answer::status(403))
        };
        let (on, source) = dashing(MADE, 3, ran_out);
        let found = sources::find_among(&[source], &song).await.unwrap();
        let mut dash = stream::probe_dash(&found.url, true).await.unwrap();
        let shared =
            Shared::fragmented(dash.starts.clone(), dash.length, dash.track.clone(), false);
        let (urls, dash) = (std::mem::take(&mut dash.urls), Arc::new(dash));
        let mut fresh = found.clone();
        fresh.url = found.url.replace("/1/", "/2/");
        let refresh: stream::Refresh = {
            let (dash, fresh) = (dash.clone(), fresh.clone());
            Arc::new(move || {
                let (dash, fresh) = (dash.clone(), fresh.clone());
                Box::pin(async move { fresh_fragments(&fresh, &dash).await })
            })
        };
        tokio::time::timeout(
            Duration::from_secs(20),
            stream::download_fragments(urls, true, shared.clone(), Some(refresh)),
        )
        .await
        .expect("the download hung");
        assert_eq!(shared.error(), None);
        assert!(
            on.seen()
                .iter()
                .any(|head| head.starts_with("GET /2/seg-4."))
        );
        let played: Vec<f32> =
            tokio::task::spawn_blocking(move || stream::decoder(shared, false).unwrap().collect())
                .await
                .unwrap();
        assert!(played == MADE.samples(0));

        assert!(fresh_fragments(&fresh, &dash).await.is_ok());
        // Other segments, another rate, another length, another depth, another master's FLAC.
        let others = [
            made::Made { per: 2000, ..MADE },
            made::Made {
                rate: 16_000,
                ..MADE
            },
            made::Made {
                frames: 23_500,
                ..MADE
            },
            made::Made { bits: 16, ..MADE },
            made::Made { block: 500, ..MADE },
            made::Made {
                total: true,
                ..MADE
            },
        ];
        for (i, other) in others.into_iter().enumerate() {
            let (_on, source) = dashing(other, 3, |_| None);
            let found = sources::find_among(&[source], &song).await.unwrap();
            assert!(fresh_fragments(&found, &dash).await.is_err(), "{i}");
        }
    }

    /// Neither a redirect nor a segment's address leads a source where it may not.
    #[tokio::test]
    async fn a_dash_streams_addresses_are_held_to_the_rules() {
        let song = blue_monday(Some(3));
        for part in ["/song.mpd", "/init.mp4", "/seg-1."] {
            let (_on, source) = dashing(MADE, 3, move |target| {
                target
                    .contains(part)
                    .then(|| made::Answer::redirect("http://169.254.169.254/latest"))
            });
            let found = sources::find_among(&[source], &song).await.unwrap();
            let e = open_source(&found, &song, false, || {})
                .await
                .err()
                .unwrap_or_else(|| panic!("{part} was fetched from there"));
            assert!(
                e.to_string().contains("somewhere it may not"),
                "{part}: {e:#}"
            );
        }
        // The same of a source on the internet, sent to this computer: nothing is asked here.
        let (on, source) = dashing(MADE, 3, |_| None);
        let mut found = sources::find_among(&[source], &song).await.unwrap();
        found.local = false;
        assert!(open_source(&found, &song, false, || {}).await.is_err());
        let dash = stream::probe_dash(&found.url, true).await.unwrap();
        let asked = on.seen().len();
        let shared =
            Shared::fragmented(dash.starts.clone(), dash.length, dash.track.clone(), false);
        stream::download_fragments(dash.urls.clone(), false, shared.clone(), None).await;
        assert!(
            shared
                .error()
                .is_some_and(|e| e.contains("somewhere it may not")),
            "{:?}",
            shared.error()
        );
        assert_eq!(
            on.seen().len(),
            asked,
            "a source on the internet had this computer asked"
        );
        // Redirected to where it may be, its segments are found from there.
        let (on, source) = dashing(MADE, 3, |target| {
            target
                .starts_with("/1/song.mpd")
                .then(|| made::Answer::redirect("/7/song.mpd"))
        });
        let found = sources::find_among(&[source], &song).await.unwrap();
        open_source(&found, &song, false, || {})
            .await
            .unwrap()
            .finished()
            .await;
        assert!(
            on.seen()
                .iter()
                .any(|head| head.starts_with("GET /7/seg-6."))
                && !on.seen().iter().any(|head| head.starts_with("GET /1/seg-"))
        );
    }

    /// A download takes the next source's file, or YouTube's: a DASH stream is nothing to
    /// save, and nothing to hold against its source.
    #[tokio::test]
    async fn a_download_passes_a_dash_stream_over() {
        let dir = parts("dash");
        let song = blue_monday(Some(1));
        let (on, dashing) = dashing(MADE, 1, |_| None);
        let file = AddOn::start(Has::file(FLAC, 1)).await;
        let refusals = Arc::new(Refusals::default());
        let pool = sources::ForDownload::among(std::slice::from_ref(&dashing));
        for _ in 0..3 {
            let started = std::time::Instant::now();
            assert!(
                downloaded_as(&refusals, &dir, &pool, "v", &song)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                started.elapsed() < Duration::from_secs(3),
                "it waited for the source"
            );
        }
        assert!(!pool.given_up_on(&dashing.url) && pool.unavailable(&|_| false).is_empty());
        assert!(
            !on.seen().iter().any(|head| head.contains("song.mpd")),
            "its manifest was fetched"
        );
        let next = UserSource {
            name: "Next".into(),
            ..file.source()
        };
        let (_, saved) = downloaded(&refusals, &dir, &[dashing, next], &song)
            .await
            .unwrap()
            .unwrap();
        assert!(saved == FLAC);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A folder of this test's own for the files a download fetches.
    fn parts(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("ytm-rs-own-download-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// `download_from` over `list`, each file fetched and checked as a download's is
    /// (`own_file`) and, in place of the save, read: what the save would be given.
    async fn downloaded(
        refusals: &Arc<Refusals>,
        dir: &std::path::Path,
        list: &[UserSource],
        song: &Song,
    ) -> anyhow::Result<Option<(String, Vec<u8>)>> {
        downloaded_as(refusals, dir, &sources::ForDownload::among(list), "v", song).await
    }

    /// `downloaded`, of the song `id` from sources that remember the downloads before it.
    async fn downloaded_as(
        refusals: &Arc<Refusals>,
        dir: &std::path::Path,
        pool: &sources::ForDownload,
        id: &str,
        song: &Song,
    ) -> anyhow::Result<Option<(String, Vec<u8>)>> {
        downloaded_unless(refusals, dir, pool, id, song, &|| false).await
    }

    /// `downloaded_as`, of a download that's wanted until `stopped` says it isn't.
    async fn downloaded_unless(
        refusals: &Arc<Refusals>,
        dir: &std::path::Path,
        pool: &sources::ForDownload,
        id: &str,
        song: &Song,
        stopped: ytdlp::Cancel<'_>,
    ) -> anyhow::Result<Option<(String, Vec<u8>)>> {
        std::fs::create_dir_all(dir).unwrap();
        let got = Arc::new(Mutex::new(None));
        let keep = |found: sources::Found| {
            let got = got.clone();
            async move {
                let (part, _) = own_file(dir, id, song, &found).await?;
                *got.lock().unwrap() = Some((found.source.clone(), std::fs::read(&part.0)?));
                Ok(part.0.clone())
            }
        };
        let path = download_from(refusals, id, song, pool, stopped, keep).await;
        // Whatever came of it, nothing fetched is left behind.
        assert!(
            std::fs::read_dir(dir).map_or(0, |d| d.count()) == 0,
            "a file left in {}",
            dir.display()
        );
        let _ = std::fs::remove_dir(dir);
        Ok(path?.and(got.lock().unwrap().take()))
    }

    /// Switched off (or with no source), a download asks the sources nothing; on, only
    /// for what a play would, and only a song whose length is known.
    #[test]
    fn a_download_asks_the_sources_only_when_switched_on() {
        let link = |name: &str| crate::model::Link {
            name: name.into(),
            id: None,
        };
        let song = Track {
            id: "v".into(),
            title: "Blue Monday".into(),
            artists: vec![link("New Order")],
            duration: Some(448),
            ..Default::default()
        };
        assert_eq!(own_download(false, &song), None);
        assert_eq!(own_download(true, &song), Some(blue_monday(Some(448))));
        assert_eq!(
            own_download(
                true,
                &Track {
                    duration: None,
                    ..song.clone()
                }
            ),
            None
        );
        assert_eq!(
            own_download(
                true,
                &Track {
                    music_video: true,
                    ..song.clone()
                }
            ),
            None
        );
        assert_eq!(
            own_download(
                true,
                &Track {
                    artists: Vec::new(),
                    ..song
                }
            ),
            None
        );
    }

    /// The source's file comes whole, in one request that carries nothing of YouTube's,
    /// and is what's kept: every byte of it.
    #[tokio::test]
    async fn a_download_takes_the_sources_file_as_it_is() {
        let on = AddOn::start(Has::file(FLAC, 1)).await;
        let (dir, refusals) = (parts("whole"), Arc::new(Refusals::default()));
        let got = downloaded(&refusals, &dir, &[on.source()], &blue_monday(Some(1)))
            .await
            .unwrap();
        assert!(got == Some(("My server".to_owned(), FLAC.to_vec())));
        let asked = on.file_requests();
        assert_eq!(asked.len(), 1);
        let head = asked[0].to_ascii_lowercase();
        assert!(
            ![
                "range:",
                "cookie",
                "authorization",
                "x-goog",
                "x-youtube",
                "google",
                "youtube"
            ]
            .iter()
            .any(|h| head.contains(h)),
            "{head}"
        );
        assert!(
            !refusals.has(
                &at_source(
                    "v",
                    sources::find_among(&[on.source()], &blue_monday(Some(1)))
                        .await
                        .unwrap()
                        .mark()
                ),
                Source::Own,
                std::time::Instant::now()
            )
        );
    }

    /// A source that doesn't let its files be downloaded isn't asked for one: not even
    /// whether it has the song.
    #[tokio::test]
    async fn a_source_that_disallows_downloads_isnt_asked_for_one() {
        let on = AddOn::start(Has::file(FLAC, 1)).await;
        let list = [UserSource {
            allow_downloads: false,
            ..on.source()
        }];
        let got = downloaded(
            &Arc::new(Refusals::default()),
            &parts("disallowed"),
            &list,
            &blue_monday(Some(1)),
        )
        .await
        .unwrap();
        assert!(got.is_none());
        assert!(on.seen.lock().unwrap().is_empty());
    }

    /// A file that doesn't run as long as the song isn't kept, and the next source's is.
    #[tokio::test]
    async fn a_download_of_the_wrong_length_is_refused_and_the_next_source_asked() {
        let first = AddOn::start(Has::file(&wav(240_000), 1)).await;
        let second = AddOn::start(Has::file(FLAC, 1)).await;
        let song = blue_monday(Some(1));
        let list = [
            first.source(),
            UserSource {
                name: "Second".into(),
                ..second.source()
            },
        ];
        let a = sources::find_among(&list[..1], &song).await.unwrap().mark();
        let (dir, refusals) = (parts("length"), Arc::new(Refusals::default()));
        let got = downloaded(&refusals, &dir, &list, &song).await.unwrap();
        assert!(got == Some(("Second".to_owned(), FLAC.to_vec())));
        // Not the song: the first is passed over for it for as long as a refusal is.
        assert!(refusals.has(
            &at_source("v", a),
            Source::Own,
            std::time::Instant::now() + SOURCE_RETRY
        ));
        // And isn't asked again when the song is downloaded again.
        let before = first.seen.lock().unwrap().len();
        assert!(
            downloaded(&refusals, &dir, &list, &song)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(first.seen.lock().unwrap().len(), before);
    }

    /// A file that stops partway, on its way here or where it's kept, is discarded, and
    /// with no other source the download is left to YouTube. What's said of it names no
    /// address.
    #[tokio::test]
    async fn a_download_cut_short_is_discarded() {
        let song = blue_monday(Some(1));
        for (name, has) in [
            (
                "in transit",
                Has {
                    cut_short: true,
                    ..Has::file(FLAC, 1)
                },
            ),
            ("at the source", Has::file(&FLAC[..FLAC.len() / 2], 1)),
        ] {
            let on = AddOn::start(has).await;
            let (dir, refusals) = (parts("cut"), Arc::new(Refusals::default()));
            std::fs::create_dir_all(&dir).unwrap();
            let found =
                sources::find_among_for(&[on.source()], &song, sources::Purpose::Download, |_| {
                    false
                })
                .await
                .unwrap();
            let e = own_file(&dir, "v", &song, &found)
                .await
                .map(|_| ())
                .expect_err(name);
            let said = format!("{e:#} {e:?}");
            assert!(
                !said.contains("127.0.0.1") && !said.contains("/file/"),
                "{name}: {said}"
            );
            assert!(!e.is::<std::io::Error>(), "{name}: {said}");
            assert!(
                downloaded(&refusals, &dir, &[on.source()], &song)
                    .await
                    .unwrap()
                    .is_none(),
                "{name}"
            );
            assert!(
                refusals.has(
                    &at_source("v", found.mark()),
                    Source::Own,
                    std::time::Instant::now()
                ),
                "{name}"
            );
        }
    }

    /// A source whose file isn't served just now (HTTP 429) is asked again when it said
    /// to be, and the download is its file: not the next source's, nor YouTube's.
    #[tokio::test]
    async fn a_download_waits_for_a_source_that_asks_for_time() {
        let first = AddOn::start(Has {
            file_status: Some(429),
            fails: Some(1),
            retry_after: Some("1"),
            ..Has::file(FLAC, 1)
        })
        .await;
        let second = AddOn::start(Has::file(FLAC, 1)).await;
        let song = blue_monday(Some(1));
        let list = [
            first.source(),
            UserSource {
                name: "Second".into(),
                ..second.source()
            },
        ];
        let pool = sources::ForDownload::among(&list);
        let found = sources::find_among(&list[..1], &song).await.unwrap();
        let (refusals, started) = (Arc::new(Refusals::default()), std::time::Instant::now());
        let got = downloaded_as(&refusals, &parts("waits"), &pool, "v", &song)
            .await
            .unwrap();
        assert!(got == Some(("My server".to_owned(), FLAC.to_vec())));
        assert!(
            started.elapsed() >= Duration::from_secs(1),
            "asked again after {:?}",
            started.elapsed()
        );
        assert_eq!(
            (
                first.file_requests().len(),
                second.seen.lock().unwrap().len()
            ),
            (2, 0)
        );
        // And nothing is held against it: not for this song, not for the next.
        assert!(!pool.left_out(&found) && !pool.given_up(&found) && !pool.due_back(&|_| false));
        assert!(!refusals.has(
            &at_source("v", found.mark()),
            Source::Own,
            std::time::Instant::now()
        ));
    }

    /// One that still can't serve it the second time gives way to the next source, and
    /// is left out for a minute as one that can't be reached is. The next download waits
    /// for it; after two songs running, downloads don't.
    #[tokio::test]
    async fn a_source_unavailable_twice_for_a_download_gives_way_to_the_next() {
        let first = AddOn::start(Has {
            file_status: Some(503),
            ..Has::file(FLAC, 1)
        })
        .await;
        let second = AddOn::start(Has::file(FLAC, 1)).await;
        let song = blue_monday(Some(1));
        let list = [
            first.source(),
            UserSource {
                name: "Second".into(),
                ..second.source()
            },
        ];
        let pool = sources::ForDownload::among(&list);
        let found = sources::find_among(&list[..1], &song).await.unwrap();
        let refusals = Arc::new(Refusals::default());
        let got = downloaded_as(&refusals, &parts("twice"), &pool, "v", &song)
            .await
            .unwrap();
        assert!(got.is_some_and(|(source, _)| source == "Second"));
        assert_eq!(first.file_requests().len(), 2);
        let now = std::time::Instant::now();
        assert!(
            refusals.has(&at_source("v", found.mark()), Source::Own, now)
                && !refusals.has(
                    &at_source("v", found.mark()),
                    Source::Own,
                    now + SOURCE_RETRY
                )
        );
        // The next song's download would wait for it to be asked again...
        assert!(pool.left_out(&found) && !pool.given_up(&found) && pool.due_back(&|_| false));
        // ...but not once a second download, after this one, has found it the same.
        pool.failed(&found, std::time::Instant::now());
        assert!(pool.given_up(&found) && !pool.due_back(&|_| false));
        assert_eq!(pool.unavailable(&|_| false), ["My server"]);
        // A download that gets its file there puts that right.
        pool.worked(&found);
        assert!(!pool.given_up(&found) && pool.due_back(&|_| false));
    }

    /// What the disk did to a save is told from what was in the file.
    #[test]
    fn a_files_own_faults_arent_the_disks() {
        let io = |kind| anyhow::Error::new(std::io::Error::from(kind));
        assert!(
            disk_error(&io(std::io::ErrorKind::StorageFull))
                && disk_error(&io(std::io::ErrorKind::PermissionDenied))
        );
        assert!(disk_error(
            &io(std::io::ErrorKind::StorageFull).context("saving it")
        ));
        assert!(
            !disk_error(&io(std::io::ErrorKind::UnexpectedEof))
                && !disk_error(&io(std::io::ErrorKind::InvalidData))
        );
        assert!(!disk_error(&anyhow::anyhow!("not a FLAC file")));
    }

    /// What's swept from the folder files are fetched to: what a run that ended left,
    /// not this run's, not another's that's still going, and nothing through a link.
    #[test]
    fn only_what_a_dead_run_left_is_swept() {
        let data = parts("sweep");
        let root = data.join(OWN_PARTS);
        let run = |name: &str| {
            let dir = root.join(name);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("song.part"), b"audio").unwrap();
            dir
        };
        // A run that ended: its lock is there, and no one holds it.
        let dead = run("1-1");
        std::fs::write(dead.join(OWN_LOCK), b"").unwrap();
        // Another that's running: someone holds its lock.
        let live = run("2-2");
        let held = std::fs::File::create(live.join(OWN_LOCK)).unwrap();
        held.try_lock().unwrap();
        // A folder with no lock, just made.
        let new = run("3-3");
        // One that ended with something in it that isn't a download's.
        let mixed = run("5-5");
        std::fs::write(mixed.join(OWN_LOCK), b"").unwrap();
        std::fs::write(mixed.join("notes.txt"), b"mine").unwrap();
        // And things that are none of this at all, however old: only a file of a
        // download's, left there by a build that kept them there, goes with age.
        let long_ago = std::time::SystemTime::now() - Duration::from_secs(3 * 3600);
        let aged = |path: PathBuf| {
            std::fs::File::options()
                .write(true)
                .open(&path)
                .unwrap()
                .set_modified(long_ago)
                .unwrap();
            path
        };
        std::fs::write(root.join("letter.txt"), b"mine").unwrap();
        std::fs::write(root.join("left.part"), b"audio").unwrap();
        std::fs::write(root.join("new.part"), b"audio").unwrap();
        let photos = run("photos");
        std::fs::write(photos.join(OWN_LOCK), b"").unwrap();
        let (letter, left, photo) = (
            aged(root.join("letter.txt")),
            aged(root.join("left.part")),
            aged(photos.join("song.part")),
        );
        // And somewhere else entirely, which a folder here must not lead to.
        let elsewhere = data.join("elsewhere");
        std::fs::create_dir_all(&elsewhere).unwrap();
        std::fs::write(elsewhere.join("kept"), b"mine").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&elsewhere, root.join("4-4")).unwrap();
        #[cfg(windows)]
        let _ = std::os::windows::fs::symlink_dir(&elsewhere, root.join("4-4"));
        sweep_own_parts(&data);
        assert!(!dead.exists());
        assert!(live.join("song.part").exists() && new.join("song.part").exists());
        assert!(elsewhere.join("kept").exists());
        assert!(
            mixed.join("notes.txt").exists()
                && !mixed.join("song.part").exists()
                && !mixed.join(OWN_LOCK).exists()
        );
        assert!(
            letter.exists()
                && photo.exists()
                && photos.join(OWN_LOCK).exists()
                && root.join("new.part").exists()
        );
        assert!(!left.exists());
        assert!(
            run_name("1234-1700000000000")
                && !run_name("photos")
                && !run_name("1-")
                && !run_name("-1")
                && !run_name("1-2-3")
                && !run_name("a-1")
        );
        // This run's own folder is one that's held.
        let mine = own_parts(&data).unwrap().unwrap();
        std::fs::write(mine.join("v.part"), b"audio").unwrap();
        sweep_own_parts(&data);
        assert!(mine.join("v.part").exists() && own_parts(&data).unwrap().unwrap() == mine);
        drop(held);
        sweep_own_parts(&data);
        assert!(!live.exists());
        let _ = std::fs::remove_file(mine.join("v.part"));
        let _ = std::fs::remove_dir_all(&elsewhere);
    }

    /// `link`, a link to the folder `to`: a symbolic link, or on Windows a junction,
    /// which needs no leave to make.
    fn link_to(to: &std::path::Path, link: &std::path::Path) {
        #[cfg(unix)]
        std::os::unix::fs::symlink(to, link).unwrap();
        #[cfg(windows)]
        assert!(
            std::process::Command::new("cmd")
                .arg("/C")
                .arg("mklink")
                .arg("/J")
                .arg(link)
                .arg(to)
                .output()
                .unwrap()
                .status
                .success()
        );
        assert!(link.join("old.part").exists(), "the link leads there");
    }

    /// Where the folder files are fetched to is a link to somewhere else, or a run's
    /// folder in it is, nothing behind the link is touched, and nothing is put there:
    /// downloads don't come from sources then.
    #[test]
    fn nothing_is_swept_or_fetched_through_a_link() {
        let data = parts("link");
        let long_ago = std::time::SystemTime::now() - Duration::from_secs(3 * 3600);
        // Someone's folder, with in it all that a sweep would take from the app's own.
        let canary = |name: &str| {
            let dir = data.join(name);
            std::fs::create_dir_all(dir.join("1-1")).unwrap();
            let files = [
                dir.join("old.part"),
                dir.join("1-1").join("song.part"),
                dir.join("1-1").join(OWN_LOCK),
                dir.join(OWN_LOCK),
            ];
            for file in &files {
                std::fs::write(file, b"mine").unwrap();
                std::fs::File::options()
                    .write(true)
                    .open(file)
                    .unwrap()
                    .set_modified(long_ago)
                    .unwrap();
            }
            (dir, files)
        };
        // The folder itself is a link.
        let (theirs, files) = canary("theirs");
        let root = data.join(OWN_PARTS);
        link_to(&theirs, &root);
        assert!(!plain_dir(&root) && plain_dir(&theirs) && !plain_file(&root.join("old.part")));
        sweep_own_parts(&data);
        assert!(
            files.iter().all(|file| file.exists()),
            "taken from behind the link"
        );
        assert!(
            own_parts_root(&data, true).unwrap().is_none() && own_parts(&data).unwrap().is_none()
        );
        assert_eq!(
            std::fs::read_dir(&theirs).unwrap().count(),
            3,
            "something put behind the link"
        );
        // (The link goes, not what it leads to.)
        std::fs::remove_dir(&root)
            .or_else(|_| std::fs::remove_file(&root))
            .unwrap();
        assert!(files.iter().all(|file| file.exists()));

        // A plain folder, with a run's folder in it that's a link.
        let (others, files) = canary("others");
        std::fs::create_dir_all(&root).unwrap();
        link_to(&others, &root.join("7-7"));
        sweep_own_parts(&data);
        assert!(
            files.iter().all(|file| file.exists()),
            "taken from behind the link"
        );
        std::fs::remove_dir(root.join("7-7"))
            .or_else(|_| std::fs::remove_file(root.join("7-7")))
            .unwrap();
        let _ = std::fs::remove_dir_all(&data);
    }

    /// Songs download two at a time: the two that run into one hiccup of a source's
    /// together (it says it can't answer) are one failure, not two running, and each asks
    /// again in a moment. Every song comes from the source. One whose searches hang isn't
    /// asked again by either (it would hang as long again): both songs come from YouTube,
    /// and it's left out for a while, as one failure, not given up on.
    #[tokio::test]
    async fn downloads_that_meet_one_hiccup_together_all_come_from_the_source() {
        for (name, has) in [(
            "busy",
            Has {
                search_busy: 2,
                ..Has::file(FLAC, 1)
            },
        )] {
            let on = AddOn::start(has).await;
            let (song, list) = (blue_monday(Some(1)), [on.source()]);
            let (pool, refusals) = (
                sources::ForDownload::among(&list),
                Arc::new(Refusals::default()),
            );
            let (a, b) = (parts(&format!("{name}-a")), parts(&format!("{name}-b")));
            let (first, second) = tokio::join!(
                downloaded_as(&refusals, &a, &pool, "a", &song),
                downloaded_as(&refusals, &b, &pool, "b", &song)
            );
            let from = |got: anyhow::Result<Option<(String, Vec<u8>)>>| {
                got.unwrap().map(|(source, _)| source)
            };
            assert_eq!(
                (from(first).as_deref(), from(second).as_deref()),
                (Some("My server"), Some("My server")),
                "{name}"
            );
            assert!(on.searches() >= 3, "{name}: both met the hiccup");
            for id in ["c", "d"] {
                assert!(!pool.due_back(&|_| false), "{name}: {id} would wait");
                assert_eq!(
                    from(
                        downloaded_as(&refusals, &parts(&format!("{name}-{id}")), &pool, id, &song)
                            .await
                    )
                    .as_deref(),
                    Some("My server"),
                    "{name}"
                );
            }
            let found = sources::find_among(&list, &song).await.unwrap();
            assert!(
                !pool.given_up(&found) && !pool.left_out(&found) && !pool.due_back(&|_| false),
                "{name}"
            );
        }
        let on = AddOn::start(Has {
            search_hangs: 2,
            ..Has::file(FLAC, 1)
        })
        .await;
        let (song, list) = (blue_monday(Some(1)), [on.source()]);
        let (pool, refusals) = (
            sources::ForDownload::among(&list),
            Arc::new(Refusals::default()),
        );
        let (a, b) = (parts("hang-a"), parts("hang-b"));
        let (first, second) = tokio::join!(
            downloaded_as(&refusals, &a, &pool, "a", &song),
            downloaded_as(&refusals, &b, &pool, "b", &song)
        );
        assert!(
            first.unwrap().is_none() && second.unwrap().is_none(),
            "from YouTube"
        );
        assert_eq!(
            (on.searches(), on.file_requests().len()),
            (2, 0),
            "asked once each"
        );
        let found = sources::find_among(&list, &song).await.unwrap();
        assert!(pool.left_out(&found) && !pool.given_up(&found));
    }

    /// A download's second go isn't lost to another download's wait. Two ask at once,
    /// and the source tells one a moment after the other that it can't answer: the
    /// later one leaves it be until after the earlier is due to ask again, and the
    /// earlier then waits that out too, not goes without.
    #[tokio::test]
    async fn a_download_asks_again_though_another_put_the_source_off_meanwhile() {
        for n in 0..3 {
            let on = AddOn::start(Has {
                search_busy: 2,
                last_busy_after: sources::REST / 2,
                ..Has::file(FLAC, 1)
            })
            .await;
            let (song, list) = (blue_monday(Some(1)), [on.source()]);
            let (pool, refusals) = (
                sources::ForDownload::among(&list),
                Arc::new(Refusals::default()),
            );
            let (a, b) = (parts(&format!("apart-a{n}")), parts(&format!("apart-b{n}")));
            let (first, second) = tokio::join!(
                downloaded_as(&refusals, &a, &pool, "a", &song),
                downloaded_as(&refusals, &b, &pool, "b", &song)
            );
            let from = |got: anyhow::Result<Option<(String, Vec<u8>)>>| {
                got.unwrap().map(|(source, _)| source)
            };
            assert_eq!(
                (from(first).as_deref(), from(second).as_deref()),
                (Some("My server"), Some("My server")),
                "round {n}"
            );
            assert!(on.searches() >= 3, "round {n}: each met the hiccup");
            assert!(
                !pool.given_up_on(&list[0].url) && !pool.due_back(&|_| false),
                "round {n}"
            );
        }
    }

    /// A source that's down for good holds up two downloads, each for the one wait and
    /// the second go, and none after: they go on to YouTube's at once.
    #[tokio::test]
    async fn a_dead_source_holds_up_two_downloads_and_no_more() {
        let on = AddOn::start(Has {
            search_busy: usize::MAX,
            ..Has::file(FLAC, 1)
        })
        .await;
        let (song, list) = (blue_monday(Some(1)), [on.source()]);
        let (pool, refusals) = (
            sources::ForDownload::among(&list),
            Arc::new(Refusals::default()),
        );
        // Two at once, as an album's are: one failure between them.
        let (a, b) = (parts("dead-a"), parts("dead-b"));
        let (first, second) = tokio::join!(
            downloaded_as(&refusals, &a, &pool, "a", &song),
            downloaded_as(&refusals, &b, &pool, "b", &song)
        );
        assert!(first.unwrap().is_none() && second.unwrap().is_none());
        assert!(
            !pool.given_up_on(&list[0].url),
            "given up on after one failure"
        );
        // The next finds it the same, and that's two running.
        assert!(
            downloaded_as(&refusals, &parts("dead-c"), &pool, "c", &song)
                .await
                .unwrap()
                .is_none()
        );
        assert!(pool.given_up_on(&list[0].url));
        // Each asked it twice, and no more.
        assert_eq!(on.searches(), 6);
        // After that a download asks it once, in case it's back, and doesn't wait to
        // ask again.
        tokio::time::sleep(sources::REST * 2).await;
        assert!(!pool.due_back(&|_| false));
        assert!(
            downloaded_as(&refusals, &parts("dead-d"), &pool, "d", &song)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(on.searches(), 7);
    }

    /// "Stop" ends a download that's waiting for a source at once, with nothing saved;
    /// one that isn't stopped waits the wait out.
    #[tokio::test]
    async fn stop_ends_a_download_thats_waiting_for_a_source() {
        let on = AddOn::start(Has {
            file_status: Some(503),
            retry_after: Some("30"),
            ..Has::file(FLAC, 1)
        })
        .await;
        let (song, list) = (blue_monday(Some(1)), [on.source()]);
        let (pool, refusals) = (
            sources::ForDownload::among(&list),
            Arc::new(Refusals::default()),
        );
        let stop = Arc::new(AtomicBool::new(false));
        let stopper = {
            let stop = stop.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(600)).await;
                stop.store(true, Relaxed);
            })
        };
        let started = std::time::Instant::now();
        let stopped = move || stop.load(Relaxed);
        let e = downloaded_unless(&refusals, &parts("stop"), &pool, "v", &song, &stopped)
            .await
            .expect_err("stopped");
        assert!(e.is::<Stopped>(), "{e:#}");
        let took = started.elapsed();
        assert!(
            took >= Duration::from_millis(600) && took < Duration::from_secs(5),
            "ended after {took:?}"
        );
        assert_eq!(on.file_requests().len(), 1, "it was waiting to ask again");
        stopper.await.unwrap();
    }

    /// Two fetches of one song at once (it's in two lists being downloaded) each have a
    /// file of their own, which the other's end doesn't take away; and an id is never
    /// part of a path beyond its plain characters.
    #[tokio::test]
    async fn two_fetches_of_one_song_dont_share_a_file() {
        let on = AddOn::start(Has::file(FLAC, 1)).await;
        let song = blue_monday(Some(1));
        let found =
            sources::find_among_for(&[on.source()], &song, sources::Purpose::Download, |_| false)
                .await
                .unwrap();
        let dir = parts("both");
        std::fs::create_dir_all(&dir).unwrap();
        let (a, b) = tokio::join!(
            own_file(&dir, "v", &song, &found),
            own_file(&dir, "../v", &song, &found)
        );
        let (a, b) = (a.unwrap().0, b.unwrap().0);
        assert_ne!(a.0, b.0);
        assert!(
            a.0.parent() == Some(&dir) && b.0.parent() == Some(&dir),
            "{} {}",
            a.0.display(),
            b.0.display()
        );
        drop(a);
        assert!(b.0.exists(), "taken with the other");
        drop(b);
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
        let _ = std::fs::remove_dir(&dir);
    }

    /// A source removed (or switched off, or downloads from sources turned off) while a
    /// download waits to ask it again isn't asked again: the download goes on without it.
    #[tokio::test]
    async fn a_source_removed_while_a_download_waits_isnt_asked_again() {
        let on = Arc::new(
            AddOn::start(Has {
                search_busy: 1,
                ..Has::file(FLAC, 1)
            })
            .await,
        );
        let song = blue_monday(Some(1));
        let list: Arc<Mutex<Arc<[UserSource]>>> = Arc::new(Mutex::new(Arc::from([on.source()])));
        let pool = sources::ForDownload::changing({
            let list = list.clone();
            move || list.lock().unwrap().clone()
        });
        let refusals = Arc::new(Refusals::default());
        // Removed once it has said it can't answer, during the wait to ask it again.
        let remover = {
            let (list, on) = (list.clone(), on.clone());
            tokio::spawn(async move {
                while on.searches() == 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                *list.lock().unwrap() = Arc::from([]);
            })
        };
        let got = downloaded_as(&refusals, &parts("removed"), &pool, "v", &song)
            .await
            .unwrap();
        remover.await.unwrap();
        assert!(got.is_none(), "saved from a removed source");
        assert_eq!(on.searches(), 1, "asked again after it was removed");
    }

    /// One removed while another is being asked, in the same go, isn't asked after it.
    #[tokio::test]
    async fn a_source_removed_while_another_is_asked_isnt_asked_next() {
        let first = Arc::new(
            AddOn::start(Has {
                search_busy: 1,
                search_after: Duration::from_millis(300),
                ..Has::file(FLAC, 1)
            })
            .await,
        );
        let second = AddOn::start(Has::file(FLAC, 1)).await;
        let song = blue_monday(Some(1));
        let list: Arc<Mutex<Arc<[UserSource]>>> = Arc::new(Mutex::new(Arc::from([
            first.source(),
            UserSource {
                name: "Second".into(),
                ..second.source()
            },
        ])));
        let pool = sources::ForDownload::changing({
            let list = list.clone();
            move || list.lock().unwrap().clone()
        });
        let remover = {
            let (list, first) = (list.clone(), first.clone());
            tokio::spawn(async move {
                while first.searches() == 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                *list.lock().unwrap() = Arc::from([first.source()]);
            })
        };
        let got = downloaded_as(
            &Arc::new(Refusals::default()),
            &parts("removed-next"),
            &pool,
            "v",
            &song,
        )
        .await
        .unwrap();
        remover.await.unwrap();
        assert_eq!(second.searches(), 0, "asked after it was removed");
        assert!(got.is_some_and(|(source, _)| source == "My server"));
    }

    /// `look_up` of "Blue Monday" as the app has it, for `turn`, among `list`; the lookup
    /// as it leaves it to go on (`Ask::held`) is let go.
    async fn looked_up(
        lookups: &Lookups,
        refusals: &Arc<Refusals>,
        list: &[UserSource],
        changes: &AtomicUsize,
        turn: SourceTurn,
        cancel: ytdlp::Cancel<'_>,
    ) -> Option<Arc<Shared>> {
        looked_up_held(lookups, refusals, list, changes, turn, cancel)
            .await
            .0
    }

    async fn looked_up_held(
        lookups: &Lookups,
        refusals: &Arc<Refusals>,
        list: &[UserSource],
        changes: &AtomicUsize,
        turn: SourceTurn,
        cancel: ytdlp::Cancel<'_>,
    ) -> (Option<Arc<Shared>>, Option<Waiting>) {
        let (a, b) = (list.to_vec(), list.to_vec());
        let find = move |song: Song, _, skip: Skip| {
            let list = a.clone();
            async move { sources::find_among_but(&list, &song, skip).await }
        };
        let held = Held::default();
        let found = look_up(
            lookups,
            refusals,
            "v",
            &Ask {
                song: blue_monday(Some(1)),
                turn,
                held: held.clone(),
            },
            &|| changes.load(Relaxed) as u64,
            cancel,
            find,
            move |skip| sources::left_among(&b, skip),
        )
        .await;
        let held = held.lock().unwrap().take();
        (found, held)
    }

    fn soon(ms: u64) -> tokio::time::Instant {
        tokio::time::Instant::now() + Duration::from_millis(ms)
    }

    /// A source that answers within a play's head start is what the song starts from.
    #[tokio::test]
    async fn a_fast_source_is_played_from_the_start() {
        let on = AddOn::start(Has::file(FLAC, 1)).await;
        let (lookups, refusals, changes) =
            (Lookups::default(), Arc::default(), AtomicUsize::new(1));
        let shared = looked_up(
            &lookups,
            &refusals,
            &[on.source()],
            &changes,
            SourceTurn::Play(tokio::time::Instant::now() + HEAD_START),
            &|| false,
        )
        .await
        .expect("it has the song");
        assert!(shared.own && !shared.cancelled());
        assert!(
            lookups.running("v", 1).is_none(),
            "nothing's left to switch to"
        );
    }

    /// One that's slower: the play goes elsewhere when its head start is over, the same
    /// lookup goes on, and what it finds is handed to the engine once the song has started.
    /// Its prefetch, its play and its handoff are one lookup: the source is asked once.
    #[tokio::test]
    async fn a_slow_source_is_asked_once_and_gone_over_to() {
        let on = AddOn::start(Has {
            search_after: Duration::from_millis(1500),
            ..Has::file(FLAC, 1)
        })
        .await;
        let list = [on.source()];
        let (lookups, refusals, changes) =
            (Lookups::default(), Arc::default(), AtomicUsize::new(1));
        // The prefetch, until the song's turn comes.
        let turn = soon(200);
        assert!(
            looked_up(
                &lookups,
                &refusals,
                &list,
                &changes,
                SourceTurn::Next,
                &|| tokio::time::Instant::now() > turn
            )
            .await
            .is_none()
        );
        assert!(
            looked_up(
                &lookups,
                &refusals,
                &list,
                &changes,
                SourceTurn::Staged(soon(100)),
                &|| false
            )
            .await
            .is_none()
        );
        let t0 = std::time::Instant::now();
        assert!(
            looked_up(
                &lookups,
                &refusals,
                &list,
                &changes,
                SourceTurn::Play(soon(300)),
                &|| false
            )
            .await
            .is_none()
        );
        assert!(
            t0.elapsed() < Duration::from_millis(900),
            "waited {:?}",
            t0.elapsed()
        );
        // From YouTube meanwhile.
        let status = Arc::new(crate::audio::AudioStatus::default());
        status.wanted_gen.store(7, Relaxed);
        let youtube = Shared::from_bytes(FLAC.to_vec(), 1000, Some(-3.0));
        let current: StreamSlot = Arc::new(Mutex::new(Some(("v".to_owned(), youtube.clone()))));
        let sent = Arc::new(Mutex::new(None));
        let waiting = lookups.running("v", 1).expect("still being asked");
        let switch = tokio::spawn(switch_once_found(
            status.clone(),
            waiting,
            7,
            None,
            youtube.clone(),
            current.clone(),
            || true,
            |s: Arc<Shared>| s.cancel(),
            {
                let sent = sent.clone();
                move |better| *sent.lock().unwrap() = Some(better)
            },
        ));
        tokio::time::sleep(Duration::from_millis(2000)).await;
        assert!(
            sent.lock().unwrap().is_none() && !switch.is_finished(),
            "the song hasn't started"
        );
        status.mark_listen(7);
        switch.await.unwrap();
        let better = sent.lock().unwrap().take().expect("the song has started");
        assert!(better.generation == 7 && better.shared.own && !better.shared.cancelled());
        assert!(
            Arc::ptr_eq(&current.lock().unwrap().as_ref().unwrap().1, &youtube),
            "not before the engine has taken it"
        );
        let own = better.shared.clone();
        (better.taken)();
        assert!(
            Arc::ptr_eq(&current.lock().unwrap().as_ref().unwrap().1, &own),
            "a replay is from the file"
        );
        let streams = on
            .seen
            .lock()
            .unwrap()
            .iter()
            .filter(|head| head.starts_with("GET /stream/"))
            .count();
        assert_eq!((on.searches(), streams), (1, 1));
        // It stops for good later on: picked up where it was, the song isn't asked of any
        // source, so it goes on from YouTube and stays there.
        let partway = || {
            asked_at(
                &refusals,
                "v",
                Duration::from_secs(40),
                Some(blue_monday(Some(1))),
            )
        };
        assert!(partway().is_some());
        own.fail_for_test("gone", true, true);
        assert!(partway().is_none());
        assert!(lookups.running("v", 1).is_none());
    }

    /// Skipped past while it's asked: nothing's handed over, and the asking ends.
    #[tokio::test]
    async fn a_song_skipped_past_or_a_changed_list_gets_no_switch() {
        let on = AddOn::start(Has {
            search_after: Duration::from_millis(600),
            ..Has::file(FLAC, 1)
        })
        .await;
        for skipped in [true, false] {
            let (lookups, refusals, changes) = (
                Lookups::default(),
                Arc::default(),
                Arc::new(AtomicUsize::new(1)),
            );
            assert!(
                looked_up(
                    &lookups,
                    &refusals,
                    &[on.source()],
                    &changes,
                    SourceTurn::Play(soon(100)),
                    &|| false
                )
                .await
                .is_none()
            );
            let status = Arc::new(crate::audio::AudioStatus::default());
            status.wanted_gen.store(7, Relaxed);
            status.mark_listen(7);
            let youtube = Shared::from_bytes(FLAC.to_vec(), 1000, None);
            let same = {
                let changes = changes.clone();
                move || changes.load(Relaxed) == 1
            };
            let switch = switch_once_found(
                status.clone(),
                lookups.running("v", 1).unwrap(),
                7,
                None,
                youtube,
                Arc::default(),
                same,
                |s: Arc<Shared>| s.cancel(),
                |_| panic!("handed over"),
            );
            let (_, ()) = tokio::join!(switch, async {
                if skipped {
                    status.wanted_gen.store(8, Relaxed);
                    lookups.play(Some("w"), 1);
                } else {
                    changes.store(2, Relaxed);
                    lookups.clear();
                }
                tokio::time::sleep(Duration::from_millis(800)).await;
            });
            assert!(lookups.running("v", 1).is_none());
        }
        assert_eq!(
            on.file_requests().len(),
            0,
            "both were called off while they were being searched for"
        );
    }

    /// Lined up from YouTube, as its sources took too long: gone over to once it's its turn.
    #[tokio::test]
    async fn the_next_songs_staged_lookup_is_gone_over_to_once_it_plays() {
        let on = AddOn::start(Has {
            search_after: Duration::from_millis(400),
            ..Has::file(FLAC, 1)
        })
        .await;
        let (lookups, refusals, changes) =
            (Lookups::default(), Arc::default(), AtomicUsize::new(1));
        assert!(
            looked_up(
                &lookups,
                &refusals,
                &[on.source()],
                &changes,
                SourceTurn::Staged(soon(100)),
                &|| false
            )
            .await
            .is_none()
        );
        let status = Arc::new(crate::audio::AudioStatus::default());
        status.wanted_gen.store(7, Relaxed);
        status.staged_gen.store(8, Relaxed);
        let sent = Arc::new(Mutex::new(false));
        let switch = tokio::spawn(switch_once_found(
            status.clone(),
            lookups.running("v", 1).unwrap(),
            8,
            Some(7),
            Shared::from_bytes(FLAC.to_vec(), 1000, None),
            Arc::default(),
            || true,
            |s: Arc<Shared>| s.cancel(),
            {
                let sent = sent.clone();
                move |better| *sent.lock().unwrap() = better.generation == 8
            },
        ));
        tokio::time::sleep(Duration::from_millis(900)).await;
        assert!(!switch.is_finished(), "the song before it still plays");
        // The handoff.
        status.wanted_gen.store(8, Relaxed);
        status.mark_listen(8);
        lookups.play(Some("v"), 1);
        switch.await.unwrap();
        assert!(*sent.lock().unwrap());
        assert_eq!(on.searches(), 1);
    }

    /// YouTube's stream takes longer to open than a lookup nobody waits on is kept: the
    /// play (and the next song lined up) holds on to it meanwhile, so it's still there to go
    /// over to, and asked once. Let go of, it would have lapsed.
    #[tokio::test]
    async fn a_lookup_outlasts_a_slow_youtube_open() {
        let opening = Duration::from_millis(6500);
        let on = AddOn::start(Has {
            search_after: Duration::from_millis(7000),
            ..Has::file(FLAC, 1)
        })
        .await;
        let one =
            |turn: fn(tokio::time::Instant) -> SourceTurn, generation: u64, after: Option<u64>| {
                let source = on.source();
                async move {
                    let (lookups, refusals, changes) =
                        (Lookups::default(), Arc::default(), AtomicUsize::new(1));
                    let (found, held) = looked_up_held(
                        &lookups,
                        &refusals,
                        &[source],
                        &changes,
                        turn(soon(100)),
                        &|| false,
                    )
                    .await;
                    assert!(found.is_none());
                    let held = held.expect("held while YouTube opens");
                    tokio::time::sleep(opening).await;
                    assert!(held.is("v", 1), "still asked");
                    let status = Arc::new(crate::audio::AudioStatus::default());
                    status.wanted_gen.store(generation, Relaxed);
                    status
                        .staged_gen
                        .store(if after.is_some() { generation } else { 0 }, Relaxed);
                    status.mark_listen(generation);
                    let sent = Arc::new(Mutex::new(false));
                    switch_once_found(
                        status,
                        held,
                        generation,
                        after,
                        Shared::from_bytes(FLAC.to_vec(), 1000, None),
                        Arc::default(),
                        || true,
                        |s: Arc<Shared>| s.cancel(),
                        {
                            let sent = sent.clone();
                            move |better| *sent.lock().unwrap() = better.shared.own
                        },
                    )
                    .await;
                    assert!(*sent.lock().unwrap(), "gone over to");
                }
            };
        // Not held: by the time YouTube's is open, it's over.
        let lapsed = async {
            let (lookups, refusals, changes) =
                (Lookups::default(), Arc::default(), AtomicUsize::new(1));
            assert!(
                looked_up(
                    &lookups,
                    &refusals,
                    &[on.source()],
                    &changes,
                    SourceTurn::Play(soon(100)),
                    &|| false
                )
                .await
                .is_none()
            );
            tokio::time::sleep(opening).await;
            assert!(lookups.running("v", 1).is_none());
        };
        tokio::join!(
            one(SourceTurn::Play, 7, None),
            one(SourceTurn::Staged, 8, Some(8)),
            lapsed
        );
        assert_eq!(on.searches(), 3);
    }

    /// A song that never starts (it couldn't be played) isn't waited on for good.
    #[tokio::test(start_paused = true)]
    async fn a_switch_isnt_waited_for_a_song_that_never_starts() {
        let lookups = Lookups::default();
        let waiting = lookups
            .join(
                Slot::Playing,
                "v",
                1,
                || false,
                || async { Some(Shared::from_bytes(FLAC.to_vec(), 1000, None)) },
            )
            .unwrap();
        let status = Arc::new(crate::audio::AudioStatus::default());
        status.wanted_gen.store(7, Relaxed);
        let t0 = tokio::time::Instant::now();
        switch_once_found(
            status.clone(),
            waiting,
            7,
            None,
            Shared::from_bytes(FLAC.to_vec(), 1000, None),
            Arc::default(),
            || true,
            |s: Arc<Shared>| s.cancel(),
            |_| panic!("handed over"),
        )
        .await;
        assert!(
            t0.elapsed() >= START_WAIT && t0.elapsed() < START_WAIT * 2,
            "{:?}",
            t0.elapsed()
        );
        // Its file is let go along with the lookup.
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(lookups.running("v", 1).is_none());
    }

    /// YouTube's stream stops for good while the sources are still asked: once the
    /// source's file comes, it's handed over all the same. Should the engine not go over to
    /// it (what played couldn't be lined up), it's kept for the play, picked up where it
    /// stopped (`ui::App::recover`) from it, past the time a lookup nobody waits on lasts:
    /// the file is asked for once.
    #[tokio::test]
    async fn a_failed_stream_is_gone_over_from_or_picked_up_from_the_source() {
        let on = AddOn::start(Has {
            search_after: Duration::from_millis(400),
            ..Has::file(FLAC, 1)
        })
        .await;
        let (lookups, refusals, changes) =
            (Lookups::default(), Arc::default(), AtomicUsize::new(1));
        lookups.play(Some("v"), 1);
        let (found, held) = looked_up_held(
            &lookups,
            &refusals,
            &[on.source()],
            &changes,
            SourceTurn::Play(soon(100)),
            &|| false,
        )
        .await;
        assert!(found.is_none());
        let status = Arc::new(crate::audio::AudioStatus::default());
        status.wanted_gen.store(7, Relaxed);
        status.mark_listen(7);
        let youtube = Shared::from_bytes(FLAC.to_vec(), 1000, None);
        youtube.fail_for_test("403", true, true);
        let declined = {
            let lookups = lookups.clone();
            move |shared: Arc<Shared>| lookups.keep("v", 1, shared)
        };
        let sent = Arc::new(Mutex::new(None));
        switch_once_found(
            status,
            held.unwrap(),
            7,
            None,
            youtube,
            Arc::default(),
            || true,
            declined,
            {
                let sent = sent.clone();
                move |better| *sent.lock().unwrap() = Some(better)
            },
        )
        .await;
        let better = sent
            .lock()
            .unwrap()
            .take()
            .expect("handed over, though what plays has failed");
        let file = better.shared.clone();
        // Not gone over to: back for the play.
        (better.declined)(better.shared);
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert!(!file.cancelled());
        lookups.play(Some("v"), 1);
        let picked_up = lookups
            .take_ready(Slot::Playing, "v", 1)
            .expect("kept for the play");
        assert!(Arc::ptr_eq(&picked_up, &file));
        let streams = on
            .seen
            .lock()
            .unwrap()
            .iter()
            .filter(|head| head.starts_with("GET /stream/"))
            .count();
        assert_eq!((on.searches(), streams), (1, 1));
        // Another song: let go.
        lookups.keep("v", 1, picked_up);
        lookups.play(Some("w"), 1);
        assert!(file.cancelled());
    }
}
