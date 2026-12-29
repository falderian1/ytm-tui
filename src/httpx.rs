//! The shared HTTP client the app talks to YouTube Music (and its streams) with, and
//! Google's bot-check error.

use std::sync::OnceLock;
use std::time::Duration;

/// How long finding and reaching YouTube's servers may take. On a slow line the first
/// contact alone takes about 5 s, the name lookup included (#777).
pub const CONNECT: Duration = Duration::from_secs(15);

/// The client for YouTube Music and its streams.
pub fn http() -> reqwest::Client {
    static HTTP: OnceLock<reqwest::Client> = OnceLock::new();
    HTTP.get_or_init(build).clone()
}

/// How long the client for YouTube Music waits.
fn waits(b: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    b.connect_timeout(CONNECT)
        .pool_idle_timeout(Duration::from_secs(30))
        // A server that stops sending mid-response; streams have their own, tighter check.
        .read_timeout(Duration::from_secs(30))
}

/// Google's "unusual traffic" check (`google.com/sorry/…`), where it sends an address it
/// flags. Followed without its cookies, it only redirects back and forth until the
/// redirect limit (#1100), so the client stops there and says what it is.
#[derive(Debug)]
pub struct BotCheck;

impl std::fmt::Display for BotCheck {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(crate::tr!("backend-bot-check"))
    }
}

impl std::error::Error for BotCheck {}

/// Whether `u` is Google's bot check (see [`BotCheck`]).
fn is_bot_check(u: &url::Url) -> bool {
    let host = u.host_str().unwrap_or_default();
    (host == "google.com" || host.ends_with(".google.com")) && (u.path() == "/sorry" || u.path().starts_with("/sorry/"))
}

/// Whether a request failed at Google's bot check: `e` or what it came from is [`BotCheck`].
pub fn hit_bot_check(e: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(e), |e| e.source()).any(|e| e.is::<BotCheck>())
}

/// reqwest's own redirects (up to 10), except into the bot check.
fn redirects() -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(|a| if is_bot_check(a.url()) { a.error(BotCheck) } else { reqwest::redirect::Policy::default().redirect(a) })
}

fn build() -> reqwest::Client {
    waits(reqwest::Client::builder())
        .redirect(redirects())
        .user_agent("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0 Safari/537.36")
        .build()
        .unwrap_or_default()
}
