//! Turnstile challenge needs a GUI webview; unavailable in TUI.

pub fn obtain(_profile_dir: std::path::PathBuf) -> anyhow::Result<String> {
    anyhow::bail!("lyrics verification requires the GUI webview and is unavailable in ytm-tui")
}
