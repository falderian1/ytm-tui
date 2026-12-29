//! Where the music plays: a sound card on this computer.
//!
//! The GUI's "Play on" network speakers (AirPlay, Chromecast) are not part of the TUI:
//! only the local card is kept, and a saved network destination reads back as the default.

/// Where the music plays: a sound card, by cpal's id; `None` is the system's default.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Destination {
    Local(Option<String>),
}

impl Default for Destination {
    fn default() -> Self {
        Self::Local(None)
    }
}

impl Destination {
    /// From what `key` saved. A network destination saved by the GUI (or the old AirPlay
    /// form) plays here instead, on the default card.
    pub fn parse(saved: &str) -> Self {
        if saved.is_empty() || saved.starts_with("remote:") || saved.starts_with("airplay:") {
            return Self::default();
        }
        Self::Local(Some(saved.to_owned()))
    }

    /// What to save, for `parse`: nothing for the default card, else cpal's id.
    pub fn key(&self) -> String {
        match self {
            Self::Local(None) => String::new(),
            Self::Local(Some(id)) => id.clone(),
        }
    }

    /// Whether `id` (a sound card's) is in it.
    pub fn has(&self, id: &str) -> bool {
        match self {
            Self::Local(card) => card.as_deref() == Some(id),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_destination_saves_and_reads_back() {
        let card = "{0.0.0.00000000}.{5f3c3a1e-1f1e-4b8f-9d4e-1a2b3c4d5e6f}";
        assert_eq!(Destination::parse(card), Destination::Local(Some(card.into())));
        assert_eq!(Destination::Local(Some(card.into())).key(), card);
        assert_eq!(Destination::Local(None).key(), "");
        assert_eq!(Destination::parse(""), Destination::Local(None));
        // A network destination saved by the GUI plays on the default card here.
        assert_eq!(Destination::parse("remote:airplay:5caafd0a1b2c"), Destination::Local(None));
        assert_eq!(
            Destination::parse("airplay:5CAAFD0A1B2C@Living Room._raop._tcp.local."),
            Destination::Local(None)
        );
    }
}
