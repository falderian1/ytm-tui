//! Text matching helpers the local sources share: a title's plain form, and the words that
//! mark a version that isn't the original recording.

/// `s` in its plain form: "and" for "&", accents dropped, lower case, letters and digits only.
pub(crate) fn norm(s: &str) -> String {
    use unicode_normalization::UnicodeNormalization;
    s.replace('&', "and").nfkd().filter(|c| !('\u{300}'..='\u{36f}').contains(c) && c.is_alphanumeric()).flat_map(char::to_lowercase).collect()
}

/// Versions that aren't the original recording unless the title says so.
pub(crate) const VARIANTS: &[&str] = &[
    "remix", "edit", "mix", "live", "karaoke", "instrumental", "cover", "sped up", "slowed", "acoustic", "version", "made famous", "originally performed", "in the style of", "tribute", "tv size",
];
