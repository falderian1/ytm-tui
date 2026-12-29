//! The app's own text, in English.
//!
//! `tr!("id")` is a message; `tr!("id", count = n, name = s)` one with variables. The
//! templates live in `strings.rs`; a variable is `{name}` and a plural is
//! `{name?one=…|*other=…}`, picked by the count (`one` for 1, `*other` for the rest).
//!
//! What YouTube Music sends (titles, names, its shelves) isn't the app's own, and stays
//! as it comes.

use crate::strings;

/// A variable's value: the text it prints as, and the number behind it when it is one
/// (a plural needs the number, not its text).
#[derive(Clone)]
pub struct Val {
    text: String,
    num: Option<f64>,
}

/// A number, for `tr!` and to pick a plural by.
macro_rules! num_val {
    ($($t:ty),*) => {$(
        impl From<$t> for Val {
            fn from(v: $t) -> Val {
                Val { text: v.to_string(), num: Some(v as f64) }
            }
        }
    )*};
}

num_val!(u8, u16, u32, u64, usize, i8, i16, i32, i64, isize, f32, f64);

impl From<&str> for Val {
    fn from(v: &str) -> Val {
        Val { text: v.to_owned(), num: None }
    }
}

impl From<String> for Val {
    fn from(v: String) -> Val {
        Val { text: v, num: None }
    }
}

impl From<&String> for Val {
    fn from(v: &String) -> Val {
        Val { text: v.clone(), num: None }
    }
}

impl From<std::borrow::Cow<'_, str>> for Val {
    fn from(v: std::borrow::Cow<'_, str>) -> Val {
        Val { text: v.into_owned(), num: None }
    }
}

/// For `tr!`: a variable's value.
pub fn arg(v: impl Into<Val>) -> Val {
    v.into()
}

/// A start in English: there is one catalogue, so nothing is picked.
pub fn init(_picked: Option<&str>) {}

/// The language this run shows.
pub fn current() -> String {
    "en-US".to_owned()
}

/// English reads left to right.
pub fn rtl() -> bool {
    false
}

/// `n`, written with a decimal point.
pub fn decimal(n: &str) -> String {
    n.to_owned()
}

/// `n` shortened: "1.3K", "2.5M", "1.2B".
pub fn count(n: u64) -> String {
    let units: &[(f64, &str)] = &[(1e3, "K"), (1e6, "M"), (1e9, "B")];
    let Some(mut at) = units.iter().rposition(|u| n as f64 >= u.0) else {
        let digits = n.to_string();
        let mut s = String::new();
        for (i, c) in digits.chars().enumerate() {
            if i > 0 && (digits.len() - i).is_multiple_of(3) {
                s.push(',');
            }
            s.push(c);
        }
        return s;
    };
    let rounded = |at: usize| {
        let v = n as f64 / units[at].0;
        // "6M", not "6.0M"; three significant figures and up need no decimal.
        if v >= 99.95 { format!("{v:.0}") } else { format!("{v:.1}") }
    };
    let mut s = rounded(at);
    // The unit the number rounds into: 999,950 is "1M", not "1000K".
    if at + 1 < units.len() && s.parse::<f64>().is_ok_and(|v| v * units[at].0 >= units[at + 1].0) {
        at += 1;
        s = rounded(at);
    }
    format!("{}{}", s.strip_suffix(".0").unwrap_or(&s), units[at].1)
}

/// The name of the content language `code`, from the catalogue, else the code itself.
pub fn content_language_name(code: &str) -> String {
    lookup(&format!("content-language-{}", code.to_ascii_lowercase())).unwrap_or_else(|| code.to_owned())
}

/// The name of the country `code`, from the catalogue, else the code itself.
pub fn country_name(code: &str) -> String {
    lookup(&format!("content-country-{}", code.to_ascii_lowercase())).unwrap_or_else(|| code.to_owned())
}

/// A message by id, filled in.
fn lookup(id: &str) -> Option<String> {
    let tpl = strings::lookup(id)?;
    Some(if tpl.contains('{') { render(tpl, &[]) } else { tpl.to_owned() })
}

/// The message `id`.
pub fn text(id: &'static str) -> &'static str {
    match strings::lookup(id) {
        Some(tpl) if !tpl.contains('{') => tpl,
        Some(tpl) => Box::leak(render(tpl, &[]).into_boxed_str()),
        None => Box::leak(format!("Unknown localization key: {id:?}").into_boxed_str()),
    }
}

/// The message `id` with its variables filled in.
pub fn format(id: &'static str, args: &[(&'static str, Val)]) -> String {
    match strings::lookup(id) {
        Some(tpl) => render(tpl, args),
        None => format!("Unknown localization key: {id:?}"),
    }
}

/// `tpl` with its `{name}` placeholders and `{name?one=…|*other=…}` plurals filled in.
fn render(tpl: &str, args: &[(&str, Val)]) -> String {
    let bytes = tpl.as_bytes();
    let mut out = String::with_capacity(tpl.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'{' {
            let ch = tpl[i..].chars().next().unwrap_or_default();
            out.push(ch);
            i += ch.len_utf8();
            continue;
        }
        // The matching `}`: placeholders inside a plural's branches nest.
        let mut depth = 0;
        let mut j = i;
        while j < bytes.len() {
            match bytes[j] {
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        break;
                    }
                }
                _ => {}
            }
            j += 1;
        }
        let inner = &tpl[i + 1..j.min(tpl.len())];
        match inner.split_once('?') {
            Some((var, variants)) => out.push_str(&plural(var.trim(), variants, args)),
            None => {
                let name = inner.trim();
                match args.iter().find(|(k, _)| *k == name) {
                    Some((_, val)) => out.push_str(&val.text),
                    None => {
                        out.push('{');
                        out.push_str(name);
                        out.push('}');
                    }
                }
            }
        }
        i = j + 1;
    }
    out
}

/// The branch of `variants` (`one=…|*other=…`) that `var` picks.
fn plural(var: &str, variants: &str, args: &[(&str, Val)]) -> String {
    let Some((_, val)) = args.iter().find(|(k, _)| *k == var) else {
        return String::new();
    };
    let mut fallback: Option<&str> = None;
    for branch in split_branches(variants) {
        let (sel, text) = branch.split_once('=').unwrap_or(("", branch));
        if let Some(default) = sel.strip_prefix('*') {
            fallback = Some(text);
            if sel_matches(default, val) {
                return render(text, args);
            }
        } else if sel_matches(sel, val) {
            return render(text, args);
        }
    }
    fallback.map_or_else(String::new, |text| render(text, args))
}

/// Whether the selector `sel` (`one`, `0`, …) fits the value.
fn sel_matches(sel: &str, val: &Val) -> bool {
    match sel {
        "one" => val.num == Some(1.0),
        "zero" => val.num == Some(0.0),
        _ => match (sel.parse::<f64>(), val.num) {
            (Ok(want), Some(n)) => want == n,
            _ => sel == val.text,
        },
    }
}

/// The `|`-separated branches, without splitting inside a placeholder.
fn split_branches(variants: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut depth = 0;
    let mut from = 0;
    for (i, b) in variants.bytes().enumerate() {
        match b {
            b'{' => depth += 1,
            b'}' => depth -= 1,
            b'|' if depth == 0 => {
                out.push(&variants[from..i]);
                from = i + 1;
            }
            _ => {}
        }
    }
    out.push(&variants[from..]);
    out
}

/// A message, by id: see the module's notes.
#[macro_export]
macro_rules! tr {
    ($id:literal) => {
        $crate::i18n::text($id)
    };
    ($id:literal, $($name:ident = $value:expr),+ $(,)?) => {
        $crate::i18n::format($id, &[$((stringify!($name), $crate::i18n::arg($value))),+])
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_and_variable_messages() {
        assert_eq!(text("status-playlist-added"), "Added to playlist");
        assert_eq!(format("status-resumed-at", &[("time", arg("0:42"))]), "Picking up where you left off, at 0:42");
    }

    #[test]
    fn plurals_pick_one_for_one() {
        let one = format("status-songs", &[("count", arg(1u64))]);
        let many = format("status-songs", &[("count", arg(7u64))]);
        assert_eq!(one, "1 song");
        assert_eq!(many, "7 songs");
        assert_eq!(format("status-episodes", &[("count", arg(0u64))]), "0 episodes");
    }

    #[test]
    fn a_plural_inside_a_plural() {
        let args = [("count", arg(3u64)), ("songs", arg("a, b, c")), ("title", arg("Mix")), ("more", arg(0u64))];
        let text = format("dialog-add-duplicates-body", &args);
        assert_eq!(text, "These 3 songs are already in “Mix”: a, b, c. Add them anyway?");
        let args = [("count", arg(3u64)), ("songs", arg("a, b, c")), ("title", arg("Mix")), ("more", arg(5u64))];
        assert!(format("dialog-add-duplicates-body", &args).ends_with("and 5 more. Add them anyway?"));
    }

    #[test]
    fn numbers_shorten_in_english() {
        assert_eq!(count(999), "999");
        assert_eq!(count(1_234), "1.2K");
        assert_eq!(count(1_300_000), "1.3M");
        assert_eq!(count(2_000_000_000), "2B");
    }

    #[test]
    fn unknown_id_is_reported() {
        assert!(text("no-such-key").contains("Unknown localization key"));
    }
}
