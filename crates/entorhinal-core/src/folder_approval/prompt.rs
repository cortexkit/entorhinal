use std::borrow::Cow;
use std::path::{Path, PathBuf};
use unicode_segmentation::UnicodeSegmentation;

use super::quote_folder;
use crate::{agent::OPERATOR_SUMMARY_LIMIT, RegistryStore};

pub(crate) struct Folder<'a> {
    before: &'static str,
    path: &'a str,
    full_path: &'a str,
    after: &'static str,
    is_path: bool,
}

impl<'a> Folder<'a> {
    pub(crate) fn new(before: &'static str, path: &'a str, after: &'static str) -> Self {
        Self {
            before,
            path,
            full_path: path,
            after,
            is_path: true,
        }
    }

    pub(super) fn name(before: &'static str, name: &'a str, after: &'static str) -> Self {
        Self {
            is_path: false,
            ..Self::new(before, name, after)
        }
    }

    pub(super) fn with_full_path(mut self, full_path: &'a str) -> Self {
        self.full_path = full_path;
        self
    }

    fn choice(&self, text: &str, needs_code: bool) -> Choice {
        let quoted = if self.is_path {
            quote_folder(text)
        } else {
            crate::prompt_text::quote_verbatim(text)
        };
        Choice {
            len: quoted.chars().count(),
            quoted,
            needs_code,
        }
    }
}

pub(crate) fn fit(prefix: &str, suffix: &str, layouts: &[Vec<Folder<'_>>]) -> Option<String> {
    fit_with_home(prefix, suffix, layouts, home_paths)
}

pub(crate) fn fit_without_shortening_leaf(
    prefix: &str,
    suffix: &str,
    layouts: &[Vec<Folder<'_>>],
) -> Option<String> {
    fit_with_options(prefix, suffix, layouts, home_paths, false)
}

pub(super) fn home_paths() -> Vec<PathBuf> {
    let Some(home) = std::env::home_dir().filter(|home| home.is_absolute()) else {
        return Vec::new();
    };
    // Project roots are canonical; a workspace root can retain its original spelling.
    let canonical = home
        .to_str()
        .and_then(|path| RegistryStore::canonical_mutation_root(path).ok())
        .map(PathBuf::from);
    [Some(home), canonical].into_iter().flatten().collect()
}

pub(super) fn fit_with_home(
    prefix: &str,
    suffix: &str,
    layouts: &[Vec<Folder<'_>>],
    lookup_home: impl FnOnce() -> Vec<PathBuf>,
) -> Option<String> {
    fit_with_options(prefix, suffix, layouts, lookup_home, true)
}

fn fit_with_options(
    prefix: &str,
    suffix: &str,
    layouts: &[Vec<Folder<'_>>],
    lookup_home: impl FnOnce() -> Vec<PathBuf>,
    allow_shortened_leaf: bool,
) -> Option<String> {
    let len = |text: &String| text.chars().count();
    let full = layouts
        .iter()
        .map(|folders| {
            render(
                prefix,
                suffix,
                folders,
                &folders
                    .iter()
                    .map(|f| f.choice(f.path, false))
                    .collect::<Vec<_>>(),
            )
        })
        .min_by_key(len)?;
    if len(&full) <= OPERATOR_SUMMARY_LIMIT {
        return Some(full);
    }

    let homes = lookup_home();
    let relative_paths: Vec<_> = layouts
        .iter()
        .map(|folders| {
            folders
                .iter()
                .map(|f| {
                    if f.is_path {
                        home_relative(f.path, &homes)
                    } else {
                        f.path.into()
                    }
                })
                .collect::<Vec<_>>()
        })
        .collect();
    let relative = layouts
        .iter()
        .zip(&relative_paths)
        .map(|(folders, paths)| {
            render(
                prefix,
                suffix,
                folders,
                &folders
                    .iter()
                    .zip(paths)
                    .map(|(f, path)| f.choice(path, false))
                    .collect::<Vec<_>>(),
            )
        })
        .min_by_key(len)?;
    if len(&relative) <= OPERATOR_SUMMARY_LIMIT {
        return Some(relative);
    }

    let compact_paths: Vec<_> = layouts
        .iter()
        .zip(relative_paths)
        .map(|(folders, paths)| {
            folders
                .iter()
                .zip(paths)
                .map(|(folder, path)| {
                    let compact = shorten_path(folder, &path, false);
                    // Two folders can differ only in what was cut out of a
                    // long name, and each gets a question of its own. So every
                    // path that is not shown whole carries its code.
                    let shortened = compact != *path;
                    (compact, shortened)
                })
                .collect::<Vec<_>>()
        })
        .collect();
    // A final component is usually the name the operator recognizes. Only
    // shorten it if no layout fits with that name intact.
    for (drop_middle, shorten_leaf) in [(false, false), (true, false), (true, true)] {
        if shorten_leaf && !allow_shortened_leaf {
            break;
        }
        if let Some(summary) = layouts
            .iter()
            .zip(&compact_paths)
            .filter_map(|(folders, paths)| {
                fit_choices(prefix, suffix, folders, paths, drop_middle, shorten_leaf)
            })
            .min_by_key(len)
        {
            return Some(summary);
        }
    }
    None
}

const CODE_LEN: usize = " (path 000000)".len();

struct Choice {
    quoted: String,
    len: usize,
    needs_code: bool,
}

fn show_code(index: usize, folders: &[Folder<'_>], choices: &[&Choice]) -> bool {
    let folder = &folders[index];
    let choice = choices[index];
    folder.is_path
        && (choice.needs_code
            || folders.iter().zip(choices).any(|(other, shown)| {
                other.is_path
                    && other.full_path != folder.full_path
                    && shown.quoted == choice.quoted
            }))
}

fn render(prefix: &str, suffix: &str, folders: &[Folder<'_>], choices: &[Choice]) -> String {
    render_selected(prefix, suffix, folders, &choices.iter().collect::<Vec<_>>())
}

fn render_selected(
    prefix: &str,
    suffix: &str,
    folders: &[Folder<'_>],
    choices: &[&Choice],
) -> String {
    let mut text = prefix.to_owned();
    for (index, (folder, choice)) in folders.iter().zip(choices).enumerate() {
        text.push_str(folder.before);
        text.push_str(&choice.quoted);
        if show_code(index, folders, choices) {
            let digest = entorhinal_catalog::sha256_hex(folder.full_path);
            text.push_str(" (path ");
            text.push_str(&digest[..6]);
            text.push(')');
        }
        text.push_str(folder.after);
    }
    text.push_str(suffix);
    text
}

fn home_relative<'a>(path: &'a str, homes: &[PathBuf]) -> Cow<'a, str> {
    // Match on the filesystem spelling: an escape's backslash is not a Windows separator.
    for home in homes {
        if let Ok(rest) = Path::new(path).strip_prefix(home) {
            if rest.as_os_str().is_empty() {
                return "~".into();
            }
            return format!("~{}{}", std::path::MAIN_SEPARATOR, rest.display()).into();
        }
    }
    path.into()
}

fn fit_choices(
    prefix: &str,
    suffix: &str,
    folders: &[Folder<'_>],
    paths: &[(String, bool)],
    drop_middle: bool,
    shorten_leaf: bool,
) -> Option<String> {
    let choices: Vec<_> = folders
        .iter()
        .zip(paths)
        .map(|(folder, (path, already_shortened))| {
            let mut choices = Vec::new();
            if shorten_leaf {
                let shortened = shorten_path(folder, path, true);
                if shortened != *path {
                    choices.extend(path_choices(folder, &shortened, true, drop_middle));
                }
            }
            choices.extend(path_choices(folder, path, *already_shortened, drop_middle));
            choices
        })
        .collect();
    let fixed = prefix.chars().count()
        + suffix.chars().count()
        + folders
            .iter()
            .map(|f| f.before.chars().count() + f.after.chars().count())
            .sum::<usize>();
    let fits = |selected: &[&Choice]| {
        let paths_len = selected
            .iter()
            .enumerate()
            .map(|(index, choice)| {
                choice.len
                    + if show_code(index, folders, selected) {
                        CODE_LEN
                    } else {
                        0
                    }
            })
            .sum::<usize>();
        fixed + paths_len <= OPERATOR_SUMMARY_LIMIT
    };

    // Reserve room for every folder, then restore detail in display order.
    // Codes use the same budget as the quoted paths they distinguish.
    let mut selected: Vec<_> = choices
        .iter()
        .map(|paths| {
            paths
                .iter()
                .min_by_key(|choice| choice.len + if choice.needs_code { CODE_LEN } else { 0 })
                .expect("every folder has a display")
        })
        .collect();
    if !fits(&selected) {
        return None;
    }
    for (index, paths) in choices.iter().enumerate() {
        for choice in paths.iter().rev() {
            selected[index] = choice;
            if fits(&selected) {
                break;
            }
        }
    }
    Some(render_selected(prefix, suffix, folders, &selected))
}

fn windows_path(path: &str) -> bool {
    cfg!(windows)
        || path.starts_with(r"\\")
        || matches!(path.as_bytes(), [drive, b':', b'\\' | b'/', ..] if drive.is_ascii_alphabetic())
}

fn shorten_path(folder: &Folder<'_>, path: &str, shorten_leaf: bool) -> String {
    if !folder.is_path {
        return path.to_owned();
    }
    let windows = windows_path(folder.full_path);
    let is_separator = |c| c == '/' || (windows && c == '\\');
    let end = path.trim_end_matches(is_separator).len();
    let mut shortened = String::new();
    let mut start = 0;
    for (i, separator) in path.match_indices(is_separator).chain([(path.len(), "")]) {
        let component = &path[start..i];
        if component.chars().count() > 24 && (i < end || shorten_leaf) {
            // Work on raw graphemes, then escape for display. This keeps both
            // combining marks and the escapes produced by quoting intact.
            let kept = |graphemes: &mut dyn Iterator<Item = &str>| {
                let mut count = 0;
                graphemes
                    .take_while(|piece| {
                        count += piece.chars().count();
                        count <= 10
                    })
                    .map(str::len)
                    .sum::<usize>()
            };
            let front = kept(&mut component.graphemes(true));
            let back = kept(&mut component.graphemes(true).rev());
            shortened.push_str(&component[..front]);
            shortened.push('…');
            shortened.push_str(&component[component.len() - back..]);
        } else {
            shortened.push_str(component);
        }
        shortened.push_str(separator);
        start = i + separator.len();
    }
    shortened
}

fn path_choices(
    folder: &Folder<'_>,
    path: &str,
    shortened: bool,
    drop_middle: bool,
) -> Vec<Choice> {
    let full = folder.choice(path, shortened);
    if !folder.is_path || !drop_middle {
        return vec![full];
    }
    let mut choices = Vec::new();
    let windows = windows_path(folder.full_path);
    let is_separator = |c| c == '/' || (windows && c == '\\');
    let trimmed = path.trim_end_matches(is_separator);
    let first = trimmed.trim_start_matches(is_separator);
    let mut rest = first;
    if windows && trimmed.len() - first.len() >= 2 {
        // A UNC share or a device prefix is the anchor, like a drive letter.
        let mut components = first.split(is_separator).filter(|c| !c.is_empty());
        let keep = match (components.next(), components.next()) {
            (Some("?"), Some(kind)) if kind.eq_ignore_ascii_case("UNC") => 4,
            _ => 2,
        };
        for _ in 1..keep {
            rest = rest
                .find(is_separator)
                .map_or("", |i| rest[i..].trim_start_matches(is_separator));
        }
    }
    if let Some(first_separator) = rest.find(is_separator) {
        let head_end = trimmed.len() - rest.len() + first_separator;
        let head = &trimmed[..head_end];
        let tail = &trimmed[head_end..];
        for (i, _) in tail.match_indices(is_separator).rev() {
            if tail[..i].trim_start_matches(is_separator).is_empty() {
                break;
            }
            if tail[i + 1..].starts_with(is_separator) {
                continue;
            }
            // Cut only between raw path components, then measure the escaped candidate.
            // Cutting the rendered path could split a Unicode escape.
            let candidate = folder.choice(&format!("{head}{}…{}", &tail[..1], &tail[i..]), true);
            if candidate.len + CODE_LEN > OPERATOR_SUMMARY_LIMIT {
                break;
            }
            choices.push(candidate);
        }
    }
    choices.push(full);
    choices
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prompt_text_folder_escapes_invisible_characters() {
        let layouts = [vec![Folder::new(
            "",
            "/repo/team\u{2028}\u{2029}\u{202e}\n",
            "",
        )]];
        assert_eq!(
            fit_with_home("Approve ", "?", &layouts, || panic!("the full prompt fits")),
            Some(r#"Approve "/repo/team\u{2028}\u{2029}\u{202e}\u{a}"?"#.into())
        );
        let plain = [vec![Folder::new("", "/repo/team", "")]];
        assert_eq!(
            fit_with_home("Approve ", "?", &plain, Vec::new),
            Some(r#"Approve "/repo/team"?"#.into())
        );
    }

    #[test]
    fn prompt_text_folder_shortens_on_component_boundaries_with_escaped_lengths() {
        let home = PathBuf::from(if cfg!(windows) {
            r"C:\Users\someone"
        } else {
            "/home/someone"
        });
        let component = "repo\u{2028}\u{2029}\u{202e}\n";
        let path = home.join("Projects").join("d".repeat(150)).join(component);
        let layouts = [vec![Folder::new("", path.to_str().unwrap(), "")]];
        let sep = std::path::MAIN_SEPARATOR;
        let code = if cfg!(windows) { "7fa395" } else { "67b2e0" };
        let shown =
            format!(r#""~{sep}…{sep}repo\u{{2028}}\u{{2029}}\u{{202e}}\u{{a}}" (path {code})"#);
        let prefix = "x".repeat(OPERATOR_SUMMARY_LIMIT - shown.chars().count());
        assert_eq!(
            fit_with_home(&prefix, "", &layouts, || vec![home]),
            Some(format!("{prefix}{shown}"))
        );
    }

    #[test]
    fn prompt_shortens_long_components_before_dropping_any() {
        let short = "abcdefghijklmnopqrstuvwx";
        let path = format!("/base/{short}/12345678\ne\u{301}long-middle-o\u{301}123456789/atlas");
        let layouts = [vec![Folder::new("", &path, "")]];
        let code = &entorhinal_catalog::sha256_hex(&path)[..6];
        let shown = format!(r#""/base/{short}/12345678\u{{a}}…123456789/atlas" (path {code})"#);
        let prefix = "x".repeat(OPERATOR_SUMMARY_LIMIT - shown.chars().count());
        assert_eq!(
            fit_with_home(&prefix, "", &layouts, Vec::new),
            Some(format!("{prefix}{shown}"))
        );
    }

    #[test]
    fn prompt_distinguishes_paths_with_the_same_shortened_components() {
        let east = format!("/base/abcdefghij-east-{}0123456789/atlas", "z".repeat(40));
        let west = format!("/base/abcdefghij-west-{}0123456789/atlas", "z".repeat(40));
        let layout = [vec![
            Folder::new("", &east, ""),
            Folder::new(" to ", &west, ""),
        ]];
        let shown = r#""/base/abcdefghij…0123456789/atlas" (path 3970f4) to "/base/abcdefghij…0123456789/atlas" (path 2b9001)"#;
        let prefix = "x".repeat(OPERATOR_SUMMARY_LIMIT - shown.chars().count());
        assert_eq!(
            fit_with_home(&prefix, "", &layout, Vec::new),
            Some(format!("{prefix}{shown}"))
        );
        // Each folder is usually asked about in a question of its own.
        let prefix = "x".repeat(140);
        let alone =
            |path: &str| fit_with_home(&prefix, "", &[vec![Folder::new("", path, "")]], Vec::new);
        assert!(alone(&east).unwrap().ends_with("(path 3970f4)"));
        assert!(alone(&west).unwrap().ends_with("(path 2b9001)"));
    }

    #[test]
    fn prompt_codes_two_paths_when_whole_components_are_dropped() {
        let east =
            "/base/team/east/department/section/group/channel/collection/workgroups/project/atlas";
        let west =
            "/base/team/west/department/section/group/channel/collection/workgroups/project/atlas";
        let layout = [vec![
            Folder::new("", east, ""),
            Folder::new(" to ", west, ""),
        ]];
        let shown = r#""/base/…/atlas" (path c22ef9) to "/base/…/atlas" (path 4b2675)"#;
        let prefix = "x".repeat(OPERATOR_SUMMARY_LIMIT - shown.chars().count());
        assert_eq!(
            fit_with_home(&prefix, "", &layout, Vec::new),
            Some(format!("{prefix}{shown}"))
        );
    }

    #[test]
    fn prompt_shortens_and_codes_the_leaf_only_as_a_last_resort() {
        let leaf = "x".repeat(40);
        let path = format!("/base/{}{leaf}", "team/".repeat(16));
        let layout = [vec![Folder::new("", &path, "")]];
        let shown = format!(r#""/base/…/{leaf}" (path 411d94)"#);
        let prefix = "x".repeat(OPERATOR_SUMMARY_LIMIT - shown.chars().count());
        assert_eq!(
            fit_with_home(&prefix, "", &layout, Vec::new),
            Some(format!("{prefix}{shown}"))
        );

        let path = format!("/base/{}", "x".repeat(180));
        let layout = [vec![Folder::new("", &path, "")]];
        let shown = r#""/base/xxxxxxxxxx…xxxxxxxxxx" (path 7384c2)"#;
        let prefix = "x".repeat(OPERATOR_SUMMARY_LIMIT - shown.chars().count());
        assert_eq!(
            fit_with_home(&prefix, "", &layout, Vec::new),
            Some(format!("{prefix}{shown}"))
        );
        let name = [vec![Folder::name("", &path, "")]];
        assert!(fit_with_home(&prefix, "", &name, Vec::new).is_none());
    }

    #[test]
    fn folder_presence_uses_home_only_if_needed_and_stops_before_elision() {
        let home = PathBuf::from(if cfg!(windows) {
            r"C:\Users\someone"
        } else {
            "/home/someone"
        });
        let path = home.join("Projects").join("repo");
        let path = path.to_str().unwrap();
        let layouts = [vec![Folder::new("", path, "")]];
        let full = quote_folder(path);
        let prefix = "x".repeat(OPERATOR_SUMMARY_LIMIT - full.chars().count());
        assert_eq!(
            fit_with_home(&prefix, "", &layouts, || panic!("the full prompt fits")),
            Some(format!("{prefix}{full}"))
        );

        let sep = std::path::MAIN_SEPARATOR;
        let relative = format!(r#""~{sep}Projects{sep}repo""#);
        let prefix = "x".repeat(OPERATOR_SUMMARY_LIMIT - relative.chars().count());
        assert_eq!(
            fit_with_home(&prefix, "", &layouts, || vec![home]),
            Some(format!("{prefix}{relative}"))
        );
    }
}
