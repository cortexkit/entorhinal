use std::borrow::Cow;
use std::path::{Path, PathBuf};

use super::quote_folder;
use crate::{agent::OPERATOR_SUMMARY_LIMIT, RegistryStore};

pub(super) struct Folder<'a> {
    before: &'static str,
    path: &'a str,
    after: &'static str,
    is_path: bool,
}

impl<'a> Folder<'a> {
    pub(super) fn new(before: &'static str, path: &'a str, after: &'static str) -> Self {
        Self {
            before,
            path,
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

    fn quote(&self, text: &str) -> String {
        if self.is_path {
            quote_folder(text)
        } else {
            crate::prompt_text::quote_verbatim(text)
        }
    }
}

pub(super) fn fit(prefix: &str, suffix: &str, layouts: &[Vec<Folder<'_>>]) -> Option<String> {
    fit_with_home(prefix, suffix, layouts, home_paths)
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
    let len = |text: &String| text.chars().count();
    let full = layouts
        .iter()
        .map(|folders| {
            render(
                prefix,
                suffix,
                folders,
                folders.iter().map(|f| f.quote(f.path)),
            )
        })
        .min_by_key(len)?;
    if len(&full) <= OPERATOR_SUMMARY_LIMIT {
        return Some(full);
    }

    let homes = lookup_home();
    let shortened: Vec<_> = layouts
        .iter()
        .map(|folders| {
            folders
                .iter()
                .map(|f| home_relative(f.path, &homes))
                .collect::<Vec<_>>()
        })
        .collect();
    let relative = layouts
        .iter()
        .zip(&shortened)
        .map(|(folders, paths)| {
            render(
                prefix,
                suffix,
                folders,
                folders.iter().zip(paths).map(|(f, path)| f.quote(path)),
            )
        })
        .min_by_key(len)?;
    if len(&relative) <= OPERATOR_SUMMARY_LIMIT {
        return Some(relative);
    }

    layouts
        .iter()
        .zip(&shortened)
        .filter_map(|(folders, paths)| elided_summary(prefix, suffix, folders, paths))
        .min_by_key(len)
}

fn render(
    prefix: &str,
    suffix: &str,
    folders: &[Folder<'_>],
    quoted_paths: impl Iterator<Item = String>,
) -> String {
    let mut text = prefix.to_owned();
    for (folder, path) in folders.iter().zip(quoted_paths) {
        text.push_str(folder.before);
        text.push_str(&path);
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

fn elided_summary(
    prefix: &str,
    suffix: &str,
    folders: &[Folder<'_>],
    paths: &[Cow<'_, str>],
) -> Option<String> {
    let choices: Vec<_> = folders
        .iter()
        .zip(paths)
        .map(|(f, path)| path_choices(f, path))
        .collect();
    let fixed = prefix.chars().count()
        + suffix.chars().count()
        + folders
            .iter()
            .map(|f| f.before.chars().count() + f.after.chars().count())
            .sum::<usize>();
    let minimum = fixed + choices.iter().map(|paths| paths[0].1).sum::<usize>();
    let mut spare = OPERATOR_SUMMARY_LIMIT.checked_sub(minimum)?;

    // Reserve room for every folder name first, then restore detail in display order.
    let paths = choices.into_iter().map(|paths| {
        let min = paths[0].1;
        let (quoted, len) = paths
            .into_iter()
            .rev()
            .find(|(_, len)| *len <= min + spare)
            .expect("the shortest choice fits");
        spare -= len - min;
        quoted
    });
    Some(render(prefix, suffix, folders, paths))
}

fn windows_path(path: &str) -> bool {
    cfg!(windows)
        || path.starts_with(r"\\")
        || matches!(path.as_bytes(), [drive, b':', b'\\' | b'/', ..] if drive.is_ascii_alphabetic())
}

fn path_choices(folder: &Folder<'_>, path: &str) -> Vec<(String, usize)> {
    let full = folder.quote(path);
    let full_len = full.chars().count();
    let mut choices = Vec::new();
    let windows = windows_path(folder.path);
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
            let candidate = folder.quote(&format!("{head}{}…{}", &tail[..1], &tail[i..]));
            let len = candidate.chars().count();
            if len >= full_len || len > OPERATOR_SUMMARY_LIMIT {
                break;
            }
            choices.push((candidate, len));
        }
    }
    choices.push((full, full_len));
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
        let shown = format!(r#""~{sep}…{sep}repo\u{{2028}}\u{{2029}}\u{{202e}}\u{{a}}""#);
        let prefix = "x".repeat(OPERATOR_SUMMARY_LIMIT - shown.chars().count());
        assert_eq!(
            fit_with_home(&prefix, "", &layouts, || vec![home]),
            Some(format!("{prefix}{shown}"))
        );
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
