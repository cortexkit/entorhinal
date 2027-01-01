use entorhinal_core::{agent::OPERATOR_SUMMARY_LIMIT, prompt_text::quote_untrusted};
use std::cmp::Reverse;

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Workspace,
    Project,
    ProjectInWorkspace,
    ProjectWithNewWorkspace,
}

pub(super) struct CreationPrompt {
    kind: Kind,
    name: String,
    workspace: Option<String>,
    computer: String,
}

impl CreationPrompt {
    pub(super) fn new(kind: Kind, name: &str, workspace: Option<&str>, computer: &str) -> Self {
        let mut prompt = Self {
            kind,
            name: name.into(),
            workspace: workspace.map(str::to_owned),
            computer: computer.into(),
        };
        let mut excess = prompt
            .summary()
            .chars()
            .count()
            .saturating_sub(OPERATOR_SUMMARY_LIMIT);
        if excess != 0 {
            let mut fields = vec![&mut prompt.name];
            fields.extend(prompt.workspace.iter_mut());
            fields.push(&mut prompt.computer);
            // Count the escaped names as shown, not the lengths in the store.
            fields.sort_by_cached_key(|field| Reverse(quoted_len(field)));
            for field in fields {
                let before = quoted_len(field);
                // Leave room for both ends even if one character needs an escape.
                let edge = field
                    .chars()
                    .next()
                    .into_iter()
                    .chain(field.chars().next_back())
                    .map(|ch| quoted_len(&ch.to_string()) - 2)
                    .max()
                    .unwrap_or(0);
                let limit = before.saturating_sub(excess).max(3 + 2 * edge);
                if limit < before {
                    *field = cut_name(field, limit);
                    excess = excess.saturating_sub(before - quoted_len(field));
                }
                if excess == 0 {
                    break;
                }
            }
        }
        prompt
    }

    pub(super) fn summary(&self) -> String {
        let name = quote_untrusted(&self.name);
        let computer = quote_untrusted(&self.computer);
        match self.kind {
            Kind::Workspace => format!("Create workspace {name} on {computer}?"),
            Kind::Project => format!("Create project {name} on {computer}?"),
            Kind::ProjectInWorkspace | Kind::ProjectWithNewWorkspace => {
                let workspace = quote_untrusted(
                    self.workspace
                        .as_deref()
                        .expect("placed project names its workspace"),
                );
                let new = if matches!(self.kind, Kind::ProjectWithNewWorkspace) {
                    "new "
                } else {
                    ""
                };
                format!("Create project {name} in the {new}workspace {workspace} on {computer}?")
            }
        }
    }
}

fn quoted_len(raw: &str) -> usize {
    quote_untrusted(raw).chars().count()
}

fn cut_name(raw: &str, limit: usize) -> String {
    // Budget both sides before quoting, so no escape is sliced in half.
    fn half(chars: impl Iterator<Item = char>, budget: usize) -> Vec<char> {
        let mut used = 0;
        chars
            .take_while(|ch| {
                used += quoted_len(&ch.to_string()) - 2;
                used <= budget
            })
            .collect()
    }
    let left = (limit - 3) / 2;
    let right = limit - 3 - left;
    half(raw.chars(), left)
        .into_iter()
        .chain(['…'])
        .chain(half(raw.chars().rev(), right).into_iter().rev())
        .collect()
}

#[test]
fn phone_creation_prompt_cuts_only_the_longest_name_when_needed() {
    let name = format!("Start{}End", "æ".repeat(72));
    let workspace = format!("Home{}Tail", "界".repeat(69));
    let prompt = CreationPrompt::new(
        Kind::ProjectWithNewWorkspace,
        &name,
        Some(&workspace),
        "Study",
    );
    assert_eq!(prompt.workspace.as_deref(), Some(workspace.as_str()));
    assert_eq!(prompt.computer, "Study");
    assert!(prompt.name.starts_with("Start"));
    assert!(prompt.name.ends_with("End"));
    assert_eq!(prompt.name.matches('…').count(), 1);
    assert_eq!(prompt.summary().chars().count(), OPERATOR_SUMMARY_LIMIT);
    assert_eq!(
        prompt.summary(),
        format!(
            "Create project \"{}\" in the new workspace \"{workspace}\" on \"Study\"?",
            prompt.name
        )
    );

    let uncut = CreationPrompt::new(Kind::Project, &name, None, "Study");
    assert_eq!(uncut.name, name);
    assert!(!uncut.summary().contains('…'));
}

#[test]
fn phone_creation_prompt_fits_even_when_names_need_escaping() {
    let name = "\"".repeat(80);
    let workspace = "\\".repeat(80);
    let prompt = CreationPrompt::new(Kind::ProjectInWorkspace, &name, Some(&workspace), "Study");
    assert!(prompt.summary().chars().count() <= OPERATOR_SUMMARY_LIMIT);
    assert_eq!(prompt.name.matches('…').count(), 1);
    assert!(prompt.name.starts_with('"') && prompt.name.ends_with('"'));
    let workspace = prompt.workspace.unwrap();
    assert_eq!(workspace.matches('…').count(), 1);
    assert!(workspace.starts_with('\\') && workspace.ends_with('\\'));
    assert_eq!(prompt.computer, "Study");
}
