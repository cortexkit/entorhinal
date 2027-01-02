//! Questions that a paired phone answers, also as phrases for the person's language.

use entorhinal_core::{agent::OPERATOR_SUMMARY_LIMIT, prompt_text::quote_untrusted, CrossingLink};
use serde_json::{json, Map, Value};

/// For questions that grow in another language: French needs up to 20 letters
/// more than English, and the phone shows no more than the service allows.
pub(super) const TRANSLATED_LIMIT: usize = OPERATOR_SUMMARY_LIMIT - 20;

/// One question of `causes-entorhinal.json`. The sentence and the phrase are made
/// from the same names, cut alike, so that a translation shows the same letters as
/// the English text beside it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct PhoneQuestion {
    code: &'static str,
    /// The sentence, with each name's place as `{name}`.
    sentence: String,
    names: Vec<(&'static str, String)>,
    more: Option<usize>,
}

impl PhoneQuestion {
    pub(super) fn new(
        code: &'static str,
        sentence: &'static str,
        names: &[(&'static str, &str)],
    ) -> Self {
        Self::within(OPERATOR_SUMMARY_LIMIT, code, sentence, names)
    }

    pub(super) fn within(
        limit: usize,
        code: &'static str,
        sentence: &'static str,
        names: &[(&'static str, &str)],
    ) -> Self {
        let mut question = Self {
            code,
            sentence: sentence.to_owned(),
            names: names
                .iter()
                .map(|(name, value)| (*name, (*value).to_owned()))
                .collect(),
            more: None,
        };
        question.fit(limit);
        question
    }

    pub(super) fn end_links(
        project: &str,
        destination: &str,
        computer: Option<&str>,
        links: &[CrossingLink],
    ) -> Self {
        let mut sentence = "Move project {name} into the workspace {workspace}".to_owned();
        let mut names = vec![("name", project.into()), ("workspace", destination.into())];
        if let Some(computer) = computer {
            sentence.push_str(" on {computer}");
            names.push(("computer", computer.into()));
        }
        sentence.push('?');
        for (link, (fonso, supervisor, workspace)) in links.iter().zip([
            ("fonso", "supervisor", "report_workspace"),
            ("fonso_2", "supervisor_2", "report_workspace_2"),
        ]) {
            use std::fmt::Write;
            write!(
                sentence,
                " {{{fonso}}} then reports to you, not to {{{supervisor}}}"
            )
            .unwrap();
            names.push((fonso, link.fonso.clone()));
            names.push((supervisor, link.supervisor.clone()));
            if let Some(name) = link
                .workspace
                .as_deref()
                .filter(|name| !name.trim().is_empty())
            {
                write!(sentence, " ({{{workspace}}})").unwrap();
                names.push((workspace, name.into()));
            }
            sentence.push('.');
        }
        let more = (links.len() > 2).then(|| links.len() - 2);
        if let Some(more) = more {
            sentence.push_str(if more == 1 {
                " So does one more Fonso."
            } else {
                " So do {more} more Fonsos."
            });
        }
        let mut question = Self {
            code: "ask_move_project_and_end_links",
            sentence,
            names,
            more,
        };
        // With several links the names need all the room there is.
        question.fit(if links.len() == 1 {
            TRANSLATED_LIMIT
        } else {
            OPERATOR_SUMMARY_LIMIT
        });
        question
    }

    /// Shorten the longest names to one common length, each in its middle, and
    /// never the sentence. The service refuses a longer question without showing it.
    fn fit(&mut self, limit: usize) {
        let whole: Vec<_> = self.names.iter().map(|(_, name)| name.clone()).collect();
        // Count the escaped names as shown, not the lengths in the store.
        let longest = whole.iter().map(|name| quoted_len(name)).max().unwrap_or(0);
        // First leave every name both of its ends, even if those letters need an
        // escape. Only if that isn't enough, cut further.
        for keep_ends in [true, false] {
            for length in (3..=longest).rev() {
                if self.summary().chars().count() <= limit {
                    return;
                }
                for ((_, name), whole) in self.names.iter_mut().zip(&whole) {
                    let least = if keep_ends { shortest(whole) } else { 3 };
                    let length = length.max(least);
                    *name = if length < quoted_len(whole) {
                        cut_name(whole, length)
                    } else {
                        whole.clone()
                    };
                }
            }
        }
    }

    pub(super) fn summary(&self) -> String {
        let mut text = String::new();
        let mut rest = self.sentence.as_str();
        // One pass over the sentence, so that braces in a name stay letters.
        while let Some((before, after)) = rest.split_once('{') {
            let (place, after) = after.split_once('}').expect("a closed place");
            text.push_str(before);
            if place == "more" {
                text.push_str(&self.more.expect("a count for more links").to_string());
            } else {
                let (_, value) = self
                    .names
                    .iter()
                    .find(|(name, _)| *name == place)
                    .expect("a place has its name");
                text.push_str(&quote_untrusted(value));
            }
            rest = after;
        }
        text + rest
    }

    /// The phrase of `cortexkit-causes` with the names exactly as the summary has them.
    pub(super) fn words(&self) -> Value {
        let mut values: Map<_, _> = self
            .names
            .iter()
            .map(|(name, value)| {
                let quoted = quote_untrusted(value);
                ((*name).to_owned(), json!(quoted[1..quoted.len() - 1]))
            })
            .collect();
        if let Some(more) = self.more {
            values.insert("more".into(), json!(more));
        }
        json!({"module": crate::MODULE_ID, "code": self.code, "values": values})
    }
}

fn quoted_len(raw: &str) -> usize {
    quote_untrusted(raw).chars().count()
}

/// The quoted length of a name of which only the first and last letter are left.
fn shortest(name: &str) -> usize {
    let edge = name
        .chars()
        .next()
        .into_iter()
        .chain(name.chars().next_back())
        .map(|ch| quoted_len(&ch.to_string()) - 2)
        .max()
        .unwrap_or(0);
    3 + 2 * edge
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

/// Every question in both forms, held against the published list.
#[cfg(test)]
pub(super) fn assert_listed(question: &PhoneQuestion) {
    let words = question.words();
    assert_words_listed(&words);
    let mut text = question.sentence.to_owned();
    for (name, value) in words["values"].as_object().unwrap() {
        let rendered = value
            .as_str()
            .map_or_else(|| value.to_string(), |name| format!("\"{name}\""));
        text = text.replace(&format!("{{{name}}}"), &rendered);
    }
    assert_eq!(text, question.summary());
    assert!(question.summary().chars().count() <= OPERATOR_SUMMARY_LIMIT);
}

#[cfg(test)]
pub(super) fn assert_words_listed(words: &Value) {
    let list: Value =
        serde_json::from_str(include_str!("../../../causes-entorhinal.json")).unwrap();
    let phrase = list["phrases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|phrase| phrase["code"] == words["code"])
        .unwrap_or_else(|| panic!("{} is not listed", words["code"]));
    let mut listed: Vec<_> = phrase["values"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|value| {
            let name = value["name"].as_str().unwrap();
            (value["optional"] != true || words["values"].get(name).is_some()).then_some(name)
        })
        .collect();
    listed.sort_unstable();
    let sent: Vec<_> = words["values"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(sent, listed, "{}", words["code"]);
}

#[test]
fn phone_question_shortens_long_names_evenly_when_needed() {
    let name = format!("Start{}End", "æ".repeat(72));
    let workspace = format!("Home{}Tail", "界".repeat(69));
    let sentence = "Create project {name} in the new workspace {workspace} on {computer}?";
    let ask = |name: &str, workspace: &str| {
        PhoneQuestion::new(
            "ask_create_project_and_workspace",
            sentence,
            &[
                ("name", name),
                ("workspace", workspace),
                ("computer", "Study"),
            ],
        )
    };
    let question = ask(&name, &workspace);
    let words = question.words();
    let cut = |key: &str| words["values"][key].as_str().unwrap();
    let (first, second) = (cut("name"), cut("workspace"));
    assert!(first.starts_with("Start") && first.ends_with("End"));
    assert!(second.starts_with("Home") && second.ends_with("Tail"));
    assert_eq!(first.chars().count(), second.chars().count());
    assert_eq!(first.matches('…').count(), 1);
    assert_eq!(words["values"]["computer"], "Study");
    // Both names get one letter less at a time, so one place can stay free.
    let length = question.summary().chars().count();
    assert!((OPERATOR_SUMMARY_LIMIT - 1..=OPERATOR_SUMMARY_LIMIT).contains(&length));
    assert_listed(&question);

    let short = ask(&name, "Home");
    assert!(!short.summary().contains('…'));
    assert_listed(&short);
}

#[test]
fn phone_question_fits_even_when_names_need_escaping_or_hold_braces() {
    for (name, workspace) in [
        ("\"".repeat(80), "\\".repeat(80)),
        ("{workspace}".into(), "{name}".into()),
    ] {
        let question = PhoneQuestion::new(
            "ask_create_project_in",
            "Create project {name} in the workspace {workspace} on {computer}?",
            &[
                ("name", &name),
                ("workspace", &workspace),
                ("computer", "Study"),
            ],
        );
        assert!(question.summary().chars().count() <= OPERATOR_SUMMARY_LIMIT);
        assert!(question.summary().ends_with(" on \"Study\"?"));
    }
}

#[test]
fn phone_questions_match_the_list_and_their_published_file() {
    let list: Value =
        serde_json::from_str(include_str!("../../../causes-entorhinal.json")).unwrap();
    let mut codes = Vec::new();
    let mut records = Vec::new();
    for (case, name, other, computer) in [
        ("plain", "Ada", "office@example.org", "Study"),
        (
            "cut",
            "A very long name that somebody gave to this on a quiet afternoon in the garden",
            "a-rather-long-address-that-still-belongs-to-somebody@department.example.org",
            "The computer in the little room under the roof",
        ),
    ] {
        let mut questions = crate::record_creation::sample_questions(name, other, computer);
        questions.extend(crate::mail_assignments::sample_questions(
            name, other, computer,
        ));
        for question in questions {
            assert_listed(&question);
            let words = question.words();
            if case == "plain" {
                codes.push(words["code"].as_str().unwrap().to_owned());
            }
            records.push(
                json!({"case": case, "summary": question.summary(), "words": words}).to_string(),
            );
        }
    }
    codes.sort_unstable();
    let listed: Vec<_> = list["phrases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|phrase| phrase["code"].as_str().unwrap().to_owned())
        // Move questions that end links have their own served recordings.
        .filter(|code| code.starts_with("ask_") && code != "ask_move_project_and_end_links")
        .collect();
    assert_eq!(codes, listed);
    crate::served_vectors::published_file("phone-questions-v1", "questions.json", records);
}
