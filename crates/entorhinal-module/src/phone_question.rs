//! Questions that a paired phone answers, also as phrases for the person's language.

use entorhinal_core::{agent::OPERATOR_SUMMARY_LIMIT, prompt_text::quote_untrusted};
use serde_json::{json, Map, Value};
use std::cmp::Reverse;

/// One question of `causes-entorhinal.json`. The sentence and the phrase are made
/// from the same names, cut alike, so that a translation shows the same letters as
/// the English text beside it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct PhoneQuestion {
    code: &'static str,
    /// The sentence, with each name's place as `{name}`.
    sentence: &'static str,
    names: Vec<(&'static str, String)>,
}

impl PhoneQuestion {
    pub(super) fn new(
        code: &'static str,
        sentence: &'static str,
        names: &[(&'static str, &str)],
    ) -> Self {
        let mut question = Self {
            code,
            sentence,
            names: names
                .iter()
                .map(|(name, value)| (*name, (*value).to_owned()))
                .collect(),
        };
        question.fit();
        question
    }

    /// Cut the longest name first, each in its middle, and never the sentence. The
    /// service refuses a longer question without showing it.
    fn fit(&mut self) {
        let mut excess = self
            .summary()
            .chars()
            .count()
            .saturating_sub(OPERATOR_SUMMARY_LIMIT);
        let mut fields: Vec<_> = self.names.iter_mut().map(|(_, value)| value).collect();
        // Count the escaped names as shown, not the lengths in the store.
        fields.sort_by_cached_key(|field| Reverse(quoted_len(field)));
        for field in fields {
            if excess == 0 {
                break;
            }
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
        }
    }

    pub(super) fn summary(&self) -> String {
        let mut text = String::new();
        let mut rest = self.sentence;
        // One pass over the sentence, so that braces in a name stay letters.
        while let Some((before, after)) = rest.split_once('{') {
            let (place, after) = after.split_once('}').expect("a closed place");
            let (_, value) = self
                .names
                .iter()
                .find(|(name, _)| *name == place)
                .expect("a place has its name");
            text.push_str(before);
            text.push_str(&quote_untrusted(value));
            rest = after;
        }
        text + rest
    }

    /// The phrase of `cortexkit-causes` with the names exactly as the summary has them.
    pub(super) fn words(&self) -> Value {
        let values: Map<_, _> = self
            .names
            .iter()
            .map(|(name, value)| {
                let quoted = quote_untrusted(value);
                ((*name).to_owned(), json!(quoted[1..quoted.len() - 1]))
            })
            .collect();
        json!({"module": crate::MODULE_ID, "code": self.code, "values": values})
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

/// Every question in both forms, held against the published list.
#[cfg(test)]
pub(super) fn assert_listed(question: &PhoneQuestion) {
    let list: Value =
        serde_json::from_str(include_str!("../../../causes-entorhinal.json")).unwrap();
    let words = question.words();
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
        .map(|value| value["name"].as_str().unwrap())
        .collect();
    listed.sort_unstable();
    let sent: Vec<_> = words["values"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(sent, listed, "{}", words["code"]);
    let mut text = question.sentence.to_owned();
    for (name, value) in words["values"].as_object().unwrap() {
        text = text.replace(
            &format!("{{{name}}}"),
            &format!("\"{}\"", value.as_str().unwrap()),
        );
    }
    assert_eq!(text, question.summary());
    assert!(question.summary().chars().count() <= OPERATOR_SUMMARY_LIMIT);
}

#[test]
fn phone_question_cuts_only_the_longest_name_when_needed() {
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
    let cut = words["values"]["name"].as_str().unwrap();
    assert!(cut.starts_with("Start") && cut.ends_with("End"));
    assert_eq!(cut.matches('…').count(), 1);
    assert_eq!(words["values"]["workspace"], workspace);
    assert_eq!(words["values"]["computer"], "Study");
    assert_eq!(question.summary().chars().count(), OPERATOR_SUMMARY_LIMIT);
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
        // The other phrases belong to the approval cards.
        .filter(|code| code.starts_with("ask_"))
        .collect();
    assert_eq!(codes, listed);
    crate::served_vectors::published_file("phone-questions-v1", "questions.json", records);
}
