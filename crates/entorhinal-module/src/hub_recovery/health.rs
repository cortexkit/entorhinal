use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
};

const UNNAMED: &str = "another computer";
const GENERIC: &str = "Shared permissions are paused until your other computers have answered.";
const CHECKING: &str = "Shared permissions are paused while this computer checks its own records.";
const MOVE_PAUSED: &str = "Your computers are still bringing their shared permissions together.";

#[derive(Default)]
pub(crate) struct Health(Mutex<Snapshot>);

#[derive(Default)]
struct Snapshot {
    summary: Option<String>,
    move_hint: BTreeMap<String, (String, String)>,
}

impl Health {
    pub(crate) fn summary(&self) -> Option<String> {
        self.0.lock().unwrap().summary.clone()
    }

    pub(crate) fn move_refusal(&self, hub: &str) -> crate::HandlerError {
        let cached = self.0.lock().unwrap().move_hint.get(hub).cloned();
        let (message, computers) = cached.unwrap_or_else(|| move_hint(&[]));
        crate::HandlerError {
            code: "recovery_open".into(),
            message,
            detail: Some(
                serde_json::json!({"causes":[{"code":"recovery_open","group":"wait","values":{"computers":computers}}]}),
            ),
        }
    }

    pub(crate) fn replace(
        &self,
        own: &str,
        names: &BTreeMap<String, String>,
        by_hub: &BTreeMap<String, BTreeSet<String>>,
    ) {
        let all: BTreeSet<_> = by_hub.values().flatten().map(String::as_str).collect();
        let summary = if by_hub.is_empty() {
            None
        } else if all.len() == 1 && all.contains(own) {
            Some(CHECKING.into())
        } else {
            let others = display(names, all.into_iter().filter(|&id| id != own));
            Some(if others.is_empty() {
                GENERIC.into()
            } else {
                let named = join(&others);
                let verb = if others.len() == 1 { "has" } else { "have" };
                format!("Shared permissions are paused until {named} {verb} answered.")
            })
        };
        let move_hint = by_hub
            .iter()
            .map(|(hub, ids)| {
                let others = display(
                    names,
                    ids.iter().map(String::as_str).filter(|&id| id != own),
                );
                (hub.clone(), move_hint(&others))
            })
            .collect();
        *self.0.lock().unwrap() = Snapshot { summary, move_hint };
    }
}

fn display<'a>(
    names: &'a BTreeMap<String, String>,
    ids: impl Iterator<Item = &'a str>,
) -> Vec<&'a str> {
    ids.map(|id| {
        names
            .get(id)
            .map(String::as_str)
            .filter(|name| !name.is_empty())
            .unwrap_or(UNNAMED)
    })
    .collect()
}

fn join(names: &[&str]) -> String {
    match names {
        [] => String::new(),
        [one] => (*one).into(),
        [a, b] => format!("{a} and {b}"),
        [a, b, c] => format!("{a}, {b} and {c}"),
        [a, b, c, rest @ ..] => format!("{a}, {b}, {c} and {} more", rest.len()),
    }
}

fn move_hint(names: &[&str]) -> (String, String) {
    let (computers, answer) = match names {
        [] => ("your other computers".to_owned(), "they have"),
        [_] => (join(names), "it has"),
        _ => (join(names), "they have"),
    };
    (format!("{MOVE_PAUSED} Turn on {computers} and wait until {answer} answered, then choose the new main computer again."), computers)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovery_health_uses_computer_names_and_only_names_the_first_three() {
        let health = Health::default();
        let names = BTreeMap::from([
            ("01".into(), "Garden shed".into()),
            ("02".into(), "Attic".into()),
            ("04".into(), "Spare".into()),
            ("05".into(), "Kitchen".into()),
        ]);
        let set = |ids: &[&str]| {
            health.replace(
                "00",
                &names,
                &BTreeMap::from([("hub".into(), ids.iter().map(|id| (*id).into()).collect())]),
            )
        };
        for (ids, expected) in [
            (&[][..], "Shared permissions are paused until your other computers have answered."),
            (&["00"][..], "Shared permissions are paused while this computer checks its own records."),
            (&["01", "02"][..], "Shared permissions are paused until Garden shed and Attic have answered."),
            (&["03"][..], "Shared permissions are paused until another computer has answered."),
            (&["01", "02", "03", "04", "05"][..], "Shared permissions are paused until Garden shed, Attic, another computer and 2 more have answered."),
        ] {
            set(ids);
            assert_eq!(health.summary().as_deref(), Some(expected));
        }
        assert_eq!(health.move_refusal("other hub").message, "Your computers are still bringing their shared permissions together. Turn on your other computers and wait until they have answered, then choose the new main computer again.");
        health.replace("00", &names, &BTreeMap::new());
        assert!(health.summary().is_none());
    }
}
