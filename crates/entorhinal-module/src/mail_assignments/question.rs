use std::cmp::Reverse;

use entorhinal_core::{
    mail_assignments::ChangeKind,
    prompt_text::{escape_untrusted, escape_verbatim_label},
};

use super::commit::SUMMARY_LIMIT;

pub(super) struct Question {
    pub kind: ChangeKind,
    pub agent: String,
    pub address: String,
    pub computer: String,
    pub phone: String,
    pub starts_limit: bool,
}

impl Question {
    pub(super) fn fit(
        kind: ChangeKind,
        agent: &str,
        address: &str,
        computer: &str,
        phone: &str,
        starts_limit: bool,
    ) -> Self {
        let address = match kind {
            ChangeKind::Assign | ChangeKind::Move | ChangeKind::Edit => address,
            ChangeKind::Unassign | ChangeKind::LiftLimit => "",
        };
        let mut values = [
            Field::new(agent, escape_untrusted),
            Field::new(address, escape_untrusted),
            Field::new(computer, escape_verbatim_label),
            Field::new(phone, escape_verbatim_label),
        ];
        loop {
            let [agent, address, computer, phone] = values.each_ref().map(Field::render);
            let question = Self {
                kind,
                agent,
                address,
                computer,
                phone,
                starts_limit,
            };
            if question.render().chars().count() <= SUMMARY_LIMIT {
                return question;
            }
            // Count what the person will see, including escapes. Ties follow
            // field order so the same question always keeps the same letters.
            let displayed = [
                &question.agent,
                &question.address,
                &question.computer,
                &question.phone,
            ];
            let index = (0..values.len())
                .filter(|&i| values[i].keep > 1)
                .max_by_key(|&i| (displayed[i].chars().count(), Reverse(i)))
                .expect("the fixed words of a mail question fit");
            values[index].cut();
        }
    }

    pub(super) fn render(&self) -> String {
        let Self {
            kind,
            agent,
            address,
            computer,
            phone,
            starts_limit,
        } = self;
        let limit = if *starts_limit {
            " This limits wider mail access on all computers"
        } else {
            ""
        };
        let text = match kind {
            ChangeKind::Assign => format!("Let Fonso {agent} read mail from {address}?{limit}"),
            ChangeKind::Move => format!("Give {address} to Fonso {agent} instead?{limit}"),
            ChangeKind::Edit => format!("Change which messages from {address} Fonso {agent} can read?"),
            ChangeKind::Unassign => format!("Remove a mail assignment from Fonso {agent}?"),
            ChangeKind::LiftLimit => format!("Lift the mail limit for Fonso {agent} in Gmail and Apple Mail on all computers where permitted?"),
        };
        format!(
            "{text}{}",
            crate::paired_app::paired_suffix(computer, phone)
        )
    }
}

struct Field {
    scalars: Vec<String>,
    keep: usize,
}

impl Field {
    fn new(raw: &str, escape: fn(&str) -> String) -> Self {
        let scalars: Vec<_> = raw
            .chars()
            .map(|char| escape(char.encode_utf8(&mut [0; 4])))
            .collect();
        let keep = scalars.len();
        Self { scalars, keep }
    }

    fn cut(&mut self) {
        self.keep -= if self.keep == self.scalars.len() {
            2
        } else {
            1
        };
    }

    fn render(&self) -> String {
        if self.keep == self.scalars.len() {
            return self.scalars.concat();
        }
        let tail = self.keep / 2;
        let head = self.keep - tail;
        format!(
            "{}…{}",
            self.scalars[..head].concat(),
            self.scalars[self.scalars.len() - tail..].concat()
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn phone_question_cuts_only_the_longest_values_and_keeps_the_english_words() {
        let address = format!("{}@{}.example", "a".repeat(60), "b".repeat(31));
        assert_eq!(address.len(), 100);
        let phone = "P".repeat(16);
        let agent = "é".repeat(entorhinal_core::agent::limits::MAX_NAME_SCALARS);
        let computer = "C".repeat(17);
        let question = Question::fit(
            ChangeKind::Assign,
            &agent,
            &address,
            &computer,
            &phone,
            true,
        );
        assert_eq!(question.render().chars().count(), 200);
        assert_eq!(question.agent, agent);
        assert_eq!(question.computer, computer);
        assert_eq!(question.phone, phone);
        assert_eq!(question.address.matches('…').count(), 1);
        assert!(question.address.starts_with("aaaa") && question.address.ends_with(".example"));
        assert_eq!(question.render(), format!("Let Fonso {agent} read mail from {}? This limits wider mail access on all computers; on ‹{computer}›, asked from ‹{phone}›", question.address));
    }

    #[test]
    fn phone_question_fits_every_kind_with_long_labels_without_splitting_an_escape() {
        let name = "Fonso Name".repeat(10);
        let address = "address@domain.example".repeat(4);
        let computer = format!("start{}end", "‹".repeat(80));
        let phone = format!("start{}end", "›".repeat(80));
        for kind in [
            ChangeKind::Assign,
            ChangeKind::Move,
            ChangeKind::Edit,
            ChangeKind::Unassign,
            ChangeKind::LiftLimit,
        ] {
            let question = Question::fit(kind, &name, &address, &computer, &phone, true);
            assert!(question.render().chars().count() <= 200);
            for (label, escape) in [
                (&question.computer, r"\u{2039}"),
                (&question.phone, r"\u{203a}"),
            ] {
                assert!(
                    label.starts_with("start") && label.ends_with("end"),
                    "{label}"
                );
                assert_eq!(label.matches('…').count(), 1);
                let rest = label
                    .replace("start", "")
                    .replace("end", "")
                    .replace(escape, "");
                assert_eq!(rest, "…", "{label}");
            }
        }
    }
}
