use cortexkit_mail_source::{Address, Rule, RuleError, SubjectError, SubjectFilter};
use rusqlite::Row;
use serde::{Deserialize, Serialize};
use serde_json::json;

use super::refusal;
use crate::RegistryError;

macro_rules! wire_enum {
    ($name:ident { $($variant:ident => $wire:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        pub enum $name {
            $(#[serde(rename = $wire)] $variant),+
        }

        impl $name {
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $wire),+ }
            }
        }
    };
}

pub(super) use wire_enum;

pub(super) fn read_enum<T: serde::de::DeserializeOwned>(
    r: &Row<'_>,
    i: usize,
) -> rusqlite::Result<T> {
    T::deserialize(serde::de::value::BorrowedStrDeserializer::<
        serde::de::value::Error,
    >::new(r.get_ref(i)?.as_str()?))
    .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

wire_enum!(ChangeKind {
    Assign => "assign", Move => "move", Edit => "edit", Unassign => "unassign",
    LiftLimit => "lift_limit", EndAll => "end_all",
});

wire_enum!(RuleChange { None => "none", Narrower => "narrower", Wider => "wider" });

pub fn parse_address(address: &str, field: &str) -> Result<Address, RegistryError> {
    Address::parse(address).map_err(|error| {
        refusal(
            "not_an_address",
            error.to_string(),
            Some(json!({"field":field})),
        )
    })
}

pub fn parse_rule(rule_json: &str) -> Result<Rule, RegistryError> {
    Rule::from_json(rule_json).map_err(|error| {
        let (code, detail) = match error {
            RuleError::InvalidFrom(_) => ("not_an_address", json!({"field":"from"})),
            RuleError::InvalidSubject(SubjectError::TooLong) => {
                ("subject_too_long", json!({"field":"subject_contains"}))
            }
            RuleError::TooManyFrom => ("too_many", json!({"field":"from"})),
            _ => ("invalid_params", json!({"code":error.code()})),
        };
        refusal(code, error.to_string(), Some(detail))
    })
}

pub fn compare_rules(before: &Rule, after: &Rule) -> RuleChange {
    fn sender_subset(before: Option<&[Address]>, after: Option<&[Address]>) -> bool {
        before.is_none_or(|before| {
            after.is_some_and(|after| {
                after
                    .iter()
                    .all(|a| before.iter().any(|b| b.key() == a.key()))
            })
        })
    }

    fn subject_subset(before: Option<&SubjectFilter>, after: Option<&SubjectFilter>) -> bool {
        before.is_none_or(|before| after.is_some_and(|af| before.matches(Some(af.as_str()))))
    }

    let subset = |before: &Rule, after: &Rule| {
        sender_subset(before.from(), after.from())
            && subject_subset(before.subject_contains(), after.subject_contains())
    };
    if !subset(before, after) {
        RuleChange::Wider
    } else if subset(after, before) {
        RuleChange::None
    } else {
        RuleChange::Narrower
    }
}

pub fn needs_presence(
    kind: ChangeKind,
    rule_change: RuleChange,
    limits_wider_access_now: bool,
) -> bool {
    match kind {
        ChangeKind::Assign | ChangeKind::Move | ChangeKind::LiftLimit => true,
        ChangeKind::Edit => rule_change == RuleChange::Wider || limits_wider_access_now,
        // Ending assignments only removes access. A combined lift is checked separately.
        ChangeKind::Unassign | ChangeKind::EndAll => false,
    }
}

pub(super) fn canonical_rule(rule: &Rule) -> String {
    serde_json::to_string(rule).expect("validated mail rule serializes")
}
