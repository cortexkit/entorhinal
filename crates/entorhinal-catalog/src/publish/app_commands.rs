use crate::record::Manifest;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeSet;
use std::sync::LazyLock;

mod json;
#[cfg(test)]
mod tests;

const MAX_MANIFEST_BYTES: usize = 64 * 1024;
const COMMANDS: &str = "/reach/app_commands";
const ENTRY: &str = "/reach/app_commands/0";
const ROOT_KEYS: &[&str] = &[
    "format",
    "name",
    "version",
    "title",
    "operations",
    "reach",
    "platforms",
];
const COMMAND_KEYS: &[&str] = &["platform", "app", "command", "operation", "outside"];

#[derive(Deserialize)]
struct Registry<'a> {
    #[serde(borrow)]
    commands: Vec<Command<'a>>,
    #[serde(borrow)]
    reserved_names: Vec<&'a str>,
}

#[derive(Deserialize, Serialize, Debug)]
struct Command<'a> {
    platform: &'a str,
    app: &'a str,
    command: &'a str,
    outside: bool,
    label: &'a str,
}

static REGISTRY: LazyLock<Registry<'static>> = LazyLock::new(|| {
    serde_json::from_slice(include_bytes!(
        "../../tests/vectors/app-commands-v1/registry.json"
    ))
    .expect("valid compiled app command registry")
});

#[derive(Serialize, Debug)]
struct Binding {
    #[serde(flatten)]
    registered: &'static Command<'static>,
    operation: String,
}

#[derive(Serialize, Debug)]
pub struct ReviewedAbility {
    app_commands: [Binding; 1],
}

#[derive(Serialize, Debug)]
#[serde(rename_all = "snake_case")]
enum Reason {
    TooLarge,
    ManifestNotJson,
    DuplicateMember,
    WrongType,
    MemberUnknown,
    MemberMissing,
    CountOutOfRange,
    ValueUnknown,
    ReachMixed,
    CommandNotActing,
    BuiltinName,
    NotUnique,
    PatternMismatch,
    CatalogMismatch,
}

#[derive(Serialize, Debug)]
pub struct AbilityRefusal {
    document: &'static str,
    field: String,
    reason: Reason,
}

fn invalid(field: impl Into<String>, reason: Reason) -> AbilityRefusal {
    AbilityRefusal {
        document: "ability.json",
        field: field.into(),
        reason,
    }
}

fn object<'a>(value: &'a Value, field: &str) -> Result<&'a Map<String, Value>, AbilityRefusal> {
    value
        .as_object()
        .ok_or_else(|| invalid(field, Reason::WrongType))
}

fn array<'a>(value: &'a Value, field: &str) -> Result<&'a [Value], AbilityRefusal> {
    value
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| invalid(field, Reason::WrongType))
}

fn member<'a>(
    object: &'a Map<String, Value>,
    key: &str,
    parent: &str,
) -> Result<&'a Value, AbilityRefusal> {
    object
        .get(key)
        .ok_or_else(|| invalid(parent, Reason::MemberMissing))
}

fn text<'a>(value: &'a Value, field: &str) -> Result<&'a str, AbilityRefusal> {
    value
        .as_str()
        .ok_or_else(|| invalid(field, Reason::WrongType))
}

pub(super) fn review(
    bytes: &[u8],
    catalog: &Manifest,
) -> Result<Option<ReviewedAbility>, AbilityRefusal> {
    if bytes.len() > MAX_MANIFEST_BYTES {
        return Err(invalid("", Reason::TooLarge));
    }
    let value = json::parse(bytes)?;
    let root = object(&value, "")?;
    let Some(reach) = root.get("reach") else {
        return Ok(None);
    };
    let reach = object(reach, "/reach")?;
    let Some(commands) = reach.get("app_commands") else {
        return Ok(None);
    };

    // The publisher checks the declaration and its catalog metadata. The
    // installer still checks the full package and operation schemas.
    if root.keys().any(|key| !ROOT_KEYS.contains(&key.as_str())) {
        return Err(invalid("", Reason::MemberUnknown));
    }
    let name = text(member(root, "name", "")?, "/name")?;
    let version = text(member(root, "version", "")?, "/version")?;
    let operations = array(member(root, "operations", "")?, "/operations")?;
    let mut other_reach = false;
    for (key, field) in [
        ("apps", "/reach/apps"),
        ("sites", "/reach/sites"),
        ("stores", "/reach/stores"),
    ] {
        other_reach |= !array(member(reach, key, "/reach")?, field)?.is_empty();
    }
    let (registered, operation) = command(commands)?;
    if other_reach {
        return Err(invalid("/reach", Reason::ReachMixed));
    }

    let platforms_value = member(root, "platforms", "")?;
    let platforms = array(platforms_value, "/platforms")?;
    let mut unique = BTreeSet::new();
    for (index, platform) in platforms.iter().enumerate() {
        let field = format!("/platforms/{index}");
        let platform = text(platform, &field)?;
        if !matches!(platform, "macos" | "linux" | "windows") {
            return Err(invalid(field, Reason::ValueUnknown));
        }
        if !unique.insert(platform) {
            return Err(invalid(field, Reason::NotUnique));
        }
    }

    let [acting] = operations else {
        return Err(invalid("/operations", Reason::CountOutOfRange));
    };
    let acting = object(acting, "/operations/0")?;
    let op_name = text(
        member(acting, "name", "/operations/0")?,
        "/operations/0/name",
    )?;
    if !valid_operation_name(op_name) {
        return Err(invalid("/operations/0/name", Reason::PatternMismatch));
    }
    let acts = member(acting, "acts", "/operations/0")?
        .as_bool()
        .ok_or_else(|| invalid("/operations/0/acts", Reason::WrongType))?;
    if op_name != operation {
        return Err(invalid(
            "/reach/app_commands/0/operation",
            Reason::ValueUnknown,
        ));
    }
    if !acts {
        return Err(invalid("/operations/0/acts", Reason::CommandNotActing));
    }
    let [platform] = platforms else {
        return Err(invalid("/platforms", Reason::CountOutOfRange));
    };
    if platform.as_str() != Some(registered.platform) {
        return Err(invalid("/platforms/0", Reason::ValueUnknown));
    }
    if REGISTRY.reserved_names.contains(&name) {
        return Err(invalid("/name", Reason::BuiltinName));
    }

    check_joins(catalog, platforms_value, name, version)?;
    Ok(Some(ReviewedAbility {
        app_commands: [Binding {
            registered,
            operation: operation.to_owned(),
        }],
    }))
}

fn valid_operation_name(name: &str) -> bool {
    fn component(part: &str) -> bool {
        part.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
            && part
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    }
    name.len() <= 48
        && name.split_once('.').map_or_else(
            || component(name),
            |(first, second)| component(first) && component(second),
        )
}

fn command(value: &Value) -> Result<(&'static Command<'static>, &str), AbilityRefusal> {
    let [entry] = array(value, COMMANDS)? else {
        return Err(invalid(COMMANDS, Reason::CountOutOfRange));
    };
    let entry = object(entry, ENTRY)?;
    if entry
        .keys()
        .any(|key| !COMMAND_KEYS.contains(&key.as_str()))
    {
        return Err(invalid(ENTRY, Reason::MemberUnknown));
    }
    if COMMAND_KEYS.iter().any(|key| !entry.contains_key(*key)) {
        return Err(invalid(ENTRY, Reason::MemberMissing));
    }

    let platform = text(&entry["platform"], "/reach/app_commands/0/platform")?;
    let app = text(&entry["app"], "/reach/app_commands/0/app")?;
    let command = text(&entry["command"], "/reach/app_commands/0/command")?;
    let operation = text(&entry["operation"], "/reach/app_commands/0/operation")?;
    let outside = entry["outside"]
        .as_bool()
        .ok_or_else(|| invalid("/reach/app_commands/0/outside", Reason::WrongType))?;

    // Narrow the same set of candidates at each step so a declaration must
    // match one whole registry entry, not values drawn from different entries.
    let mut candidates: Vec<_> = REGISTRY.commands.iter().collect();
    for (field, value, select) in [
        (
            "/reach/app_commands/0/platform",
            platform,
            (|c: &'static Command<'static>| c.platform) as fn(_) -> _,
        ),
        ("/reach/app_commands/0/app", app, |c| c.app),
        ("/reach/app_commands/0/command", command, |c| c.command),
    ] {
        candidates.retain(|c| select(c) == value);
        if candidates.is_empty() {
            return Err(invalid(field, Reason::ValueUnknown));
        }
    }
    let registered = candidates
        .into_iter()
        .find(|c| c.outside == outside)
        .ok_or_else(|| invalid("/reach/app_commands/0/outside", Reason::ValueUnknown))?;
    Ok((registered, operation))
}

fn check_joins(
    catalog: &Manifest,
    platforms: &Value,
    name: &str,
    version: &str,
) -> Result<(), AbilityRefusal> {
    let ability = &catalog.body["ability"];
    if &ability["platforms"] != platforms {
        return Err(invalid("/platforms", Reason::CatalogMismatch));
    }
    for (key, count, field) in [
        ("acts", 1, "/body/ability/actions/acts"),
        ("reads", 0, "/body/ability/actions/reads"),
    ] {
        if ability["actions"][key].as_u64() != Some(count) {
            return Err(AbilityRefusal {
                document: "ck.json",
                field: field.into(),
                reason: Reason::CatalogMismatch,
            });
        }
    }
    if name != catalog.name {
        return Err(invalid("/name", Reason::CatalogMismatch));
    }
    if version != catalog.version {
        return Err(invalid("/version", Reason::CatalogMismatch));
    }
    Ok(())
}
