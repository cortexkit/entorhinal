use super::*;

const TOKEN: &str = "cap/example.new@1";

fn edges(list: &[(&str, &str)]) -> BTreeMap<String, String> {
    list.iter()
        .map(|(name, range)| ((*name).into(), (*range).into()))
        .collect()
}

fn release<'a>(version: &'a str, requires: &'a BTreeMap<String, String>) -> Release<'a> {
    Release {
        version,
        requires: Some(requires),
    }
}

fn seed() -> BTreeMap<String, Vec<String>> {
    BTreeMap::from([("job".into(), vec![TOKEN.into()])])
}

#[test]
fn capability_holds_follow_both_directions_until_stable() {
    let none = edges(&[]);
    let old_util = edges(&[("util", "^1.0.0")]);
    let new_util = edges(&[("util", "^2.0.0")]);
    let old_job = edges(&[("util", "^1.0.0"), ("only-active", "^1.0.0")]);
    let old_follower = edges(&[("util", "^1.0.0"), ("leaf", "^1.0.0")]);
    let named = BTreeMap::from([
        ("job", release("2.0.0", &new_util)),
        ("util", release("2.0.0", &none)),
        ("follower", release("2.0.0", &new_util)),
        ("new-follower", release("1.0.0", &new_util)),
        ("compatible-follower", release("1.0.0", &old_util)),
        ("leaf", release("2.0.0", &none)),
    ]);
    let active = BTreeMap::from([
        ("job", release("1.0.0", &old_job)),
        ("util", release("1.0.0", &none)),
        ("follower", release("1.0.0", &old_follower)),
        ("only-active", release("1.0.0", &none)),
        ("removed", release("1.0.0", &none)),
        ("leaf", release("1.0.0", &none)),
    ]);
    let tokens = || vec![TOKEN.to_owned()];
    assert_eq!(
        find(&named, &active, &seed()).unwrap(),
        Holds {
            kept: ["job", "util", "follower", "only-active", "leaf"]
                .into_iter()
                .map(|name| (name.into(), tokens()))
                .collect(),
            omitted: BTreeMap::from([("new-follower".into(), tokens())]),
        }
    );
}

#[test]
fn capability_hold_uses_a_compatible_named_dependency_even_at_same_root_version() {
    let none = edges(&[]);
    let util = edges(&[("util", "^1.0.0")]);
    let named = BTreeMap::from([
        ("job", release("1.0.0", &util)),
        ("util", release("1.1.0", &none)),
    ]);
    let active = BTreeMap::from([
        ("job", release("1.0.0", &util)),
        ("util", release("1.0.0", &none)),
    ]);
    assert_eq!(
        find(&named, &active, &seed()).unwrap(),
        Holds {
            kept: seed(),
            omitted: BTreeMap::new()
        }
    );
}

#[test]
fn capability_hold_refuses_when_its_dependency_is_missing_or_does_not_fit() {
    let none = edges(&[]);
    let needs_util = edges(&[("util", "^1.0.0")]);
    let named = BTreeMap::from([("job", release("2.0.0", &none))]);
    let mut active = BTreeMap::from([("job", release("1.0.0", &needs_util))]);
    let expected = Err(Conflict {
        package: "job",
        dependency: Some("util".into()),
    });
    assert_eq!(find(&named, &active, &seed()), expected);
    active.insert("util", release("2.0.0", &none));
    assert_eq!(find(&named, &active, &seed()), expected);
}

#[test]
fn capability_hold_refuses_when_its_manifest_is_missing() {
    let none = edges(&[]);
    let named = BTreeMap::from([("job", release("2.0.0", &none))]);
    let active = BTreeMap::from([(
        "job",
        Release {
            version: "1.0.0",
            requires: None,
        },
    )]);
    assert_eq!(
        find(&named, &active, &seed()),
        Err(Conflict {
            package: "job",
            dependency: None
        })
    );
}
