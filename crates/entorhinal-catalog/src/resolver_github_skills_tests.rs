use super::*;
use crate::record::parse_manifest;
use serde_json::json;

const SKILL: &str = "github:example-org/demo-skills#folder-check";

fn pin(commit: &str, hash: &str) -> GithubSkillPin {
    GithubSkillPin {
        commit: commit.repeat(40),
        content_sha256: hash.repeat(64),
    }
}

fn persona(name: &str, pin: &GithubSkillPin) -> Manifest {
    let m = json!({
        "schema": "ck-package/v1",
        "name": name,
        "version": "1.0.0",
        "kind": "persona",
        "summary": "Test persona",
        "license": "MIT",
        "source": "https://example.invalid/persona",
        "requires": {"capabilities": [], "packages": {}},
        "files": [{"path": "PROMPT.md", "sha256": "0".repeat(64), "bytes": 1}],
        "body": {
            "prompt": "PROMPT.md", "capabilities": [], "flows": [],
            "skills": [{
                "skill": SKILL, "commit": pin.commit, "content_sha256": pin.content_sha256,
                "need": "mandatory"
            }]
        }
    });
    parse_manifest(m.to_string().as_bytes()).unwrap()
}

#[test]
fn github_leaf_uses_persona_reference_when_unpinned() {
    let reference = pin("a", "1");
    let persona = persona("@example-org/persona-alpha", &reference);
    let leaves = resolve_github_skills([&persona], &BTreeMap::new()).unwrap();
    assert_eq!(
        leaves,
        BTreeMap::from([(
            SKILL.to_owned(),
            ResolvedGithubSkill {
                pin: reference,
                declared_by: BTreeSet::from([persona.name]),
            },
        )])
    );
}

#[test]
fn github_leaf_keeps_existing_commit_and_hash() {
    let persona = persona("@example-org/persona-alpha", &pin("a", "1"));
    let held = pin("b", "2");
    let existing = BTreeMap::from([
        (SKILL.to_owned(), held.clone()),
        (
            "github:example-org/demo-skills#unused".to_owned(),
            pin("c", "3"),
        ),
    ]);
    let leaves = resolve_github_skills([&persona], &existing).unwrap();
    assert_eq!(leaves.len(), 1);
    assert_eq!(leaves[SKILL].pin, held);
    assert_eq!(leaves[SKILL].declared_by, BTreeSet::from([persona.name]));
}

#[test]
fn github_leaf_is_shared_and_first_package_name_wins() {
    let first = pin("a", "1");
    let alpha = persona("@example-org/persona-alpha", &first);
    let beta = persona("@example-org/persona-beta", &pin("b", "2"));
    let pins = BTreeMap::new();
    let leaves = resolve_github_skills([&beta, &alpha], &pins).unwrap();
    assert_eq!(
        leaves,
        resolve_github_skills([&alpha, &beta], &pins).unwrap()
    );
    assert_eq!(leaves.len(), 1);
    assert_eq!(leaves[SKILL].pin, first);
    assert_eq!(
        leaves[SKILL].declared_by,
        BTreeSet::from([alpha.name, beta.name])
    );
}

#[test]
fn github_leaf_uses_plugin_object_but_skips_catalog_skill() {
    let reference = pin("a", "1");
    let m = json!({
        "schema": "ck-package/v1",
        "name": "@example-org/plugin-alpha",
        "version": "1.0.0",
        "kind": "plugin",
        "summary": "Test plugin",
        "license": "MIT",
        "source": "https://example.invalid/plugin",
        "requires": {"capabilities": [], "packages": {"@example-org/catalog-skill": "*"}},
        "files": [],
        "body": {
            "flows": [],
            "skills": ["@example-org/catalog-skill", {
                "skill": SKILL, "commit": reference.commit, "content_sha256": reference.content_sha256
            }]
        }
    });
    let plugin = parse_manifest(m.to_string().as_bytes()).unwrap();
    let leaves = resolve_github_skills([&plugin], &BTreeMap::new()).unwrap();
    assert_eq!(leaves.len(), 1);
    assert_eq!(leaves[SKILL].pin, reference);
    assert_eq!(leaves[SKILL].declared_by, BTreeSet::from([plugin.name]));
}
