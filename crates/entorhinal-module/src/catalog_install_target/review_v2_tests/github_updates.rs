//! Update reviews that drop a dependency or move a GitHub skill to another
//! commit. Recorded in `test-vectors/catalog-review-v2/update-removed-and-github.json`.
use super::*;

const SOFTWARE_HEAD: &str = "@example/persona-software-head";
const BOARD_USAGE: (&str, &str, &str) = (
    "github:cortexkit/skills#board-usage",
    "0123456789abcdef0123456789abcdef01234567",
    "abcdefffabcdefffabcdefffabcdefffabcdefffabcdefffabcdefffabcdefff",
);
const RELEASE_NOTES: (&str, &str, &str) = (
    "github:cortexkit/skills#release-notes",
    "fedcba9876543210fedcba9876543210fedcba98",
    "1234567812345678123456781234567812345678123456781234567812345678",
);
const NEXT_COMMIT: &str = "89abcdef0123456789abcdef0123456789abcdef";
const NEXT_CONTENT: &str = "8765432187654321876543218765432187654321876543218765432187654321";

fn software_head(registry: &FakeRegistry, version: &str, skills: &[(&str, &str, &str)]) -> Value {
    agent_plugins::serve(
        registry,
        json!({
            "schema":"ck-package/v1","name":SOFTWARE_HEAD,"version":version,"kind":"persona",
            "summary":"Software Head with GitHub-pinned skills","license":"MIT",
            "source":"https://example.invalid/software-head",
            "requires":{"capabilities":[],"packages":{}},
            "body":{"prompt":"PROMPT.md","capabilities":[],"flows":[],
                "skills":skills.iter().map(|(skill, commit, hash)| json!({
                    "skill":skill,"need":"mandatory","commit":commit,"content_sha256":hash,
                })).collect::<Vec<_>>()},
        }),
        &[(
            "PROMPT.md",
            b"You are the Software Head: lead software delivery with pinned skills.\n",
        )],
    )
}

#[tokio::test]
async fn catalog_review_v2_update_removed_and_github_vectors() {
    let V2 { f, .. } = v2_fixture().await;
    let registry = &f.registry;
    let cto = persona_release(
        registry,
        CTO,
        "1.0.0",
        &[(BOARD_TIDY, "*"), (REMIND_AT, "*")],
        None,
    );
    list_section_versions(registry, CTO, std::slice::from_ref(&cto));
    let head = software_head(registry, "1.0.0", &[BOARD_USAGE, RELEASE_NOTES]);
    list_section_versions(registry, SOFTWARE_HEAD, std::slice::from_ref(&head));
    for name in [CTO, SOFTWARE_HEAD] {
        let review = result(app(&f, PREPARE, add(name)).await);
        assert_eq!(review["complete"], true, "{review}");
        assert_eq!(
            result(app(&f, APPLY, apply(&review, name)).await)["state"],
            "applied"
        );
    }
    let next = persona_release(registry, CTO, "1.1.0", &[(BOARD_TIDY, "*")], None);
    list_section_versions(registry, CTO, &[cto, next]);
    let next = software_head(registry, "1.1.0", &[BOARD_USAGE]);
    list_section_versions(registry, SOFTWARE_HEAD, &[head, next]);

    let mut records = Vec::new();
    let mut recorder = SectionRecorder {
        f: &f,
        route: bind(&f, 77, crate::tests::phone_stamp(None)).await,
        prefix: "phone-update",
        records: &mut records,
    };
    let row = |review: &Value, name: &str| {
        review["packages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["name"] == name)
            .unwrap()
            .clone()
    };

    let review = recorder
        .prepare("removes-package", section_change("update", CTO, "1.1.0"))
        .await;
    let removed = row(&review, REMIND_AT);
    assert_eq!(removed["status"], "removed");
    assert_eq!(removed["publisher"]["scope"], "@example");
    assert!(removed["publisher"]["fingerprint"].is_string());
    assert!(removed.get("source").is_none(), "{removed}");

    let review = recorder
        .prepare(
            "removes-github-skill",
            section_change("update", SOFTWARE_HEAD, "1.1.0"),
        )
        .await;
    let (name, commit, hash) = RELEASE_NOTES;
    assert_eq!(
        row(&review, name),
        json!({"name":name,"version":commit,"kind":"skill","status":"removed","parents":[],
            "summary":"","source":"github","content_sha256":hash})
    );
    assert_eq!(row(&review, BOARD_USAGE.0)["status"], "present");

    let (name, commit, hash) = BOARD_USAGE;
    let review = recorder
        .prepare(
            "moves-github-skill",
            json!({"change":{"update":{"name":name,"commit":NEXT_COMMIT,
                "content_sha256":NEXT_CONTENT}},"review":"v2"}),
        )
        .await;
    assert_eq!(
        review["update"]["rows"],
        json!([{"package":name,"from":{"version":commit,"content_sha256":hash},
            "to":{"version":NEXT_COMMIT,"content_sha256":NEXT_CONTENT}}])
    );
    publish("update-removed-and-github.json", records);
}
