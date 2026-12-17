use entorhinal_catalog::{archive, publish, sha256_hex, Kind};
use serde_json::{json, Value};
use std::{fs, path::Path};

fn collect(dir: &Path, root: &Path, members: &mut Vec<(String, Vec<u8>)>) {
    for entry in fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        if entry.file_type().unwrap().is_dir() {
            collect(&path, root, members);
        } else if path != root.join("expected.json") {
            // Archive member paths always use `/`, whatever the OS separator.
            let member = path
                .strip_prefix(root)
                .unwrap()
                .components()
                .map(|part| part.as_os_str().to_str().unwrap())
                .collect::<Vec<_>>()
                .join("/");
            members.push((member, fs::read(&path).unwrap()));
        }
    }
}

#[test]
fn agent_plugins_amendment_vectors() {
    let suite =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/vectors/ck-catalog-v1/agent-plugins-v1");
    let checksums = fs::read(suite.join("SHA256SUMS")).unwrap();
    assert_eq!(
        sha256_hex(&checksums),
        "f7e0132d4350eba15485421f8e32a5077c9080a3a57653fd8064a565a1423190"
    );
    for line in std::str::from_utf8(&checksums).unwrap().lines() {
        let (sha256, path) = line.split_once("  ").unwrap();
        assert_eq!(
            sha256_hex(fs::read(suite.join(path)).unwrap()),
            sha256,
            "{path}"
        );
    }
    let (mut accepted, mut refused) = (0, 0);
    for entry in fs::read_dir(suite).unwrap() {
        let entry = entry.unwrap();
        if !entry.file_type().unwrap().is_dir() {
            continue;
        }
        let path = entry.path();
        let expected: Value =
            serde_json::from_slice(&fs::read(path.join("expected.json")).unwrap()).unwrap();
        let ck: Value = serde_json::from_slice(&fs::read(path.join("ck.json")).unwrap()).unwrap();
        let (scope, _) = ck["name"].as_str().unwrap().split_once('/').unwrap();
        let mut files = Vec::new();
        collect(&path, &path, &mut files);
        files.sort_by(|(a, _), (b, _)| (a != "ck.json", a).cmp(&(b != "ck.json", b)));
        let members: Vec<_> = files
            .iter()
            .map(|(path, bytes)| archive::Member::regular(path, bytes))
            .collect();
        let archive = archive::write(&members).unwrap();
        let result = publish::check_for_publisher(&archive, scope);
        let actual = match result {
            Ok((checked, ability)) => {
                accepted += 1;
                assert!(ability.is_none());
                assert_eq!(checked.manifest.kind, Kind::Plugin);
                if checked
                    .manifest
                    .files
                    .iter()
                    .any(|file| file.path == "mcp.json")
                {
                    json!({"ok":true,"browse_entry_plugin":{"tools":"from_server"}})
                } else {
                    json!({"ok":true})
                }
            }
            Err(publish::PublisherRefusal::Plugin(error)) => {
                refused += 1;
                let mut detail = serde_json::to_value(error).unwrap();
                let code = detail.as_object_mut().unwrap().remove("code").unwrap();
                json!({"ok":false,"status":422,"error":{"code":code,"detail":detail}})
            }
            Err(other) => panic!("{}: unexpected refusal {other:?}", path.display()),
        };
        assert_eq!(actual, expected, "{}", path.display());
    }
    assert_eq!((accepted, refused), (8, 102));
}

const PLUGIN: &[u8] = br#"{
    "$schema":"https://agent-plugins.org/schemas/1.1.0/plugin.schema.json","name":"notes",
    "extensions":{"org.example.notes":{"weight":0.125,"capacity":1e400}}
}"#;
const MCP: &[u8] = br#"{
    "$schema":"https://agent-plugins.org/schemas/1.1.0/mcp.schema.json",
    "mcpServers":{"test/server~1":{
        "type":"streamable-http","url":"https://notes.example.invalid/mcp",
        "extensions":{"io.cortexkit":{"auth":{"method":"none"}},"org.example.notes":{"weight":2.5e-2}}
    }}
}"#;
const GUIDE: &str = "skills/notes/SKILL.md";

fn check_package(
    files: &[(&str, &[u8])],
) -> Result<publish::CheckedArchive, entorhinal_catalog::Refusal> {
    let mut manifest = json!({
        "schema":"ck-package/v1","name":"@example/plugin-notes","kind":"plugin","version":"1.0.0",
        "title":"Notes","summary":"Review notes","license":"MIT","source":"https://example.invalid/",
        "requires":{"capabilities":[],"packages":{}},"body":{"skills":[],"flows":[]},
        "files": files.iter().map(|(path,bytes)| json!({"path":path,"sha256":sha256_hex(bytes),"bytes":bytes.len()})).collect::<Vec<_>>(),
    });
    if files.iter().any(|(path, _)| *path == "mcp.json") {
        manifest["body"]["capability"] = json!({"tag":"plugin:example.notes/v1","guide":GUIDE});
    }
    let ck = manifest.to_string();
    let mut members = vec![archive::Member::regular("ck.json", ck.as_bytes())];
    members.extend(
        files
            .iter()
            .map(|(path, bytes)| archive::Member::regular(path, bytes)),
    );
    publish::check(&archive::write(&members).unwrap(), "@example")
}

fn assert_document_refusal(files: &[(&str, &[u8])], document: &str, field: &str, reason: &str) {
    let error = check_package(files)
        .err()
        .expect("plugin archive must be refused");
    assert_eq!(
        serde_json::to_value(error).unwrap(),
        json!({"code":"manifest_invalid","document":document,"field":field,"reason":reason})
    );
}

#[test]
fn agent_plugins_accepts_opaque_large_numbers_and_escapes_server_pointers() {
    let guide = b"---\nname: notes\n---\nRead notes.\n";
    assert!(check_package(&[("plugin.json", PLUGIN), ("mcp.json", MCP), (GUIDE, guide)]).is_ok());
    let mcp = std::str::from_utf8(MCP)
        .unwrap()
        .replace("https://notes", "http://notes");
    assert_document_refusal(
        &[
            ("plugin.json", PLUGIN),
            ("mcp.json", mcp.as_bytes()),
            (GUIDE, guide),
        ],
        "mcp.json",
        "/mcpServers/test~1server~01/url",
        "url_invalid",
    );
}

fn mcp_with_tools(tools: &str) -> String {
    std::str::from_utf8(MCP).unwrap().replace(
        r#""io.cortexkit":{"auth":{"method":"none"}}"#,
        &format!(r#""io.cortexkit":{{"auth":{{"method":"none"}},"tools":{tools}}}"#),
    )
}

#[test]
fn agent_plugins_fixed_args_report_nested_overflow_at_the_escaped_value_path() {
    let guide = b"---\nname: notes\n---\nRead notes.\n";
    let mcp = mcp_with_tools(
        r#"{"send":{"args_fixed":{"a":0.0,"b":["quoted 1e400 with \" and \\ escapes",{"a/b~c":1.25e2}]}}}"#,
    )
    .replace("test/server", r"test\u002fserver")
    .replace("2.5e-2", "1e499");
    assert!(check_package(&[
        ("plugin.json", PLUGIN),
        ("mcp.json", mcp.as_bytes()),
        (GUIDE, guide)
    ])
    .is_ok());

    let invalid = mcp.replace("1.25e2", "-1e400");
    assert_document_refusal(
        &[
            ("plugin.json", PLUGIN),
            ("mcp.json", invalid.as_bytes()),
            (GUIDE, guide),
        ],
        "mcp.json",
        "/mcpServers/test~1server~01/extensions/io.cortexkit/tools/send/args_fixed/b",
        "value_unknown",
    );
}

#[test]
fn agent_plugins_fixed_args_size_is_canonical_utf8_length() {
    let guide = b"---\nname: notes\n---\nRead notes.\n";
    // The JCS form [125,"…"] adds 8 bytes to the string's 1016 UTF-8 bytes.
    let payload = "é".repeat(508);
    let mcp = mcp_with_tools(&format!(
        r#"{{"send":{{"args_fixed":{{"options":[1.25e2,"{payload}"]}}}}}}"#
    ));
    assert!(check_package(&[
        ("plugin.json", PLUGIN),
        ("mcp.json", mcp.as_bytes()),
        (GUIDE, guide)
    ])
    .is_ok());

    let invalid = mcp.replace(&payload, &format!("{payload}x"));
    assert_document_refusal(
        &[
            ("plugin.json", PLUGIN),
            ("mcp.json", invalid.as_bytes()),
            (GUIDE, guide),
        ],
        "mcp.json",
        "/mcpServers/test~1server~01/extensions/io.cortexkit/tools/send/args_fixed/options",
        "length_out_of_range",
    );
}

#[test]
fn agent_plugins_front_matter_checks_nested_yaml_without_requiring_json_keys() {
    let guide = b"---\nname: notes\nextra: {[a, b]: 1}\n---\nRead notes.\n";
    assert!(check_package(&[("plugin.json", PLUGIN), (GUIDE, guide)]).is_ok());
    let guide = b"---\nname: notes\nextra: {a: 1, a: 2}\n---\nRead notes.\n";
    assert_document_refusal(
        &[("plugin.json", PLUGIN), (GUIDE, guide)],
        GUIDE,
        "",
        "front_matter_invalid",
    );
}

#[test]
fn agent_plugins_front_matter_accepts_core_yaml_tags() {
    let guide = b"---\nname: !!str 123\n---\nRead notes.\n";
    assert!(check_package(&[("plugin.json", PLUGIN), ("skills/123/SKILL.md", guide)]).is_ok());
}
