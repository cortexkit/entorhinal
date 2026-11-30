use super::*;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::path::Path;

fn samples_dir() -> &'static Path {
    Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/mc-memory-pack-preview-v1"
    ))
}

struct Sample {
    name: String,
    params: Value,
    response: Value,
    sdk_refusal: bool,
}

#[async_trait]
impl PreviewTransport for Sample {
    async fn call(&self, body: Vec<u8>) -> Result<Vec<u8>, TransportError> {
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"method": "memory.pack_change_preview", "params": self.params}),
            "{}: the request has different params or extra envelope keys",
            self.name
        );
        if let Some(error) = self.response.get("error").filter(|_| self.sdk_refusal) {
            let body: subc_protocol::ErrorBody = serde_json::from_value(error.clone()).unwrap();
            assert_eq!(serde_json::to_value(&body).unwrap(), *error);
            Err(service_call_error(subc_client_rs::CallError::Module(body)))
        } else {
            Ok(serde_json::to_vec(&self.response).unwrap())
        }
    }
}

#[tokio::test]
async fn project_pack_preview_magic_context_v1_samples_round_trip() {
    // Pin the list and README from crates/mc-module/testdata/memory-pack-preview-v1
    // at commit d4567d1a22 in the Magic Context repository.
    let sums = std::fs::read(samples_dir().join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&sums)),
        "ff5d70dcb039e1822a50cd4b0889413963e5df0fc2540cee6f7595eacb13a78f"
    );
    let readme = std::fs::read(samples_dir().join("README.md")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&readme)),
        "ca445ab3b1ec5b384d476af35af53c849a3ac769b2893bcd1dd70908fa950402"
    );
    let mut files = BTreeSet::from(["README.md", "SHA256SUMS"]);
    let sums = std::str::from_utf8(&sums).unwrap();
    for line in sums.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        assert!(name.ends_with(".json") && files.insert(name));
        let bytes = std::fs::read(samples_dir().join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&bytes)), digest, "{name}");
        let sample: Value = serde_json::from_slice(&bytes).unwrap();
        let sample = Sample {
            name: name.into(),
            params: sample["request"].clone(),
            response: sample["response"].clone(),
            sdk_refusal: true,
        };
        assert_decoded_sample(&sample).await;
    }
    let copied = std::fs::read_dir(samples_dir())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect::<BTreeSet<_>>();
    assert_eq!(files.len(), 22);
    assert_eq!(copied, files.into_iter().map(str::to_owned).collect());
}

#[tokio::test]
async fn project_pack_preview_error_in_success_body_is_not_a_module_refusal() {
    let sample = Sample {
        name: "success body without result".into(),
        params: json!({"schema":1,"project_id":"pj-sample","manifests":[]}),
        response: json!({"error":{"code":"manifest_unreadable","message":"unreadable"}}),
        sdk_refusal: false,
    };
    assert!(matches!(
        call(&sample, sample.params.clone()).await,
        Err(PreviewError::InvalidReply)
    ));
}

async fn assert_decoded_sample(sample: &Sample) {
    let name = &sample.name;
    match call(sample, sample.params.clone()).await {
        Ok(reply) => assert_eq!(
            serde_json::to_value(reply).unwrap(),
            sample.response,
            "{name}"
        ),
        Err(PreviewError::Transport(TransportError::Refusal {
            code,
            detail,
            message,
        })) => {
            assert_eq!(
                json!({"code":code,"detail":detail,"message":message}),
                sample.response["error"],
                "{name}"
            );
        }
        Err(error) => panic!("{name}: {error:?}"),
    }
}
