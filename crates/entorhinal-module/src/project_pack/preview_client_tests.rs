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
async fn project_pack_preview_magic_context_v1_1_samples_round_trip() {
    // Magic Context's exported v1.1 wire samples were copied from:
    // /Users/ufukaltinok/Work/Projects/CortexKit-scratch/shared-mc-readers/memory-pack-preview-v1.1-preview/
    // Exported SHA256SUMS SHA-256: e3492f74e72da2d99c41f3702a642c8f53a430744aa4eb5ec58375c1cd89d0a2.
    let sums = std::fs::read(samples_dir().join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&sums)),
        "e3492f74e72da2d99c41f3702a642c8f53a430744aa4eb5ec58375c1cd89d0a2"
    );
    let readme = std::fs::read(samples_dir().join("README.md")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&readme)),
        "127ff219f12979507f56c3197fc8f1e4b80bdae11e8aac9a0a626ef94031b7b6"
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
    assert_eq!(files.len(), 30);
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
