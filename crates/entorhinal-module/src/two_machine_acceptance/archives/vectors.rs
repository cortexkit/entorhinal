use super::{machine::ArchiveMachine, *};
use sha2::{Digest, Sha256};

const ROOT: &str = "../../test-vectors/agent-archive-v1";

#[derive(Default)]
pub(super) struct Records {
    entries: Vec<Value>,
    ids: BTreeMap<String, String>,
}

impl Records {
    pub(super) fn call(
        &mut self,
        machine: &ArchiveMachine,
        route: RouteKey,
        op: &str,
        mut request: Value,
        outcome: HandlerOutcome,
    ) -> Value {
        if request.pointer("/protection/ticket").is_some() {
            request["protection"]["ticket"] = json!("<redacted>");
        }
        let reply = match outcome {
            HandlerOutcome::Response(bytes) => serde_json::from_slice(&bytes).unwrap(),
            HandlerOutcome::Error { code, message } => json!({"code":code,"message":message}),
            HandlerOutcome::ErrorWithDetail {
                code,
                message,
                detail,
            } => json!({"code":code,"message":message,"detail":detail}),
            other => panic!("expected a unary observation for {op}, got {other:?}"),
        };
        self.push(machine, route, op, request, "reply", reply.clone());
        reply
    }

    pub(super) fn push(
        &mut self,
        machine: &ArchiveMachine,
        route: RouteKey,
        op: &str,
        request: Value,
        field: &str,
        value: Value,
    ) {
        let label = match machine.box_id {
            A => "A",
            B => "B",
            C => "C",
            D => "D",
            E => "E",
            _ => unreachable!(),
        };
        let admission = &machine.machine.handler.route_admissions()[&route];
        let mut entry = json!({"computer":label,"op":op,"request":request,"principal":admission.principal,(field):value});
        if let Some(flow) = &admission.flow_id {
            entry["flow_id"] = json!(flow);
        }
        if admission.paired_peer().is_some_and(|peer| {
            matches!(
                peer.peer_class,
                subc_protocol::scope::FederatedPeerClass::App
                    | subc_protocol::scope::FederatedPeerClass::Phone
            )
        }) {
            entry["bind_harness"] = json!(admission.bind_harness);
        }
        self.entries.push(entry);
    }

    pub(super) fn alias(&mut self, actual: &str, fixed: &str) {
        assert_eq!(actual.len(), 32);
        self.alias_value(actual, fixed);
    }

    pub(super) fn alias_value(&mut self, actual: &str, fixed: &str) {
        assert!(self.ids.insert(actual.into(), fixed.into()).is_none());
    }

    pub(super) fn bytes(self) -> Vec<u8> {
        fn normalize(ids: &BTreeMap<String, String>, value: &mut Value) {
            match value {
                Value::String(id) => {
                    if let Some(fixed) = ids.get(id) {
                        id.clone_from(fixed);
                    }
                }
                Value::Array(values) => values.iter_mut().for_each(|v| normalize(ids, v)),
                Value::Object(object) => object.values_mut().for_each(|v| normalize(ids, v)),
                _ => {}
            }
        }
        let mut value = json!(self.entries);
        normalize(&self.ids, &mut value);
        let mut bytes = serde_json::to_vec_pretty(&value).unwrap();
        bytes.push(b'\n');
        assert!(!String::from_utf8_lossy(&bytes).contains(TICKET));
        bytes
    }
}

pub(super) fn verify(files: BTreeMap<&str, Vec<u8>>) {
    verify_in(ROOT, files);
}

pub(super) fn verify_in(directory: &str, files: BTreeMap<&str, Vec<u8>>) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(directory);
    let refresh = std::env::var_os("ENTO_WRITE_SERVED_VECTORS").is_some();
    let mut sums = String::new();
    for (name, bytes) in files {
        let path = root.join(name);
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
        if refresh {
            if !std::fs::read(&path).is_ok_and(|current| current == bytes) {
                std::fs::write(&path, bytes).unwrap();
            }
        } else {
            assert_eq!(std::fs::read(&path).unwrap(), bytes, "{}", path.display());
        }
    }
    let path = root.join("SHA256SUMS");
    if refresh {
        std::fs::write(path, sums).unwrap();
    } else {
        assert_eq!(std::fs::read_to_string(path).unwrap(), sums);
    }
}
