use super::*;
use crate::{fake_door::FakeDoor, hub_write::tests::TestKeys};
use cortexkit_claustrum_client::ClaustrumCredentialResolver;
use std::sync::{Arc, Mutex};
use tokio::time::Instant;

mod broker;
mod machine;
mod recovery;
mod samples;
mod vectors;
pub(crate) use samples::{
    fleet_project_computers, fleet_switch_samples, rootless_fleet_outcomes,
    unplace_project_fleet_outcome,
};

const AGENT: &str = "agent_0000000000000042";
const CATALOG_AGENT: &str = "agent_0000000000000043";
const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const C: &str = "cccccccccccccccccccccccccccccccc";
const D: &str = "dddddddddddddddddddddddddddddddd";
const E: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
const TICKET: &str = "test-bearer-must-not-leak";

fn signer(keys: &Arc<TestKeys>) -> ClaustrumCredentialResolver {
    ClaustrumCredentialResolver::with_target(keys.clone(), 0)
}

fn author(id: &str) -> [u8; 16] {
    std::array::from_fn(|i| u8::from_str_radix(&id[2 * i..2 * i + 2], 16).unwrap())
}

fn body(method: &str, params: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({"method":method,"params":params})).unwrap()
}
