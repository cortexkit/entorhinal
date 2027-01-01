//! Which computers on the roster a person paired with this one. A computer
//! that joined the roster through another computer may sign its own entries,
//! but its word about a third computer does not count.

use super::*;

#[derive(Default)]
pub(crate) struct PersonPaired(tokio::sync::Mutex<State>);

#[derive(Default)]
struct State {
    known: Known,
    /// When the last successful read finished, and the computers it was for.
    /// `None` after a failed read, so the next roster read asks again.
    read: Option<(Instant, Vec<(String, String)>)>,
}

#[derive(Default)]
enum Known {
    /// Nothing has answered yet, so no computer counts as paired by a person.
    #[default]
    Nothing,
    /// Callosum doesn't let this module ask. Such versions predate computers
    /// introduced by another computer, so this only applies while no answer has
    /// listed computers yet.
    Everyone,
    Listed(Vec<Computer>),
}

#[derive(Deserialize)]
struct Computer {
    machine_id: Option<String>,
    fingerprint: Option<String>,
    #[serde(default)]
    verified_by_person: bool,
}

impl Known {
    fn verified(&self, peer: &PeerAnchor) -> bool {
        match self {
            Self::Nothing => false,
            Self::Everyone => true,
            // A computer set up again keeps its machine id but not its
            // fingerprint, so a fingerprint match is the more exact one.
            Self::Listed(computers) => computers
                .iter()
                .find(|row| row.fingerprint.as_deref() == Some(peer.fingerprint.as_str()))
                .or_else(|| {
                    computers
                        .iter()
                        .find(|row| row.machine_id.as_deref() == Some(peer.box_id.as_str()))
                })
                .is_some_and(|row| row.verified_by_person),
        }
    }
}

impl State {
    fn accept(&mut self, reply: Result<Value, HandlerError>, peers: &[PeerAnchor]) -> bool {
        #[derive(Deserialize)]
        struct Reply {
            computers: Vec<Computer>,
        }
        let known = match reply {
            Ok(reply) => Reply::deserialize(reply)
                .map(|reply| Known::Listed(reply.computers))
                .map_err(|_| invalid_reply()),
            // An earlier list proves that Callosum knows about introduced
            // computers. A refusal after that is an outage, and must not turn
            // an introduced computer into one a person paired.
            Err(error)
                if error.code == "fed_not_authorized"
                    && !matches!(self.known, Known::Listed(_)) =>
            {
                Ok(Known::Everyone)
            }
            Err(error) => Err(error),
        };
        match known {
            Ok(known) => {
                self.known = known;
                self.read = Some((Instant::now(), roster(peers)));
                true
            }
            Err(error) => {
                tracing::debug!(
                    method = COMPUTERS,
                    code = error.code,
                    "keeping the last answer about which computers a person paired"
                );
                self.read = None;
                false
            }
        }
    }

    fn apply(&self, mut peers: Vec<PeerAnchor>) -> Vec<PeerAnchor> {
        for peer in &mut peers {
            peer.verified_by_person = self.known.verified(peer);
        }
        peers
    }
}

fn roster(peers: &[PeerAnchor]) -> Vec<(String, String)> {
    peers
        .iter()
        .map(|peer| (peer.box_id.clone(), peer.fingerprint.clone()))
        .collect()
}

impl PersonPaired {
    /// Mark a polled roster, reading again only if the roster changed, the last
    /// read failed, or its answer is old.
    pub(super) async fn mark(
        &self,
        connector: &SubcConnector,
        peers: Vec<PeerAnchor>,
    ) -> Vec<PeerAnchor> {
        let mut state = self.0.lock().await;
        let current = state.read.as_ref().is_some_and(|(at, computers)| {
            at.elapsed() < PERSON_PAIRED_MAX_AGE && *computers == roster(&peers)
        });
        if !current && !peers.is_empty() {
            let reply = read(connector, None).await;
            state.accept(reply, &peers);
        }
        state.apply(peers)
    }

    /// Read for a roster the watch just delivered. The flag tells whether the
    /// read succeeded; if not, the last known answer still applies.
    pub(super) async fn refresh(
        &self,
        connector: &SubcConnector,
        peers: Vec<PeerAnchor>,
    ) -> (Vec<PeerAnchor>, bool) {
        if peers.is_empty() {
            return (peers, true);
        }
        let mut state = self.0.lock().await;
        let reply = read(connector, None).await;
        let read = state.accept(reply, &peers);
        (state.apply(peers), read)
    }
}

fn display_name<'a>(reply: &'a Value, id: &str) -> Option<&'a str> {
    let rows = reply["computers"].as_array()?;
    let mut matching = rows
        .iter()
        .filter(|row| row["machine_id"].as_str() == Some(id));
    let first = matching.next()?;
    if matching.next().is_some() {
        return None;
    }
    first["name"].as_str()
}

pub(super) async fn computer_name(connector: &SubcConnector, id: &str) -> Option<String> {
    let reply = read(connector, Some(id)).await.ok()?;
    crate::member::valid_name(display_name(&reply, id)?)
}

async fn read(connector: &SubcConnector, machine_id: Option<&str>) -> Result<Value, HandlerError> {
    time::timeout(PEER_POLL_PERIOD, async {
        let consumer = connector.consumer().await.map_err(|_| unavailable())?;
        let bytes = consumer
            .call(
                target(),
                bind_identity(),
                match machine_id {
                    Some(id) => json!({"method": COMPUTERS, "params": {"machine_ids": [id]}})
                        .to_string()
                        .into_bytes(),
                    None => request(COMPUTERS),
                },
                CallOptions::default(),
            )
            .await
            .map_err(|error| {
                crate::log_client::warn_call_error(
                    "callosum",
                    "management_surface",
                    COMPUTERS,
                    &error,
                );
                match service_call_error(error) {
                    TransportError::Refusal { code, .. } => {
                        HandlerError::new(&code, "Callosum refused the computers read")
                    }
                    _ => unavailable(),
                }
            })?;
        decode_reply(&bytes)
    })
    .await
    .map_err(|_| unavailable())?
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(id: &str) -> PeerAnchor {
        PeerAnchor {
            box_id: id.repeat(16),
            fingerprint: format!("f{}", &id[1..]).repeat(16),
            generation: Some(1),
            fleet_record_ed25519: Key {
                version: "0".repeat(16),
                public: "0".repeat(64),
            },
            verified_by_person: false,
        }
    }

    fn verified(state: &State, peers: &[PeerAnchor]) -> Vec<bool> {
        state
            .apply(peers.to_vec())
            .iter()
            .map(|peer| peer.verified_by_person)
            .collect()
    }

    #[test]
    fn hub_membership_computers_read_decodes_callosums_introduced_sample() {
        // Copied from Callosum's computers-read-v1.4 vectors, case
        // `entorhinal_introduced`.
        let wire = br#"{"result":{"computers":[
            {"fingerprint":"75877bb41d393b5fb8455ce60ecd8dda",
             "machine_id":"22222222222222222222222222222222",
             "name":"computer 02","verified_by_person":true},
            {"fingerprint":"648aa5c579fb30f38af744d97d6ec840",
             "introduced_by":{"fingerprint":"75877bb41d393b5fb8455ce60ecd8dda","name":"computer 02"},
             "machine_id":"33333333333333333333333333333333",
             "name":"computer 03","verified_by_person":false}],
            "self":{"fingerprint":"a0289810032eb417274eebc4a38e6899",
                    "machine_id":"11111111111111111111111111111111"}}}"#;
        let peers = [
            ("22", "75877bb41d393b5fb8455ce60ecd8dda"),
            ("33", "648aa5c579fb30f38af744d97d6ec840"),
        ]
        .map(|(id, fingerprint)| PeerAnchor {
            box_id: id.repeat(16),
            fingerprint: fingerprint.into(),
            ..peer(id)
        });
        let mut state = State::default();
        let reply = decode_reply(wire).unwrap();
        assert_eq!(display_name(&reply, &peers[0].box_id), Some("computer 02"));
        assert!(state.accept(Ok(reply), &peers));
        assert_eq!(verified(&state, &peers), [true, false]);
    }

    #[test]
    fn hub_membership_computers_read_marks_person_paired_computers_and_keeps_the_last_answer() {
        let peers = [peer("a1"), peer("b2"), peer("c3")];
        let refused = |code: &str| Err(HandlerError::new(code, "refused"));
        let mut state = State::default();

        assert!(!state.accept(refused("fed_not_ready"), &peers));
        assert_eq!(verified(&state, &peers), [false; 3], "nothing known yet");

        assert!(state.accept(refused("fed_not_authorized"), &peers));
        assert_eq!(verified(&state, &peers), [true; 3], "older Callosum");

        // One row matches by fingerprint, one only by machine id. The new
        // `introduced_by` field is ignored, and an unlisted computer or one
        // without the flag does not count.
        let reply = json!({"self":{"machine_id":"00"}, "computers":[
            {"machine_id":"99", "fingerprint":peers[0].fingerprint, "verified_by_person":true},
            {"machine_id":peers[0].box_id, "fingerprint":"old", "verified_by_person":false},
            {"machine_id":peers[1].box_id, "fingerprint":"old", "verified_by_person":true},
            {"machine_id":peers[2].box_id, "fingerprint":peers[2].fingerprint,
             "verified_by_person":false, "introduced_by":peers[0].box_id},
        ]});
        assert!(state.accept(Ok(reply), &peers));
        assert_eq!(verified(&state, &peers), [true, true, false]);

        for error in [
            refused("fed_internal"),
            refused("fed_not_authorized"),
            Err(unavailable()),
            Ok(json!({})),
        ] {
            assert!(!state.accept(error, &peers));
            assert_eq!(verified(&state, &peers), [true, true, false]);
            assert!(state.read.is_none(), "a failed read is retried");
        }
        assert_eq!(verified(&state, &[peer("d4")]), [false]);
    }
}
