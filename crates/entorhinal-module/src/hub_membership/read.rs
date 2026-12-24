//! `hub.members` answers from a WAL snapshot and the last accepted roster.

use super::*;
use crate::{encode_result, invalid_params, ProjectsHandler, RouteAdmission};
use entorhinal_core::{hub_store::HubMembershipRead, RegistryStore};
use std::sync::atomic::Ordering;
use subc_protocol::Principal;

pub(crate) const METHOD: &str = "hub.members";

pub(crate) fn admit(admission: &RouteAdmission) -> Result<(), HandlerError> {
    if admission.flow_id.is_some() {
        return Err(HandlerError::new(
            "flow_scope_not_admitted",
            "hub.members is not accepted on a flow-scoped route",
        ));
    }
    match admission.principal.as_ref() {
        Some(Principal::Direct) => Ok(()),
        Some(Principal::Reserved { module_id }) if module_id == "callosum" => Ok(()),
        _ => Err(HandlerError::new(
            "caller_forbidden",
            "hub.members requires Direct or reserved:callosum",
        )),
    }
}

#[derive(Serialize)]
struct MemberKeyView {
    #[serde(flatten)]
    current: Option<Key>,
    history: Vec<Key>,
}

#[derive(Serialize)]
struct Member {
    machine_id: String,
    key: MemberKeyView,
    writer_episode: u64,
    removed: bool,
    on_roster: bool,
}

#[derive(Serialize)]
struct Reply<'a> {
    members: Vec<Member>,
    #[serde(skip_serializing_if = "Option::is_none")]
    this_machine_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    installed_hub_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    verified_through: Option<i64>,
    stale: bool,
}

impl ProjectsHandler {
    pub(crate) fn project_computer_members(
        &self,
    ) -> impl Fn(&HubMembershipRead) -> Result<BTreeSet<String>, entorhinal_core::RegistryError>
           + Send
           + Sync
           + 'static {
        let health = self.health.clone();
        let slot = self.hub_shared_log.clone();
        let own_box = self
            .health
            .origin
            .daemon_id()
            .unwrap_or_default()
            .to_owned();
        move |saved| {
            let incarnation = || health.hub_membership_incarnation.load(Ordering::Acquire);
            let before = incarnation();
            let log = slot.lock().unwrap().clone();
            let roster = log.as_ref().and_then(|log| log.membership_roster());
            let Some((_, peers)) =
                roster.filter(|(base, _)| before == incarnation() && Some(*base) == saved.base)
            else {
                return Ok(BTreeSet::new());
            };
            let cached = cached_members(saved, &peers, &own_box).map_err(|error| {
                entorhinal_core::RegistryError::Domain {
                    code: error.code,
                    message: error.message,
                    detail: error.detail,
                }
            })?;
            Ok(cached
                .members
                .into_iter()
                .filter(|member| member.on_roster && !member.removed)
                .map(|member| member.machine_id)
                .collect())
        }
    }

    pub(crate) fn project_computers(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        if params.as_object().is_none_or(|fields| !fields.is_empty()) {
            return Err(HandlerError::new(
                "invalid_params",
                "project.computers expects an empty object",
            ));
        }
        let reply = self.with_store(|store| {
            store.project_computers(
                self.health.origin.daemon_id(),
                self.project_computer_members(),
            )
        })?;
        encode_result(reply)
    }

    pub(crate) fn hub_members(&self, params: Value) -> Result<Vec<u8>, HandlerError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Request {}
        let _: Request = serde_json::from_value(params).map_err(invalid_params)?;

        // Take readiness before the snapshot so a tail which has just caught up
        // can't make an older snapshot look current. The installed log slot and
        // membership view locks only guard swaps, not discovery or writes.
        let ready = || {
            self.health.hub_membership.load(Ordering::Acquire) == 2
                && self.health.hub.require_not_seeding().is_ok()
        };
        let incarnation = || {
            self.health
                .hub_membership_incarnation
                .load(Ordering::Acquire)
        };
        let before = incarnation();
        let was_ready = ready();
        let log = self.hub_shared_log.lock().unwrap().clone();
        let roster = log.as_ref().and_then(|log| log.membership_roster());
        let saved = self.with_store(RegistryStore::hub_membership_read)?;
        let mut reply = Reply {
            members: Vec::new(),
            this_machine_id: self.health.origin.daemon_id(),
            installed_hub_id: None,
            verified_through: None,
            stale: false,
        };
        if let Some(saved) = &saved {
            // Don't label a new hub's proof with a roster copied before a
            // tail transition, even if the two installations share a base.
            let same_tail = before == incarnation();
            let roster = roster
                .as_ref()
                .filter(|(base, _)| same_tail && Some(*base) == saved.base)
                .map(|(_, peers)| peers.as_slice());
            reply.installed_hub_id = Some(&saved.hub_id);
            let cached = cached_members(
                saved,
                roster.unwrap_or_default(),
                self.health.origin.daemon_id().unwrap_or_default(),
            )?;
            reply.members = cached.members;
            reply.verified_through = cached.verified_through;
            reply.stale =
                !was_ready || !ready() || roster.is_none() || reply.verified_through.is_none();
        }
        encode_result(reply)
    }
}

#[derive(Default)]
struct CachedMembers {
    members: Vec<Member>,
    verified_through: Option<i64>,
}

fn cached_members(
    saved: &HubMembershipRead,
    roster: &[PeerAnchor],
    own_box: &str,
) -> Result<CachedMembers, HandlerError> {
    let Some(applied) = saved
        .base
        .and_then(|base| saved.applied.checked_sub(base))
        .and_then(|sequence| u64::try_from(sequence).ok())
    else {
        return Ok(CachedMembers::default());
    };
    // Discovery may have cached records ahead of the applied cursor. Conversely,
    // the tail can apply ordinary entries without rescanning: a membership
    // entry must be discovered and verified before the tail applies it.
    let prefix = saved
        .scan
        .candidates
        .iter()
        .take_while(|(seq, _)| *seq <= applied);
    let count = prefix.clone().count();
    let candidates: BTreeMap<_, _> = prefix
        .filter_map(|(seq, bytes)| Some((*seq, Candidate::parse(bytes)?)))
        .collect();
    // A roster key may label a member, but only persisted anchors can prove
    // records on this read path. Discovery owns validation and persistence. The
    // roster also tells which vouches count, as it does for discovery.
    let direct = Direct {
        own_box,
        fleet_id: saved.fleet.as_deref(),
        roster,
    };
    let (proof, _) = resolve(&candidates, &saved.anchors, &[], applied, &direct)?;
    Ok(CachedMembers {
        members: members_from_proof(&proof, roster, applied),
        verified_through: (proof.verified.len() == count).then_some(saved.applied),
    })
}

fn members_from_proof(proof: &Proof, roster: &[PeerAnchor], applied: u64) -> Vec<Member> {
    let roster: BTreeMap<_, _> = roster
        .iter()
        .map(|peer| (peer.box_id.as_str(), &peer.fleet_record_ed25519))
        .collect();
    let ids: BTreeSet<_> = proof
        .timeline
        .boxes
        .keys()
        .chain(proof.anchors.keys().map(|(id, _)| id))
        .chain(proof.last_publication.keys().map(|(id, _)| id))
        .collect();
    ids.into_iter()
        .filter_map(|id| {
            let state = proof.timeline.before(id, applied.saturating_add(1));
            let removed = state.closed.is_some();
            let episode = (id.clone(), state.episode);
            let anchors = proof.anchors.get(&episode);
            // Callers use these keys outside the log, where a vouch proves
            // nothing, so a computer known only through one is not listed.
            let publication = proof
                .last_publication
                .get(&episode)
                .filter(|(_, key)| {
                    [&proof.anchors, &proof.history]
                        .iter()
                        .any(|keys| lookup(keys, &episode, &key.version).is_some())
                })
                .map(|(_, key)| Key {
                    version: key.version.clone(),
                    public: key.public.clone(),
                });
            if anchors.is_none() && publication.is_none() && !proof.timeline.boxes.contains_key(id)
            {
                return None;
            }
            let roster_key = roster.get(id.as_str()).copied();
            let anchored_roster_key = roster_key
                .filter(|key| lookup(&proof.anchors, &episode, &key.version) == Some(&key.public))
                .cloned();
            let current = if removed {
                publication.or(anchored_roster_key)
            } else {
                anchored_roster_key.or(publication).or_else(|| {
                    // Persistence doesn't order multiple versions. A sole
                    // anchor can identify the last known key without a publication.
                    let anchors = anchors.filter(|anchors| anchors.len() == 1)?;
                    let (version, public) = anchors.first_key_value()?;
                    Some(Key {
                        version: version.clone(),
                        public: public.clone(),
                    })
                })
            };
            let on_roster = roster_key.is_some() && roster_key == current.as_ref();
            let history: BTreeMap<_, _> = proof
                .history
                .get(&episode)
                .into_iter()
                .chain(anchors)
                .flatten()
                .collect();
            Some(Member {
                machine_id: id.clone(),
                key: MemberKeyView {
                    current,
                    history: history
                        .into_iter()
                        .map(|(version, public)| Key {
                            version: version.clone(),
                            public: public.clone(),
                        })
                        .collect(),
                },
                writer_episode: state.episode,
                removed,
                on_roster,
            })
        })
        .collect()
}
