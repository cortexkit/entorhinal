use super::*;
use crate::{
    mutations::tests::Fixture,
    remote_apply::{RemoteEntry, ENVELOPE_VERSION},
    shared_entry::{canonical_bytes, SharedState},
    RegisterRequest, SetProjectDomainRequest,
};

const DOMAIN: &str = "@cortexkit/software";
const P: &str = "@cortexkit/pack-p";
const Q: &str = "@cortexkit/pack-q";

fn remote(store: &RegistryStore, position: i64, body: Value, snapshot: bool) {
    store
        .apply_remote_entry(
            &RemoteEntry {
                position,
                entry_id: format!("kind-default-{position}"),
                author: "01".repeat(16),
                signer: "test".into(),
                key_id: "test".into(),
                envelope_version: ENVELOPE_VERSION,
                kind: if snapshot { "snapshot" } else { "change" }.into(),
                entry: canonical_bytes(&body),
            },
            None,
        )
        .unwrap();
}

fn snapshot(from: &RegistryStore, to: &RegistryStore) {
    let body = from
        .read(|conn| Ok(SharedState::capture(conn)?.snapshot(vec![])))
        .unwrap();
    remote(to, 1, json!(body), true);
}

fn request(seq: i64, pack: Option<&str>, ids: &[&str]) -> FollowUp {
    FollowUp {
        statement_seq: Some(seq),
        domains: pack.map_or_else(BTreeMap::new, |pack| {
            BTreeMap::from([(DOMAIN.into(), pack.into())])
        }),
        projects: ids.iter().map(|id| ((*id).into(), DOMAIN.into())).collect(),
    }
}

fn statement(store: &RegistryStore, position: i64, request: FollowUp) {
    let body = Entry {
        uses: store
            .read(|conn| {
                let selection = install::read(conn)?;
                use_changes(
                    &applied_domains(conn)?,
                    Some(&request.domains),
                    &selection,
                    &selection,
                    &BTreeMap::new(),
                )
            })
            .unwrap(),
        op: ENTRY_OP.into(),
        statement: Some((request.statement_seq.unwrap(), request.domains.clone())),
        request,
        selection: None,
        projects: BTreeMap::new(),
        set_at_ms: 11,
    };
    remote(store, position, json!(body), false);
}

fn project_with_domain(store: &RegistryStore, id: &str, domain: &str) {
    store
        .register(RegisterRequest {
            project_id: Some(id.into()),
            name: id.into(),
            ..Default::default()
        })
        .unwrap();
    set_domain(store, id, domain);
}

fn set_domain(store: &RegistryStore, id: &str, domain: &str) {
    store
        .with_principal("reserved:prefrontal")
        .set_project_domain_at(
            SetProjectDomainRequest {
                project_id: id.into(),
                domain: Some(domain.into()),
                request_key: format!("{id}:{domain}"),
            },
            8,
        )
        .unwrap();
}

fn install_pack(store: &RegistryStore, position: i64) {
    let fields = json!({"name":P,"version":"1.0.0","kind":"memory-profile","role":"project",
        "publisher_fingerprint":"11".repeat(32),"manifest_sha256":"22".repeat(32),"archive_sha256":"33".repeat(32)});
    let mut lock = fields.clone();
    lock["root"] = json!(true);
    lock["range"] = json!("=1.0.0");
    let mut pin = fields;
    pin["installed_by"] = json!("default");
    pin["set_at_ms"] = json!(12);
    remote(
        store,
        position,
        json!({"op":install::SET_OP,"selection":{"closure":[lock],"pins":[pin]}}),
        false,
    );
}

fn kind_rows(store: &RegistryStore) -> Vec<(String, String)> {
    store.read(|conn| conn.prepare("SELECT user_id,package FROM catalog_use WHERE owner='entorhinal' AND user_kind='kind' AND detach='refuse' ORDER BY user_id")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect()).unwrap()
}

#[test]
fn kind_defaults_high_water_survives_empty_snapshot_and_ignores_older_mapping() {
    let writer = Fixture::new("kind-default-new");
    statement(&writer.store, 1, request(3, None, &[]));
    let join = Fixture::new("kind-default-join");
    snapshot(&writer.store, &join.store);
    project_with_domain(&join.store, "pj-project-p", DOMAIN);
    let old = join
        .store
        .project_defaults_inputs(&request(2, Some(Q), &["pj-project-p"]), None)
        .unwrap();
    assert!(old.projects.is_empty());
    assert!(!old.changes_with(&old.selection));
    assert_eq!(join.store.read(applied_seq).unwrap(), Some(3));
    assert!(join.store.read(applied_domains).unwrap().is_empty());
    assert!(join.store.verify().unwrap().ok);
}

#[test]
fn kind_defaults_keep_kind_rows_without_projects_and_move_or_clear_with_statement() {
    let f = Fixture::new("kind-default-rows");
    statement(&f.store, 1, request(1, Some(P), &[]));
    assert!(kind_rows(&f.store).is_empty());
    install_pack(&f.store, 2);
    assert_eq!(kind_rows(&f.store), [(DOMAIN.into(), P.into())]);
    statement(&f.store, 3, request(3, Some(P), &[]));
    project_with_domain(&f.store, "pj-project-p", DOMAIN);
    let old = f
        .store
        .project_defaults_inputs(&request(2, Some(Q), &["pj-project-p"]), None)
        .unwrap();
    assert_eq!(old.projects["pj-project-p"], P);
    f.store
        .with_principal("entorhinal")
        .write_kind_defaults(&old, old.selection.clone(), None, None, 13)
        .unwrap();
    assert_eq!(
        f.store.project_pack("pj-project-p").unwrap()["pack"]["name"],
        P
    );
    f.store
        .remove(crate::RemoveRequest {
            project_id: Some("pj-project-p".into()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(kind_rows(&f.store), [(DOMAIN.into(), P.into())]);
    statement(&f.store, 4, request(4, None, &[]));
    project_with_domain(&f.store, "pj-lagging", DOMAIN);
    assert!(f
        .store
        .project_defaults_inputs(&request(3, Some(P), &["pj-lagging"]), None)
        .unwrap()
        .projects
        .is_empty());
    assert!(kind_rows(&f.store).is_empty());
    assert!(f.store.verify().unwrap().ok);
}

#[test]
fn kind_defaults_delayed_follow_up_discards_explicit_changes_and_new_domain() {
    let f = Fixture::new("kind-default-replan");
    let projects = ["pj-changed", "pj-cleared", "pj-set", "pj-unchanged"];
    for id in projects {
        project_with_domain(&f.store, id, DOMAIN);
    }
    install_pack(&f.store, 1);
    statement(&f.store, 2, request(1, Some(P), &[]));
    let delayed = request(1, Some(P), &projects);
    assert_eq!(
        f.store
            .project_defaults_inputs(&delayed, None)
            .unwrap()
            .projects
            .len(),
        4
    );
    let writer = f.store.with_principal("direct");
    writer
        .set_project_pack_for_test(json!(PackEntry::named("pj-cleared", None, 13, "direct")))
        .unwrap();
    writer
        .set_project_pack_for_test(json!(PackEntry::named("pj-set", Some(P), 13, "direct")))
        .unwrap();
    set_domain(&f.store, "pj-changed", "@cortexkit/other");
    let next = f.store.project_defaults_inputs(&delayed, None).unwrap();
    assert_eq!(
        next.projects,
        BTreeMap::from([("pj-unchanged".into(), P.into())])
    );
    writer
        .write_kind_defaults(&next, next.selection.clone(), None, None, 14)
        .unwrap();
    for id in ["pj-changed", "pj-cleared"] {
        assert_eq!(f.store.project_pack(id).unwrap()["state"], "unset");
    }
    let explicit = DefaultRequest {
        project_id: "pj-cleared".into(),
        request_key: "explicit".into(),
    };
    let inputs = f
        .store
        .project_defaults_inputs(&delayed, Some(&explicit))
        .unwrap();
    writer
        .write_kind_defaults(&inputs, inputs.selection.clone(), Some(&explicit), None, 15)
        .unwrap();
    assert_eq!(
        f.store.project_pack("pj-cleared").unwrap()["pack"]["name"],
        P
    );
    let error = writer
        .write_kind_defaults(
            &inputs,
            inputs.selection.clone(),
            Some(&DefaultRequest {
                request_key: "replanned".into(),
                ..explicit
            }),
            None,
            16,
        )
        .unwrap_err();
    assert!(matches!(error, RegistryError::Domain {code, ..} if code == "pack_already_set"));
    assert!(f.store.verify().unwrap().ok);
}
