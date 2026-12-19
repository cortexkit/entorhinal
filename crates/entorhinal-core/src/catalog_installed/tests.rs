use super::*;
use crate::{
    catalog_install_target::{InstallPin, InstallPinRequest, InstallSelection, InstalledBy},
    catalog_pin_source::{CatalogDigests, PinSource},
    mutations::tests::Fixture,
};
use entorhinal_catalog::Kind;
use serde_json::{json, Value};

const FIRST: &str = "@cortexkit/first";
const MISMATCH: &str = "@cortexkit/mismatch";
const PACKED: &str = "@example/packed";
const PLAIN: &str = "@example/plain";

fn fingerprint() -> String {
    "56".repeat(32)
}

fn pin(name: &str) -> InstallPin {
    InstallPin {
        name: name.into(),
        version: "1.0.0".into(),
        kind: Kind::Plugin,
        role: None,
        source: PinSource::Catalog(CatalogDigests {
            manifest_sha256: "12".repeat(32),
            archive_sha256: "34".repeat(32),
            publisher_fingerprint: fingerprint(),
        }),
        installed_by: InstalledBy::Person,
        card_id: None,
        set_at_ms: 100,
    }
}

/// Select `names` (sorted) as this computer's install set and return the
/// stored selection.
fn select(store: &RegistryStore, names: &[&str]) -> InstallSelection {
    let before = store.catalog_install_selection().unwrap();
    let pins: Vec<_> = names.iter().map(|name| pin(name)).collect();
    let selection = InstallSelection {
        closure: pins.iter().map(InstallPin::exact_pin).collect(),
        pins,
        ..Default::default()
    };
    store
        .with_principal("test")
        .catalog_set_install_pins(
            InstallPinRequest {
                request_key: "select".into(),
                request_digest: "fixture".into(),
                base_pin_digest: before.digest().unwrap(),
                base_incarnation_digest: before.incarnation_digest(),
                confirmation_stamp: store
                    .catalog_install_confirmation_stamp(&selection.closure)
                    .unwrap(),
                selection,
            },
            100,
        )
        .unwrap();
    store.catalog_install_selection().unwrap()
}

/// Labelling every package reads the certified set once per inventory, and
/// each package is still first-party only for exact evidence: a first-party
/// fact naming its fingerprint in an install generation, or a project-pack
/// certification of the same identity.
#[test]
fn inventory_reads_the_certified_set_once_and_keeps_exact_matches() {
    let f = Fixture::new("installed-certified-once");
    let selection = select(&f.store, &[FIRST, MISMATCH, PACKED, PLAIN]);
    f.store
        .db
        .with_conn_fenced(|tx| {
            // Superseded, so only the certification evidence differs from a
            // store without this row.
            tx.execute(
                "INSERT INTO catalog_generation(generation_id,target,state,closure,pin_digest,created_at_ms,publisher_facts,install_pins) VALUES ('evidence','install','superseded',?1,'',50,?2,'{}')",
                rusqlite::params![
                    json!(selection.closure).to_string(),
                    json!([
                        {"name":FIRST,"fingerprint":fingerprint(),"first_party":true},
                        {"name":MISMATCH,"fingerprint":"ff".repeat(32),"first_party":true},
                        {"name":PLAIN,"fingerprint":fingerprint(),"first_party":false},
                    ])
                    .to_string(),
                ],
            )?;
            tx.execute(
                "INSERT INTO project_pack_certification VALUES(?1,'1.0.0','plugin',?2,?3,?4)",
                rusqlite::params![PACKED, "12".repeat(32), "34".repeat(32), fingerprint()],
            )?;
            Ok(())
        })
        .unwrap();

    CERTIFIED_READS.with(|reads| reads.set(0));
    let inventory = f.store.catalog_installed(Membership::Local(None)).unwrap();
    assert_eq!(
        CERTIFIED_READS.with(std::cell::Cell::get),
        1,
        "one inventory read expands the install generations once, not per package"
    );
    let packages = json!(inventory)["packages"].clone();
    let publisher = |name: &str| -> Value {
        packages
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["name"] == name)
            .unwrap_or_else(|| panic!("{name} listed"))["publisher"]
            .clone()
    };
    assert_eq!(
        publisher(FIRST),
        json!({"scope":"@cortexkit","first_party":true})
    );
    assert_eq!(publisher(MISMATCH), json!({"scope":"@cortexkit"}));
    assert_eq!(
        publisher(PACKED),
        json!({"scope":"@example","first_party":true})
    );
    assert_eq!(publisher(PLAIN), json!({"scope":"@example"}));
}
