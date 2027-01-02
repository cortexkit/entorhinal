use super::*;
use crate::RouteAdmission;
use entorhinal_core::agent::OPERATOR_SUMMARY_LIMIT;
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};
use subc_protocol::{scope::FederatedPeerClass, Principal};

const MAX_PACKAGES: usize = 512;
const EXPECT_SINGLE_PACKAGE: &str = "expect needs a release with exactly one package";

pub(crate) fn admit_release(method: &str, admission: &RouteAdmission) -> Result<(), HandlerError> {
    let direct = matches!(admission.principal, Some(Principal::Direct));
    if direct && admission.is_unscoped_local() {
        return Ok(());
    }
    let paired = admission.paired_peer().is_some_and(|peer| {
        matches!(
            peer.peer_class,
            FederatedPeerClass::App | FederatedPeerClass::Phone
        )
    });
    if paired
        && admission.claim_scope().is_none()
        && admission
            .scope
            .as_ref()
            .is_some_and(|scope| scope.attributes.agent_id.is_none())
    {
        return Ok(());
    }
    if direct || paired {
        return Err(error(
            "caller_forbidden",
            format!("{method} requires a route without a Fonso or flow claim"),
        ));
    }
    Err(error(
        "write_not_permitted",
        format!("{method} requires a local operator or a paired Desktop or phone"),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PreviewRequest {
    release_dir: String,
    scope: String,
    #[serde(default, deserialize_with = "deserialize_expect")]
    expect: Option<Expect>,
}

fn deserialize_expect<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Expect>, D::Error> {
    Expect::deserialize(d).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Expect {
    files: Vec<ExpectedFile>,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum ExpectedFile {
    Sha256 { path: String, sha256: String },
    Json { path: String, json: Value },
}

enum ExpectedContent {
    Sha256(String),
    Json(Value),
}

impl ExpectedContent {
    fn matches(&self, bytes: &[u8]) -> bool {
        match self {
            Self::Sha256(sha256) => catalog::sha256_hex(bytes) == *sha256,
            Self::Json(json) => {
                std::str::from_utf8(bytes)
                    .ok()
                    .and_then(|text| catalog::jcs::parse_signed(text).ok())
                    .as_ref()
                    == Some(json)
            }
        }
    }
}

struct ExpectedFiles(BTreeMap<String, ExpectedContent>);

impl Expect {
    fn validate(self) -> Result<ExpectedFiles, HandlerError> {
        if !(1..=64).contains(&self.files.len()) {
            return Err(error(
                "invalid_params",
                "expect.files must contain 1–64 entries",
            ));
        }
        let mut files = BTreeMap::new();
        for file in self.files {
            let (path, content) = match file {
                ExpectedFile::Sha256 { path, sha256 } => {
                    if !catalog::is_hex(&sha256, 64) {
                        return Err(error(
                            "invalid_params",
                            "sha256 must be 64 lowercase hex digits",
                        ));
                    }
                    (path, ExpectedContent::Sha256(sha256))
                }
                ExpectedFile::Json { path, json } => (path, ExpectedContent::Json(json)),
            };
            catalog::archive::check_path(&path).map_err(|_| {
                error(
                    "invalid_params",
                    format!("invalid expected file path: {path:?}"),
                )
            })?;
            if files.insert(path, content).is_some() {
                return Err(error("invalid_params", "expect.files paths must be unique"));
            }
        }
        Ok(ExpectedFiles(files))
    }
}

impl ExpectedFiles {
    fn compare(&self, files: &[(String, Vec<u8>)]) -> Result<(), HandlerError> {
        // The archive puts ck.json first, but mismatches follow bytewise path order.
        let actual: BTreeMap<_, _> = files.iter().map(|(path, bytes)| (path, bytes)).collect();
        let paths: BTreeSet<_> = self.0.keys().chain(actual.keys().copied()).collect();
        for path in paths {
            let reason = match (self.0.get(path), actual.get(path)) {
                (Some(expected), Some(bytes)) if expected.matches(bytes) => continue,
                (None, _) => "extra",
                (_, None) => "missing",
                _ => "changed",
            };
            return Err(HandlerError {
                code: "operator_approval_stale".into(),
                message: "the release files differ from the reviewed files".into(),
                detail: Some(serde_json::json!({"path": path, "reason": reason})),
            });
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReleaseRequest {
    request_key: String,
    release_dir: String,
    registry: String,
    scope: String,
    release_digest: String,
}

#[derive(Serialize)]
struct Package {
    name: String,
    version: String,
    kind: catalog::Kind,
    archive_sha256: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    ability: Option<catalog::publish::ReviewedAbility>,
}

#[derive(Serialize)]
struct Preview {
    packages: Vec<Package>,
    release_digest: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    expect_matched: Option<bool>,
}

struct Staged {
    subfolder: String,
    archive: Vec<u8>,
    checked: catalog::publish::CheckedArchive,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ReleaseCheckpoint {
    identity: String,
    completed: BTreeMap<String, Publication>,
}

struct SigningInput {
    path: PathBuf,
    cached: Result<Option<Signed>, HandlerError>,
}

fn load_checkpoint(path: &Path, identity: &str) -> Result<Option<ReleaseCheckpoint>, HandlerError> {
    let saved: Option<ReleaseCheckpoint> = storage::load(path)?;
    if saved
        .as_ref()
        .is_some_and(|saved| saved.identity != identity)
    {
        return Err(error(
            "request_key_conflict",
            "request_key is already bound to different release parameters",
        ));
    }
    Ok(saved)
}

fn in_subfolder(subfolder: &str, mut error: HandlerError) -> HandlerError {
    error.message = format!("{subfolder:?}: {}", error.message);
    error
}

fn scan_release<T>(
    release_dir: &str,
    scope: &str,
    expect: Option<&ExpectedFiles>,
    retain: impl Fn(Staged) -> T,
) -> Result<(Preview, Vec<T>), HandlerError> {
    let root = canonical_directory(release_dir, "release_dir")?;
    let mut entries = std::fs::read_dir(root)
        .map_err(storage)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(storage)?;
    entries.sort_by_key(|entry| entry.file_name());
    let mut dirs = Vec::new();
    let mut invalid_entry = None;
    for entry in entries {
        if !entry.file_type().map_err(storage)?.is_dir() {
            let refusal = error(
                "invalid_params",
                format!(
                    "release entries must be package folders: {:?}",
                    entry.file_name()
                ),
            );
            if expect.is_none() {
                return Err(refusal);
            }
            invalid_entry.get_or_insert(refusal);
            continue;
        }
        if expect.is_some() && !dirs.is_empty() {
            return Err(error("invalid_params", EXPECT_SINGLE_PACKAGE));
        }
        if dirs.len() == MAX_PACKAGES {
            return Err(error(
                "invalid_params",
                "a release may contain at most 512 packages",
            ));
        }
        dirs.push(entry);
    }
    if dirs.is_empty() {
        return Err(error(
            "invalid_params",
            if expect.is_some() {
                EXPECT_SINGLE_PACKAGE
            } else {
                "a release must contain a package"
            },
        ));
    }
    if let Some(refusal) = invalid_entry {
        return Err(refusal);
    }
    let mut sorted = BTreeMap::new();
    for dir in dirs {
        let subfolder = dir.file_name().to_string_lossy().into_owned();
        let path = dir.path();
        let canonical = path
            .to_str()
            .ok_or_else(|| error("path_refused", "non-Unicode package directory"))
            .and_then(|path| canonical_directory(path, "package_dir"))
            .map_err(|e| in_subfolder(&subfolder, e))?;
        let package_check = if let Some(expect) = expect {
            let files = pack::read_files(&canonical).map_err(|e| in_subfolder(&subfolder, e))?;
            // Report missing or changed files before validating the manifest against them.
            expect.compare(&files)?;
            pack::write_files(&files).and_then(|archive| check_packed_package(archive, scope))
        } else {
            check_package(&canonical, scope)
        };
        let CheckedPackage {
            archive,
            checked,
            ability,
        } = package_check.map_err(|e| in_subfolder(&subfolder, e))?;
        let package = Package {
            name: checked.manifest.name.clone(),
            version: checked.manifest.version.clone(),
            kind: checked.manifest.kind,
            archive_sha256: checked.archive_sha256.clone(),
            ability,
        };
        match sorted.entry(package.name.clone()) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert((
                    package,
                    retain(Staged {
                        subfolder,
                        archive,
                        checked,
                    }),
                ));
            }
            std::collections::btree_map::Entry::Occupied(entry) => {
                return Err(in_subfolder(
                    &subfolder,
                    error(
                        "invalid_params",
                        format!("duplicate package name {}", entry.key()),
                    ),
                ));
            }
        }
    }
    let (packages, retained): (Vec<Package>, Vec<T>) = sorted.into_values().unzip();
    let canonical = catalog::jcs::to_string(&serde_json::to_value(&packages).map_err(storage)?)
        .map_err(storage)?;
    let release_digest = catalog::sha256_hex(canonical.as_bytes());
    Ok((
        Preview {
            packages,
            release_digest,
            expect_matched: expect.map(|_| true),
        },
        retained,
    ))
}

fn release_summary(scope: &str, preview: &Preview, suffix: &str) -> Result<String, HandlerError> {
    use entorhinal_core::prompt_text::escape_untrusted as escape;
    let count = preview.packages.len();
    let heading = format!("Publish {count} packages to {}", escape(scope));
    let tail = format!("; release SHA256 {}{suffix}", preview.release_digest);
    let fits = |summary: &str| summary.chars().count() <= OPERATOR_SUMMARY_LIMIT;
    let mut best = format!("{heading}{tail}");
    if !fits(&best) {
        return Err(error(
            "operator_summary_too_long",
            "the release heading, digest, and asking-device label exceed the confirmation summary limit",
        ));
    }
    let no_entries = format!("{heading}: … and {count} more{tail}");
    if fits(&no_entries) {
        best = no_entries;
    }
    let mut listed = heading;
    for (index, package) in preview.packages.iter().enumerate() {
        let separator = if index == 0 { ": " } else { ", " };
        let name = package
            .name
            .split_once('/')
            .map_or(package.name.as_str(), |(_, name)| name);
        listed.push_str(&format!(
            "{separator}{} {}",
            escape(name),
            escape(&package.version)
        ));
        let remaining = count - index - 1;
        let candidate = if remaining == 0 {
            format!("{listed}{tail}")
        } else {
            format!("{listed} … and {remaining} more{tail}")
        };
        if fits(&candidate) {
            best = candidate;
        }
    }
    Ok(best)
}

#[test]
fn prompt_text_catalog_release_escapes_scope_and_preview_package() {
    entorhinal_core::prompt_text::fixtures::assert_prompt(
        "Publish 1 packages to Sample Name: Sample Name 1; release SHA256 digest",
        |name| {
            release_summary(
                name,
                &Preview {
                    packages: vec![Package {
                        name: format!("@scope/{name}"),
                        version: "1".into(),
                        kind: catalog::Kind::Skill,
                        archive_sha256: String::new(),
                        ability: None,
                    }],
                    release_digest: "digest".into(),
                    expect_matched: None,
                },
                "",
            )
            .unwrap()
        },
    );
}

#[test]
fn catalog_release_summary_lists_first_packages_of_large_release() {
    let preview = Preview {
        packages: (0..268)
            .map(|index| Package {
                name: format!("@cortexkit/skill-{index:03}"),
                version: "1.0.0".into(),
                kind: catalog::Kind::Skill,
                archive_sha256: String::new(),
                ability: None,
            })
            .collect(),
        release_digest: "a".repeat(64),
        expect_matched: None,
    };

    let summary = release_summary("@cortexkit", &preview, "").unwrap();
    assert!(summary.chars().count() <= OPERATOR_SUMMARY_LIMIT);
    assert_eq!(
        summary,
        format!(
            "Publish 268 packages to @cortexkit: skill-000 1.0.0, skill-001 1.0.0, \
             skill-002 1.0.0, skill-003 1.0.0 … and 264 more; release SHA256 {}",
            preview.release_digest,
        ),
    );
}

#[test]
fn theme_release_scan_accepts_good_folders_and_limits_structured_problems() {
    let (staging, _) = crate::tests::scratch_descriptor("catalog-theme-release");
    let dir = staging.join("grid");
    std::fs::create_dir(&dir).unwrap();
    let fixture =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/catalog-theme-v1/good/full");
    for file in std::fs::read_dir(fixture).unwrap() {
        let file = file.unwrap();
        std::fs::copy(file.path(), dir.join(file.file_name())).unwrap();
    }
    // Windows' own canonical form has a prefix that the operation refuses.
    let release =
        entorhinal_core::RegistryStore::canonical_mutation_root(staging.to_str().unwrap()).unwrap();
    let release = release.as_str();
    let (preview, packages) = scan_release(release, "@fixture", None, |package| package).unwrap();
    assert_eq!(preview.packages.len(), 1);
    assert_eq!(preview.packages[0].kind, catalog::Kind::Theme);
    assert!(preview.packages[0].ability.is_none());
    assert_eq!(packages[0].checked.manifest.title.as_deref(), Some("Grid"));

    let ck = dir.join("ck.json");
    let mut manifest: Value = serde_json::from_slice(&std::fs::read(&ck).unwrap()).unwrap();
    manifest["body"] = json!({});
    manifest["requires"] = json!({});
    std::fs::write(ck, serde_json::to_vec(&manifest).unwrap()).unwrap();
    for n in 0..55 {
        std::fs::write(dir.join(format!("extra-{n:02}")), []).unwrap();
    }
    let Err(error) = scan_release(release, "@fixture", None, |_| ()) else {
        panic!("a theme with unexpected files must not be staged for signing");
    };
    assert_eq!(error.code, "manifest_invalid");
    assert_eq!(
        error.message,
        "\"grid\": In \"ck.json\", the manifest has a body member."
    );
    let detail = error.detail.unwrap();
    assert_eq!(detail["package"], "@fixture/theme-grid");
    let problems = detail["problems"].as_array().unwrap();
    assert_eq!(problems.len(), 50);
    assert_eq!(
        problems[0],
        json!({"file": "ck.json", "rule": "theme_body", "limit": 0})
    );
    assert_eq!(
        problems[1],
        json!({"file": "ck.json", "rule": "theme_requires", "limit": 0})
    );
    assert_eq!(
        problems[49],
        json!({"file": "extra-47", "rule": "theme_unexpected_file", "limit": 0})
    );
    std::fs::remove_dir_all(staging).unwrap();
}

impl ReleaseRequest {
    fn identity(&self) -> String {
        let bytes = serde_json::to_vec(&(
            &self.release_dir,
            &self.registry,
            &self.scope,
            &self.release_digest,
        ))
        .expect("strings serialize");
        catalog::sha256_hex(&bytes)
    }
}

#[derive(Serialize)]
struct Outcome<'a> {
    name: &'a str,
    version: &'a str,
    #[serde(flatten)]
    result: OutcomeStatus,
}

#[derive(Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum OutcomeStatus {
    Published,
    AlreadyPublished,
    Refused {
        code: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        field: Option<String>,
        message: String,
        // The registry's full refusal detail, kept so a new refusal such as
        // `kind_retired` does not lose members like `kind`. It is omitted
        // when the registry sent no detail or only the field already
        // reported above, so existing refused outcomes keep their bytes.
        #[serde(skip_serializing_if = "Option::is_none")]
        detail: Option<Value>,
    },
}

impl From<Result<Publication, HandlerError>> for OutcomeStatus {
    fn from(result: Result<Publication, HandlerError>) -> Self {
        match result {
            Ok(Publication::Published) => Self::Published,
            Ok(Publication::AlreadyPublished) => Self::AlreadyPublished,
            Err(error) => {
                let field = error
                    .detail
                    .as_ref()
                    .and_then(|d| d["field"].as_str())
                    .map(str::to_owned);
                // Keep the full detail only when it carries more than the
                // field above; a field-only detail would duplicate the
                // existing `field` member and change every recorded sample.
                let detail = error.detail.clone().filter(|detail| {
                    let Value::Object(map) = detail else {
                        return true;
                    };
                    !(map.len() == 1
                        && map.contains_key("field")
                        && field.as_deref().is_some_and(|f| detail["field"] == f))
                });
                Self::Refused {
                    code: error.code,
                    field,
                    message: error.message,
                    detail,
                }
            }
        }
    }
}

impl ProjectsHandler {
    pub(crate) async fn catalog_preview_release(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        self.admit(PREVIEW_RELEASE, key)?;
        let request: PreviewRequest =
            serde_json::from_value(params).map_err(crate::invalid_params)?;
        let expect = request.expect.map(Expect::validate).transpose()?;
        SigningCredential::for_scope(&request.scope)?;
        absolute_directory(&request.release_dir, "release_dir")?;
        let (preview, _) = crate::catalog_sql::until(
            received + APPROVAL_BUDGET,
            "catalog release preview",
            self.catalog_sql.tracked(move || {
                scan_release(
                    &request.release_dir,
                    &request.scope,
                    expect.as_ref(),
                    |_| (),
                )
            }),
        )
        .await?;
        crate::encode_result(preview)
    }

    pub(crate) async fn catalog_publish_release(
        &self,
        params: Value,
        key: RouteKey,
        received: Instant,
    ) -> Result<Vec<u8>, HandlerError> {
        let admission = self.admit(PUBLISH_RELEASE, key)?;
        let deadline = received + APPROVAL_BUDGET;
        let request: ReleaseRequest =
            serde_json::from_value(params).map_err(crate::invalid_params)?;
        let credential = SigningCredential::for_scope(&request.scope)?;
        if !(1..=128).contains(&request.request_key.len())
            || !request
                .request_key
                .bytes()
                .all(|byte| (0x20..=0x7e).contains(&byte))
        {
            return Err(error(
                "invalid_request_key",
                "request_key must be 1–128 printable ASCII bytes",
            ));
        }
        let store = self.with_store(|s| Ok(s.clone()))?;
        let key_hash = catalog::sha256_hex(request.request_key.as_bytes());
        let path = store
            .store_folder()
            .join("catalog")
            .join("publish-releases")
            .join(format!("{key_hash}.json"));
        let identity = request.identity();
        let (load_path, load_identity) = (path.clone(), identity.clone());
        let release_dir = request.release_dir.clone();
        let scope = request.scope.clone();
        let expected_digest = request.release_digest.clone();
        let ((preview, staged), registries) = crate::catalog_sql::until(
            deadline,
            "catalog release preparation",
            self.catalog_sql.tracked(move || {
                load_checkpoint(&load_path, &load_identity)?;
                absolute_directory(&release_dir, "release_dir")?;
                let release = scan_release(&release_dir, &scope, None, |staged| staged)?;
                if release.0.release_digest != expected_digest {
                    return Err(error(
                        "operator_approval_stale",
                        "release packages changed since preview",
                    ));
                }
                Ok((release, store.catalog_registries()?))
            }),
        )
        .await?;

        let (mut guard, _serial) = self.publish_slot(key, deadline).await?;
        // A concurrent publish may have saved an outcome during preparation.
        let (load_path, load_identity) = (path.clone(), identity.clone());
        let saved = authorization_step(
            &mut guard,
            deadline,
            crate::catalog_sql::run(
                self.catalog_sql
                    .tracked(move || load_checkpoint(&load_path, &load_identity)),
            ),
        )
        .await??;
        let destination = self
            .catalog_publish
            .destination(&request.registry, &registries)?;
        let first = saved.is_none();
        let mut checkpoint = saved.unwrap_or(ReleaseCheckpoint {
            identity,
            completed: BTreeMap::new(),
        });
        let paths: Vec<_> = preview
            .packages
            .iter()
            .map(|package| {
                (!checkpoint.completed.contains_key(&package.archive_sha256)).then(|| {
                    path.with_extension(format!(
                        "{}.{}.json",
                        checkpoint.identity, package.archive_sha256
                    ))
                })
            })
            .collect();
        let mut signing_inputs = authorization_step(
            &mut guard,
            deadline,
            crate::catalog_sql::run(self.catalog_sql.tracked(move || {
                Ok::<_, HandlerError>(
                    paths
                        .into_iter()
                        .map(|path| {
                            path.map(|path| SigningInput {
                                cached: storage::load(&path),
                                path,
                            })
                        })
                        .collect::<Vec<_>>(),
                )
            })),
        )
        .await??;

        let has_cached = signing_inputs
            .iter()
            .flatten()
            .any(|input| matches!(input.cached, Ok(Some(_))));
        // A saved record signed before the publisher key was replaced must be
        // signed again under a fresh presence prompt; check before needs_prompt
        // so retrying a release after rotating the key prompts and re-signs
        // rather than failing with signature_invalid, while tampered records
        // stay cached and are refused by verify().
        let mut vault = if has_cached {
            match authorization_step(
                &mut guard,
                deadline,
                self.catalog_publish
                    .signing_vault_with_public_key(&credential),
            )
            .await?
            {
                Ok(vault) => Some(Ok(vault)),
                Err(error) if error.code == PUBLISHER_KEY_MISSING => return Err(error),
                Err(error) => Some(Err(error)),
            }
        } else {
            None
        };
        if let Some(Ok(loaded)) = &vault {
            if let Some(public) = loaded.public.as_ref() {
                for (package, input) in staged.iter().zip(&mut signing_inputs) {
                    if let Some(input) = input.as_mut() {
                        if let Ok(Some(signed)) = &input.cached {
                            if signed_with_replaced_key(signed, &package.checked, public) {
                                input.cached = Ok(None);
                            }
                        }
                    }
                }
            }
        }

        // A local checkpoint only records the request and its upload outcomes.
        // It cannot authorize a new vault signature: only already signed packages
        // can be replayed without a fresh presence prompt.
        let unsigned = |input: &Option<SigningInput>| {
            input
                .as_ref()
                .is_some_and(|input| matches!(input.cached, Ok(None)))
        };
        let needs_prompt = first || signing_inputs.iter().any(unsigned);
        if needs_prompt {
            let destination = &destination;
            authorization_step(
                &mut guard,
                deadline,
                futures_util::future::try_join_all(
                    staged
                        .iter()
                        .zip(&signing_inputs)
                        .filter(|(_, input)| first || unsigned(input))
                        .map(|(package, _)| async move {
                            destination
                                .check_name(&package.checked)
                                .await
                                .map_err(|e| in_subfolder(&package.subfolder, e))
                        }),
                ),
            )
            .await??;
        }

        if vault.is_none()
            && signing_inputs
                .iter()
                .flatten()
                .any(|input| input.cached.is_ok())
        {
            vault = match authorization_step(
                &mut guard,
                deadline,
                self.catalog_publish.scoped_signing_vault(&credential),
            )
            .await?
            {
                Ok(vault) => vault.map(Ok),
                Err(error) if error.code == PUBLISHER_KEY_MISSING => return Err(error),
                Err(error) => Some(Err(error)),
            };
        }

        if needs_prompt {
            let suffix = self
                .paired_prompt_suffix(admission.paired_peer().map(|peer| peer.peer_name.as_str()));
            let summary = release_summary(&request.scope, &preview, &suffix)?;
            // A plain route-bound confirmation prompts even on trusted local Desktop.
            authorization_step(
                &mut guard,
                deadline,
                self.operator_confirmer.confirm_operator(&summary, key),
            )
            .await??;
        }
        if first {
            let initial = checkpoint.clone();
            let checkpoint_path = path.clone();
            authorization_step(
                &mut guard,
                deadline,
                crate::catalog_sql::run(
                    self.catalog_sql
                        .tracked(move || storage::save(&checkpoint_path, &initial)),
                ),
            )
            .await??;
        }

        // Give the vault its own budget so confirmation time does not cut into signing.
        let signing_deadline =
            Instant::now() + APPROVAL_BUDGET + Duration::from_secs(staged.len() as u64);
        let signing = async {
            let mut work = Vec::with_capacity(staged.len());
            for (package, input) in staged.iter().zip(signing_inputs) {
                let Some(SigningInput { path, cached }) = input else {
                    work.push(None);
                    continue;
                };
                let prepared = match cached {
                    Ok(cached) => {
                        if vault.is_none() {
                            vault = Some(self.catalog_publish.signing_vault(&credential).await);
                        }
                        match vault
                            .as_ref()
                            .expect("the signing vault was set just above")
                        {
                            Ok(vault) => {
                                prepare(vault, path, cached, &package.checked, &self.catalog_sql)
                                    .await
                            }
                            Err(error) => Err(error.clone()),
                        }
                    }
                    Err(error) => Err(error),
                };
                // A missing scope key blocks even packages signed earlier in the release.
                match prepared {
                    Err(error) if error.code == PUBLISHER_KEY_MISSING => return Err(error),
                    prepared => work.push(Some(prepared)),
                }
            }
            Ok(work)
        };
        let work = authorization_step(&mut guard, signing_deadline, signing).await??;

        // The confirmation slot stays occupied like single publish, but each upload
        // uses its own network deadline, not the now-completed approval budget.
        let mut outcomes = Vec::with_capacity(staged.len());
        for ((package, staged), work) in preview.packages.iter().zip(staged).zip(work) {
            let mut rate_limited = false;
            let result = match work {
                None => Ok(checkpoint.completed[&package.archive_sha256]),
                Some(Err(e)) => Err(e),
                Some(Ok(signed)) => match destination.upload(&signed, &staged.archive).await {
                    Ok((_, publication)) => {
                        checkpoint
                            .completed
                            .insert(package.archive_sha256.clone(), publication);
                        let checkpoint = checkpoint.clone();
                        let checkpoint_path = path.clone();
                        crate::catalog_sql::run(
                            self.catalog_sql
                                .tracked(move || storage::save(&checkpoint_path, &checkpoint)),
                        )
                        .await
                        .map(|()| publication)
                    }
                    Err(e) => {
                        rate_limited = e.code == "rate_limited";
                        Err(e)
                    }
                },
            };
            outcomes.push(Outcome {
                name: &package.name,
                version: &package.version,
                result: result.into(),
            });
            if rate_limited {
                break;
            }
        }
        crate::encode_result(json!({"packages": outcomes}))
    }
}
