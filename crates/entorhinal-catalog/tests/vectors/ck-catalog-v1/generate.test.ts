import { describe, expect, test } from "bun:test"
import { readdirSync, readFileSync } from "node:fs"
import { join } from "node:path"
import { driftedFiles, checkSkillFrontMatter, DOMAIN_STARTER_BUNDLE, FLOW_MODULE_PACKAGE, FLOW_PACKAGE, githubSkillContentHash, githubSkillReferenceField, IMPORTED_SHA256, JSON_FILES, jcs, memberPaths, parseRange, parseStrictJson, parseVersion, readArchive, resolve, satisfies, sha256Hex, signingInput, SKILL_PACKAGE, TEST_KEY_1, VECTOR_DIR, verifyManifest, verifyRecord, verifySkillPackagePublish } from "./generate"
import { applyRegistryKey, applyStatus, TEST_REGISTRY_KEY_1, TEST_REGISTRY_ROOT, verifyHex } from "./generate"
import type { GithubSkillFile, RegistryKeyStatement, RegistryPin, RegistryVersion, SkillPackageOutcome, StatusTrust } from "./generate"

const committed = (name: string) => readFileSync(join(VECTOR_DIR, name), "utf8")

describe("ck-catalog-v1 JSON number tokens", () => {
  test("rejects fractional, exponent and negative-zero tokens", () => {
    for (const token of ["1.0", "1e2", "1E0", "0e0", "-0"]) {
      expect(() => parseStrictJson(`{"value":${token}}`)).toThrow()
    }
  })

  test("accepts canonical safe integer tokens", () => {
    for (const token of ["-9007199254740991", "-1", "0", "1", "100", "9007199254740991"]) {
      expect(parseStrictJson(`{"value":${token}}`)).toEqual({ value: Number(token) })
    }
  })

  test("preserves number-like strings", () => {
    const strings = ["1.0", "1e2", "1E0", "0e0", "-0"]
    expect(parseStrictJson(JSON.stringify(strings))).toEqual(strings)
  })

  test("number-token record vectors refuse before signature checks", () => {
    const records = JSON.parse(committed("record.json")) as {
      valid: { name: string; canonical: string; signature: string }[]
      cases: { name: string; served_text: string; signature: string; expect: unknown }[]
    }
    const base = records.valid.find((record) => record.name === "skill_record")!
    const trusted = [TEST_KEY_1.fingerprint]
    expect(verifyRecord(base.canonical, base.signature, SKILL_PACKAGE, trusted)).toEqual({ ok: true })
    const cases = records.cases.filter((record) => record.name.startsWith("json_number_"))
    const tokens = ["1.0", "1e2", "1E0", "0e0", "-0"]
    expect(cases.map((record) => record.served_text.match(/"archive_bytes":([^,}]+)/)![1])).toEqual(tokens)
    for (const [index, record] of cases.entries()) {
      expect(JSON.parse(record.served_text)).toEqual({ ...JSON.parse(base.canonical), archive_bytes: Number(tokens[index]) })
      expect(record.signature).toBe(base.signature)
      expect(record.expect).toEqual({ ok: false, code: "record_invalid", field: "json" })
      expect(verifyRecord(record.served_text, record.signature, SKILL_PACKAGE, trusted)).toEqual({ ok: false, code: "record_invalid", field: "json" })
      expect(verifyRecord(record.served_text, "0".repeat(128), SKILL_PACKAGE, [])).toEqual({ ok: false, code: "record_invalid", field: "json" })
    }
  })
})

describe("ck-catalog-v1 test vectors", () => {
  // Regenerating recomputes local hashes and signatures and re-derives
  // expected outcome with the reference implementations, so this also fails
  // when a hand-written expectation stops matching the reference code.
  test("committed vector files match generate.ts byte for byte", () => {
    expect(driftedFiles()).toEqual([])
  })

  test("the drift check reports a changed file by name", () => {
    for (const name of [...JSON_FILES, ...Object.keys(IMPORTED_SHA256)]) {
      const edited = (file: string) => (file === name ? `${committed(file)} ` : committed(file))
      expect(driftedFiles(edited)).toEqual([name])
    }
    // The README is its own template outside the checksum block, so a stale
    // checksum is the README drift that matters.
    const staleSum = (file: string) => (file === "README.md" ? committed(file).replace(/(\| names\.json \| `)[0-9a-f]/, "$1x") : committed(file))
    expect(staleSum("README.md")).not.toBe(committed("README.md"))
    expect(driftedFiles(staleSum)).toEqual(["README.md"])
    expect(driftedFiles((file) => file === "SHA256SUMS" ? `${committed(file)} ` : committed(file))).toEqual(["SHA256SUMS"])
  })

  test("Agent Plugins package vectors match SHA256SUMS and ck.json member digests", () => {
    const dir = join(VECTOR_DIR, "agent-plugins-v1")
    const paths = memberPaths(dir).filter((path) => path !== "SHA256SUMS")
    const checksums = paths.map((path) => `${sha256Hex(readFileSync(join(dir, path)))}  ${path}\n`)
    expect(readFileSync(join(dir, "SHA256SUMS"), "utf8")).toBe(checksums.join(""))

    const cases = readdirSync(dir, { withFileTypes: true }).filter((entry) => entry.isDirectory())
    expect(cases.length).toBeGreaterThan(0)
    for (const { name } of cases) {
      const pkg = join(dir, name)
      const { files } = JSON.parse(readFileSync(join(pkg, "ck.json"), "utf8"))
      const paths = memberPaths(pkg)
      expect(paths).toContain("expected.json")
      const members = paths.filter((path) => path !== "ck.json" && path !== "expected.json").map((path) => {
        const bytes = readFileSync(join(pkg, path))
        return { path, sha256: sha256Hex(bytes), bytes: bytes.length }
      })
      expect({ name, files }).toEqual({ name, files: members })
    }
  })
})

describe("ck-catalog-v1 ability manifest join", () => {
  test("packages the ordinary manifest bytes with matching catalog fields", () => {
    const vector = JSON.parse(committed("ability-package.json")) as {
      cases: { name: string; manifest_text: string; guide_file: { path: string; bytes_base64: string }; ability_file?: { path: string; bytes_base64: string }; expect: unknown }[]
    }
    const entry = vector.cases.find(({ name }) => name === "ability_with_manifest_join")!
    expect(entry.expect).toEqual({ ok: true })
    expect(entry.ability_file?.path).toBe("ability.json")
    const bytes = Buffer.from(entry.ability_file!.bytes_base64, "base64")
    expect(bytes).toEqual(readFileSync(join(VECTOR_DIR, "app-commands-v1/valid-manifest-ordinary/input.json")))
    const ability = JSON.parse(bytes.toString("utf8"))
    const catalog = JSON.parse(entry.manifest_text)
    const fixture = JSON.parse(committed("app-commands-v1/valid-manifest-ordinary/ck.json"))
    expect(catalog.name).toBe(ability.name)
    expect(catalog.version).toBe(ability.version)
    expect(catalog.body.ability.platforms).toEqual(ability.platforms)
    expect(catalog.body.ability.actions).toEqual({ reads: 1, acts: 0 })
    expect(catalog.body.ability.actions).toEqual(fixture.body.ability.actions)
    expect(catalog.body.ability.platforms).toEqual(fixture.body.ability.platforms)
    expect(ability.operations).toHaveLength(1)
    expect(ability.operations[0].acts).toBe(false)
    expect(catalog.files.find(({ path }: { path: string }) => path === "ability.json")).toEqual({
      path: "ability.json", sha256: sha256Hex(bytes), bytes: bytes.length,
    })
    expect(Buffer.from(entry.guide_file.bytes_base64, "base64").toString()).toContain("demo_read")
    expect(verifyManifest(entry.manifest_text)).toEqual({ ok: true })
    const legacy = vector.cases.find(({ name }) => name === "ability_namespace_and_guide")!
    expect(legacy.ability_file).toBeUndefined()
    expect(JSON.parse(legacy.manifest_text).files.find(({ path }: { path: string }) => path === "ability.json").sha256)
      .toBe("ca3d163bab055381827226140568f3bef7eaac187cebd76878e0b63e9e442356")
  })
})

describe("ck-catalog registry root set", () => {
  test("the genesis names the original online signer without changing its old status signature", () => {
    const statements = JSON.parse(committed("statements.json"))
    expect(statements).not.toHaveProperty("ck-registry-key/v1")
    const { reply, cases } = statements["ck-registry-key/v2"] as {
      reply: { schema: string; registry: string; keys: { statement: RegistryKeyStatement; signature: string }[] }
      cases: { name: string; statement: RegistryKeyStatement; canonical: string; signing_input_hex: string; signature: string }[]
    }
    expect(reply.schema).toBe("ck-registry-keys/v2")
    expect(reply.registry).toBe("https://catalog.cortexkit.io")
    const genesis = cases.find(({ name }) => name === "genesis")!
    expect(genesis.statement).toEqual({
      schema: "ck-registry-key/v2", registry: reply.registry, root_id: "root-1",
      key_id: "test-registry-1", public_key: TEST_REGISTRY_KEY_1.publicKeyHex, valid_from: "2026-10-14T09:00:00Z",
    })
    expect(reply.keys[0]).toEqual({ statement: genesis.statement, signature: genesis.signature })
    expect(genesis.canonical).toBe(jcs(genesis.statement))
    const input = Buffer.from(`ck-registry-key/v2\0${genesis.canonical}`, "utf8")
    expect(genesis.signing_input_hex).toBe(input.toString("hex"))
    expect(genesis.signature).toMatch(/^[a-f0-9]{128}$/)
    expect(verifyHex(TEST_REGISTRY_ROOT.publicKeyHex, input, genesis.signature)).toBe(true)
    expect(verifyHex(TEST_REGISTRY_KEY_1.publicKeyHex, input, genesis.signature)).toBe(false)
    const { records } = JSON.parse(committed("status.json"))
    const original = records.find(({ id }: { id: string }) => id === "s1")
    expect(original.record.registry_key_id).toBe(genesis.statement.key_id)
    expect(original.signature).toBe("bbcf57f2860c880266f59c0e168c1a60e4a48be6b63a057f67c2749c840b34ef83ad9f6bbef062690c2da9a927ffb5c116cec8addc83a65ba42c1571dd52630c")
    expect(verifyHex(genesis.statement.public_key, Buffer.from(original.signing_input_hex, "hex"), original.signature)).toBe(true)
  })

  test("the root must authenticate even a replay, and a valid signature does not excuse a conflict", () => {
    const { cases } = JSON.parse(committed("statements.json"))["ck-registry-key/v2"] as {
      cases: { name: string; pinned: RegistryPin; statement_text: string; canonical: string; signature: string }[]
    }
    const named = (name: string) => cases.find((vector) => vector.name === name)!
    const replay = named("byte_identical_replay")
    const reformatted = named("reformatted_replay")
    const bad = named("bad_signature_on_replay")
    expect(reformatted.statement_text).not.toBe(replay.statement_text)
    expect(reformatted.canonical).toBe(replay.canonical)
    expect(reformatted.signature).toBe(replay.signature)
    for (const vector of [replay, reformatted]) {
      expect(applyRegistryKey(vector.pinned, vector.statement_text, vector.signature)).toEqual({ ok: true, result: "duplicate" })
    }
    expect(bad.statement_text).toBe(replay.statement_text)
    expect(applyRegistryKey(bad.pinned, bad.statement_text, bad.signature)).toEqual({ ok: false, code: "signature_invalid" })
    const alias = named("pinned_root_public_key")
    expect(verifyHex(TEST_REGISTRY_ROOT.publicKeyHex, signingInput("ck-registry-key/v2", alias.canonical), alias.signature)).toBe(true)
    expect(applyRegistryKey(alias.pinned, alias.statement_text, alias.signature)).toEqual({ ok: false, code: "key_conflict", field: "public_key" })
  })

  test("status checks the signer role after membership and before signature", () => {
    const sample = JSON.parse(committed("status.json")) as {
      trust: StatusTrust
      apply_order: string[]
      apply_cases: { name: string; held: string | null; incoming_text: string; signature: string; pinned: Parameters<typeof applyStatus>[4] }[]
    }
    expect(sample.apply_order.slice(0, 5)).toEqual(["status_invalid", "key_unknown", "signer_not_allowed", "signature_invalid", "record_mismatch"])
    const evaluate = (name: string) => {
      const { held, incoming_text, signature, pinned } = sample.apply_cases.find((vector) => vector.name === name)!
      return applyStatus(held, incoming_text, signature, sample.trust, pinned)
    }
    expect(evaluate("root_signed_tombstone")).toEqual({ ok: true, result: "applied" })
    expect(evaluate("online_signed_tombstone")).toEqual({ ok: false, code: "signer_not_allowed" })
    expect(evaluate("root_signed_available")).toEqual({ ok: false, code: "signer_not_allowed" })
    expect(evaluate("unknown_signer_before_role")).toEqual({ ok: false, code: "key_unknown" })
    expect(evaluate("signer_role_before_signature")).toEqual({ ok: false, code: "signer_not_allowed" })
  })

  test("a compromised signer cannot introduce the same backdated record that another client already holds", () => {
    const statements = JSON.parse(committed("statements.json"))["ck-registry-key/v2"]
    const compromise = statements.cases.find(({ name }: { name: string }) => name === "compromise_before_genesis")
    expect(applyRegistryKey(compromise.pinned, compromise.statement_text, compromise.signature)).toEqual({ ok: true, result: "accepted" })
    const sample = JSON.parse(committed("status.json"))
    const unheld = sample.apply_cases.find(({ name }: { name: string }) => name === "unheld_backdated_record_from_compromised_key")
    const held = sample.apply_cases.find(({ name }: { name: string }) => name === "held_record_from_compromised_key")
    expect(held.incoming_text).toBe(unheld.incoming_text)
    expect(held.signature).toBe(unheld.signature)
    expect(held.held).toBe(unheld.incoming_text)
    expect(JSON.parse(unheld.incoming_text).changed_at < compromise.statement.compromised_from).toBe(true)
    const trust = { ...sample.trust, online_keys: [compromise.statement] }
    expect(applyStatus(unheld.held, unheld.incoming_text, unheld.signature, trust, unheld.pinned)).toEqual({ ok: false, code: "key_revoked" })
    expect(applyStatus(held.held, held.incoming_text, held.signature, trust, held.pinned)).toEqual({ ok: true, result: "duplicate" })
    const replacement = sample.apply_cases.find(({ name }: { name: string }) => name === "replacement_online_key")
    const previous = JSON.parse(replacement.held)
    const current = JSON.parse(replacement.incoming_text)
    expect(current).toEqual({ ...previous, registry_key_id: "test-registry-2", sequence: previous.sequence + 1 })
    expect(applyStatus(replacement.held, replacement.incoming_text, replacement.signature, { ...trust, online_keys: replacement.online_keys }, replacement.pinned)).toEqual({ ok: true, result: "applied" })
  })
})

describe("ck-catalog-v1 skill packages", () => {
  type Case = { name: string; manifest_text: string; members?: { path: string; content: string }[]; expect: SkillPackageOutcome }
  const vector = () => JSON.parse(committed("skill-package.json")) as { schema: string; cases: Case[] }
  const docRefusal = (field: string, reason: string): SkillPackageOutcome => ({
    ok: false, status: 422, error: { code: "manifest_invalid", detail: { document: "SKILL.md", field, reason } },
  })
  const ckRefusal = (field: string): SkillPackageOutcome => ({
    ok: false, status: 422, error: { code: "manifest_invalid", detail: { field } },
  })
  const named = (cases: Case[], name: string) => cases.find((entry) => entry.name === name)!
  const skillMdOf = (entry: Case) => entry.members!.find((member) => member.path === "SKILL.md")!.content

  test("pins the case list and expected outcomes", () => {
    const data = vector()
    expect(data.schema).toBe("ck-catalog-v1/skill-package")
    expect(data.cases.map(({ name, expect: outcome }) => [name, outcome])).toEqual([
      ["valid_skill", { ok: true }],
      ["valid_unprefixed_name", { ok: true }],
      ["valid_description_1024_code_points", { ok: true }],
      ["valid_front_matter_8192_bytes", { ok: true }],
      ["name_missing", docRefusal("", "member_missing")],
      ["name_not_string", docRefusal("/name", "wrong_type")],
      ["name_catalog_mismatch", docRefusal("/name", "catalog_mismatch")],
      ["description_missing", docRefusal("", "member_missing")],
      ["description_not_string", docRefusal("/description", "wrong_type")],
      ["description_empty", docRefusal("/description", "length_out_of_range")],
      ["description_1025_code_points", docRefusal("/description", "length_out_of_range")],
      ["no_front_matter", docRefusal("", "front_matter_invalid")],
      ["front_matter_alias", docRefusal("", "front_matter_invalid")],
      ["front_matter_anchor", docRefusal("", "front_matter_invalid")],
      ["front_matter_custom_tag", docRefusal("", "front_matter_invalid")],
      ["front_matter_duplicate_key", docRefusal("", "front_matter_invalid")],
      ["front_matter_list", docRefusal("", "front_matter_invalid")],
      ["front_matter_8193_bytes", docRefusal("", "too_large")],
      ["entry_not_skill_md", ckRefusal("body.entry")],
      ["scripts_not_empty", ckRefusal("body.scripts")],
      ["requires_packages_not_empty", ckRefusal("requires.packages")],
      ["persona_names_catalog_skill", { ok: true }],
    ])
  })

  test("matches files to members and keeps the skill and persona shapes", () => {
    const cases = vector().cases
    for (const entry of cases.filter((item) => item.members !== undefined)) {
      const manifest = JSON.parse(entry.manifest_text)
      expect(manifest.kind).toBe("skill")
      expect(verifyManifest(entry.manifest_text)).toEqual({ ok: true })
      expect(manifest.files).toEqual(entry.members!.map(({ path, content }) => ({
        path, bytes: Buffer.byteLength(content), sha256: sha256Hex(content),
      })))
      expect(verifySkillPackagePublish(entry.manifest_text, entry.members!)).toEqual(entry.expect)
    }

    const valid = JSON.parse(named(cases, "valid_skill").manifest_text)
    expect(valid.name).toBe("@example/skill-greeting")
    expect(valid.body).toEqual({ entry: "SKILL.md", audience: "user", scripts: [] })
    expect(named(cases, "valid_skill").members!.map(({ path }) => path)).toEqual(["SKILL.md", "scripts/greet.sh", "references/phrases.md"])

    const unprefixed = named(cases, "valid_unprefixed_name")
    expect(JSON.parse(unprefixed.manifest_text).name).toBe("@example/mutation-proof")
    expect(skillMdOf(unprefixed).startsWith("---\nname: mutation-proof\n")).toBe(true)

    const descriptionLine = (entry: Case) => skillMdOf(entry).split("\n").find((line) => line.startsWith("description: "))!.slice("description: ".length)
    const atLimit = descriptionLine(named(cases, "valid_description_1024_code_points"))
    const overLimit = descriptionLine(named(cases, "description_1025_code_points"))
    expect(Array.from(atLimit)).toHaveLength(1024)
    // More than 1,024 UTF-16 units and more than 1,024 UTF-8 bytes, so readers counting either fail.
    expect(atLimit.length).toBe(1025)
    expect(Buffer.byteLength(atLimit, "utf8")).toBe(1028)
    expect(Array.from(atLimit).some((ch) => ch.codePointAt(0)! > 0xffff)).toBe(true)
    expect(Array.from(overLimit)).toHaveLength(1025)
    expect(Array.from(overLimit).slice(0, 2).join("")).toBe("é😀")

    const innerFrontMatterBytes = (entry: Case) => {
      const text = skillMdOf(entry)
      const open = text.indexOf("---\n") + 4
      return Buffer.byteLength(text.slice(open, text.indexOf("\n---\n", open) + 1), "utf8")
    }
    expect(innerFrontMatterBytes(named(cases, "valid_front_matter_8192_bytes"))).toBe(8192)
    expect(innerFrontMatterBytes(named(cases, "front_matter_8193_bytes"))).toBe(8193)

    // Unchanged from Amendment 7's skill-retired.json (no members list, byte-identical manifest_text).
    const persona = named(cases, "persona_names_catalog_skill")
    expect(persona).toEqual({
      name: "persona_names_catalog_skill",
      manifest_text: persona.manifest_text,
      expect: { ok: true },
    })
    expect(sha256Hex(persona.manifest_text)).toBe("24e6eee8a2cd04a69b3ab772da9ac4f28ec7c57aba94dbcbc69d1868bcadac5e")
    const personaManifest = JSON.parse(persona.manifest_text)
    expect(personaManifest.kind).toBe("persona")
    expect(personaManifest.body.skills).toEqual([{ skill: "@example/skill-notes", need: "mandatory" }])
    expect(personaManifest.requires.packages).toEqual({ "@example/skill-notes": "^1" })
  })

  test("the shared front-matter checker reproduces every plugin skill fixture outcome", () => {
    const dir = join(VECTOR_DIR, "agent-plugins-v1")
    const caseNames = readdirSync(dir, { withFileTypes: true }).filter((entry) => entry.isDirectory()).map((entry) => entry.name).sort()
    expect(caseNames.length).toBeGreaterThan(0)

    const refusedSkillCases: string[] = []
    let skillFiles = 0
    for (const name of caseNames) {
      const pkgDir = join(dir, name)
      const expected = JSON.parse(readFileSync(join(pkgDir, "expected.json"), "utf8")) as {
        ok: boolean
        error?: { detail?: { document?: string; field?: string; reason?: string } }
      }
      for (const skill of readdirSync(join(pkgDir, "skills"), { withFileTypes: true })) {
        if (!skill.isDirectory()) continue
        const relPath = `skills/${skill.name}/SKILL.md`
        const bytes = readFileSync(join(pkgDir, relPath))
        const result = checkSkillFrontMatter(relPath, bytes, { kind: "plugin-skill", folder: skill.name })
        skillFiles++
        const detail = expected.error?.detail
        if (!expected.ok && detail?.document === relPath) {
          if (typeof detail.field !== "string" || typeof detail.reason !== "string") throw new Error(`${name}/${relPath}: incomplete expected detail`)
          expect(result).toEqual({ ok: false, detail: { document: relPath, field: detail.field, reason: detail.reason } })
          refusedSkillCases.push(name)
        } else if (!result.ok) {
          throw new Error(`${name}/${relPath}: expected valid plugin skill front matter, got ${JSON.stringify(result.detail)}`)
        }
      }
    }
    expect(skillFiles).toBeGreaterThan(0)
    expect(refusedSkillCases.sort()).toEqual([
      "invalid-skill-folder-mismatch",
      "invalid-skill-front-matter-8193",
      "invalid-skill-front-matter-alias",
      "invalid-skill-front-matter-anchor",
      "invalid-skill-front-matter-custom-tag",
      "invalid-skill-front-matter-duplicate-key",
      "invalid-skill-front-matter-list",
      "invalid-skill-name-missing",
      "invalid-skill-name-number",
      "invalid-skill-no-front-matter",
      "invalid-skill-not-utf8",
    ])
  })
})

describe("ck-catalog-v1 GitHub skills", () => {
  type ManifestOutcome = { ok: true } | { ok: false; code: "manifest_invalid"; detail: { field: string } }
  const vectors = () => JSON.parse(committed("github-skills.json")) as {
    schema: string
    references: { name: string; reference: Record<string, unknown>; expect: ManifestOutcome }[]
    bodies: { name: string; manifest_text: string; expect: ManifestOutcome }[]
    content_hashes: { name: string; files: GithubSkillFile[]; expect: ReturnType<typeof githubSkillContentHash> }[]
  }
  const outcomes = (cases: { name: string; expect: ManifestOutcome }[]) => cases.map(({ name, expect: result }) => [
    name, result.ok ? "accepted" : `${result.code}:${result.detail.field}`,
  ])
  const refused = (field: string) => `manifest_invalid:body.skills[].${field}`

  test("pins the accepted reference grammar and each refusal field", () => {
    const vector = vectors()
    expect(vector.schema).toBe("ck-catalog-v1/github-skills")
    expect(outcomes(vector.references)).toEqual([
      ["valid_reference", "accepted"],
      ["repo_punctuation", "accepted"],
      ["malformed_owner", refused("skill")],
      ["uppercase_repo", refused("skill")],
      ["dot_repo", refused("skill")],
      ["dot_dot_repo", refused("skill")],
      ["invalid_skill_folder", refused("skill")],
      ["missing_commit", refused("commit")],
      ["short_commit", refused("commit")],
      ["non_hex_commit", refused("commit")],
      ["uppercase_commit", refused("commit")],
      ["missing_content_sha256", refused("content_sha256")],
      ["malformed_content_sha256", refused("content_sha256")],
      ["uppercase_content_sha256", refused("content_sha256")],
      ["unknown_reference_member", refused("hint")],
    ])
    for (const { reference, expect: result } of vector.references) {
      expect(githubSkillReferenceField(reference)).toBe(result.ok ? undefined : result.detail.field)
    }
    const base = vector.references[0].reference
    const maxName = (owner: number, repo: number, folder: number) => `github:${"a".repeat(owner)}/${"b".repeat(repo)}#${"c".repeat(folder)}`
    expect(githubSkillReferenceField({ ...base, skill: maxName(39, 100, 64) })).toBeUndefined()
    for (const skill of [maxName(40, 100, 64), maxName(39, 101, 64), maxName(39, 100, 65), `${base.skill}\n`]) {
      expect(githubSkillReferenceField({ ...base, skill })).toBe("body.skills[].skill")
    }
  })

  test("pins persona and plugin skill syntax, bindings and duplicate identity", () => {
    const { references, bodies } = vectors()
    expect(outcomes(bodies)).toEqual([
      ["persona_github_and_catalog", "accepted"],
      ["plugin_github_and_catalog", "accepted"],
      ["persona_bad_name", refused("skill")],
      ["plugin_bad_name", refused("skill")],
      ["persona_missing_commit", refused("commit")],
      ["persona_missing_hash", refused("content_sha256")],
      ["plugin_missing_commit", refused("commit")],
      ["plugin_missing_hash", refused("content_sha256")],
      ["plugin_unknown_member", refused("hint")],
      ["persona_catalog_commit", refused("commit")],
      ["persona_catalog_hash", refused("content_sha256")],
      ["persona_duplicate_skill", "manifest_invalid:body.skills"],
      ["plugin_duplicate_skill", "manifest_invalid:body.skills"],
    ])
    const manifests = Object.fromEntries(bodies.map(({ name, manifest_text }) => [name, JSON.parse(manifest_text)]))
    const repoSkill = references[0].reference
    const catalogSkill = "@example-org/skill-local-notes"
    expect(manifests.persona_github_and_catalog.body.skills).toEqual([
      { ...repoSkill, need: "mandatory" }, { skill: catalogSkill, need: "optional", delivery: "search" },
    ])
    expect(manifests.plugin_github_and_catalog.body.skills).toEqual([catalogSkill, repoSkill])
    expect(manifests.persona_bad_name.body.skills[0].skill).toBe("GitHub:example-org/demo-skills#folder-check")
    for (const name of ["persona_github_and_catalog", "plugin_github_and_catalog"]) {
      expect(manifests[name].requires.packages).toEqual({ [catalogSkill]: "^1" })
    }
    for (const name of ["persona_duplicate_skill", "plugin_duplicate_skill"]) {
      const [first, second] = manifests[name].body.skills
      expect(first.skill).toBe(repoSkill.skill)
      expect(second.skill).toBe(first.skill)
      expect(second.commit).not.toBe(first.commit)
    }
  })

  test("pins listing bytes and hashes, including UTF-8 rather than UTF-16 path ordering", () => {
    expect(committed("github-skills.json")).not.toContain("\x7f")
    const { content_hashes } = vectors()
    expect(content_hashes.map(({ name }) => name)).toEqual([
      "single_file", "nested_executable_utf8", "symlink_entry", "submodule_entry", "control_byte_in_path", "delete_byte_in_path",
    ])
    const [single, mixed, ...unsupported] = content_hashes
    expect(single.expect).toEqual({
      ok: true,
      listing: "100644 9faf4e9a459214f416c9d94b5dbd058592d558c3addf3c8841e02fc70421f829 SKILL.md\n",
      content_sha256: "3a092ab9f86a203ac85e50e33db67a417be48fe500eace6ed4e25a7f45645eed",
    })
    expect(mixed.expect).toEqual({
      ok: true,
      listing: [
        "100644 8c2c2ee37fc5b84f03f8940df246227170ca477c49ce40a3a1238437c5646921 SKILL.md",
        "100644 2a48be841ed851f223302fbec16bcb3dbed3ae2e30c61342fbb92cda677da05c references/nested/notes.md",
        "100644 8008a9b3396f86af1d82b7e0b42327cc7eb5ae29734cf16f980f9c5578a7ab0b references/Ｆ.txt",
        "100644 eeac6e81a01516e2cbf4246dfe28efbef76a54c0acddfb2e011325d4f437cf14 references/📝.txt",
        "100755 d037a0765dd455708fe98ee4cd02e0e7671e2e627af0290ac5fc6b13dec6b10c scripts/example.sh",
        "",
      ].join("\n"),
      content_sha256: "58ef8d800cac51d599e65ca651789b5eec4802772f97b3082f080ced4e23dc91",
    })
    for (const entry of unsupported) {
      expect(entry.expect).toEqual({ ok: false, code: "skill_source_unsupported" })
    }
    for (const { files, expect: result } of content_hashes) expect(githubSkillContentHash(files)).toEqual(result)
    expect(githubSkillContentHash([...mixed.files].reverse())).toEqual(mixed.expect)
  })
})

describe("ck-catalog-v1 card proof shapes", () => {
  test("pins the forwarded facts, the byte-limit cases, and each card status shape", () => {
    const { cases } = JSON.parse(committed("card-proof.json")) as {
      cases: { name: string; method: string; reply: Record<string, unknown>; expect?: unknown }[]
    }
    const check = cases.filter(({ method }) => method === "catalog_consumer.check")
    expect(check.map(({ name }) => name)).toEqual(["card_facts_pass_through", "card_facts_at_16_kib", "card_facts_over_16_kib"])
    const [accepted, atLimit, oversized] = check
    expect(accepted.expect).toEqual({ ok: true })
    expect(accepted.reply).toEqual({
      ok: true,
      card_section: expect.any(String),
      card_facts: {
        basal_id: "cortexkit--flow-board-tidy", version: 3, code_hash: expect.stringMatching(/^[a-f0-9]{64}$/),
        audience: { kind: "agent", id: "test-agent" }, agent_id: "test-agent",
      },
    })
    expect(Buffer.byteLength(JSON.stringify(atLimit.reply.card_facts))).toBe(16_384)
    expect(atLimit.expect).toEqual({ ok: true })
    expect(Buffer.byteLength(JSON.stringify(oversized.reply.card_facts))).toBe(16_385)
    expect(oversized.expect).toEqual({ ok: false, code: "card_facts_too_large", field: "card_facts" })

    const status = cases.filter(({ method }) => method === "catalog.card_status").map(({ reply }) => reply)
    const stored = { subject: { name: "@cortexkit/flow-board-tidy", version: "1.0.0" }, facts: { prefrontal: accepted.reply.card_facts } }
    expect(status).toEqual([
      { state: "approved", ...stored, answered_at_ms: expect.any(Number) },
      { state: "declined", ...stored, answered_at_ms: expect.any(Number) },
      { state: "pending", ...stored },
      { state: "expired", ...stored },
      { state: "unknown" },
    ])
  })
})

describe("ck-catalog-v1 install-card picks", () => {
  type Picks = { sections: { key: string; min: number; max: number; options: { id: string; label: string }[] }[] }
  const vector = JSON.parse(committed("card-picks.json")) as {
    schema: string
    cases: { name: string; method?: string; reply?: { card_picks?: Picks }; request?: unknown; expect?: unknown }[]
  }
  const cases = Object.fromEntries(vector.cases.map((entry) => [entry.name, entry]))
  const card_picks = cases.check_answer_with_picks.reply!.card_picks!
  const picks_digest = sha256Hex(jcs(card_picks))
  const selections = { calendar: ["cal-personal", "also-bound"], digest: ["room-updates"] }
  const approve = { choice: "approve", selections, picks_digest }

  test("pins the check, served digest, answers, and approved status", () => {
    const proof = JSON.parse(committed("card-proof.json")) as {
      cases: { name: string; reply: Record<string, unknown> }[]
    }
    const proofCheck = proof.cases.find(({ name }) => name === "card_facts_pass_through")!.reply
    const proofStatus = proof.cases.find(({ name }) => name === "card_status_approved")!.reply
    expect(vector.schema).toBe("ck-catalog-v1/card-picks")
    expect(Object.keys(cases)).toHaveLength(13)
    expect(cases.check_answer_with_picks).toEqual({
      name: "check_answer_with_picks", method: "catalog_consumer.check", expect: { ok: true },
      reply: { ...proofCheck, card_picks: { sections: [
        {
          kind: "ability", key: "calendar", label: "Calendars this pack may read", provider_module: "cerebellum",
          min: 1, max: 3,
          options: [
            { id: "also-bound", label: "Work calendar" },
            { id: "cal-personal", label: "Personal (iCloud)" },
            { id: "cal-shared", label: "Shared calendar" },
          ],
        },
        {
          kind: "destination", key: "digest", label: "Room for the daily digest", min: 1, max: 1,
          options: [{ id: "room-planning", label: "Planning" }, { id: "room-updates", label: "Updates" }],
        },
      ] } },
    })
    expect(picks_digest).toMatch(/^[a-f0-9]{64}$/)
    expect(cases.served_card.reply).toEqual({ card_picks, picks_digest })
    expect(cases.approve_answer).toEqual({ name: "approve_answer", request: approve, expect: { ok: true } })
    expect(cases.decline_answer).toEqual({ name: "decline_answer", request: { choice: "decline" }, expect: { ok: true } })
    expect(cases.card_status_approved).toEqual({
      name: "card_status_approved", method: "catalog.card_status", reply: { ...proofStatus, picks_digest, selections: { prefrontal: selections } },
    })
  })

  test("accepts an explicit empty selection for an optional section", () => {
    const [calendar, room] = card_picks.sections
    const optionalPicks = { sections: [calendar, { ...room, min: 0 }] }
    const optionalDigest = sha256Hex(jcs(optionalPicks))
    expect(cases.approve_answer_empty_optional_section).toEqual({
      name: "approve_answer_empty_optional_section",
      request: { choice: "approve", selections: { ...selections, digest: [] }, picks_digest: optionalDigest },
      expect: { ok: true },
      served_card: { card_picks: optionalPicks, picks_digest: optionalDigest },
    })
  })

  test("refuses the old digest and shows the re-read with one selected option removed", () => {
    const [calendar, room] = card_picks.sections
    const reRaised = { sections: [{ ...calendar, options: [calendar.options[0], calendar.options[2]], max: 2 }, room] }
    const newDigest = sha256Hex(jcs(reRaised))
    expect(newDigest).not.toBe(picks_digest)
    expect(cases.card_changed).toEqual({
      name: "card_changed", request: approve, expect: { code: "card_changed", detail: {} },
      served_card: { card_picks: reRaised, picks_digest: newDigest },
    })
  })

  test("refuses each invalid selection in the named section", () => {
    const invalid = [
      ["pick_invalid_unknown_id", "calendar", { ...selections, calendar: ["cal-unknown"] }],
      ["pick_invalid_duplicate_id", "calendar", { ...selections, calendar: ["also-bound", "also-bound"] }],
      ["pick_invalid_too_many_picks", "digest", { ...selections, digest: ["room-planning", "room-updates"] }],
      ["pick_invalid_missing_required_section", "digest", { calendar: selections.calendar }],
    ] as const
    for (const [name, section, badSelections] of invalid) {
      expect(cases[name]).toEqual({
        name, request: { ...approve, selections: badSelections }, expect: { code: "pick_invalid", detail: { section } },
      })
    }
  })

  test("isolates the section-count and option-count refusals", () => {
    for (const [name, count, totalOptions] of [
      ["card_picks_too_many_sections", 17, 20], ["card_picks_too_many_options", 2, 501],
    ] as const) {
      const { method, reply, expect: refusal } = cases[name]
      const picks = reply!.card_picks!
      expect(method).toBe("catalog_consumer.check")
      expect(refusal).toEqual({ code: "card_picks_too_large", detail: { field: "card_picks" } })
      expect(picks.sections).toHaveLength(count)
      expect(new Set(picks.sections.map(({ key }) => key)).size).toBe(count)
      expect(picks.sections.reduce((total, { options }) => total + options.length, 0)).toBe(totalOptions)
      expect(Buffer.byteLength(JSON.stringify(picks))).toBeLessThanOrEqual(256 * 1024)
      for (const { min, max, options } of picks.sections) {
        expect(options.length).toBeGreaterThanOrEqual(1)
        expect(options.length).toBeLessThanOrEqual(500)
        expect(min).toBeLessThanOrEqual(max)
        expect(max).toBeLessThanOrEqual(options.length)
        expect(new Set(options.map(({ id }) => id)).size).toBe(options.length)
      }
    }
  })
})

describe("ck-catalog-v1 flow body variants", () => {
  test("includes a signed module flow and both flow archives", () => {
    const vector = JSON.parse(committed("record.json")) as {
      packages: Record<string, { manifest_text: string; archive_base64: string; members: { path: string; content: string; sha256: string; bytes: number }[] }>
      valid: { name: string; package: string; canonical: string; signature: string; key_fingerprint: string }[]
      cases: { name: string; package: string; served_text: string; signature: string; expect: unknown }[]
    }
    const pkg = vector.packages.flow_module
    const manifest = JSON.parse(pkg.manifest_text)
    expect(manifest.name).toBe("@example/hello-module-flow")
    expect(manifest.kind).toBe("flow")
    expect(manifest.body).toEqual({ manifest: "flow.json", module: "flow.wasm" })
    const wasm = Buffer.from([0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00])
    const moduleMember = pkg.members.find((m) => m.path === "flow.wasm")!
    expect(Buffer.from(moduleMember.content)).toEqual(wasm)
    expect(moduleMember.bytes).toBe(8)
    expect(moduleMember.sha256).toBe(sha256Hex(wasm))
    expect(manifest.files).toContainEqual({ path: "flow.wasm", sha256: sha256Hex(wasm), bytes: 8 })

    const signed = vector.valid.find((record) => record.name === "flow_module_record")!
    expect(signed.package).toBe("flow_module")
    expect(signed.key_fingerprint).toBe(TEST_KEY_1.fingerprint)
    expect(JSON.parse(signed.canonical)).toMatchObject({ name: "@example/hello-module-flow", public_key: TEST_KEY_1.publicKeyHex, flow_version: 3 })
    expect(verifyRecord(signed.canonical, signed.signature, FLOW_MODULE_PACKAGE, [TEST_KEY_1.fingerprint])).toEqual({ ok: true })
    const verification = vector.cases.find((c) => c.name === "module_flow_valid")!
    expect(verification.package).toBe("flow_module")
    expect(verification.served_text).toBe(signed.canonical)
    expect(verification.signature).toBe(signed.signature)
    expect(verification.expect).toEqual({ ok: true })

    const archives = JSON.parse(committed("archive.json")) as { cases: { name: string; archive_base64: string; expect: unknown }[] }
    for (const label of ["flow", "flow_module"]) {
      const archiveCase = archives.cases.find((c) => c.name === `${label}_archive`)!
      expect(archiveCase.archive_base64).toBe(vector.packages[label].archive_base64)
      expect(archiveCase.expect).toEqual({ ok: true, member_count: 3 })
      const read = readArchive(Buffer.from(archiveCase.archive_base64, "base64"))
      expect(read.ok).toBe(true)
      if (!read.ok) throw new Error(`archive refused: ${label}`)
      expect([...read.members.keys()]).toEqual(["ck.json", "flow.json", label === "flow" ? "flow.js" : "flow.wasm"])
      if (label === "flow_module") expect(read.members.get("flow.wasm")).toEqual(wasm)
    }
  })

  test("preserves the original skill and script-flow package bytes", () => {
    const vector = JSON.parse(committed("record.json")) as { packages: Record<string, { manifest_text: string; archive_base64: string }> }
    const hashes = {
      skill: ["0e9589220c8da2a19847f8762998ff13edab94b268fc4ee75157b8337ebd91be", "e238dc41dff661632518c120752f3e4d58168acb393fa0ca8f6881e718e0e398"],
      flow: ["ec44fe2e3a506ed0d632a67e1ec6c6a243eb2a180f7d6e321815ca7b4a35042d", "89d6bee3b0bdffaf7646d000e4d98f60181df12e4894159b7cdba5e3ed6a4639"],
    }
    for (const [label, [manifestHash, archiveHash]] of Object.entries(hashes)) {
      expect(sha256Hex(vector.packages[label].manifest_text)).toBe(manifestHash)
      expect(sha256Hex(Buffer.from(vector.packages[label].archive_base64, "base64"))).toBe(archiveHash)
    }
  })

  test("pins exactly one script or module in the standalone flow-body cases", () => {
    const vector = JSON.parse(committed("record.json")) as { flow_body_cases: unknown[] }
    expect(vector.flow_body_cases).toEqual([
      { name: "flow_body_script", body: { manifest: "flow.json", script: "flow.js" }, expect: { ok: true } },
      { name: "flow_body_module", body: { manifest: "flow.json", module: "flow.wasm" }, expect: { ok: true } },
      { name: "flow_body_both", body: { manifest: "flow.json", script: "flow.js", module: "flow.wasm" }, expect: { ok: false, code: "manifest_invalid", field: "body" } },
      { name: "flow_body_neither", body: { manifest: "flow.json" }, expect: { ok: false, code: "manifest_invalid", field: "body" } },
    ])
  })
})

describe("ck-catalog-v1 persona options", () => {
  const { cases } = JSON.parse(committed("persona-v2.json")) as {
    cases: { name: string; manifest_text: string; expect: unknown }[]
  }
  const byName = new Map(cases.map((entry) => [entry.name, entry]))
  const optionCase = (name: string) => byName.get(`persona_v2_option_${name}`)!

  test("accepts omitted and empty options, and options with or without reply tools", () => {
    const root = byName.get("persona_v2_minimal_root")!
    const withTools = optionCase("with_message_tool")
    const withoutTools = optionCase("without_message_tool")
    const empty = optionCase("empty_array")
    for (const entry of [root, withTools, withoutTools, empty]) {
      expect(entry.expect).toEqual({ ok: true })
      expect(verifyManifest(entry.manifest_text)).toEqual({ ok: true })
    }
    expect(JSON.parse(root.manifest_text).body).not.toHaveProperty("options")
    expect(JSON.parse(empty.manifest_text).body.options).toEqual([])
    expect(JSON.parse(withTools.manifest_text).body.options).toEqual([{
      id: "reply_style", title: "Replies", default: "while_working",
      values: [
        { id: "while_working", title: "Answers while working", message_tool: "say" },
        { id: "end_of_turn", title: "Answers at the end of the turn", message_tool: "notify" },
      ],
    }])
    const { options } = JSON.parse(withoutTools.manifest_text).body
    expect(options).toHaveLength(1)
    for (const value of options[0].values) expect(value).not.toHaveProperty("message_tool")
    expect(Buffer.byteLength(options[0].values[1].title, "utf8")).toBe(40)
  })

  test("names the exact field for each option refusal", () => {
    for (const [name, field] of [
      ["not_object", "body.options"],
      ["value_not_object", "body.options[].values"],
      ["unknown_member", "body.options[].hint"],
      ["value_unknown_member", "body.options[].values[].hint"],
      ["duplicate_id", "body.options"],
      ["value_duplicate_id", "body.options[].values"],
      ["missing_default", "body.options[].default"],
      ["unlisted_default", "body.options[].default"],
      ["invalid_message_tool", "body.options[].values[].message_tool"],
      ["mixed_message_tool", "body.options[].values[].message_tool"],
      ["second_message_tool", "body.options[].values[].message_tool"],
      ["too_many_options", "body.options"],
      ["too_few_values", "body.options[].values"],
      ["too_many_values", "body.options[].values"],
      ["invalid_id", "body.options[].id"],
      ["value_invalid_id", "body.options[].values[].id"],
      ["empty_title", "body.options[].title"],
      ["title_with_outer_whitespace", "body.options[].title"],
      ["long_title", "body.options[].title"],
      ["value_long_utf8_title", "body.options[].values[].title"],
      ["control_in_title", "body.options[].title"],
      ["value_bidi_in_title", "body.options[].values[].title"],
    ] as const) {
      const entry = optionCase(name)
      const refusal = { ok: false, code: "manifest_invalid", field }
      expect(entry.expect).toEqual(refusal)
      expect(verifyManifest(entry.manifest_text)).toEqual(refusal)
    }
    const title = JSON.parse(optionCase("value_long_utf8_title").manifest_text).body.options[0].values[1].title
    expect(title.length).toBeLessThan(40)
    expect(Buffer.byteLength(title, "utf8")).toBe(41)
  })
})

describe("ck-catalog-v1 persona inheritance", () => {
  const root = { package: "@x/head", range: "^1" }
  const persona: RegistryVersion = { version: "1.0.0", kind: "persona", status: "available", requires: { capabilities: [], packages: {} } }
  const rootBody = { prompt: "PROMPT.md", capabilities: [], flows: [], skills: [] }

  test("a v2 root persona resolves without adding a package to the closure", () => {
    const head = { ...persona, body: rootBody }
    expect(resolve({ [root.package]: [head] }, root, [])).toEqual({ ok: true, picks: { [root.package]: "1.0.0" } })
  })

  test("resolver refuses built-in package references, including builtin:alfonso", () => {
    const invalid: [RegistryVersion, string][] = [
      [{ ...persona, body: { ...rootBody, extends: "builtin:alfonso" } }, "body.extends"],
      [{ ...persona, body: { ...rootBody, extends: "builtin:mason" } }, "body.extends"],
      [{ ...persona, body: { ...rootBody, extends: "builtin:alfonso" }, requires: { capabilities: [], packages: { "builtin:alfonso": "^1" } } }, "body.extends"],
      [{ ...persona, requires: { capabilities: [], packages: { "builtin:alfonso": "^1" } } }, "requires.packages"],
      [{ ...persona, refs: [{ field: "extends", package: "builtin:alfonso" }] }, "body.extends"],
    ]
    for (const [head, field] of invalid) {
      expect(resolve({ [root.package]: [head] }, root, [])).toEqual({
        ok: false, refusal: { code: "manifest_invalid", package: root.package, field },
      })
    }
  })

  test("package inheritance from the body still requires a declared dependency", () => {
    const base = "@x/base"
    const head = { ...persona, body: { ...rootBody, extends: base } }
    expect(resolve({ [root.package]: [head], [base]: [persona] }, root, [])).toEqual({
      ok: false, refusal: { code: "body_ref_missing", package: root.package, field: "body.extends", ref: base },
    })
  })

  test("record body cases distinguish a v2 root from the removed built-in base", () => {
    const vector = JSON.parse(committed("record.json")) as {
      persona_body_cases: { name: string; body: Record<string, unknown>; expect: unknown }[]
    }
    const cases = new Map(vector.persona_body_cases.map((entry) => [entry.name, entry]))
    expect(cases.get("persona_root")).toMatchObject({ body: rootBody, expect: { ok: true } })
    expect(cases.get("persona_extends_builtin_alfonso")).toMatchObject({
      body: { ...rootBody, extends: "builtin:alfonso" }, expect: { ok: false, code: "manifest_invalid", field: "body.extends" },
    })
  })
})

describe("ck-catalog-v1 starter bundle vector", () => {
  test("includes deterministic package archives and JCS signing input", () => {
    const vector = JSON.parse(committed("starter-bundle.json")) as {
      domain: string
      valid: {
        bundle_json: { records: { record: string; record_member_sha256: string }[] }
        bundle_json_jcs: string
        bundle_signing_input_hex: string
        bundle_archive_base64: string
        bundle_archive_sha256: string
        packages: { kind: string; record_path: string; record_file: unknown; archive_base64: string; archive_sha256: string; record: { canonical: string; signing_input_hex: string }; status: { canonical: string; signing_input_hex: string } }[]
      }
      cases: { name: string; bundle_archive_base64: string; bundle_archive_sha256: string; expect: { ok: boolean; code?: string; field?: string; rule?: string; member?: string; offset?: number } }[]
      persona_manifest_cases: { name: string; manifest_text: string; expect: { ok: boolean; code?: string } }[]
    }
    expect(vector.domain).toBe(DOMAIN_STARTER_BUNDLE)
    expect(jcs(JSON.parse(vector.valid.bundle_json_jcs))).toBe(vector.valid.bundle_json_jcs)
    expect(signingInput(DOMAIN_STARTER_BUNDLE, vector.valid.bundle_json_jcs).toString("hex")).toBe(vector.valid.bundle_signing_input_hex)
    expect(sha256Hex(Buffer.from(vector.valid.bundle_archive_base64, "base64"))).toBe(vector.valid.bundle_archive_sha256)
    expect(vector.valid.packages.map((pkg) => pkg.kind)).toEqual(["persona", "skill"])
    expect(vector.persona_manifest_cases).toHaveLength(1)
    const personaManifestCase = vector.persona_manifest_cases[0]
    expect(personaManifestCase.name).toBe("persona_body_memory_scope")
    expect(JSON.parse(personaManifestCase.manifest_text).body.memory_scope).toBe("project")
    expect(personaManifestCase.expect).toEqual({ ok: false, code: "manifest_invalid" })
    const starterPersona = readArchive(Buffer.from(vector.valid.packages[0].archive_base64, "base64"))
    if (!starterPersona.ok) throw new Error("starter persona archive was refused")
    const starterBody = JSON.parse(starterPersona.members.get("ck.json")!.toString("utf8")).body
    expect(starterBody).toMatchObject({ prompt: "PERSONA.md", capabilities: [], skills: [], flows: [] })
    expect(JSON.parse(personaManifestCase.manifest_text).body).toEqual({ ...starterBody, memory_scope: "project" })
    const recordRows = new Map(vector.valid.bundle_json.records.map((row) => [row.record, row]))
    for (const pkg of vector.valid.packages) {
      expect(sha256Hex(Buffer.from(pkg.archive_base64, "base64"))).toBe(pkg.archive_sha256)
      expect(recordRows.get(pkg.record_path)?.record_member_sha256).toBe(sha256Hex(jcs(pkg.record_file)))
      expect(pkg.record.signing_input_hex).toBe(signingInput("ck-record/v1", pkg.record.canonical).toString("hex"))
      expect(pkg.status.signing_input_hex).toBe(signingInput("ck-status/v1", pkg.status.canonical).toString("hex"))
    }
    const cases = new Map(vector.cases.map((entry) => [entry.name, entry]))
    expect(cases.get("bad_bundle_signature")?.expect).toEqual({ ok: false, code: "signature_invalid" })
    expect(cases.get("bundle_key_not_root_certified")?.expect).toEqual({ ok: false, code: "signature_invalid" })
    expect(cases.get("archive_sha256_mismatch")?.expect).toEqual({ ok: false, code: "record_mismatch", field: "archive_sha256" })
    expect(cases.get("record_member_bytes_changed")?.expect).toEqual({
      ok: false,
      code: "record_mismatch",
      field: "record_member_sha256",
      member: "records/cortexkit/starter-persona/1.0.0.json",
    })
    expect(cases.get("record_missing_status")?.expect).toEqual({ ok: false, code: "status_invalid", field: "status" })
    expect(cases.get("non_ustar_entry")?.expect).toEqual({ ok: false, code: "archive_invalid", rule: "magic", offset: 0 })
    expect(cases.get("path_escaping_entry")?.expect).toMatchObject({ ok: false, code: "archive_invalid", rule: "path_invalid", member: "../outside.txt" })
    expect(cases.get("path_escaping_entry")?.expect.offset).toEqual(expect.any(Number))
    expect(cases.get("extra_unlisted_file")?.expect).toMatchObject({ ok: false, code: "archive_invalid", rule: "member_unlisted", member: "unlisted.txt" })
    expect(cases.get("extra_unlisted_file")?.expect.offset).toEqual(expect.any(Number))
    for (const entry of vector.cases) expect(sha256Hex(Buffer.from(entry.bundle_archive_base64, "base64"))).toBe(entry.bundle_archive_sha256)
  })
})

describe("ck-catalog-v1 prerelease ranges", () => {
  test("rejects prereleases in multi-comparator sets", () => {
    for (const range of [
      "1.3.0-beta.1 >=1.0.0",
      "=1.3.0-beta.1 >=1.0.0",
      ">=1.0.0 1.3.0-beta.1",
      ">=1.0.0 =1.3.0-beta.1",
      "1.3.0-beta.1 =1.3.0-beta.1",
      "1.3.0-beta.1 >=1.0.0 || ^2",
      "^2 || =1.3.0-beta.1 >=1.0.0",
      "1.3.0-beta.1 || =1.3.0-beta.1 >=1.0.0",
    ]) {
      expect(parseRange(range)).toBeNull()
    }
  })

  test("keeps exact prereleases legal in singleton sets", () => {
    const version = parseVersion("1.3.0-beta.1")!
    for (const range of [
      "1.3.0-beta.1",
      "=1.3.0-beta.1",
      "1.3.0-beta.1 || ^2",
      "^2 || =1.3.0-beta.1",
      "1.3.0-beta.1 || =1.4.0-beta.2",
    ]) {
      const parsed = parseRange(range)
      expect(parsed).not.toBeNull()
      expect(satisfies(version, parsed!)).toBe(true)
    }
  })

  test("resolver refuses compound prerelease ranges before candidate matching", () => {
    const range = "1.3.0-beta.1 >=1.0.0"
    const prerelease = { version: "1.3.0-beta.1", kind: "persona" as const, status: "available" as const, requires: { capabilities: [], packages: {} } }
    expect(resolve({ "@x/head": [prerelease] }, { package: "@x/head", range }, [])).toEqual({
      ok: false,
      refusal: { code: "range_invalid", package: "@x/head", range, requested_by: "(root)" },
    })
    expect(resolve({
      "@x/head": [{ ...prerelease, version: "1.0.0", requires: { capabilities: [], packages: { "@x/a": range } } }],
      "@x/a": [prerelease],
    }, { package: "@x/head", range: "^1" }, [])).toEqual({
      ok: false,
      refusal: { code: "range_invalid", package: "@x/a", range, requested_by: "@x/head@1.0.0" },
    })
  })
})

describe("ck-catalog-v1 plugin auth key_provider", () => {
  test("pins the api_key acceptance and the key_provider refusals", () => {
    const vector = JSON.parse(committed("plugin.json")) as {
      schema: string
      cases: { name: string; manifest_text: string; expect: unknown }[]
    }
    expect(vector.schema).toBe("ck-catalog-v1/plugin")
    const cases = new Map(vector.cases.map((entry) => [entry.name, entry]))
    const authOf = (name: string) =>
      (JSON.parse(cases.get(name)!.manifest_text) as { body: { connector: { auth: unknown } } }).body.connector.auth
    expect(authOf("plugin_api_key")).toEqual({ method: "api_key", key_provider: "linear" })
    expect(cases.get("plugin_api_key")!.expect).toEqual({ ok: true })
    expect(authOf("plugin_api_key_missing_key_provider")).toEqual({ method: "api_key" })
    expect(cases.get("plugin_api_key_missing_key_provider")!.expect).toEqual({
      ok: false, code: "manifest_invalid", field: "body.connector.auth.key_provider",
    })
    expect(authOf("plugin_auth_key_provider_with_oauth")).toEqual({
      method: "oauth", oauth_profile: "linear-issues", key_provider: "linear",
    })
    expect(cases.get("plugin_auth_key_provider_with_oauth")!.expect).toEqual({
      ok: false, code: "manifest_invalid", field: "body.connector.auth.key_provider",
    })
  })

  test("pins the key_provider id format: 1-64 bytes of a-z 0-9 _ - .", () => {
    const vector = JSON.parse(committed("plugin.json")) as {
      cases: { name: string; manifest_text: string; expect: unknown }[]
    }
    const cases = new Map(vector.cases.map((entry) => [entry.name, entry]))
    const providerOf = (name: string) =>
      (JSON.parse(cases.get(name)!.manifest_text) as { body: { connector: { auth: { key_provider: string } } } })
        .body.connector.auth.key_provider
    expect(providerOf("plugin_api_key_provider_at_64_bytes")).toHaveLength(64)
    expect(cases.get("plugin_api_key_provider_at_64_bytes")!.expect).toEqual({ ok: true })
    const refused = { ok: false, code: "manifest_invalid", field: "body.connector.auth.key_provider" }
    for (const [name, provider] of [
      ["plugin_api_key_empty_key_provider", ""],
      ["plugin_api_key_provider_over_64_bytes", "a".repeat(65)],
      ["plugin_api_key_provider_uppercase", "Linear"],
      ["plugin_api_key_provider_slash", "linear/issues"],
    ] as const) {
      expect(providerOf(name)).toBe(provider)
      expect(cases.get(name)!.expect).toEqual(refused)
    }
  })

  test("leaves the neighboring auth cases unchanged", () => {
    const vector = JSON.parse(committed("plugin.json")) as {
      cases: { name: string; expect: unknown }[]
    }
    const cases = new Map(vector.cases.map((entry) => [entry.name, entry.expect]))
    expect(cases.get("plugin_auth_secret_member")).toEqual({
      ok: false, code: "manifest_invalid", field: "body.connector.auth.api_key",
    })
    expect(cases.get("plugin_auth_invalid_oauth_profile")).toEqual({
      ok: false, code: "manifest_invalid", field: "body.connector.auth.oauth_profile",
    })
    expect(cases.get("plugin_none_at_title_and_guide_limits")).toEqual({ ok: true })
  })
})

describe("ck-catalog-v1 unknown manifest members", () => {
  test("pins the unknown-member refusal cases and their dotted-path fields", () => {
    const vector = JSON.parse(committed("unknown-member.json")) as {
      schema: string
      cases: { name: string; manifest_text: string; expect: { code?: string; detail?: { field: string }; ok?: boolean } }[]
    }
    expect(vector.schema).toBe("ck-catalog-v1/unknown-member")
    expect(vector.cases.map((entry) => [entry.name, entry.expect.detail?.field ?? "(accepted)"])).toEqual([
      ["flow_top_level_flow_version", "flow_version"],
      ["flow_unknown_body_member", "body.prompt"],
      ["flow_unknown_files_member", "files[].mode"],
      ["manifest_truncated_json", "json"],
      ["manifest_top_level_array", "json"],
      ["skill_unknown_script_member", "body.scripts[].timeout"],
      ["skill_file_bytes_fractional", "files[].bytes"],
      ["skill_file_bytes_exponent", "files[].bytes"],
      ["skill_file_bytes_negative_zero", "files[].bytes"],
      ["skill_file_bytes_above_safe_integer", "files[].bytes"],
      ["skill_summary_unpaired_surrogate", "json"],
      ["skill_version_at_64_bytes", "(accepted)"],
      ["skill_version_over_64_bytes", "version"],
    ])
    for (const entry of vector.cases) {
      if (entry.expect.ok) {
        expect(verifyManifest(entry.manifest_text)).toEqual({ ok: true })
      } else {
        expect(entry.expect.code).toBe("manifest_invalid")
        expect(verifyManifest(entry.manifest_text)).toEqual({ ok: false, code: "manifest_invalid", field: entry.expect.detail!.field })
      }
    }
  })

  test("the top-level case is otherwise the valid script-flow manifest", () => {
    const vector = JSON.parse(committed("unknown-member.json")) as {
      cases: { name: string; manifest_text: string }[]
    }
    const top = vector.cases.find((entry) => entry.name === "flow_top_level_flow_version")!
    const { flow_version, ...rest } = JSON.parse(top.manifest_text) as Record<string, unknown>
    expect(flow_version).toBe(1)
    expect(rest).toEqual(JSON.parse(FLOW_PACKAGE.manifestText))
  })

  test("each skill refusal changes exactly one member of the recorded manifest", () => {
    const vector = JSON.parse(committed("unknown-member.json")) as {
      cases: { name: string; manifest_text: string }[]
    }
    const record = JSON.parse(committed("record.json")) as { packages: { skill: { manifest_text: string } } }
    const base = record.packages.skill.manifest_text
    expect(verifyManifest(base)).toEqual({ ok: true })
    const edits = [
      ["skill_unknown_script_member", '"runs_with": "bash"', '"runs_with": "bash",\n        "timeout": 1'],
      ["skill_file_bytes_fractional", '"bytes": 92', '"bytes": 1.0'],
      ["skill_file_bytes_exponent", '"bytes": 92', '"bytes": 1e0'],
      ["skill_file_bytes_negative_zero", '"bytes": 92', '"bytes": -0'],
      ["skill_file_bytes_above_safe_integer", '"bytes": 92', '"bytes": 9007199254740992'],
      ["skill_summary_unpaired_surrogate", '"summary": "Test-vector skill that says hello"', '"summary": "\\ud800"'],
      ["skill_version_over_64_bytes", '"version": "1.0.0"', `"version": "1.0.0-${"a".repeat(59)}"`],
    ]
    for (const [name, before, after] of edits) {
      const expected = base.replace(before, after)
      expect(expected).not.toBe(base)
      expect(vector.cases.find((entry) => entry.name === name)?.manifest_text).toBe(expected)
    }
    const accepted = vector.cases.find((entry) => entry.name === "skill_version_at_64_bytes")!
    expect(accepted.manifest_text).toBe(base.replace('"version": "1.0.0"', `"version": "1.0.0-${"a".repeat(58)}"`))
    expect(Buffer.byteLength(JSON.parse(accepted.manifest_text).version, "utf8")).toBe(64)
  })

  test("accepts byte counts of zero and 2^53 - 1", () => {
    for (const token of ["0", "9007199254740991"]) {
      expect(verifyManifest(SKILL_PACKAGE.manifestText.replace('"bytes": 92', `"bytes": ${token}`))).toEqual({ ok: true })
    }
  })
})

describe("ck-catalog-v1 ability packages", () => {
  type Case = {
    name: string
    manifest_text: string
    guide_file: { path: string; bytes_base64: string }
    expect: { ok: boolean }
    previous_publish?: string
    browse_entry_ability?: unknown
  }
  const readVector = () => JSON.parse(committed("ability-package.json")) as { schema: string; cases: Case[] }
  const manifestOf = (entry: Case) => JSON.parse(entry.manifest_text) as {
    name: string
    kind: string
    version: string
    files: { path: string; bytes: number; sha256: string }[]
    body: {
      ability: { actions: { reads: number; acts: number }; platforms: string[]; namespace: string }
      capability: { tag: string; guide: string }
    }
  }

  test("pins accepted manifests, derived tags, and the ability browse member", () => {
    const vector = readVector()
    expect(vector.schema).toBe("ck-catalog-v1/ability-package")
    const accepted = vector.cases.filter(({ expect }) => expect.ok)
    expect(accepted.map(({ name }) => name)).toEqual(["ability_minimal", "ability_all_platforms", "ability_third_party", "ability_namespace_and_guide", "ability_with_manifest_join"])
    const [minimal, allPlatforms, thirdParty, named] = accepted
    expect(manifestOf(minimal)).toMatchObject({
      name: "@cortexkit/ability-calendar-read", kind: "ability",
      body: { ability: { platforms: ["macos"], namespace: "calendar" }, capability: { tag: "ability:cortexkit.calendar_read/v1" } },
    })
    expect(manifestOf(thirdParty)).toMatchObject({
      name: "@example-lab/ability-calendar-read", kind: "ability",
      body: { ability: { namespace: "calendar" }, capability: { tag: "ability:example_lab.calendar_read/v1" } },
    })
    const { actions, platforms } = manifestOf(allPlatforms).body.ability
    expect({ actions, platforms }).toEqual({ actions: { reads: 2, acts: 1 }, platforms: ["macos", "linux", "windows"] })
    expect(allPlatforms.browse_entry_ability).toEqual({ reads: 2, acts: 1, platforms: ["macos", "linux", "windows"], namespace: "calendar" })
    const { namespace } = manifestOf(named).body.ability
    expect(Buffer.byteLength(namespace)).toBe(32)
    expect(named.browse_entry_ability).toEqual({ reads: 0, acts: 0, platforms: ["macos"], namespace })
    expect(Buffer.from(named.guide_file.bytes_base64, "base64").toString("utf8")).toContain(namespace)
  })

  test("pins the archive guide bytes independently of each publish outcome", () => {
    const guides = new Map<string, Buffer>()
    for (const entry of readVector().cases) {
      const { path, bytes_base64 } = entry.guide_file
      const bytes = Buffer.from(bytes_base64, "base64")
      expect(manifestOf(entry).files.find((file) => file.path === path)).toEqual({
        path, bytes: bytes.length, sha256: sha256Hex(bytes),
      })
      guides.set(entry.name, bytes)
    }
    expect(guides.get("ability_guide_empty")).toHaveLength(0)
    expect(guides.get("ability_guide_over_16_kib")).toHaveLength(16_385)
    const malformed = guides.get("ability_guide_invalid_utf8")!
    expect(malformed.includes("calendar")).toBe(true)
    expect(() => new TextDecoder("utf-8", { fatal: true }).decode(malformed)).toThrow()
    expect(guides.get("ability_guide_missing_namespace")!.includes("calendar")).toBe(false)
    const wrongCase = guides.get("ability_guide_namespace_wrong_case")!
    expect(wrongCase.includes("Calendar")).toBe(true)
    expect(wrongCase.includes("calendar")).toBe(false)
  })

  test("pins the prior publish for a lowered tag version", () => {
    const cases = new Map(readVector().cases.map((entry) => [entry.name, entry]))
    const declined = cases.get("ability_capability_version_lowered")!
    expect(declined.previous_publish).toBe("ability_all_platforms")
    const prior = cases.get(declined.previous_publish!)!
    expect(prior.expect).toEqual({ ok: true })
    const before = manifestOf(prior)
    const after = manifestOf(declined)
    expect(after.name).toBe(before.name)
    expect([before.version, after.version]).toEqual(["1.0.0", "1.1.0"])
    expect([before.body.capability.tag, after.body.capability.tag]).toEqual([
      "ability:cortexkit.calendar_demo/v2", "ability:cortexkit.calendar_demo/v1",
    ])
  })

  test("pins the publish refusal codes and their detail.field paths", () => {
    const refused = Object.fromEntries(readVector().cases.filter(({ expect }) => !expect.ok).map((entry) => [entry.name, entry.expect]))
    const invalid = (field: string) => ({ ok: false, code: "manifest_invalid", field })
    expect(refused).toEqual({
      ability_wrong_prefix: { ok: false, code: "name_kind_mismatch", field: "name" },
      ability_missing_ability: invalid("body.ability"),
      ability_missing_capability: invalid("body.capability"),
      ability_namespace_missing: invalid("body.ability.namespace"),
      ability_namespace_uppercase: invalid("body.ability.namespace"),
      ability_namespace_leading_digit: invalid("body.ability.namespace"),
      ability_namespace_over_32_bytes: invalid("body.ability.namespace"),
      ability_namespace_then: invalid("body.ability.namespace"),
      ability_capability_wrong_name: { ok: false, code: "capability_name_mismatch", field: "body.capability.tag" },
      ability_capability_version_lowered: { ok: false, code: "capability_version_lowered", field: "body.capability.tag" },
      ability_module_wrong_extension: invalid("body.ability.module"),
      ability_manifest_wrong_basename: invalid("body.ability.manifest"),
      ability_module_not_in_files: invalid("body.ability.module"),
      ability_manifest_not_in_files: invalid("body.ability.manifest"),
      ability_guide_not_in_files: invalid("body.capability.guide"),
      ability_guide_empty: invalid("body.capability.guide"),
      ability_guide_over_16_kib: invalid("body.capability.guide"),
      ability_guide_invalid_utf8: invalid("body.capability.guide"),
      ability_guide_missing_namespace: invalid("body.capability.guide"),
      ability_guide_namespace_wrong_case: invalid("body.capability.guide"),
      ability_platforms_empty: invalid("body.ability.platforms"),
      ability_platforms_duplicate: invalid("body.ability.platforms"),
      ability_platforms_unknown: invalid("body.ability.platforms"),
      ability_actions_negative_reads: invalid("body.ability.actions.reads"),
      ability_actions_fractional_reads: invalid("body.ability.actions.reads"),
      ability_actions_negative_acts: invalid("body.ability.actions.acts"),
      ability_actions_fractional_acts: invalid("body.ability.actions.acts"),
    })
  })
})

describe("ck-catalog-v1 package version limit", () => {
  test("a 64-byte version verifies, a 65-byte version is refused, in manifest and record", () => {
    const atLimit = `1.0.0-${"a".repeat(58)}`
    const overLimit = `1.0.0-${"a".repeat(59)}`
    expect(Buffer.byteLength(atLimit, "utf8")).toBe(64)
    expect(Buffer.byteLength(overLimit, "utf8")).toBe(65)

    const unknown = JSON.parse(committed("unknown-member.json")) as {
      cases: { name: string; manifest_text: string; expect: unknown }[]
    }
    const manifestCases = new Map(unknown.cases.map((entry) => [entry.name, entry]))
    expect(manifestCases.get("skill_version_at_64_bytes")!.expect).toEqual({ ok: true })
    expect(manifestCases.get("skill_version_over_64_bytes")!.expect).toEqual({
      code: "manifest_invalid", detail: { field: "version" },
    })
    expect(verifyManifest(manifestCases.get("skill_version_at_64_bytes")!.manifest_text)).toEqual({ ok: true })
    expect(verifyManifest(manifestCases.get("skill_version_over_64_bytes")!.manifest_text)).toEqual({
      ok: false, code: "manifest_invalid", field: "version",
    })

    const record = JSON.parse(committed("record.json")) as {
      packages: Record<string, { manifest_text: string; archive_base64: string }>
      cases: { name: string; package: string; served_text: string; signature: string; expect: unknown }[]
    }
    const recordCases = new Map(record.cases.map((entry) => [entry.name, entry]))
    const servedVersion = (name: string) => (JSON.parse(recordCases.get(name)!.served_text) as { version: string }).version
    expect(servedVersion("version_at_64_bytes")).toBe(atLimit)
    expect(servedVersion("version_over_64_bytes")).toBe(overLimit)
    expect(recordCases.get("version_at_64_bytes")).toMatchObject({ package: "skill_long_version", expect: { ok: true } })
    expect(recordCases.get("version_over_64_bytes")).toMatchObject({
      package: "skill", expect: { ok: false, code: "record_invalid", field: "version" },
    })
    const trusted = [TEST_KEY_1.fingerprint]
    const longPkg = record.packages.skill_long_version
    expect(verifyRecord(
      recordCases.get("version_at_64_bytes")!.served_text,
      recordCases.get("version_at_64_bytes")!.signature,
      {
        label: "skill_long_version",
        manifestText: longPkg.manifest_text,
        manifest: JSON.parse(longPkg.manifest_text),
        members: [],
        archive: Buffer.from(longPkg.archive_base64, "base64"),
      },
      trusted,
    )).toEqual({ ok: true })
    expect(verifyRecord(
      recordCases.get("version_over_64_bytes")!.served_text,
      recordCases.get("version_over_64_bytes")!.signature,
      SKILL_PACKAGE,
      trusted,
    )).toEqual({ ok: false, code: "record_invalid", field: "version" })
  })
})
