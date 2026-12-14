import { describe, expect, test } from "bun:test"
import { readFileSync } from "node:fs"
import { join } from "node:path"
import { DOMAIN_STATUS, jcs, signingInput, TEST_REGISTRY_KEY_2, TEST_REGISTRY_ROOT, VECTOR_DIR, verifyHex } from "../generate"
import { applyDefaults, defaultFor, DOMAIN_DEFAULTS, readRegistryKeys, recordProjectDefault } from "./reference"
import type { PackCandidate } from "./reference"

type Reply = { status: number; body: string }
type Signed = { canonical: string; signing_input_hex: string; signature: string; root_id: string; public_key_hex: string; http: Reply }
type Step = "two_domains" | "clear" | "with_install"
type PackCase = Signed & { pack: PackCandidate; expect: { document: string; domain: string; default: null } }
type Refusal = { name: string; expect: string; held?: Step } &
  ({ candidate: Step } | { statement: Record<string, unknown>; signature: string })

const load = (name: string) => JSON.parse(readFileSync(join(VECTOR_DIR, "defaults", name), "utf8"))
const sample = load("defaults-v2.json") as {
  schema: string
  key_chain: Parameters<typeof readRegistryKeys>[0]
  cases: Record<Step, Signed> & { unset: { http: Reply }; not_in_pack_default_for: PackCase }
  sequence: Step[]
  replay: { held: Step; candidate: Step; expect: string }
  client_refusals: (Refusal & { http?: Reply })[]
}

// Pin the test root independently of anything the registry sends.
const trust = {
  registry: "https://catalog.cortexkit.io",
  pinned_roots: [{ root_id: "root-1", public_key: TEST_REGISTRY_ROOT.publicKeyHex }],
}

const display = load("display-text.json") as {
  schema: string
  cases: Record<"with_titles", Signed>
  client_refusals: Refusal[]
}

const research = "@cortexkit/domain-research"
const software = "@cortexkit/domain-software"
const swe = "@cortexkit/memory-swe"

function accept(reply: Reply, held: Parameters<typeof applyDefaults>[0] = null) {
  const result = applyDefaults(held, reply, trust)
  if (!result.ok || !result.held) throw new Error(`expected a stored defaults statement: ${JSON.stringify(result)}`)
  return result.held
}

function signedReply(statement: unknown, signature: string): Reply {
  return { status: 200, body: JSON.stringify({ schema: DOMAIN_DEFAULTS, statement, signature }) }
}

describe(DOMAIN_DEFAULTS, () => {
  test("verifies the signed cases under the v2 defaults domain, never v1 or the status domain", () => {
    expect(sample.schema).toBe("ck-catalog-defaults/v2")
    for (const vector of [sample.cases.two_domains, sample.cases.clear, sample.cases.not_in_pack_default_for, sample.cases.with_install]) {
      const envelope = JSON.parse(vector.http.body)
      const held = accept(vector.http)
      expect(jcs(envelope.statement)).toBe(vector.canonical)
      expect(held.canonical).toBe(vector.canonical)
      expect(envelope.signature).toBe(vector.signature)
      expect(envelope.statement.root_id).toBe(vector.root_id)
      expect(envelope.statement).not.toHaveProperty("registry_key_id")
      const key = trust.pinned_roots.find((key) => key.root_id === vector.root_id)
      expect(key?.public_key).toBe(vector.public_key_hex)
      const input = Buffer.from(`ck-catalog-defaults/v2\0${held.canonical}`, "utf8")
      expect(input.toString("hex")).toBe(vector.signing_input_hex)
      expect(vector.signature).toMatch(/^[a-f0-9]{128}$/)
      expect(verifyHex(vector.public_key_hex, input, envelope.signature)).toBe(true)
      expect(verifyHex(vector.public_key_hex, signingInput("ck-catalog-defaults/v1", held.canonical), envelope.signature)).toBe(false)
      expect(verifyHex(vector.public_key_hex, signingInput(DOMAIN_STATUS, held.canonical), envelope.signature)).toBe(false)
    }
  })

  test("pins the seq-2 install list with the four quick-session personas", () => {
    const vector = sample.cases.with_install as Signed & { statement: { seq: number; install: { name: string; version: string }[] } }
    const envelope = JSON.parse(vector.http.body)
    expect(envelope.statement.seq).toBe(2)
    expect(envelope.statement.install).toEqual([
      { name: "@cortexkit/persona-session", version: "1.0.1" },
      { name: "@cortexkit/persona-session-chat", version: "1.0.1" },
      { name: "@cortexkit/persona-session-code", version: "1.0.1" },
      { name: "@cortexkit/persona-session-code-web", version: "1.0.1" },
    ])
    const held = accept(vector.http)
    expect((held as unknown as { install: unknown }).install).toEqual(envelope.statement.install)
  })

  test("authenticates independent online statements against the pinned root, including compromise", () => {
    const reply = sample.key_chain
    expect(readRegistryKeys(reply, trust)?.held_statements.map(({ key_id, compromised_from }) => [key_id, compromised_from])).toEqual([
      ["test-registry-1", undefined], ["test-registry-1", "2026-10-25T00:00:00Z"], ["test-registry-2", undefined],
    ])
    expect(readRegistryKeys({ ...reply, keys: reply.keys.slice(-1) }, trust)?.held_statements).toEqual([reply.keys.at(-1)!.statement])
    expect(readRegistryKeys(reply, { ...trust, pinned_roots: [] })).toBeNull()
    const edited = structuredClone(sample.key_chain)
    edited.keys[1]!.signature = "00".repeat(64)
    expect(readRegistryKeys(edited, trust)).toBeNull()
  })

  test("requires the exact envelope and statement fields and valid field types", () => {
    const vector = sample.cases.two_domains
    const envelope = JSON.parse(vector.http.body)
    const reply = { ...vector.http, body: JSON.stringify({ ...envelope, extra: true }) }
    expect(applyDefaults(null, reply, trust)).toEqual({ ok: false, code: "statement_invalid", field: "extra" })
    for (const [field, value] of [
      ["schema", DOMAIN_STATUS], ["seq", 0], ["seq", "1"], ["seq", 1.5], ["issued_at", "2030-02-30T09:00:00Z"],
      ["root_id", ""], ["root_id", undefined], ["registry_key_id", "root-1"], ["defaults", undefined], ["defaults", []], ["defaults", { software: swe }], ["defaults", { [software]: true }],
    ] as const) {
      const malformed = signedReply({ ...envelope.statement, [field]: value }, envelope.signature)
      expect(applyDefaults(null, malformed, trust)).toEqual({ ok: false, code: "statement_invalid", field: value === 1.5 ? "json" : field })
    }
    const proto = signedReply({ ...envelope.statement, ["__proto__"]: {} }, envelope.signature)
    expect(applyDefaults(null, proto, trust)).toEqual({ ok: false, code: "statement_invalid", field: "__proto__" })
  })

  test("applies the sequence, clears defaults, and treats an identical replay as a duplicate", () => {
    expect(sample.sequence).toEqual(["two_domains", "clear"])
    const populated = accept(sample.cases[sample.sequence[0]!].http)
    expect(populated.seq).toBe(1)
    expect(populated.defaults).toEqual({ [research]: "@cortexkit/memory-research", [software]: swe })
    const clearing = sample.cases[sample.sequence[1]!].http
    const cleared = accept(clearing, populated)
    expect(cleared.seq).toBe(2)
    expect(cleared.defaults).toEqual({})
    expect(accept(sample.cases[sample.replay.held].http)).toEqual(cleared)
    expect(sample.replay.expect).toBe("duplicate")
    const result = applyDefaults(cleared, sample.cases[sample.replay.candidate].http, trust)
    expect(result).toEqual({ ok: true, result: "duplicate", held: cleared })
    if (result.ok) expect(result.held).toBe(cleared)
  })

  const refusalResults = {
    lower_seq: { ok: false, code: "feed_rollback" },
    same_seq_different_bytes: { ok: false, code: "feed_rollback" },
    unknown_field: { ok: false, code: "statement_invalid", field: "extra" },
    bad_signature: { ok: false, code: "signature_invalid" },
    wrong_registry: { ok: false, code: "record_mismatch", field: "registry" },
    online_key: { ok: false, code: "key_unknown" },
    install_missing_version: { ok: false, code: "statement_invalid", field: "install" },
    install_name_outside_cortexkit: { ok: false, code: "statement_invalid", field: "install" },
    install_duplicate_name: { ok: false, code: "statement_invalid", field: "install" },
    install_17_entries: { ok: false, code: "statement_invalid", field: "install" },
    install_version_above_safe_integer: { ok: false, code: "statement_invalid", field: "install" },
  } as const
  test("includes the defaults v2 client refusals", () => {
    expect(sample.client_refusals.map(({ name }) => name)).toEqual(Object.keys(refusalResults))
  })
  for (const vector of sample.client_refusals) {
    test(`refuses ${vector.name}`, () => {
      const held = vector.held ? accept(sample.cases[vector.held].http) : null
      const candidate = "candidate" in vector ? sample.cases[vector.candidate].http : vector.http!
      const expected = refusalResults[vector.name as keyof typeof refusalResults]
      expect(vector.expect).toBe(expected.code)
      expect(applyDefaults(held, candidate, trust)).toEqual(expected)
    })
  }

  test("a valid signature by an authorized online key does not authorize defaults", () => {
    const vector = sample.client_refusals.find(({ name }) => name === "online_key")!
    const { statement, signature } = JSON.parse(vector.http!.body)
    const online = readRegistryKeys(sample.key_chain, trust)?.held_statements.find(({ key_id }) => key_id === statement.root_id)
    expect(online?.public_key).toBe(TEST_REGISTRY_KEY_2.publicKeyHex)
    expect(verifyHex(TEST_REGISTRY_KEY_2.publicKeyHex, signingInput(DOMAIN_DEFAULTS, jcs(statement)), signature)).toBe(true)
    expect(applyDefaults(null, vector.http!, trust)).toEqual({ ok: false, code: "key_unknown" })
  })

  test("keeps a stored statement on a 404 defaults_unset", () => {
    const reply = sample.cases.unset.http
    expect(applyDefaults(null, reply, trust)).toEqual({ ok: true, result: "unset", held: null })
    const populated = accept(sample.cases.two_domains.http)
    const result = applyDefaults(populated, reply, trust)
    expect(result).toEqual({ ok: true, result: "unset", held: populated })
    if (result.ok) expect(result.held).toBe(populated)
  })

  test("accepts the statement but skips mappings the pack did not opt into", () => {
    const vector = sample.cases.not_in_pack_default_for
    const cleared = accept(sample.cases.clear.http)
    const held = accept(vector.http, cleared)
    expect(held.seq).toBe(3)
    expect(held.defaults).toEqual({ [research]: swe })
    expect({ document: "accept", domain: research, default: defaultFor(held, research, vector.pack) }).toEqual(vector.expect)

    const populated = accept(sample.cases.two_domains.http)
    expect(defaultFor(populated, research, null)).toBeNull()
    expect(defaultFor(populated, software, vector.pack)).toBe(swe)
    expect(defaultFor(held, software, vector.pack)).toBeNull()
  })

  test("a default needs the mapped pack's newest non-blocked root-certified project profile", () => {
    const held = accept(sample.cases.two_domains.http)
    const { pack } = sample.cases.not_in_pack_default_for
    const manifest = pack.ck_json
    for (const ineligible of [
      { ...pack, root_certified: false },
      { ...pack, newest_non_blocked: false },
      { ...pack, ck_json: { ...manifest, name: "@cortexkit/memory-other" } },
      { ...pack, ck_json: { ...manifest, kind: "skill" } },
      { ...pack, ck_json: { ...manifest, body: { ...manifest.body, role: "agent" } } },
    ]) {
      expect(defaultFor(held, software, ineligible)).toBeNull()
    }
    expect(defaultFor(held, software, pack)).toBe(swe)
  })

  test("a newly received default can seed a blank project but never moves an existing record", () => {
    const vector = load("existing-project-keeps-record.json") as {
      defaults_case: Step
      pack_case: "not_in_pack_default_for"
      project: { domain: string; pack: { name: string; version: string } }
      expect: { default: string; project_pack: { name: string; version: string } }
    }
    const { project } = vector
    const held = accept(sample.cases[vector.defaults_case].http)
    const { pack } = sample.cases[vector.pack_case]
    expect(defaultFor(held, project.domain, pack)).toBe(vector.expect.default)
    expect(project.pack.name).not.toBe(vector.expect.default)
    expect(recordProjectDefault({ domain: project.domain, pack: null }, held, pack).pack).toEqual({
      name: vector.expect.default,
      version: pack.ck_json.version,
    })
    expect(recordProjectDefault(project, held, pack)).toBe(project)
    expect(project.pack).toEqual(vector.expect.project_pack)
  })

  test("a list without display text verifies", () => {
    const held = accept(sample.cases.two_domains.http)
    expect(held.titles).toBeUndefined()
    expect(held.summaries).toBeUndefined()
  })

  test("accepts display text for one kind while another kind has none", () => {
    expect(display.schema).toBe(DOMAIN_DEFAULTS)
    const vector = display.cases.with_titles
    const envelope = JSON.parse(vector.http.body)
    const result = applyDefaults(null, vector.http, trust)
    if (!result.ok || !result.held) throw new Error(`expected a stored display-text statement: ${JSON.stringify(result)}`)
    const held = result.held
    expect(jcs(envelope.statement)).toBe(vector.canonical)
    expect(held.canonical).toBe(vector.canonical)
    expect(envelope.signature).toBe(vector.signature)
    const key = trust.pinned_roots.find((entry) => entry.root_id === vector.root_id)
    expect(key?.public_key).toBe(vector.public_key_hex)
    const input = signingInput(DOMAIN_DEFAULTS, held.canonical)
    expect(input.toString("hex")).toBe(vector.signing_input_hex)
    expect(verifyHex(vector.public_key_hex, input, envelope.signature)).toBe(true)
    expect(verifyHex(vector.public_key_hex, signingInput(DOMAIN_STATUS, held.canonical), envelope.signature)).toBe(false)
    expect(held.seq).toBe(1)
    expect(held.defaults).toEqual({ [research]: "@cortexkit/memory-research", [software]: swe })
    expect(held.titles).toEqual({ [software]: "Software engineering" })
    expect(held.summaries).toEqual({ [software]: "Project memory for software work." })
  })

  test("treats titles and summaries as display text only", () => {
    const result = applyDefaults(null, display.cases.with_titles.http, trust)
    if (!result.ok || !result.held) throw new Error(`expected a stored display-text statement: ${JSON.stringify(result)}`)
    const held = result.held
    const { pack } = sample.cases.not_in_pack_default_for
    expect(defaultFor(held, software, pack)).toBe(swe)
    expect(defaultFor({ ...held, titles: { [software]: "Something else" } }, software, pack)).toBe(swe)
    expect(defaultFor(held, research, pack)).toBeNull()
    const envelope = JSON.parse(display.cases.with_titles.http.body)
    const retitled = signedReply({ ...envelope.statement, titles: { [software]: "Something else" } }, envelope.signature)
    expect(applyDefaults(null, retitled, trust)).toEqual({ ok: false, code: "signature_invalid" })
  })

  test("refuses every bad display-text list", () => {
    const fields: Record<string, string> = {
      title_too_long: `titles.${software}`,
      summary_too_long: `summaries.${software}`,
      title_with_newline: `titles.${software}`,
      summary_with_trailing_space: `summaries.${software}`,
      title_not_string: `titles.${software}`,
      title_orphan_domain: "titles.@cortexkit/domain-other",
      empty_titles: "titles",
      title_with_c1_control: `titles.${software}`,
      summary_with_line_separator: `summaries.${software}`,
      title_with_bidi_override: `titles.${software}`,
    }
    expect(display.client_refusals.map(({ name }) => name)).toEqual(Object.keys(fields))
    for (const vector of display.client_refusals) {
      expect(vector.expect).toBe("statement_invalid")
      const reply = signedReply(vector.statement, vector.signature)
      expect(applyDefaults(null, reply, trust)).toEqual({ ok: false, code: "statement_invalid", field: fields[vector.name] })
    }
  })
})
