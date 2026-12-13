import { describe, expect, test } from "bun:test"
import { readFileSync } from "node:fs"
import { join } from "node:path"
import { DOMAIN_STATUS, jcs, signingInput, TEST_REGISTRY_KEY_1, VECTOR_DIR, verifyHex } from "../generate"
import { applyDefaults, defaultFor, DOMAIN_DEFAULTS, readRegistryKeys, recordProjectDefault } from "./reference"
import type { PackCandidate } from "./reference"

type Reply = { status: number; body: string }
type Signed = { canonical: string; signing_input_hex: string; signature: string; registry_key_id: string; public_key_hex: string; http: Reply }
type Step = "two_domains" | "clear"
type PackCase = Signed & { pack: PackCandidate; expect: { document: string; domain: string; default: null } }
type Refusal = { name: string; expect: string; held?: Step } &
  ({ candidate: Step } | { statement: Record<string, unknown>; signature: string })

const load = (name: string) => JSON.parse(readFileSync(join(VECTOR_DIR, "defaults", name), "utf8"))
const sample = load("defaults.json") as {
  schema: string
  key_chain: Parameters<typeof readRegistryKeys>[0]
  cases: Record<Step, Signed> & { unset: { http: Reply }; not_in_pack_default_for: PackCase }
  sequence: Step[]
  client_refusals: Refusal[]
}

// Pinned independently of the response; this key is CLOUD's public test key.
const anchor = {
  registry: "https://catalog.cortexkit.io",
  key_id: "test-status",
  public_key: "3d4017c3e843895a92b70aa74d1b7ebc9c982ccf2ec4968cc0cd55f12af4660c",
}
const trust = readRegistryKeys(sample.key_chain, anchor)
if (!trust) throw new Error("CLOUD registry key chain did not verify")

const display = load("display-text.json") as {
  schema: string
  key_chain: Parameters<typeof readRegistryKeys>[0]
  cases: Record<"with_titles", Signed>
  client_refusals: Refusal[]
}

// Pinned independently of the response; this key is the generator's TEST-ONLY registry key.
const displayAnchor = {
  registry: "https://catalog.example.invalid",
  key_id: "test-registry-1",
  public_key: TEST_REGISTRY_KEY_1.publicKeyHex,
}
const displayTrust = readRegistryKeys(display.key_chain, displayAnchor)
if (!displayTrust) throw new Error("display-text key chain did not verify")

const research = "@cortexkit/domain-research"
const software = "@cortexkit/domain-software"
const swe = "@cortexkit/memory-swe"

function accept(reply: Reply, held: Parameters<typeof applyDefaults>[0] = null) {
  const result = applyDefaults(held, reply, trust!)
  if (!result.ok || !result.held) throw new Error(`expected a stored defaults statement: ${JSON.stringify(result)}`)
  return result.held
}

function signedReply(statement: unknown, signature: string): Reply {
  return { status: 200, body: JSON.stringify({ schema: DOMAIN_DEFAULTS, statement, signature }) }
}

describe(DOMAIN_DEFAULTS, () => {
  test("verifies the signed CLOUD cases under the defaults domain, never the status domain", () => {
    expect(sample.schema).toBe(DOMAIN_DEFAULTS)
    for (const vector of [sample.cases.two_domains, sample.cases.clear, sample.cases.not_in_pack_default_for]) {
      const envelope = JSON.parse(vector.http.body)
      const held = accept(vector.http)
      expect(jcs(envelope.statement)).toBe(vector.canonical)
      expect(held.canonical).toBe(vector.canonical)
      expect(envelope.signature).toBe(vector.signature)
      const key = trust.keys.find((key) => key.key_id === vector.registry_key_id)
      expect(key?.public_key).toBe(vector.public_key_hex)
      const input = signingInput(DOMAIN_DEFAULTS, held.canonical)
      expect(input.toString("hex")).toBe(vector.signing_input_hex)
      expect(verifyHex(vector.public_key_hex, input, envelope.signature)).toBe(true)
      expect(verifyHex(vector.public_key_hex, signingInput(DOMAIN_STATUS, held.canonical), envelope.signature)).toBe(false)
    }
  })

  test("authenticates the key chain against the pinned genesis key", () => {
    expect(readRegistryKeys(sample.key_chain, { ...anchor, public_key: "00".repeat(32) })).toBeNull()
    const edited = structuredClone(sample.key_chain)
    edited.keys[1]!.signature = "00".repeat(64)
    expect(readRegistryKeys(edited, anchor)).toBeNull()
  })

  test("requires the exact envelope and statement fields and valid field types", () => {
    const vector = sample.cases.two_domains
    const envelope = JSON.parse(vector.http.body)
    const reply = { ...vector.http, body: JSON.stringify({ ...envelope, extra: true }) }
    expect(applyDefaults(null, reply, trust)).toEqual({ ok: false, code: "statement_invalid", field: "extra" })
    for (const [field, value] of [
      ["schema", DOMAIN_STATUS], ["seq", 0], ["seq", "1"], ["seq", 1.5], ["issued_at", "2030-02-30T09:00:00Z"],
      ["registry_key_id", ""], ["defaults", undefined], ["defaults", []], ["defaults", { software: swe }], ["defaults", { [software]: true }],
    ] as const) {
      const malformed = signedReply({ ...envelope.statement, [field]: value }, envelope.signature)
      expect(applyDefaults(null, malformed, trust)).toEqual({ ok: false, code: "statement_invalid", field: value === 1.5 ? "json" : field })
    }
    const proto = signedReply({ ...envelope.statement, ["__proto__"]: {} }, envelope.signature)
    expect(applyDefaults(null, proto, trust)).toEqual({ ok: false, code: "statement_invalid", field: "__proto__" })
  })

  test("applies CLOUD's sequence, clears defaults, and treats an identical replay as a duplicate", () => {
    expect(sample.sequence).toEqual(["two_domains", "clear"])
    const populated = accept(sample.cases[sample.sequence[0]!].http)
    expect(populated.seq).toBe(1)
    expect(populated.defaults).toEqual({ [research]: "@cortexkit/memory-research", [software]: swe })
    const clearing = sample.cases[sample.sequence[1]!].http
    const cleared = accept(clearing, populated)
    expect(cleared.seq).toBe(2)
    expect(cleared.defaults).toEqual({})
    expect(applyDefaults(cleared, clearing, trust)).toEqual({ ok: true, result: "duplicate", held: cleared })
  })

  const refusalResults = {
    lower_seq: { ok: false, code: "feed_rollback" },
    same_seq_different_bytes: { ok: false, code: "feed_rollback" },
    unknown_field: { ok: false, code: "statement_invalid", field: "extra" },
    bad_signature: { ok: false, code: "signature_invalid" },
    wrong_registry: { ok: false, code: "record_mismatch", field: "registry" },
    key_not_valid_at_issued_at: { ok: false, code: "key_not_valid" },
  } as const
  test("includes all six CLOUD client refusals", () => {
    expect(sample.client_refusals.map(({ name }) => name)).toEqual(Object.keys(refusalResults))
  })
  for (const vector of sample.client_refusals) {
    test(`refuses ${vector.name}`, () => {
      const held = vector.held ? accept(sample.cases[vector.held].http) : null
      const candidate = "candidate" in vector ? sample.cases[vector.candidate].http : signedReply(vector.statement, vector.signature)
      const expected = refusalResults[vector.name as keyof typeof refusalResults]
      expect(vector.expect).toBe(expected.code === "feed_rollback" ? expected.code : "refuse")
      expect(applyDefaults(held, candidate, trust)).toEqual(expected)
    })
  }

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

  test("a list without display text verifies exactly as today", () => {
    const held = accept(sample.cases.two_domains.http)
    expect(held.titles).toBeUndefined()
    expect(held.summaries).toBeUndefined()
  })

  test("accepts display text for one kind while another kind has none", () => {
    expect(display.schema).toBe(DOMAIN_DEFAULTS)
    const vector = display.cases.with_titles
    const envelope = JSON.parse(vector.http.body)
    const result = applyDefaults(null, vector.http, displayTrust)
    if (!result.ok || !result.held) throw new Error(`expected a stored display-text statement: ${JSON.stringify(result)}`)
    const held = result.held
    expect(jcs(envelope.statement)).toBe(vector.canonical)
    expect(held.canonical).toBe(vector.canonical)
    expect(envelope.signature).toBe(vector.signature)
    const key = displayTrust.keys.find((entry) => entry.key_id === vector.registry_key_id)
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
    const result = applyDefaults(null, display.cases.with_titles.http, displayTrust)
    if (!result.ok || !result.held) throw new Error(`expected a stored display-text statement: ${JSON.stringify(result)}`)
    const held = result.held
    const { pack } = sample.cases.not_in_pack_default_for
    expect(defaultFor(held, software, pack)).toBe(swe)
    expect(defaultFor({ ...held, titles: { [software]: "Something else" } }, software, pack)).toBe(swe)
    expect(defaultFor(held, research, pack)).toBeNull()
    const envelope = JSON.parse(display.cases.with_titles.http.body)
    const retitled = signedReply({ ...envelope.statement, titles: { [software]: "Something else" } }, envelope.signature)
    expect(applyDefaults(null, retitled, displayTrust)).toEqual({ ok: false, code: "signature_invalid" })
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
      expect(vector.expect).toBe("refuse")
      const reply = signedReply(vector.statement, vector.signature)
      expect(applyDefaults(null, reply, displayTrust)).toEqual({ ok: false, code: "statement_invalid", field: fields[vector.name] })
    }
  })
})
