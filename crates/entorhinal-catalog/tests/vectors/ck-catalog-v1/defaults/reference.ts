import { applyRegistryKey, checkStatementShape, DOMAIN_DEFAULTS, DOMAIN_REGISTRY_KEY, jcs, mapName, parseStrictJson, signingInput, verifyHex } from "../generate"
import type { RegistryPin } from "../generate"

export { DOMAIN_DEFAULTS }
const STATEMENT_FIELDS = ["schema", "registry", "registry_key_id", "seq", "issued_at", "defaults"]
const OPTIONAL_STATEMENT_FIELDS = ["titles", "summaries"]
const KEY_FIELDS = ["schema", "registry", "key_id", "public_key", "valid_from"] as const

interface RegistryKeyChain {
  schema: string
  registry: string
  keys: { statement: Record<(typeof KEY_FIELDS)[number], string>; signature: string }[]
}

type ActiveKey = { key_id: string; public_key: string; valid_from: string }
type VerifiedKeys = { registry: string; keys: ActiveKey[] }

function isTime(value: unknown): value is string {
  if (typeof value !== "string" || !/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/.test(value)) return false
  const date = new Date(value)
  return Number.isFinite(date.getTime()) && date.toISOString() === value.replace("Z", ".000Z")
}

export function readRegistryKeys(chain: RegistryKeyChain, anchor: { registry: string; key_id: string; public_key: string }): VerifiedKeys | null {
  const registry = anchor.registry
  if (chain.schema !== "ck-registry-keys/v1" || chain.registry !== registry || !chain.keys.length) return null
  const pin: RegistryPin = { registry, keys: [] }
  const keys: ActiveKey[] = []
  for (const { statement, signature } of chain.keys) {
    if (!isTime(statement.valid_from)) return null
    const canonical = jcs(statement)
    const prior = keys.at(-1)
    if (prior) {
      if (statement.valid_from <= prior.valid_from || !applyRegistryKey(pin, canonical, signature).ok) return null
    } else {
      // A valid self-signature is not a trust anchor. Match the pinned genesis key first.
      if (!checkStatementShape(statement, DOMAIN_REGISTRY_KEY, KEY_FIELDS).ok || statement.registry !== registry ||
          statement.key_id !== anchor.key_id || statement.public_key !== anchor.public_key ||
          !verifyHex(anchor.public_key, signingInput(DOMAIN_REGISTRY_KEY, canonical), signature)) return null
    }
    keys.push({ key_id: statement.key_id, public_key: statement.public_key, valid_from: statement.valid_from })
    pin.keys.push({ key_id: statement.key_id, public_key: statement.public_key, statement: canonical })
  }
  return { registry, keys }
}

function isObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value)
}

function isPublishedName(value: unknown): value is string {
  if (typeof value !== "string") return false
  const mapped = mapName(value)
  return mapped.ok && mapped.canonical === value
}

function isDefaultsMap(value: unknown): value is Record<string, string> {
  return isObject(value) && Object.entries(value).every(([domain, pack]) => isPublishedName(domain) && isPublishedName(pack))
}

// Display text for one kind of work. Titles are short names (1 to 40 UTF-8
// bytes) and summaries are one-line descriptions (1 to 160 UTF-8 bytes).
// Both are plain text on one line: no control characters and no leading or
// trailing whitespace. Readers show them only; they never match a kind.
const TITLE_MAX_BYTES = 40
const SUMMARY_MAX_BYTES = 160
// C0, DEL, C1, the Unicode line and paragraph separators, and the bidirectional
// formatting characters: any of them could put a title on two lines, hide
// characters in it, or reorder it on screen next to names a person trusts.
const CONTROL_CHARS = /[\x00-\x1f\x7f-\x9f\u061c\u200e\u200f\u2028-\u202e\u2066-\u2069]/

function isDisplayText(value: unknown, maxBytes: number): value is string {
  if (typeof value !== "string") return false
  const bytes = Buffer.byteLength(value, "utf8")
  if (bytes < 1 || bytes > maxBytes) return false
  if (CONTROL_CHARS.test(value)) return false
  return value === value.trim()
}

function checkDisplayMap(
  value: unknown,
  map: "titles" | "summaries",
  maxBytes: number,
  defaults: Record<string, string>,
): { ok: true } | { ok: false; field: string } {
  if (value === undefined) return { ok: true }
  if (!isObject(value)) return { ok: false, field: map }
  const entries = Object.entries(value)
  if (entries.length === 0) return { ok: false, field: map }
  for (const [domain, text] of entries) {
    if (!Object.hasOwn(defaults, domain)) return { ok: false, field: `${map}.${domain}` }
    if (!isDisplayText(text, maxBytes)) return { ok: false, field: `${map}.${domain}` }
  }
  return { ok: true }
}

function checkDefaultsShape(statement: unknown): { ok: true; s: Record<string, unknown> } | { ok: false; code: "statement_invalid"; field: string } {
  if (typeof statement !== "object" || statement === null || Array.isArray(statement)) return { ok: false, code: "statement_invalid", field: "json" }
  const s = statement as Record<string, unknown>
  const allowed = new Set([...STATEMENT_FIELDS, ...OPTIONAL_STATEMENT_FIELDS])
  for (const key of Object.keys(s)) if (!allowed.has(key)) return { ok: false, code: "statement_invalid", field: key }
  for (const key of STATEMENT_FIELDS) if (!Object.hasOwn(s, key)) return { ok: false, code: "statement_invalid", field: key }
  if (s.schema !== DOMAIN_DEFAULTS) return { ok: false, code: "statement_invalid", field: "schema" }
  return { ok: true, s }
}

type HeldDefaults = { seq: number; canonical: string; defaults: Record<string, string>; titles?: Record<string, string>; summaries?: Record<string, string> }
type DefaultsResult =
  | { ok: true; result: "applied" | "duplicate" | "unset"; held: HeldDefaults | null }
  | { ok: false; code: string; field?: string }

export function applyDefaults(held: HeldDefaults | null, response: { status: number; body: string }, trust: VerifiedKeys): DefaultsResult {
  let body: unknown
  try {
    body = parseStrictJson(response.body)
  } catch {
    return { ok: false, code: "statement_invalid", field: "json" }
  }
  if (response.status === 404 && isObject(body) && isObject(body.error) && body.error.code === "defaults_unset") {
    return { ok: true, result: "unset", held }
  }
  if (response.status !== 200) return { ok: false, code: "unexpected_reply" }

  const envelope = checkStatementShape(body, DOMAIN_DEFAULTS, ["schema", "statement", "signature"])
  if (!envelope.ok) return envelope
  const parsed = checkDefaultsShape(envelope.s.statement)
  if (!parsed.ok) return parsed
  const { registry, registry_key_id, seq, issued_at, defaults, titles, summaries } = parsed.s
  if (registry !== trust.registry) return { ok: false, code: "record_mismatch", field: "registry" }
  if (typeof registry_key_id !== "string" || registry_key_id === "") return { ok: false, code: "statement_invalid", field: "registry_key_id" }
  if (typeof seq !== "number" || !Number.isSafeInteger(seq) || seq < 1) return { ok: false, code: "statement_invalid", field: "seq" }
  if (!isTime(issued_at)) return { ok: false, code: "statement_invalid", field: "issued_at" }
  if (!isDefaultsMap(defaults)) return { ok: false, code: "statement_invalid", field: "defaults" }
  const titleCheck = checkDisplayMap(titles, "titles", TITLE_MAX_BYTES, defaults)
  if (!titleCheck.ok) return { ok: false, code: "statement_invalid", field: titleCheck.field }
  const summaryCheck = checkDisplayMap(summaries, "summaries", SUMMARY_MAX_BYTES, defaults)
  if (!summaryCheck.ok) return { ok: false, code: "statement_invalid", field: summaryCheck.field }

  const key = trust.keys.findLast((candidate) => candidate.valid_from <= issued_at)
  if (key?.key_id !== registry_key_id) return { ok: false, code: "key_not_valid" }
  const canonical = jcs(parsed.s)
  const signature = envelope.s.signature
  if (typeof signature !== "string" || !verifyHex(key.public_key, signingInput(DOMAIN_DEFAULTS, canonical), signature)) {
    return { ok: false, code: "signature_invalid" }
  }
  if (held && (seq < held.seq || (seq === held.seq && canonical !== held.canonical))) return { ok: false, code: "feed_rollback" }
  if (held && seq === held.seq) return { ok: true, result: "duplicate", held }
  const next: HeldDefaults = { seq, canonical, defaults }
  if (titles !== undefined) next.titles = titles as Record<string, string>
  if (summaries !== undefined) next.summaries = summaries as Record<string, string>
  return { ok: true, result: "applied", held: next }
}

interface PackRecord { name: string; version: string }

export interface PackCandidate {
  root_certified: boolean
  newest_non_blocked: boolean
  ck_json: PackRecord & { kind: string; body: { role?: string; default_for?: string[] } }
}

// A default is chosen from the pack map only. Titles and summaries are
// display text: they are validated and stored on the held statement, but
// they never match a kind here.
export function defaultFor(held: HeldDefaults | null, domain: string, pack: PackCandidate | null): string | null {
  const name = held?.defaults[domain]
  if (!name?.startsWith("@cortexkit/") || !pack?.root_certified || !pack.newest_non_blocked) return null
  const manifest = pack.ck_json
  const domains = manifest.body.default_for
  if (manifest.name !== name || manifest.kind !== "memory-profile" || manifest.body.role !== "project" ||
      !Array.isArray(domains) || !domains.includes(domain)) return null
  return name
}

export function recordProjectDefault(project: { domain: string; pack: PackRecord | null }, held: HeldDefaults | null, candidate: PackCandidate | null) {
  if (project.pack || !candidate || defaultFor(held, project.domain, candidate) === null) return project
  const { name, version } = candidate.ck_json
  return { ...project, pack: { name, version } }
}
