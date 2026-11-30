import { applyRegistryKey, checkStatementShape, DOMAIN_REGISTRY_KEY, jcs, mapName, parseStrictJson, signingInput, verifyHex } from "../generate"
import type { RegistryPin } from "../generate"

export const DOMAIN_DEFAULTS = "ck-catalog-defaults/v1"
const STATEMENT_FIELDS = ["schema", "registry", "registry_key_id", "seq", "issued_at", "defaults"]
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

type HeldDefaults = { seq: number; canonical: string; defaults: Record<string, string> }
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
  const parsed = checkStatementShape(envelope.s.statement, DOMAIN_DEFAULTS, STATEMENT_FIELDS)
  if (!parsed.ok) return parsed
  const { registry, registry_key_id, seq, issued_at, defaults } = parsed.s
  if (registry !== trust.registry) return { ok: false, code: "record_mismatch", field: "registry" }
  if (typeof registry_key_id !== "string" || registry_key_id === "") return { ok: false, code: "statement_invalid", field: "registry_key_id" }
  if (typeof seq !== "number" || !Number.isSafeInteger(seq) || seq < 1) return { ok: false, code: "statement_invalid", field: "seq" }
  if (!isTime(issued_at)) return { ok: false, code: "statement_invalid", field: "issued_at" }
  if (!isDefaultsMap(defaults)) return { ok: false, code: "statement_invalid", field: "defaults" }

  const key = trust.keys.findLast((candidate) => candidate.valid_from <= issued_at)
  if (key?.key_id !== registry_key_id) return { ok: false, code: "key_not_valid" }
  const canonical = jcs(parsed.s)
  const signature = envelope.s.signature
  if (typeof signature !== "string" || !verifyHex(key.public_key, signingInput(DOMAIN_DEFAULTS, canonical), signature)) {
    return { ok: false, code: "signature_invalid" }
  }
  if (held && (seq < held.seq || (seq === held.seq && canonical !== held.canonical))) return { ok: false, code: "feed_rollback" }
  if (held && seq === held.seq) return { ok: true, result: "duplicate", held }
  return { ok: true, result: "applied", held: { seq, canonical, defaults } }
}

interface PackRecord { name: string; version: string }

export interface PackCandidate {
  root_certified: boolean
  newest_non_blocked: boolean
  ck_json: PackRecord & { kind: string; body: { role?: string; default_for?: string[] } }
}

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
