#!/usr/bin/env bun
// Reference generator for the CK catalog contract v1 test vectors.
//
//   bun test-vectors/ck-catalog-v1/generate.ts           rewrite the vector files
//   bun test-vectors/ck-catalog-v1/generate.ts --check   exit 1 if a committed file differs
//
// Generated vector files use SHA-256 and Ed25519 from node:crypto, and the
// RFC 8785 (JCS) serializer below. Expected outcomes are written by hand in the case
// tables and then re-derived by the small reference implementations in this
// file; generation stops if the two disagree, so a vector cannot silently
// record what a buggy reference implementation happened to do.
//
// The CK registry (TypeScript) and Entorhinal (Rust) must both reproduce these
// bytes. The signing seeds below are published TEST-ONLY keys: anything signed
// by them proves nothing and must never be trusted outside these vectors.

import { isUtf8 } from "node:buffer"
import { createHash, createPrivateKey, createPublicKey, type KeyObject, sign, verify } from "node:crypto"
import { mkdirSync, readdirSync, readFileSync, writeFileSync } from "node:fs"
import { dirname, join } from "node:path"
import { fileURLToPath } from "node:url"

export const VECTOR_DIR = dirname(fileURLToPath(import.meta.url))

// ───────────────────────────── hashing and hex ─────────────────────────────

export function sha256Hex(data: string | Uint8Array): string {
  return createHash("sha256").update(typeof data === "string" ? Buffer.from(data, "utf8") : data).digest("hex")
}

const LOWER_HEX = /^[0-9a-f]*$/

function isLowerHex(value: unknown, length: number): value is string {
  return typeof value === "string" && value.length === length && LOWER_HEX.test(value)
}

// ───────────────────────────── JCS (RFC 8785) ─────────────────────────────

// Strings are serialized as ECMAScript JSON.stringify does, which is exactly
// what RFC 8785 section 3.2.2.2 prescribes, except that a lone surrogate is an
// error in JCS while JSON.stringify would escape it.
function jcsString(value: string): string {
  for (let i = 0; i < value.length; i++) {
    const unit = value.charCodeAt(i)
    if (unit >= 0xd800 && unit <= 0xdbff) {
      const next = value.charCodeAt(i + 1)
      if (!(next >= 0xdc00 && next <= 0xdfff)) throw new Error("JCS: lone high surrogate")
      i++
    } else if (unit >= 0xdc00 && unit <= 0xdfff) {
      throw new Error("JCS: lone low surrogate")
    }
  }
  return JSON.stringify(value)
}

// Property names sort by their UTF-16 code units (RFC 8785 section 3.2.3),
// which is plain code-unit comparison of JavaScript strings.
function compareUtf16(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0
}

export function jcs(value: unknown): string {
  if (value === null) return "null"
  if (typeof value === "boolean") return value ? "true" : "false"
  if (typeof value === "number") {
    if (!Number.isFinite(value)) throw new Error("JCS: non-finite number")
    // ECMAScript Number::toString is the number form RFC 8785 requires; -0 prints as 0.
    return String(value)
  }
  if (typeof value === "string") return jcsString(value)
  if (Array.isArray(value)) return `[${value.map(jcs).join(",")}]`
  if (typeof value === "object") {
    const entries = Object.entries(value as Record<string, unknown>)
    for (const [key, item] of entries) if (item === undefined) throw new Error(`JCS: undefined value at ${key}`)
    entries.sort(([a], [b]) => compareUtf16(a, b))
    return `{${entries.map(([key, item]) => `${jcsString(key)}:${jcs(item)}`).join(",")}}`
  }
  throw new Error(`JCS: unsupported value of type ${typeof value}`)
}

// ───────────── strict JSON parser (duplicate keys and number spellings) ─────────────

// JSON.parse keeps the last of two equal keys. A signed record must be refused
// instead, because two parsers that keep different duplicates would verify
// one set of bytes and act on another.
export function parseStrictJson(text: string): unknown {
  return parseJson(text)
}

function parseJson(text: string, fileByteTokens?: Map<number, string>): unknown {
  let at = 0
  const fail = (why: string): never => {
    throw new Error(`strict JSON: ${why} at offset ${at}`)
  }
  const ws = () => {
    while (at < text.length && " \t\n\r".includes(text[at])) at++
  }
  const value = (path: (string | number)[] = []): unknown => {
    ws()
    const c = text[at]
    if (c === "{") {
      at++
      const out: Record<string, unknown> = {}
      ws()
      if (text[at] === "}") {
        at++
        return out
      }
      for (;;) {
        ws()
        if (text[at] !== '"') fail("expected key")
        const key = str()
        if (Object.hasOwn(out, key)) fail(`duplicate key ${JSON.stringify(key)}`)
        ws()
        if (text[at] !== ":") fail("expected colon")
        at++
        // Treat even __proto__ as an ordinary JSON member, not an inherited setter.
        Object.defineProperty(out, key, { value: value(fileByteTokens ? [...path, key] : path), enumerable: true, writable: true, configurable: true })
        ws()
        if (text[at] === ",") {
          at++
          continue
        }
        if (text[at] === "}") {
          at++
          return out
        }
        fail("expected , or }")
      }
    }
    if (c === "[") {
      at++
      const out: unknown[] = []
      ws()
      if (text[at] === "]") {
        at++
        return out
      }
      for (;;) {
        out.push(value(fileByteTokens ? [...path, out.length] : path))
        ws()
        if (text[at] === ",") {
          at++
          continue
        }
        if (text[at] === "]") {
          at++
          return out
        }
        fail("expected , or ]")
      }
    }
    if (c === '"') return str()
    const literal = /^(?:true|false|null|-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?)/.exec(text.slice(at))
    if (!literal) fail("unexpected token")
    const token = literal![0]
    const fileIndex = path[1]
    if (fileByteTokens && path.length === 3 && path[0] === "files" && typeof fileIndex === "number" && path[2] === "bytes") {
      // Manifests report bad byte counts at the member, not as JSON syntax errors.
      fileByteTokens.set(fileIndex, token)
    } else if (token === "-0" || /^-?\d.*[.eE]/.test(token)) {
      // Signed documents require integer tokens without fractions, exponents or negative zero.
      fail(`non-canonical number token ${token}`)
    }
    at += token.length
    return JSON.parse(token)
  }
  const str = (): string => {
    const match = /^"(?:[^"\\\u0000-\u001f]|\\(?:["\\/bfnrt]|u[0-9a-fA-F]{4}))*"/.exec(text.slice(at))
    if (!match) fail("bad string")
    at += match![0].length
    const decoded = JSON.parse(match![0]) as string
    // In Unicode mode a pair matches as one code point outside the surrogate range.
    if (/[\uD800-\uDFFF]/u.test(decoded)) fail("unpaired surrogate")
    return decoded
  }
  const out = value()
  ws()
  if (at !== text.length) fail("trailing data")
  return out
}

// ───────────────────────────── Ed25519 keys ─────────────────────────────

// DER wrappers for a raw 32-byte Ed25519 seed (PKCS#8) and public key (SPKI).
const PKCS8_ED25519_PREFIX = Buffer.from("302e020100300506032b657004220420", "hex")
const SPKI_ED25519_PREFIX = Buffer.from("302a300506032b6570032100", "hex")

export interface TestKey {
  label: string
  seedText: string
  seed: Buffer
  privateKey: KeyObject
  publicKeyHex: string
  fingerprint: string
}

// The seed is SHA-256 of a fixed ASCII sentence, so anyone can re-derive it
// from the README without trusting the hex printed in the vector files.
function testKey(label: string, seedText: string): TestKey {
  const seed = createHash("sha256").update(seedText, "utf8").digest()
  const privateKey = createPrivateKey({ key: Buffer.concat([PKCS8_ED25519_PREFIX, seed]), format: "der", type: "pkcs8" })
  const raw = createPublicKey(privateKey).export({ format: "der", type: "spki" }).subarray(SPKI_ED25519_PREFIX.length)
  return { label, seedText, seed, privateKey, publicKeyHex: raw.toString("hex"), fingerprint: keyFingerprint(raw.toString("hex")) }
}

export function keyFingerprint(publicKeyHex: string): string {
  return sha256Hex(Buffer.from(publicKeyHex, "hex"))
}

function publicKeyObject(publicKeyHex: string): KeyObject {
  return createPublicKey({ key: Buffer.concat([SPKI_ED25519_PREFIX, Buffer.from(publicKeyHex, "hex")]), format: "der", type: "spki" })
}

// Every role has its own TEST-ONLY keys, so no vector passes because two
// roles happen to share a key. Publisher keys 1 and 2 keep the seed sentences
// of the first vector release, so their public keys did not change.
export const TEST_KEY_1 = testKey("TEST-ONLY publisher key 1", "ck-catalog-v1 TEST-ONLY key 1. Published on purpose. Never trust anything it signs.")
export const TEST_KEY_2 = testKey("TEST-ONLY publisher key 2", "ck-catalog-v1 TEST-ONLY key 2. Published on purpose. Never trust anything it signs.")
export const TEST_KEY_3 = testKey("TEST-ONLY publisher key 3", "ck-catalog-v1 TEST-ONLY publisher key 3. Published on purpose. Never trust anything it signs.")
export const TEST_ROOT_KEY = testKey("TEST-ONLY @cortexkit root key", "ck-catalog-v1 TEST-ONLY @cortexkit ROOT key. Published on purpose. Never trust anything it signs.")
export const TEST_CORTEXKIT_KEY_1 = testKey("TEST-ONLY @cortexkit publish key 1", "ck-catalog-v1 TEST-ONLY @cortexkit publish key 1. Published on purpose. Never trust anything it signs.")
export const TEST_CORTEXKIT_KEY_2 = testKey("TEST-ONLY @cortexkit publish key 2", "ck-catalog-v1 TEST-ONLY @cortexkit publish key 2. Published on purpose. Never trust anything it signs.")
export const TEST_REGISTRY_KEY_1 = testKey("TEST-ONLY registry status key 1", "ck-catalog-v1 TEST-ONLY registry status key 1. Published on purpose. Never trust anything it signs.")
export const TEST_REGISTRY_KEY_2 = testKey("TEST-ONLY registry status key 2", "ck-catalog-v1 TEST-ONLY registry status key 2. Published on purpose. Never trust anything it signs.")
export const TEST_REGISTRY_ROOT = testKey("TEST-ONLY registry root 1", "ck-catalog-v1 TEST-ONLY registry root 1. Published on purpose. Never trust anything it signs.")
const TEST_REGISTRY_ROOT_2 = testKey("TEST-ONLY registry root 2", "ck-catalog-v1 TEST-ONLY registry root 2. Published on purpose. Never trust anything it signs.")

// Signed objects are domain separated: the signature covers the ASCII domain
// tag, one 0x00 byte, then the JCS bytes. JCS output never contains a raw 0x00
// byte, so the split is unambiguous, and a signature made for one kind of
// document never verifies as another.
export const DOMAIN_RECORD = "ck-record/v1"
export const DOMAIN_STATUS = "ck-status/v1"
export const DOMAIN_REGISTRY_KEY = "ck-registry-key/v2"
export const DOMAIN_KEY_ROTATION = "ck-key-rotation/v1"
export const DOMAIN_KEY_CERT = "ck-key-cert/v1"
export const DOMAIN_STATUS_REQUEST = "ck-status-request/v1"
export const DOMAIN_STARTER_BUNDLE = "ck-starter-bundle/v1"
export const DOMAIN_DEFAULTS = "ck-catalog-defaults/v2"

export function signingInput(domain: string, canonical: string): Buffer {
  return Buffer.concat([Buffer.from(domain, "ascii"), Buffer.from([0]), Buffer.from(canonical, "utf8")])
}

function signHex(key: TestKey, message: Buffer): string {
  return sign(null, message, key.privateKey).toString("hex")
}

export function verifyHex(publicKeyHex: string, message: Buffer, signatureHex: string): boolean {
  if (!isLowerHex(signatureHex, 128) || !isLowerHex(publicKeyHex, 64)) return false
  try {
    return verify(null, message, publicKeyObject(publicKeyHex), Buffer.from(signatureHex, "hex"))
  } catch {
    return false
  }
}

// ───────────────────────────── names ─────────────────────────────

// Scope and package-name parts: lowercase ASCII letters and digits in runs
// joined by single hyphens, so "--" can only ever be the separator below.
const NAME_PART = /^[a-z0-9]+(-[a-z0-9]+)*$/
// A scope is at most 39 bytes (GitHub's organization-name limit, so a scope
// claimed by GitHub org proof always fits); a package name at most 64 bytes.
export const SCOPE_MAX = 39
export const PACKAGE_NAME_MAX = 64
// A package version is at most 64 bytes; a longer version is refused.
export const PACKAGE_VERSION_MAX = 64
// Scopes no claim can obtain. CortexKit holds @cortexkit under its compiled
// root; the others are kept so no publisher can pose as the registry itself.
export const RESERVED_SCOPES = ["cortexkit", "ck", "catalog", "registry", "local"]
export const BASAL_ID_MAX = 46
const HASHED_PREFIX_BYTES = 29
const HASHED_HEX_CHARS = 16

export type NameResult =
  | { ok: true; canonical: string; scope: string; name: string; short: string; shortBytes: number; sha256: string; form: "short" | "hashed"; id: string }
  | { ok: false; code: "name_invalid"; part: "whole" | "scope" | "name" }

// The pure mapping from a package name to its Basal id. ASCII upper case is
// folded first; nothing else is normalized, so any other character outside the
// grammar is refused rather than guessed at.
export function mapName(input: string): NameResult {
  const lowered = input.replace(/[A-Z]/g, (c) => c.toLowerCase())
  const match = /^@([^/]*)\/([^/]*)$/.exec(lowered)
  if (!match) return { ok: false, code: "name_invalid", part: "whole" }
  const [, scope, name] = match
  if (!NAME_PART.test(scope) || scope.length > SCOPE_MAX) return { ok: false, code: "name_invalid", part: "scope" }
  if (!NAME_PART.test(name) || name.length > PACKAGE_NAME_MAX) return { ok: false, code: "name_invalid", part: "name" }
  const canonical = `@${scope}/${name}`
  const short = `${scope}--${name}`
  const digest = sha256Hex(canonical)
  const hashed = short.length > BASAL_ID_MAX
  const id = hashed ? `${short.slice(0, HASHED_PREFIX_BYTES)}_${digest.slice(0, HASHED_HEX_CHARS)}` : short
  return { ok: true, canonical, scope, name, short, shortBytes: short.length, sha256: digest, form: hashed ? "hashed" : "short", id }
}

export type BindResult =
  | { ok: true; id: string; new_binding: boolean }
  | { ok: false; code: "name_invalid" | "name_not_canonical" | "id_bound"; id?: string; bound_to?: string }

// The registry's publish-time binding check: a name must already be canonical,
// and its id must be free or bound to that same name. The stored table is
// authoritative; the check never assumes the mapping is collision free.
export function bindName(table: Record<string, string>, input: string): BindResult {
  const mapped = mapName(input)
  if (!mapped.ok) return { ok: false, code: "name_invalid" }
  if (mapped.canonical !== input) return { ok: false, code: "name_not_canonical" }
  const bound = table[mapped.id]
  if (bound !== undefined && bound !== mapped.canonical) return { ok: false, code: "id_bound", id: mapped.id, bound_to: bound }
  return { ok: true, id: mapped.id, new_binding: bound === undefined }
}

export type ClaimResult = { ok: true } | { ok: false; code: "name_invalid" | "scope_reserved" | "name_not_canonical" }

// The registry's scope-claim check (invitation or GitHub org proof). The
// reserved list is compared after ASCII folding, so a case variant of a
// reserved scope is reported as reserved, not merely as non-canonical.
export function claimScope(input: string): ClaimResult {
  const lowered = input.replace(/[A-Z]/g, (c) => c.toLowerCase())
  if (!NAME_PART.test(lowered) || lowered.length > SCOPE_MAX) return { ok: false, code: "name_invalid" }
  if (RESERVED_SCOPES.includes(lowered)) return { ok: false, code: "scope_reserved" }
  if (lowered !== input) return { ok: false, code: "name_not_canonical" }
  return { ok: true }
}

const KIND_PREFIXES = { persona: "persona-", role: "role-", skill: "skill-", flow: "flow-", "memory-profile": "memory-", plugin: "plugin-" } as const
type PrefixedKind = keyof typeof KIND_PREFIXES

function kindPrefixVectors() {
  type Case = { name: string; publish: string; kind: PrefixedKind; first_publish: boolean; expect: VerifyResult }
  const ok = { ok: true } as const
  const mismatch = { ok: false, code: "name_kind_mismatch", field: "name" } as const
  const cases: Case[] = [
    { name: "persona_prefix", publish: "@cortexkit/persona-engineer", kind: "persona", first_publish: true, expect: ok },
    { name: "persona_wrong_prefix", publish: "@cortexkit/role-engineer", kind: "persona", first_publish: true, expect: mismatch },
    { name: "role_prefix", publish: "@cortexkit/role-mason", kind: "role", first_publish: true, expect: ok },
    { name: "role_wrong_prefix", publish: "@cortexkit/persona-mason", kind: "role", first_publish: true, expect: mismatch },
    { name: "skill_prefix", publish: "@cortexkit/skill-work-tool", kind: "skill", first_publish: true, expect: ok },
    { name: "skill_wrong_prefix", publish: "@cortexkit/flow-work-tool", kind: "skill", first_publish: true, expect: mismatch },
    { name: "flow_prefix", publish: "@cortexkit/flow-board-tidy", kind: "flow", first_publish: true, expect: ok },
    { name: "flow_wrong_prefix", publish: "@cortexkit/skill-board-tidy", kind: "flow", first_publish: true, expect: mismatch },
    { name: "memory_profile_prefix", publish: "@cortexkit/memory-swe", kind: "memory-profile", first_publish: true, expect: ok },
    { name: "memory_profile_wrong_prefix", publish: "@cortexkit/skill-swe", kind: "memory-profile", first_publish: true, expect: mismatch },
    { name: "plugin_prefix", publish: "@cortexkit/plugin-linear-issues", kind: "plugin", first_publish: true, expect: ok },
    { name: "plugin_wrong_prefix", publish: "@cortexkit/skill-linear-issues", kind: "plugin", first_publish: true, expect: mismatch },
    { name: "bare_kind_without_suffix", publish: "@cortexkit/persona", kind: "persona", first_publish: true, expect: mismatch },
    { name: "unprefixed_skill_first_publish", publish: "@cortexkit/mutation-proof", kind: "skill", first_publish: true, expect: mismatch },
    { name: "legacy_skill_later_publish", publish: "@cortexkit/mutation-proof", kind: "skill", first_publish: false, expect: ok },
  ]
  for (const kind of Object.keys(KIND_PREFIXES) as PrefixedKind[]) {
    if (kind === "plugin") continue
    cases.push({ name: `plugin_prefix_reserved_for_${kind.replace("-", "_")}`, publish: "@cortexkit/plugin-notion", kind, first_publish: true, expect: mismatch })
  }
  for (const c of cases) {
    const mapped = mapName(c.publish)
    if (!mapped.ok || mapped.canonical !== c.publish) throw new Error(`${c.name}: prefix tests require a canonical package name`)
    const matches = mapped.name.startsWith(KIND_PREFIXES[c.kind])
    expectSame(c.name, !c.first_publish || matches ? { ok: true } : { ok: false, code: "name_kind_mismatch", field: "name" }, c.expect)
  }
  return cases
}

function namesVectors() {
  const long35 = "abcdefghij-klmnopqrst-uvwxyz-012345" // 35 bytes: "cortexkit--" + 35 = 46
  const scope39 = "abcdefghij-klmnopqrst-uvwxyz-0123456789"
  const scope40 = `${scope39}0`
  const name64 = "package-name-at-the-sixty-four-byte-limit-abcdefghijklmnopqrstuv"
  const name65 = `${name64}w`
  if (scope39.length !== 39 || scope40.length !== 40 || name64.length !== 64 || name65.length !== 65) throw new Error("names: limit fixtures")
  const valid: [string, string][] = [
    ["@cortexkit/swe-head", "ordinary first-party persona name"],
    ["@cortexkit/memory-swe", "the memory profile id used for memory rows"],
    ["@a/b", "shortest possible name"],
    ["@0/9", "digits only"],
    ["@xyz/a-b-c", "single hyphens inside a part"],
    ["@CortexKit/Swe-Head", "ASCII upper case folds to the same id; the registry still refuses it as a published name"],
    [`@cortexkit/${long35}`, "short form exactly 46 bytes: stays short"],
    [`@cortexkit/${long35}6`, "short form 47 bytes: hashed"],
    ["@cortexkit/a-very-long-package-name-that-needs-hashing", "hashed form"],
    ["@cortexkit/a-very-long-package-name-that-needs-hashing-too", "same first 29 bytes as the previous name, different id"],
    ["@cortexkit/abcdefghijklmnopq-rstuvwxyz-0123456789", "hashed form whose 29-byte prefix ends on a hyphen inside the name"],
    ["@abcdefghijklmnopqrstuvwxyz0/a-very-long-tail-name", "29-byte prefix ends on the separator hyphen"],
    [`@${scope39}/a`, "scope exactly 39 bytes, the scope limit"],
    [`@a/${name64}`, "package name exactly 64 bytes, the name limit"],
    [`@${scope39}/${name64}`, "both parts at their limits: the longest valid name (105 bytes), hashed"],
  ]
  const refused: [string, "whole" | "scope" | "name", string][] = [
    ["", "whole", "empty"],
    ["cortexkit/swe-head", "whole", "missing @"],
    ["@cortexkit", "whole", "missing /name"],
    ["@cortexkit/swe/head", "whole", "two slashes"],
    ["@@cortexkit/swe-head", "scope", "doubled @"],
    [" @cortexkit/swe-head", "whole", "leading space; nothing is trimmed"],
    ["@/swe-head", "scope", "empty scope"],
    ["@cortexkit/", "name", "empty name"],
    ["@-a/b", "scope", "leading hyphen in scope"],
    ["@a-/b", "scope", "trailing hyphen in scope (R1 example)"],
    ["@a/-b", "name", "leading hyphen in name (R1 example)"],
    ["@a/b-", "name", "trailing hyphen in name"],
    ["@a--b/c", "scope", "doubled hyphen in scope"],
    ["@a/b--c", "name", "doubled hyphen in name"],
    ["@a/b_c", "name", "underscore: only the hashed id form may contain _"],
    ["@a/b.c", "name", "dot"],
    ["@a/b c", "name", "space"],
    ["@ä/b", "scope", "non-ASCII letter"],
    ["@Ä/b", "scope", "non-ASCII upper case is not folded"],
    [`@${scope40}/a`, "scope", "scope 40 bytes, one over the limit"],
    [`@a/${name65}`, "name", "package name 65 bytes, one over the limit"],
    [`@${scope40}/${name65}`, "scope", "both parts too long: the scope is checked first"],
  ]
  const validOut = valid.map(([input, note]) => {
    const r = mapName(input)
    if (!r.ok) throw new Error(`names: expected ${input} to map`)
    return {
      input,
      note,
      canonical: r.canonical,
      input_is_canonical: r.canonical === input,
      short: r.short,
      short_bytes: r.shortBytes,
      sha256_of_canonical: r.sha256,
      form: r.form,
      basal_id: r.id,
      basal_id_bytes: r.id.length,
    }
  })
  // Hand-written expectations that the computed rows must agree with.
  const expectForm: Record<string, "short" | "hashed"> = {
    "@cortexkit/swe-head": "short",
    [`@cortexkit/${long35}`]: "short",
    [`@cortexkit/${long35}6`]: "hashed",
  }
  for (const row of validOut) {
    if (expectForm[row.input] && expectForm[row.input] !== row.form) throw new Error(`names: ${row.input} form`)
    if (row.basal_id_bytes > BASAL_ID_MAX) throw new Error(`names: ${row.input} id too long`)
    if (row.form === "short" && row.basal_id.includes("_")) throw new Error("names: short id with _")
  }
  if (validOut.find((r) => r.input === "@cortexkit/memory-swe")?.basal_id !== "cortexkit--memory-swe") throw new Error("names: R19 example")
  if (!validOut.find((r) => r.input === "@cortexkit/abcdefghijklmnopq-rstuvwxyz-0123456789")?.basal_id.slice(27, 30).endsWith("q-_")) {
    throw new Error("names: prefix ending on a hyphen")
  }
  if (validOut.find((r) => r.input === "@abcdefghijklmnopqrstuvwxyz0/a-very-long-tail-name")?.basal_id.slice(27, 30) !== "--_") {
    throw new Error("names: prefix ending on the separator")
  }
  const shared = validOut.filter((r) => r.input.startsWith("@cortexkit/a-very-long-package-name"))
  if (shared[0].basal_id.slice(0, 29) !== shared[1].basal_id.slice(0, 29) || shared[0].basal_id === shared[1].basal_id) {
    throw new Error("names: shared-prefix pair")
  }
  const refusedOut = refused.map(([input, part, note]) => {
    const r = mapName(input)
    if (r.ok || r.part !== part) throw new Error(`names: expected ${JSON.stringify(input)} refused at ${part}, got ${JSON.stringify(r)}`)
    return { input, note, code: r.code, part }
  })

  const hashedA = mapName("@cortexkit/a-very-long-package-name-that-needs-hashing")
  if (!hashedA.ok) throw new Error("unreachable")
  const bindingCases: { name: string; note: string; table: Record<string, string>; publish: string; expect: BindResult }[] = [
    { name: "first_publish_binds", note: "id is free: the publish binds it", table: {}, publish: "@acme/tools", expect: { ok: true, id: "acme--tools", new_binding: true } },
    {
      name: "same_name_again",
      note: "a later version of the same package reuses its binding",
      table: { "acme--tools": "@acme/tools" },
      publish: "@acme/tools",
      expect: { ok: true, id: "acme--tools", new_binding: false },
    },
    {
      name: "short_id_bound_to_other_name",
      note: "PLANTED ROW: no two valid names share a short id, so this table can only arise from a corrupt or migrated row; the check must read the stored table, not recompute",
      table: { "acme--tools": "@acme-legacy/tools" },
      publish: "@acme/tools",
      expect: { ok: false, code: "id_bound", id: "acme--tools", bound_to: "@acme-legacy/tools" },
    },
    {
      name: "hashed_id_bound_to_other_name",
      note: "PLANTED ROW standing in for a 64-bit truncated-hash collision, which cannot be computed: the binding refuses the second name",
      table: { [hashedA.id]: "@cortexkit/a-very-long-package-name-that-needs-hashing-x" },
      publish: "@cortexkit/a-very-long-package-name-that-needs-hashing",
      expect: { ok: false, code: "id_bound", id: hashedA.id, bound_to: "@cortexkit/a-very-long-package-name-that-needs-hashing-x" },
    },
    {
      name: "upper_case_publish_refused",
      note: "the mapping folds case, but a published name must already be canonical",
      table: { "acme--tools": "@acme/tools" },
      publish: "@Acme/Tools",
      expect: { ok: false, code: "name_not_canonical" },
    },
    { name: "invalid_name_refused", note: "grammar refusal comes before the binding check", table: {}, publish: "@acme/to_ols", expect: { ok: false, code: "name_invalid" } },
  ]
  for (const c of bindingCases) {
    const got = bindName(c.table, c.publish)
    if (JSON.stringify(got) !== JSON.stringify(c.expect)) throw new Error(`names binding ${c.name}: got ${JSON.stringify(got)}`)
  }

  const claimCases: { scope: string; note: string; expect: ClaimResult }[] = [
    { scope: "acme", note: "ordinary claim", expect: { ok: true } },
    { scope: "cortexkit", note: "reserved: held by CortexKit under its compiled root", expect: { ok: false, code: "scope_reserved" } },
    { scope: "ck", note: "reserved", expect: { ok: false, code: "scope_reserved" } },
    { scope: "catalog", note: "reserved", expect: { ok: false, code: "scope_reserved" } },
    { scope: "registry", note: "reserved", expect: { ok: false, code: "scope_reserved" } },
    { scope: "local", note: "reserved: names servers a person adds on their own computer (@local/plugin-<slug>), never published", expect: { ok: false, code: "scope_reserved" } },
    { scope: "CortexKit", note: "a case variant of a reserved scope is reported as reserved", expect: { ok: false, code: "scope_reserved" } },
    { scope: "ck-tools", note: "only exact reserved names are reserved", expect: { ok: true } },
    { scope: "catalogs", note: "only exact reserved names are reserved", expect: { ok: true } },
    { scope: scope39, note: "39 bytes: at the limit", expect: { ok: true } },
    { scope: scope40, note: "40 bytes: over the limit", expect: { ok: false, code: "name_invalid" } },
    { scope: "ac_me", note: "outside the grammar", expect: { ok: false, code: "name_invalid" } },
    { scope: "Acme", note: "a claimed scope must already be canonical", expect: { ok: false, code: "name_not_canonical" } },
  ]
  for (const c of claimCases) {
    const got = claimScope(c.scope)
    if (JSON.stringify(got) !== JSON.stringify(c.expect)) throw new Error(`names claim ${c.scope}: got ${JSON.stringify(got)}`)
  }

  return {
    schema: "ck-catalog-v1/names",
    rules: {
      part_grammar: "^[a-z0-9]+(-[a-z0-9]+)*$",
      scope_max_bytes: SCOPE_MAX,
      package_name_max_bytes: PACKAGE_NAME_MAX,
      check_order: "split on the single '/', then the scope (grammar and length), then the name (grammar and length); name_invalid names the first part that fails",
      reserved_scopes: RESERVED_SCOPES,
      scope_claim_order: "fold ASCII case; grammar and length (name_invalid); reserved list on the folded scope (scope_reserved); the claimed text must equal the folded text (name_not_canonical)",
      input_folding: "ASCII A-Z to a-z only, before validation; nothing else is normalized or trimmed",
      short_form: "<scope>--<name>",
      basal_id_max_bytes: BASAL_ID_MAX,
      hashed_form: "first 29 bytes of the short form, '_', first 16 lowercase hex chars of SHA-256(UTF-8 of canonical '@scope/name')",
      kind_prefix_publish: "The registry checks the kind prefix only on a name's first publish. Names published before the rule keep their names; plugin- is reserved for plugin packages.",
    },
    valid: validOut,
    refused: refusedOut,
    binding: bindingCases,
    scope_claims: claimCases,
    kind_prefix: kindPrefixVectors(),
  }
}

// ───────────────────────────── archives ─────────────────────────────

// Paths are shared by archive members, `files` entries in ck.json and the
// packer: ASCII components of [A-Za-z0-9._-] with no empty, "." or ".."
// component, at most 255 bytes, and storable in a plain ustar header (a name
// of at most 100 bytes, optionally after a prefix of at most 155 bytes that
// ends at a "/"). Plain ustar is the only form allowed because pax and GNU
// long-name headers are refused.
export const PATH_MAX = 255
export const MAX_MEMBERS = 1000
const PATH_COMPONENT = /^[A-Za-z0-9._-]+$/

export type PathRule = "path_invalid" | "path_too_long" | "path_not_ustar"

// The ustar split: the path itself when it fits the 100-byte name field,
// otherwise the first "/" that leaves at most 100 bytes after it and at most
// 155 before it.
export function ustarSplit(path: string): { prefix: string; name: string } | null {
  if (path.length <= 100) return { prefix: "", name: path }
  for (let i = Math.max(1, path.length - 101); i <= Math.min(155, path.length - 2); i++) {
    if (path[i] === "/") return { prefix: path.slice(0, i), name: path.slice(i + 1) }
  }
  return null
}

export function checkPath(path: string): { ok: true } | { ok: false; rule: PathRule } {
  if (path === "" || path.split("/").some((part) => !PATH_COMPONENT.test(part) || part === "." || part === "..")) return { ok: false, rule: "path_invalid" }
  // Every allowed character is one ASCII byte, so length is the byte count.
  if (path.length > PATH_MAX) return { ok: false, rule: "path_too_long" }
  if (!ustarSplit(path)) return { ok: false, rule: "path_not_ustar" }
  return { ok: true }
}

// One ustar header. The vectors' writer fixes every field (mode 0644, uid and
// gid 0, mtime 0, empty owner names), so archive bytes depend only on member
// paths and contents. The optional overrides exist only to build the
// malformed archives of archive.json.
export interface HeaderSpec {
  path?: string
  prefix?: string
  name?: string
  size: number
  typeflag?: string
  linkname?: string
  magic?: string
  version?: string
  sizeField?: Buffer
  checksumDelta?: number
}

function tarHeader(spec: HeaderSpec): Buffer {
  let prefix = spec.prefix ?? ""
  let name = spec.name ?? ""
  if (spec.path !== undefined) {
    const split = ustarSplit(spec.path)
    if (!split) throw new Error(`tar: path does not fit a ustar header: ${spec.path}`)
    ;({ prefix, name } = split)
  }
  if (Buffer.byteLength(name, "latin1") > 100 || Buffer.byteLength(prefix, "latin1") > 155) throw new Error("tar: name or prefix field overflow")
  const h = Buffer.alloc(512)
  h.write(name, 0, "latin1")
  h.write("0000644\0", 100, "ascii")
  h.write("0000000\0", 108, "ascii")
  h.write("0000000\0", 116, "ascii")
  if (spec.sizeField) spec.sizeField.copy(h, 124)
  else h.write(`${spec.size.toString(8).padStart(11, "0")}\0`, 124, "ascii")
  h.write("00000000000\0", 136, "ascii")
  h.write("        ", 148, "ascii")
  h.write(spec.typeflag ?? "0", 156, "latin1")
  if (spec.linkname) h.write(spec.linkname, 157, "latin1")
  h.write(spec.magic ?? "ustar\0", 257, "latin1")
  h.write(spec.version ?? "00", 263, "latin1")
  h.write(prefix, 345, "latin1")
  let sum = 0
  for (const byte of h) sum += byte
  h.write(`${(sum + (spec.checksumDelta ?? 0)).toString(8).padStart(6, "0")}\0 `, 148, "ascii")
  return h
}

export interface TarEntry {
  header: HeaderSpec
  data: Buffer
}

export function tarEntry(path: string, content: string | Buffer, extra: Partial<HeaderSpec> = {}): TarEntry {
  const data = typeof content === "string" ? Buffer.from(content, "utf8") : content
  return { header: { path, size: data.length, ...extra }, data }
}

// Entries, each padded to a 512-byte boundary, then the tail (by default the
// two zero blocks that end an archive).
export function writeTar(entries: TarEntry[], tail: Buffer = Buffer.alloc(1024)): Buffer {
  const parts: Buffer[] = []
  for (const e of entries) parts.push(tarHeader(e.header), e.data, Buffer.alloc((512 - (e.data.length % 512)) % 512))
  parts.push(tail)
  return Buffer.concat(parts)
}

export function buildTar(members: { path: string; content: string | Buffer }[]): Buffer {
  return writeTar(members.map((m) => tarEntry(m.path, m.content)))
}

export type ArchiveRule =
  | "header_checksum"
  | "magic"
  | "member_type"
  | "size_encoding"
  | PathRule
  | "too_many_members"
  | "path_duplicate"
  | "path_collision"
  | "truncated"
  | "terminator_missing"
  | "trailing_data"
  | "ck_json_missing"

export type ArchiveResult =
  | { ok: true; members: Map<string, Buffer> }
  | { ok: false; code: "archive_invalid"; rule: ArchiveRule; offset?: number; member?: string; typeflag?: string }

// A numeric header field: one or more octal digits from the field's first
// byte, then only NUL or space bytes, at least one of them. Base-256 sizes
// (first byte 0x80 or 0xff), leading spaces and unterminated fields fail.
function octalField(field: Buffer): number | null {
  let i = 0
  while (i < field.length && field[i] >= 0x30 && field[i] <= 0x37) i++
  if (i === 0 || i === field.length) return null
  for (let j = i; j < field.length; j++) if (field[j] !== 0 && field[j] !== 0x20) return null
  const n = Number.parseInt(field.subarray(0, i).toString("latin1"), 8)
  return Number.isSafeInteger(n) ? n : null
}

function textField(header: Buffer, start: number, length: number): string {
  const field = header.subarray(start, start + length)
  const nul = field.indexOf(0)
  return field.subarray(0, nul < 0 ? length : nul).toString("latin1")
}

// The strict reader every party runs before trusting an archive. It walks
// the archive once, header by header, and refuses at the first rule that
// fails, so every implementation reports the same rule at the same offset.
export function readArchive(archive: Buffer, requiredMember: string | null = "ck.json"): ArchiveResult {
  const fail = (rule: ArchiveRule, extra: { offset?: number; member?: string; typeflag?: string } = {}): ArchiveResult => ({ ok: false, code: "archive_invalid", rule, ...extra })
  const members = new Map<string, Buffer>()
  const byLowerCase = new Map<string, string>()
  let at = 0
  for (;;) {
    if (archive.length - at < 512) return fail("terminator_missing", { offset: at })
    const header = archive.subarray(at, at + 512)
    if (header.every((b) => b === 0)) {
      const second = archive.subarray(at + 512, at + 1024)
      if (second.length < 512 || !second.every((b) => b === 0)) return fail("terminator_missing", { offset: at })
      for (let i = at + 1024; i < archive.length; i++) if (archive[i] !== 0) return fail("trailing_data", { offset: i })
      break
    }
    let sum = 0
    for (let i = 0; i < 512; i++) sum += i >= 148 && i < 156 ? 0x20 : header[i]
    if (octalField(header.subarray(148, 156)) !== sum) return fail("header_checksum", { offset: at })
    if (header.subarray(257, 263).toString("latin1") !== "ustar\0" || header.subarray(263, 265).toString("latin1") !== "00") return fail("magic", { offset: at })
    const typeflag = String.fromCharCode(header[156])
    if (typeflag !== "0" && typeflag !== "\0") return fail("member_type", { offset: at, typeflag })
    const size = octalField(header.subarray(124, 136))
    if (size === null) return fail("size_encoding", { offset: at })
    const name = textField(header, 0, 100)
    const prefix = textField(header, 345, 155)
    const path = prefix ? `${prefix}/${name}` : name
    const pathCheck = checkPath(path)
    if (!pathCheck.ok) return fail(pathCheck.rule, { offset: at, member: path })
    if (members.size + 1 > MAX_MEMBERS) return fail("too_many_members", { offset: at, member: path })
    const seen = byLowerCase.get(path.toLowerCase())
    if (seen !== undefined) return fail(seen === path ? "path_duplicate" : "path_collision", { offset: at, member: path })
    byLowerCase.set(path.toLowerCase(), path)
    if (at + 512 + size > archive.length) return fail("truncated", { offset: at, member: path })
    members.set(path, archive.subarray(at + 512, at + 512 + size))
    at += 512 + Math.ceil(size / 512) * 512
  }
  if (requiredMember !== null && !members.has(requiredMember)) return fail("ck_json_missing")
  return { ok: true, members }
}

// ───────────────────────────── packages used by the vectors ─────────────────────────────

interface VectorPackage<Content extends string | Buffer = string> {
  label: string
  manifestText: string
  manifest: Record<string, unknown>
  members: { path: string; content: Content | string }[]
  archive: Buffer
  flowJson?: { id: string; version: number }
}

function makePackage<Content extends string | Buffer>(label: string, envelope: Record<string, unknown>, contentFiles: { path: string; content: Content }[]): VectorPackage<Content> {
  const files = contentFiles.map((f) => ({ path: f.path, sha256: sha256Hex(f.content), bytes: Buffer.byteLength(f.content) }))
  const { body, ...head } = envelope
  const manifest = { ...head, files, body }
  // ck.json is authored text, hashed exactly as stored; it is not canonicalized.
  const manifestText = `${JSON.stringify(manifest, null, 2)}\n`
  const members = [{ path: "ck.json", content: manifestText }, ...contentFiles]
  const flow = contentFiles.find((f) => f.path === "flow.json")
  return {
    label,
    manifestText,
    manifest,
    members,
    archive: buildTar(members),
    flowJson: flow ? (JSON.parse(flow.content.toString()) as { id: string; version: number }) : undefined,
  }
}

const SKILL_MD = "# Hello skill\n\nTest-vector skill. Symptom: none. Checks: run `scripts/hello.sh`. Fix: none.\n"
const HELLO_SH = "#!/bin/bash\necho hello\n"

export const SKILL_PACKAGE = makePackage(
  "skill",
  {
    schema: "ck-package/v1",
    name: "@example/hello-skill",
    version: "1.0.0",
    kind: "skill",
    summary: "Test-vector skill that says hello",
    license: "MIT",
    source: "https://example.invalid/hello-skill",
    requires: { capabilities: ["cap/example.read@1"], packages: {} },
    body: { entry: "SKILL.md", audience: "user", scripts: [{ path: "scripts/hello.sh", runs_with: "bash" }] },
  },
  [
    { path: "SKILL.md", content: SKILL_MD },
    { path: "scripts/hello.sh", content: HELLO_SH },
  ],
)

const FLOW_ID = (() => {
  const r = mapName("@example/hello-flow")
  if (!r.ok) throw new Error("unreachable")
  return r.id
})()

export const FLOW_PACKAGE = makePackage(
  "flow",
  {
    schema: "ck-package/v1",
    name: "@example/hello-flow",
    version: "1.0.0",
    kind: "flow",
    summary: "Test-vector flow; only its id and version are exercised",
    license: "MIT",
    source: "https://example.invalid/hello-flow",
    requires: { capabilities: ["cap/example.read@1"], packages: {} },
    body: { manifest: "flow.json", script: "flow.js" },
  },
  [
    // The publisher's tool authored the mapped id and the integer version (3,
    // not a publish counter) before signing; nothing rewrites them later.
    { path: "flow.json", content: `${JSON.stringify({ format: 1, id: FLOW_ID, version: 3, purpose: "Test-vector flow" }, null, 2)}\n` },
    { path: "flow.js", content: "// test-vector flow script\n" },
  ],
)

const FLOW_MODULE_ID = (() => {
  const r = mapName("@example/hello-module-flow")
  if (!r.ok) throw new Error("unreachable")
  return r.id
})()

export const FLOW_MODULE_PACKAGE = makePackage(
  "flow_module",
  {
    schema: "ck-package/v1",
    name: "@example/hello-module-flow",
    version: "1.0.0",
    kind: "flow",
    summary: "Test-vector WebAssembly flow; the module is never run",
    license: "MIT",
    source: "https://example.invalid/hello-module-flow",
    requires: { capabilities: ["cap/example.read@1"], packages: {} },
    body: { manifest: "flow.json", module: "flow.wasm" },
  },
  [
    { path: "flow.json", content: `${JSON.stringify({ format: 1, id: FLOW_MODULE_ID, version: 3, purpose: "Test-vector module flow" }, null, 2)}\n` },
    // Fixed WebAssembly header and version bytes; this fixture is never executed.
    { path: "flow.wasm", content: "\0asm\x01\0\0\0" },
  ],
)

function flowBodyVectors() {
  // Isolate the exactly-one rule, not general manifest or archive-path validation.
  const validateVariant = (body: Record<string, string>): VerifyResult =>
    Object.hasOwn(body, "script") !== Object.hasOwn(body, "module") ? { ok: true } : { ok: false, code: "manifest_invalid", field: "body" }
  const cases: { name: string; body: Record<string, string>; expect: VerifyResult }[] = [
    { name: "flow_body_script", body: { manifest: "flow.json", script: "flow.js" }, expect: { ok: true } },
    { name: "flow_body_module", body: { manifest: "flow.json", module: "flow.wasm" }, expect: { ok: true } },
    { name: "flow_body_both", body: { manifest: "flow.json", script: "flow.js", module: "flow.wasm" }, expect: { ok: false, code: "manifest_invalid", field: "body" } },
    { name: "flow_body_neither", body: { manifest: "flow.json" }, expect: { ok: false, code: "manifest_invalid", field: "body" } },
  ]
  for (const c of cases) expectSame(c.name, validateVariant(c.body), c.expect)
  return cases
}

const MEMORY_PROFILE_ROLES = ["project", "agent", "base"] as const
type MemoryProfileRole = typeof MEMORY_PROFILE_ROLES[number]

function memoryProfileBodyVectors() {
  // Only role and default_for belong to the catalog; MC checks the other keys.
  const validateBody = (body: Record<string, unknown>): VerifyResult => {
    const { role, default_for } = body
    if (!MEMORY_PROFILE_ROLES.some((value) => value === role)) return { ok: false, code: "manifest_invalid", field: "body.role" }
    if (Object.hasOwn(body, "default_for")) {
      const validName = (entry: unknown) => {
        const mapped = typeof entry === "string" ? mapName(entry) : undefined
        return mapped?.ok && mapped.canonical === entry
      }
      if (role !== "project" || !Array.isArray(default_for) || default_for.length === 0 ||
        new Set(default_for).size !== default_for.length || !default_for.every(validName)) {
        return { ok: false, code: "manifest_invalid", field: "body.default_for" }
      }
    }
    return { ok: true }
  }
  const cases: { name: string; body: Record<string, unknown>; expect: VerifyResult }[] = [
    { name: "memory_profile_body_project", body: { role: "project" }, expect: { ok: true } },
    { name: "memory_profile_body_project_default_for", body: { role: "project", default_for: ["@example/engineering", "@example/research"] }, expect: { ok: true } },
    { name: "memory_profile_body_agent", body: { role: "agent", history: { summary_sections: ["decisions", "follow-ups"] } }, expect: { ok: true } },
    { name: "memory_profile_body_base", body: { role: "base", sections: ["decisions"] }, expect: { ok: true } },
    { name: "memory_profile_body_missing_role", body: {}, expect: { ok: false, code: "manifest_invalid", field: "body.role" } },
    { name: "memory_profile_body_unknown_role", body: { role: "workspace" }, expect: { ok: false, code: "manifest_invalid", field: "body.role" } },
    { name: "memory_profile_body_agent_default_for", body: { role: "agent", default_for: ["@example/engineering"] }, expect: { ok: false, code: "manifest_invalid", field: "body.default_for" } },
    { name: "memory_profile_body_empty_default_for", body: { role: "project", default_for: [] }, expect: { ok: false, code: "manifest_invalid", field: "body.default_for" } },
    { name: "memory_profile_body_duplicate_default_for", body: { role: "project", default_for: ["@example/engineering", "@example/engineering"] }, expect: { ok: false, code: "manifest_invalid", field: "body.default_for" } },
    { name: "memory_profile_body_invalid_default_for_name", body: { role: "project", default_for: ["@example/-research"] }, expect: { ok: false, code: "manifest_invalid", field: "body.default_for" } },
  ]
  for (const c of cases) expectSame(c.name, validateBody(c.body), c.expect)
  return cases
}

const rootPersonaBody = (prompt: string) => ({ prompt, capabilities: [], flows: [], skills: [] })

function personaBodyVectors() {
  const prompt = "PROMPT.md"
  const cases: { name: string; body: Record<string, unknown>; packages?: PackageRanges; expect: VerifyResult }[] = [
    { name: "persona_extends_package", body: { extends: "@example/base" }, packages: { "@example/base": "^1" }, expect: { ok: true } },
    { name: "persona_extends_package_not_in_requires", body: { extends: "@example/base" }, expect: manifestInvalid("body.extends") },
    { name: "persona_extends_builtin_alfonso", body: { extends: "builtin:alfonso" }, expect: manifestInvalid("body.extends") },
    { name: "persona_root", body: {}, expect: { ok: true } },
    { name: "persona_extends_builtin_in_requires", body: { extends: "builtin:alfonso" }, packages: { "builtin:alfonso": "^1" }, expect: manifestInvalid("body.extends") },
    { name: "persona_extends_builtin_unknown_role", body: { extends: "builtin:mason" }, expect: manifestInvalid("body.extends") },
    { name: "persona_builtin_memory_profile", body: { memory_profile: "builtin:alfonso" }, expect: manifestInvalid("body.memory_profile") },
    { name: "persona_builtin_skills", body: { skills: [{ skill: "builtin:alfonso", need: "mandatory" }] }, expect: manifestInvalid("body.skills[].skill") },
    { name: "persona_builtin_flows", body: { flows: [{ flow: "builtin:alfonso", need: "mandatory" }] }, expect: manifestInvalid("body.flows[].flow") },
    { name: "persona_builtin_delegates_to", body: { delegates_to: { "prefrontal/worker.swe@1": "builtin:alfonso" } }, expect: manifestInvalid("body.delegates_to") },
  ]
  return cases.map(({ name, body, packages = {}, expect }) => {
    const candidate = { ...rootPersonaBody(prompt), ...body }
    const field = amendedManifestField("persona", candidate, packages, [{ path: prompt }])
    expectSame(name, field === undefined ? { ok: true } : manifestInvalid(field), expect)
    return { name, body: candidate, requires: { capabilities: [], packages }, expect }
  })
}

// ─────────────────── Amendment 1 manifest cases ───────────────────

const TOOL_CAPABILITY = /^([a-z0-9]+(-[a-z0-9]+)*:)?[a-z0-9_]+(\.[a-z0-9_]+)*\/v[1-9][0-9]*$/
const WORKER_CONTRACT = /^[a-z0-9-]+\/[a-z0-9.-]+@[1-9][0-9]*$/

const isToolCapability = (value: unknown): value is string => typeof value === "string" && value.length <= 128 && TOOL_CAPABILITY.test(value)
const isContract = (value: unknown): value is string => typeof value === "string" && WORKER_CONTRACT.test(value)
const isObject = (value: unknown): value is Record<string, unknown> => typeof value === "object" && value !== null && !Array.isArray(value)

function isCanonicalName(value: unknown): value is string {
  if (typeof value !== "string") return false
  const mapped = mapName(value)
  return mapped.ok && mapped.canonical === value
}

function closedObjectField(object: Record<string, unknown>, required: string[], optional: string[] = []) {
  return required.find((key) => !Object.hasOwn(object, key)) ?? Object.keys(object).find((key) => !required.includes(key) && !optional.includes(key))
}

const GITHUB_SKILL = /^github:[a-z0-9](?:[a-z0-9]|-(?=[a-z0-9])){0,38}\/([a-z0-9._-]{1,100})#[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?$/
const COMMIT_ID = /^[0-9a-f]{40}$/
const SHA256_HEX = /^[0-9a-f]{64}$/
const GITHUB_SKILL_REF_FIELDS = ["skill", "commit", "content_sha256"]
const SKILL_ITEM = "body.skills[]"

export function githubSkillReferenceField(reference: Record<string, unknown>, optional: string[] = []): string | undefined {
  const { skill, commit, content_sha256 } = reference
  const match = typeof skill === "string" && skill.length <= 220 ? GITHUB_SKILL.exec(skill) : null
  if (!match || match[1] === "." || match[1] === "..") return `${SKILL_ITEM}.skill`
  if (typeof commit !== "string" || !COMMIT_ID.test(commit)) return `${SKILL_ITEM}.commit`
  if (typeof content_sha256 !== "string" || !SHA256_HEX.test(content_sha256)) return `${SKILL_ITEM}.content_sha256`
  const key = closedObjectField(reference, GITHUB_SKILL_REF_FIELDS, optional)
  if (key !== undefined) return `${SKILL_ITEM}.${key}`
}

export type GithubSkillFile = { path: string; mode: string; bytes_base64: string }

// Hash the entries of an already located SKILL.md folder, not the repository tree.
export function githubSkillContentHash(files: readonly GithubSkillFile[]) {
  const entries = []
  for (const { path, mode, bytes_base64 } of files) {
    if ((mode !== "100644" && mode !== "100755") || /[\x00-\x1f\x7f]/.test(path)) {
      return { ok: false, code: "skill_source_unsupported" } as const
    }
    entries.push({ path: Buffer.from(path, "utf8"), line: `${mode} ${sha256Hex(Buffer.from(bytes_base64, "base64"))} ${path}\n` })
  }
  const listing = entries.sort((a, b) => Buffer.compare(a.path, b.path)).map(({ line }) => line).join("")
  return { ok: true, listing, content_sha256: sha256Hex(listing) } as const
}

const isOptionId = (value: unknown): value is string => typeof value === "string" && /^[a-z][a-z0-9_]{0,31}$/.test(value)
const isOptionTitle = (value: unknown): value is string => typeof value === "string" && value.length > 0 &&
  Buffer.byteLength(value, "utf8") <= 40 && value === value.trim() &&
  !/[\x00-\x1f\x7f-\x9f\u061c\u200e\u200f\u2028-\u202e\u2066-\u2069]/.test(value)

function personaOptionsField(options: unknown): string | undefined {
  const field = "body.options"
  const optionField = `${field}[]`
  const valuesField = `${optionField}.values`
  const valueField = `${valuesField}[]`
  const toolField = `${valueField}.message_tool`
  if (!Array.isArray(options) || options.length > 8) return field
  const optionIds = new Set<string>()
  let hasMessageToolOption = false
  for (const option of options) {
    if (!isObject(option)) return field
    const badOptionKey = closedObjectField(option, ["id", "title", "values", "default"])
    if (badOptionKey !== undefined) return `${optionField}.${badOptionKey}`
    const { id, title, values, default: defaultId } = option
    if (!isOptionId(id)) return `${optionField}.id`
    if (optionIds.has(id)) return field
    optionIds.add(id)
    if (!isOptionTitle(title)) return `${optionField}.title`
    if (!Array.isArray(values) || values.length < 2 || values.length > 8) return valuesField
    const valueIds = new Set<string>()
    let messageToolCount = 0
    for (const value of values) {
      if (!isObject(value)) return valuesField
      const badValueKey = closedObjectField(value, ["id", "title"], ["message_tool"])
      if (badValueKey !== undefined) return `${valueField}.${badValueKey}`
      if (!isOptionId(value.id)) return `${valueField}.id`
      if (valueIds.has(value.id)) return valuesField
      valueIds.add(value.id)
      if (!isOptionTitle(value.title)) return `${valueField}.title`
      if (Object.hasOwn(value, "message_tool")) {
        if (value.message_tool !== "say" && value.message_tool !== "notify") return toolField
        messageToolCount++
      }
    }
    if (!isOptionId(defaultId) || !valueIds.has(defaultId)) return `${optionField}.default`
    if (messageToolCount > 0) {
      if (messageToolCount !== values.length || hasMessageToolOption) return toolField
      hasMessageToolOption = true
    }
  }
}

function amendedManifestField(
  kind: "persona" | "role",
  body: Record<string, unknown>,
  packages: PackageRanges,
  files: { path: string }[],
): string | undefined {
  const closed = kind === "role"
    ? closedObjectField(body, ["prompt", "implements", "capabilities"])
    : closedObjectField(body, ["prompt", "capabilities", "flows", "skills"], ["extends", "memory_profile", "implements", "delegates_to", "routing", "activation", "options"])
  if (closed) return `body.${closed}`
  if (typeof body.prompt !== "string" || !checkPath(body.prompt).ok || !files.some((file) => file.path === body.prompt)) return "body.prompt"
  if (kind === "role") {
    if (!isContract(body.implements)) return "body.implements"
    if (!Array.isArray(body.capabilities)) return "body.capabilities"
    if (!body.capabilities.every(isToolCapability)) return "body.capabilities[]"
    if (new Set(body.capabilities).size !== body.capabilities.length) return "body.capabilities"
    if (Object.keys(packages).length > 0) return "requires.packages"
    return
  }

  for (const field of ["extends", "memory_profile"] as const) {
    const ref = body[field]
    if (Object.hasOwn(body, field) && (!isCanonicalName(ref) || !Object.hasOwn(packages, ref))) return `body.${field}`
  }
  const { implements: contracts, delegates_to: delegates, routing, activation } = body
  if (Object.hasOwn(body, "implements")) {
    if (!Array.isArray(contracts) || new Set(contracts).size !== contracts.length) return "body.implements"
    if (!contracts.every(isContract)) return "body.implements[]"
  }
  if (Object.hasOwn(body, "delegates_to") && (!isObject(delegates) || Object.entries(delegates).some(([contract, ref]) =>
    !isContract(contract) || (ref !== null && (!isCanonicalName(ref) || !Object.hasOwn(packages, ref)))))) return "body.delegates_to"
  if (Object.hasOwn(body, "routing") && !isObject(routing)) return "body.routing"
  if (Object.hasOwn(body, "activation")) {
    if (!Array.isArray(activation)) return "body.activation"
    if (!activation.every(isObject)) return "body.activation[]"
  }

  for (const [field, key, deliveries] of [
    ["capabilities", "capability", ["direct", "pinned", "search"]],
    ["flows", "flow", []],
    ["skills", "skill", ["pinned", "search"]],
  ] as const) {
    const items = body[field]
    if (!Array.isArray(items)) return `body.${field}`
    const seen = new Set<string>()
    const member = `body.${field}[]`
    for (const item of items) {
      if (!isObject(item)) return member
      const target = item[key]
      if (typeof target !== "string") return `${member}.${key}`
      const catalog = field !== "capabilities" && isCanonicalName(target)
      if (field === "skills" && !catalog) {
        const invalid = githubSkillReferenceField(item, ["need", "delivery"])
        if (invalid !== undefined) return invalid
      } else {
        const badKey = closedObjectField(item, [key, "need"], deliveries.length > 0 ? ["delivery"] : [])
        if (badKey !== undefined) return `${member}.${badKey}`
        if (field === "capabilities" ? !isToolCapability(target) : !catalog || !Object.hasOwn(packages, target)) return `${member}.${key}`
      }
      const { need, delivery } = item
      if (need !== "mandatory" && need !== "recommended" && need !== "optional") return `${member}.need`
      if (deliveries.length > 0 && (need === "mandatory" ? Object.hasOwn(item, "delivery") : !deliveries.some((mode) => mode === delivery))) return `${member}.delivery`
      if (seen.has(target)) return `body.${field}`
      seen.add(target)
    }
  }
  if (Object.hasOwn(body, "options")) return personaOptionsField(body.options)
}

function amendedManifestCase(
  kind: "persona" | "role" | "plugin",
  name: string,
  body: Record<string, unknown>,
  expect: VerifyResult,
  packages: PackageRanges = {},
  packageName = kind === "persona" ? (Object.hasOwn(body, "extends") ? "@cortexkit/persona-engineer" : "@cortexkit/persona-base")
    : kind === "role" ? "@cortexkit/role-mason" : "@example-org/plugin-notes",
) {
  const pkg = makePackage(name, {
    schema: "ck-package/v1",
    name: packageName,
    version: "1.0.0",
    kind,
    summary: kind === "plugin" ? "Test-vector plugin" : `Test-vector ${kind} prompt`,
    license: "MIT",
    source: `https://example.invalid/${kind}`,
    requires: { capabilities: [], packages },
    body,
  }, kind === "plugin" ? [] : [{ path: "PROMPT.md", content: `# Test-vector ${kind} prompt\n` }])
  const manifest = parseStrictJson(pkg.manifestText) as { name: string; body: Record<string, unknown>; requires: { packages: PackageRanges }; files: ListedFiles }
  let result: VerifyResult
  if (kind === "plugin") {
    result = verifyPluginBody(manifest.name, manifest.body, manifest.requires.packages, manifest.files)
  } else {
    const field = amendedManifestField(kind, manifest.body, manifest.requires.packages, manifest.files)
    result = kind === "role" && !manifest.name.startsWith("@cortexkit/")
      ? { ok: false, code: "role_publisher", field: "kind" }
      : field === undefined ? { ok: true } : manifestInvalid(field)
  }
  expectSame(name, result, expect)
  return { name, manifest_text: pkg.manifestText, expect }
}

const manifestInvalid = (field: string) => ({ ok: false, code: "manifest_invalid", field }) as const

function personaV2Vectors() {
  const root = rootPersonaBody("PROMPT.md")
  const base = "@cortexkit/persona-base"
  const memory = "@cortexkit/memory-swe"
  const worker = "@cortexkit/role-mason"
  const contract = "prefrontal/worker.swe@1"
  const capability = { capability: "code.edit/v1", need: "mandatory" }
  const flow = { flow: "@cortexkit/flow-board-tidy", need: "mandatory" }
  const skill = { skill: "@cortexkit/skill-work-tool", need: "mandatory" }
  const withSkill = { [skill.skill]: "^1" }
  const withFlow = { [flow.flow]: "^1" }
  const layeredPackages = { [base]: "^1", [memory]: "^1", [worker]: "^1", ...withFlow, ...withSkill, "@cortexkit/skill-notes": "^1" }
  const accept = (name: string, body: Record<string, unknown>, packages?: PackageRanges) => amendedManifestCase("persona", name, body, { ok: true }, packages)
  const refuse = (name: string, body: Record<string, unknown>, field: string, packages?: PackageRanges) => amendedManifestCase("persona", name, body, manifestInvalid(field), packages)
  const withTag = (tag: string) => ({ ...root, capabilities: [{ ...capability, capability: tag }] })

  const cases = [
    accept("persona_v2_minimal_root", root),
    accept("persona_v2_layered", {
      ...root,
      extends: base,
      memory_profile: memory,
      implements: ["prefrontal/persona@1"],
      delegates_to: { [contract]: worker, "prefrontal/reader@1": null },
      routing: {},
      activation: [],
      capabilities: [
        capability,
        { capability: "shell.exec/v1", need: "recommended", delivery: "direct" },
        { capability: "web.search/v1", need: "optional", delivery: "search" },
        { capability: "magic-context:context.reduce/v1", need: "recommended", delivery: "pinned" },
      ],
      flows: [flow],
      skills: [skill, { skill: "@cortexkit/skill-notes", need: "recommended", delivery: "search" }],
    }, layeredPackages),
    accept("persona_v2_provider_capability_tag", withTag("aft:code.ast_grep/v1")),
    accept("persona_v2_tag_at_length_limit", withTag(`${"a".repeat(125)}/v1`)),
    ...Object.keys(root).map((field) => refuse(`persona_v2_missing_${field}`, Object.fromEntries(Object.entries(root).filter(([key]) => key !== field)), `body.${field}`)),
    refuse("persona_v2_prompt_invalid_path", { ...root, prompt: "../PROMPT.md" }, "body.prompt"),
    refuse("persona_v2_prompt_not_in_files", { ...root, prompt: "OTHER.md" }, "body.prompt"),
    refuse("persona_v2_unknown_field", { ...root, memory_scope: "project" }, "body.memory_scope"),
    refuse("persona_v2_legacy_capabilities_object", { ...root, capabilities: { required: [], optional: [] } }, "body.capabilities"),
    refuse("persona_v2_capability_missing_tag", { ...root, capabilities: [{ need: "mandatory" }] }, "body.capabilities[].capability"),
    refuse("persona_v2_capability_missing_need", { ...root, capabilities: [{ capability: "code.edit/v1" }] }, "body.capabilities[].need"),
    refuse("persona_v2_need_invalid", { ...root, capabilities: [{ ...capability, need: "required" }] }, "body.capabilities[].need"),
    refuse("persona_v2_mandatory_capability_with_delivery", { ...root, capabilities: [{ ...capability, delivery: "direct" }] }, "body.capabilities[].delivery"),
    refuse("persona_v2_recommended_capability_without_delivery", { ...root, capabilities: [{ ...capability, need: "recommended" }] }, "body.capabilities[].delivery"),
    refuse("persona_v2_optional_capability_without_delivery", { ...root, capabilities: [{ ...capability, need: "optional" }] }, "body.capabilities[].delivery"),
    refuse("persona_v2_capability_invalid_delivery", { ...root, capabilities: [{ ...capability, need: "optional", delivery: "inline" }] }, "body.capabilities[].delivery"),
    refuse("persona_v2_duplicate_capability", { ...root, capabilities: [capability, { ...capability, need: "optional", delivery: "direct" }] }, "body.capabilities"),
    refuse("persona_v2_unlisted_flow", { ...root, flows: [flow] }, "body.flows[].flow"),
    refuse("persona_v2_flow_string", { ...root, flows: [flow.flow] }, "body.flows[]", withFlow),
    refuse("persona_v2_flow_delivery", { ...root, flows: [{ ...flow, delivery: "pinned" }] }, "body.flows[].delivery", withFlow),
    refuse("persona_v2_duplicate_flow", { ...root, flows: [flow, { ...flow, need: "recommended" }] }, "body.flows", withFlow),
    refuse("persona_v2_unlisted_skill", { ...root, skills: [skill] }, "body.skills[].skill"),
    refuse("persona_v2_skill_string", { ...root, skills: [skill.skill] }, "body.skills[]", withSkill),
    refuse("persona_v2_skill_direct", { ...root, skills: [{ ...skill, need: "recommended", delivery: "direct" }] }, "body.skills[].delivery", withSkill),
    refuse("persona_v2_mandatory_skill_with_delivery", { ...root, skills: [{ ...skill, delivery: "pinned" }] }, "body.skills[].delivery", withSkill),
    refuse("persona_v2_recommended_skill_without_delivery", { ...root, skills: [{ ...skill, need: "recommended" }] }, "body.skills[].delivery", withSkill),
    refuse("persona_v2_optional_skill_without_delivery", { ...root, skills: [{ ...skill, need: "optional" }] }, "body.skills[].delivery", withSkill),
    refuse("persona_v2_duplicate_skill", { ...root, skills: [skill, { ...skill, need: "optional", delivery: "pinned" }] }, "body.skills", withSkill),
    refuse("persona_v2_extends_builtin_alfonso", { ...root, extends: "builtin:alfonso" }, "body.extends"),
    refuse("persona_v2_unlisted_base", { ...root, extends: base }, "body.extends"),
    refuse("persona_v2_unlisted_memory_profile", { ...root, memory_profile: memory }, "body.memory_profile"),
    refuse("persona_v2_unlisted_delegate", { ...root, delegates_to: { [contract]: worker } }, "body.delegates_to"),
    refuse("persona_v2_implements_not_array", { ...root, implements: contract }, "body.implements"),
    refuse("persona_v2_duplicate_contract", { ...root, implements: [contract, contract] }, "body.implements"),
    refuse("persona_v2_delegate_invalid_contract", { ...root, delegates_to: { "worker.swe": worker } }, "body.delegates_to", { [worker]: "^1" }),
    refuse("persona_v2_routing_not_object", { ...root, routing: [] }, "body.routing"),
    refuse("persona_v2_activation_item_not_object", { ...root, activation: ["when"] }, "body.activation[]"),
    refuse("persona_v2_tag_with_hyphen", withTag("web-search/v1"), "body.capabilities[].capability"),
    refuse("persona_v2_tag_with_uppercase", withTag("Code.edit/v1"), "body.capabilities[].capability"),
    refuse("persona_v2_tag_without_version", withTag("code.edit"), "body.capabilities[].capability"),
    refuse("persona_v2_tag_zero_version", withTag("code.edit/v0"), "body.capabilities[].capability"),
    refuse("persona_v2_tag_over_length_limit", withTag(`${"a".repeat(126)}/v1`), "body.capabilities[].capability"),
    refuse("persona_v2_tag_is_flow_capability_token", withTag("cap/code.edit@1"), "body.capabilities[].capability"),
    ...personaOptionCases(),
  ]
  return { schema: "ck-catalog-v1/persona-v2", cases }
}

function personaOptionCases() {
  const root = rootPersonaBody("PROMPT.md")
  const whileWorking = { id: "while_working", title: "Answers while working", message_tool: "say" }
  const endOfTurn = { id: "end_of_turn", title: "Answers at the end of the turn", message_tool: "notify" }
  const replyStyle = { id: "reply_style", title: "Replies", values: [whileWorking, endOfTurn], default: "while_working" }
  const maxTitle = "Réponses détaillées pour les demandes"
  const answerLength = {
    id: "answer_length", title: "Answer length", default: "brief",
    values: [{ id: "brief", title: "Brief" }, { id: "detailed", title: maxTitle }],
  }
  const refuse = (name: string, field: string, ...options: unknown[]) =>
    amendedManifestCase("persona", `persona_v2_option_${name}`, { ...root, options }, manifestInvalid(field))
  const { default: _default, ...withoutDefault } = replyStyle
  const withValues = (...values: unknown[]) => ({ ...replyStyle, values })
  const valuesField = "body.options[].values"
  const toolField = `${valuesField}[].message_tool`
  return [
    amendedManifestCase("persona", "persona_v2_option_with_message_tool", { ...root, options: [replyStyle] }, { ok: true }),
    amendedManifestCase("persona", "persona_v2_option_without_message_tool", { ...root, options: [answerLength] }, { ok: true }),
    amendedManifestCase("persona", "persona_v2_option_empty_array", { ...root, options: [] }, { ok: true }),
    refuse("not_object", "body.options", null),
    refuse("value_not_object", valuesField, withValues(whileWorking, endOfTurn.id)),
    refuse("unknown_member", "body.options[].hint", { ...replyStyle, hint: "How to reply" }),
    refuse("value_unknown_member", `${valuesField}[].hint`, withValues(whileWorking, { ...endOfTurn, hint: "Reply at the end" })),
    refuse("duplicate_id", "body.options", answerLength, { ...answerLength, title: "Length" }),
    refuse("value_duplicate_id", valuesField, withValues(whileWorking, { ...endOfTurn, id: whileWorking.id })),
    refuse("missing_default", "body.options[].default", withoutDefault),
    refuse("unlisted_default", "body.options[].default", { ...replyStyle, default: "never" }),
    refuse("invalid_message_tool", toolField, withValues(whileWorking, { ...endOfTurn, message_tool: "reply" })),
    refuse("mixed_message_tool", toolField, withValues(whileWorking, { id: endOfTurn.id, title: endOfTurn.title })),
    refuse("second_message_tool", toolField, replyStyle, { ...replyStyle, id: "follow_up_style", title: "Follow-up replies" }),
    refuse("too_many_options", "body.options", ...Array.from({ length: 9 }, (_, i) => ({ ...answerLength, id: `length_${i}` }))),
    refuse("too_few_values", valuesField, withValues(whileWorking)),
    refuse("too_many_values", valuesField, withValues(whileWorking, endOfTurn,
      ...Array.from({ length: 7 }, (_, i) => ({ ...endOfTurn, id: `choice_${i}` })))),
    refuse("invalid_id", "body.options[].id", { ...replyStyle, id: "reply-style" }),
    refuse("value_invalid_id", `${valuesField}[].id`, withValues(whileWorking, { ...endOfTurn, id: "end-of-turn" })),
    refuse("empty_title", "body.options[].title", { ...replyStyle, title: "" }),
    refuse("title_with_outer_whitespace", "body.options[].title", { ...replyStyle, title: " Replies" }),
    refuse("long_title", "body.options[].title", { ...replyStyle, title: "x".repeat(41) }),
    refuse("value_long_utf8_title", `${valuesField}[].title`, {
      ...answerLength, values: [answerLength.values[0], { ...answerLength.values[1], title: `${maxTitle}!` }],
    }),
    refuse("control_in_title", "body.options[].title", { ...replyStyle, title: "Reply\tstyle" }),
    refuse("value_bidi_in_title", `${valuesField}[].title`, withValues(whileWorking, { ...endOfTurn, title: "Reply \u202e timing" })),
  ]
}

function roleVectors() {
  const prompt = "PROMPT.md"
  const contract = "prefrontal/worker.swe@1"
  const capabilities = ["code.edit/v1", "aft:code.ast_grep/v1"]
  const body = { prompt, implements: contract, capabilities }
  const accept = (name: string, candidate: Record<string, unknown>) => amendedManifestCase("role", name, candidate, { ok: true })
  const refuse = (name: string, candidate: Record<string, unknown>, field: string, packages?: PackageRanges) => amendedManifestCase("role", name, candidate, manifestInvalid(field), packages)
  const reader = "prefrontal/reader@1"
  const panelist = "prefrontal/panelist@1"
  const read = "code.read/v1"
  const edit = "code.edit/v1"
  const shell = "shell.exec/v1"
  const workerTags = [read, edit]
  const contracts = [
    { id: contract, required_tags: [read, edit], refused_tags: [] },
    { id: reader, required_tags: [read], refused_tags: [edit, shell] },
    { id: panelist, required_tags: [read], refused_tags: [edit, shell] },
  ]

  // The earlier cases check manifest shape. Publish cases must pass that check
  // before exercising the contract and tag rules.
  const publishCase = (name: string, contractId: string, tags: string[], expect: VerifyResult) => {
    const vector = accept(name, { prompt, implements: contractId, capabilities: tags })
    const rules = contracts.find(({ id }) => id === contractId)
    let result: VerifyResult = { ok: true }
    if (!rules) {
      result = { ok: false, code: "role_contract_unknown", field: "body.implements" }
    } else if (rules.required_tags.some((tag) => !tags.includes(tag)) || rules.refused_tags.some((tag) => tags.includes(tag))) {
      result = { ok: false, code: "role_capability_refused", field: "body.capabilities[]" }
    }
    expectSame(name, result, expect)
    return { ...vector, expect }
  }
  const published = { ok: true } as const
  const unknownContract = { ok: false, code: "role_contract_unknown", field: "body.implements" } as const
  const refusedTag = { ok: false, code: "role_capability_refused", field: "body.capabilities[]" } as const
  return {
    schema: "ck-catalog-v1/role",
    contracts,
    cases: [
      accept("role_valid", body),
      accept("role_empty_capabilities", { ...body, capabilities: [] }),
      amendedManifestCase("role", "role_third_party_publisher", body, { ok: false, code: "role_publisher", field: "kind" }, {}, "@example/role-mason"),
      refuse("role_missing_prompt", { implements: contract, capabilities }, "body.prompt"),
      refuse("role_missing_implements", { prompt, capabilities }, "body.implements"),
      refuse("role_missing_capabilities", { prompt, implements: contract }, "body.capabilities"),
      refuse("role_implements_array", { ...body, implements: [contract] }, "body.implements"),
      refuse("role_implements_invalid_contract", { ...body, implements: "prefrontal/worker.swe" }, "body.implements"),
      refuse("role_requires_packages", body, "requires.packages", { "@cortexkit/skill-work-tool": "^1" }),
      refuse("role_prompt_not_in_files", { ...body, prompt: "OTHER.md" }, "body.prompt"),
      refuse("role_duplicate_capability", { ...body, capabilities: ["code.edit/v1", "code.edit/v1"] }, "body.capabilities"),
      refuse("role_capability_with_need", { ...body, capabilities: [{ capability: "code.edit/v1", need: "mandatory" }] }, "body.capabilities[]"),
      refuse("role_invalid_capability_tag", { ...body, capabilities: ["web-search/v1"] }, "body.capabilities[]"),
      refuse("role_unknown_field", { ...body, extends: "@cortexkit/role-base" }, "body.extends"),
      publishCase("role_publish_known_contract", contract, workerTags, published),
      publishCase("role_publish_unknown_contract", "prefrontal/worker.swe@2", workerTags, unknownContract),
      publishCase("role_publish_worker_with_code_read", contract, workerTags, published),
      publishCase("role_publish_worker_missing_code_read", contract, [edit], refusedTag),
      publishCase("role_publish_worker_with_code_edit", contract, workerTags, published),
      publishCase("role_publish_worker_missing_code_edit", contract, [read], refusedTag),
      publishCase("role_publish_reader_with_code_read", reader, [read], published),
      publishCase("role_publish_reader_missing_code_read", reader, [], refusedTag),
      publishCase("role_publish_reader_without_code_edit", reader, [read], published),
      publishCase("role_publish_reader_with_code_edit", reader, [read, edit], refusedTag),
      publishCase("role_publish_reader_without_shell_exec", reader, [read], published),
      publishCase("role_publish_reader_with_shell_exec", reader, [read, shell], refusedTag),
      publishCase("role_publish_panelist_with_code_read", panelist, [read], published),
      publishCase("role_publish_panelist_missing_code_read", panelist, [], refusedTag),
      publishCase("role_publish_panelist_without_code_edit", panelist, [read], published),
      publishCase("role_publish_panelist_with_code_edit", panelist, [read, edit], refusedTag),
      publishCase("role_publish_panelist_without_shell_exec", panelist, [read], published),
      publishCase("role_publish_panelist_with_shell_exec", panelist, [read, shell], refusedTag),
    ],
  }
}

type ListedFiles = { path: string; bytes: number }[]

function listedFile(files: ListedFiles, path: unknown) {
  return typeof path === "string" && checkPath(path).ok ? files.find((file) => file.path === path) : undefined
}

function verifyPublishedCapability(
  kind: "plugin" | "ability",
  name: string,
  capability: unknown,
  files: ListedFiles,
): { ok: true; tagVersion: string; guidePath: string } | Extract<VerifyResult, { ok: false }> {
  if (!isObject(capability)) return manifestInvalid("body.capability")
  const field = closedObjectField(capability, ["tag", "title", "summary", "guide"])
  if (field) return manifestInvalid(`body.capability.${field}`)

  const [scope, slug] = name.slice(1).split("/")
  const stem = `${kind}:${scope.replaceAll("-", "_")}.${slug.slice(`${kind}-`.length).replaceAll("-", "_")}/v`
  const { tag, title, summary, guide } = capability
  const tagVersion = typeof tag === "string" && tag.startsWith(stem) ? tag.slice(stem.length) : ""
  if (!/^[1-9][0-9]*$/.test(tagVersion)) {
    return { ok: false, code: "capability_name_mismatch", field: "body.capability.tag" }
  }
  if (typeof title !== "string" || Buffer.byteLength(title) > 40) return manifestInvalid("body.capability.title")
  if (typeof summary !== "string" || /[\r\n]/.test(summary)) return manifestInvalid("body.capability.summary")
  const guideFile = listedFile(files, guide)
  if (!guideFile || guideFile.bytes > 16_384) return manifestInvalid("body.capability.guide")
  return { ok: true, tagVersion, guidePath: guideFile.path }
}

function verifyPluginBody(
  name: string,
  body: Record<string, unknown>,
  packages: PackageRanges,
  files: ListedFiles,
): VerifyResult {
  const closed = closedObjectField(body, ["skills", "flows"], ["connector", "capability"])
  if (closed) return manifestInvalid(`body.${closed}`)
  const hasConnector = Object.hasOwn(body, "connector")
  const hasCapability = Object.hasOwn(body, "capability")
  if (hasConnector !== hasCapability) return manifestInvalid("body.capability")

  if (hasConnector) {
    const [scope] = name.slice(1).split("/")
    const { connector, capability } = body
    if (scope !== "cortexkit") return { ok: false, code: "plugin_connector_publisher", field: "body.connector" }
    if (!isObject(connector)) return manifestInvalid("body.connector")
    const connectorField = closedObjectField(connector, ["manifest", "auth"], ["actions", "tools"])
    if (connectorField) return manifestInvalid(`body.connector.${connectorField}`)
    if (!listedFile(files, connector.manifest)) return manifestInvalid("body.connector.manifest")

    const { auth, actions } = connector
    if (!isObject(auth)) return manifestInvalid("body.connector.auth")
    const authField = closedObjectField(auth, ["method"], ["oauth_profile", "key_provider", "scopes"])
    if (authField) return manifestInvalid(`body.connector.auth.${authField}`)
    if (auth.method !== "oauth" && auth.method !== "api_key" && auth.method !== "none") return manifestInvalid("body.connector.auth.method")
    if (Object.hasOwn(auth, "oauth_profile") && typeof auth.oauth_profile !== "string") return manifestInvalid("body.connector.auth.oauth_profile")
    // The vault provider id the key is stored under: required for api_key,
    // refused with any other method. It names where the key lives, never a secret,
    // so it is a short id: 1-64 bytes of lowercase letters, digits, "_", "-" and ".".
    if (auth.method === "api_key") {
      if (typeof auth.key_provider !== "string" || !/^[a-z0-9_.-]{1,64}$/.test(auth.key_provider)) {
        return manifestInvalid("body.connector.auth.key_provider")
      }
    } else if (Object.hasOwn(auth, "key_provider")) {
      return manifestInvalid("body.connector.auth.key_provider")
    }

    if (Object.hasOwn(auth, "scopes")) {
      const field = "body.connector.auth.scopes"
      if (auth.method !== "oauth") return manifestInvalid(field)
      if (!Array.isArray(auth.scopes) || auth.scopes.length === 0 || auth.scopes.length > 64) return manifestInvalid(field)
      for (let i = 0; i < auth.scopes.length; i++) {
        const scope = auth.scopes[i]
        if (typeof scope !== "string" || scope.length === 0 || Buffer.byteLength(scope) > 256 || !/^[\x21\x23-\x5b\x5d-\x7e]+$/.test(scope)) {
          return manifestInvalid(`${field}[${i}]`)
        }
      }
      const seen = new Set<string>()
      for (let i = 0; i < auth.scopes.length; i++) {
        const scope = auth.scopes[i] as string
        if (seen.has(scope)) return manifestInvalid(`${field}[${i}]`)
        seen.add(scope)
      }
    }

    const hasTools = Object.hasOwn(connector, "tools")
    if (hasTools && connector.tools !== "from_server") return manifestInvalid("body.connector.tools")
    if (hasTools === Object.hasOwn(connector, "actions")) return manifestInvalid("body.connector.actions")
    if (!hasTools) {
      if (!isObject(actions)) return manifestInvalid("body.connector.actions")
      const actionsField = closedObjectField(actions, ["reads", "writes"])
      if (actionsField) return manifestInvalid(`body.connector.actions.${actionsField}`)
      for (const key of ["reads", "writes"]) {
        const count = actions[key]
        if (typeof count !== "number" || !Number.isInteger(count) || count < 0) return manifestInvalid(`body.connector.actions.${key}`)
      }
    }

    const result = verifyPublishedCapability("plugin", name, capability, files)
    if (!result.ok) return result
  }

  for (const field of ["skills", "flows"]) {
    const refs = body[field]
    if (!Array.isArray(refs)) return manifestInvalid(`body.${field}`)
    const seen = new Set<string>()
    for (const ref of refs) {
      let name: string
      if (field === "skills" && isObject(ref)) {
        const invalid = githubSkillReferenceField(ref)
        if (invalid !== undefined) return manifestInvalid(invalid)
        name = ref.skill as string
      } else {
        if (!isCanonicalName(ref) || !Object.hasOwn(packages, ref)) return manifestInvalid(`body.${field}[]`)
        name = ref
      }
      if (seen.has(name)) return manifestInvalid(`body.${field}`)
      seen.add(name)
    }
  }
  return { ok: true }
}

function pluginVectors() {
  const linear = "@cortexkit/plugin-linear-issues"
  const thirdParty = "@example/plugin-linear-issues"
  const skill = "@example/skill-issue-triage"
  const flow = "@example/flow-issue-review"
  const requires = { [skill]: "^1", [flow]: "^2" }
  const empty = { skills: [], flows: [] }
  const references = { skills: [skill], flows: [flow] }
  const capability = { tag: "plugin:cortexkit.linear_issues/v1", title: "Linear issues", summary: "Review issues.", guide: "GUIDE.md" }
  const auth = { method: "oauth", oauth_profile: "linear-issues" }
  const connector = { manifest: "connector.json", auth, actions: { reads: 2, writes: 1 } }
  const connected = { ...empty, connector, capability }
  const withConnector = (overrides: Record<string, unknown>) => ({ ...connected, connector: { ...connector, ...overrides } })
  const withCapability = (overrides: Record<string, unknown>) => ({ ...connected, capability: { ...capability, ...overrides } })
  const sample = (name: string, body: Record<string, unknown>, expect: VerifyResult, options: {
    packageName?: string; packages?: PackageRanges; guideBytes?: number
  } = {}) => {
    const content = []
    // These are manifest checks; the registry does not parse either file.
    if (Object.hasOwn(body, "connector")) content.push({ path: "connector.json", content: "{}\n" })
    if (Object.hasOwn(body, "capability")) {
      const guide = "# Linear issues\n"
      content.push({ path: "GUIDE.md", content: options.guideBytes === undefined ? guide : guide.padEnd(options.guideBytes) })
    }
    const pkg = makePackage(name, {
      schema: "ck-package/v1",
      name: options.packageName ?? linear,
      version: "1.0.0",
      kind: "plugin",
      summary: "Test-vector plugin",
      license: "MIT",
      source: "https://example.invalid/plugin",
      requires: { capabilities: [], packages: options.packages ?? {} },
      body,
    }, content)
    // Validate decoded body members so a fractional action count names its field.
    const manifest = JSON.parse(pkg.manifestText) as { name: string; body: Record<string, unknown>; requires: { packages: PackageRanges }; files: { path: string; bytes: number }[] }
    expectSame(name, verifyPluginBody(manifest.name, manifest.body, manifest.requires.packages, manifest.files), expect)
    return { name, manifest_text: pkg.manifestText, expect }
  }
  const ok = { ok: true } as const
  const refusesTag = { ok: false, code: "capability_name_mismatch", field: "body.capability.tag" } as const
  const refuse = (name: string, body: Record<string, unknown>, field: string, options?: Parameters<typeof sample>[3]) => sample(name, body, manifestInvalid(field), options)
  const notion = { packageName: "@cortexkit/plugin-notion" }
  const notionBody = (connector: Record<string, unknown>) => ({
    ...empty, connector,
    capability: { tag: "plugin:cortexkit.notion/v1", title: "Notion", summary: "Read and edit Notion pages.", guide: "GUIDE.md" },
  })
  const listedTools = { manifest: connector.manifest, auth, tools: "listed" }
  const fromServer = { manifest: connector.manifest, auth: { ...auth, oauth_profile: "mcp" }, tools: "from_server" }
  const google = { packageName: "@cortexkit/plugin-google-gmail-test" }
  const googleBody = (connector: Record<string, unknown>) => ({
    ...empty, connector,
    capability: { tag: "plugin:cortexkit.google_gmail_test/v1", title: "Google test", summary: "Test Google tools.", guide: "GUIDE.md" },
  })
  const scopes = ["https://www.googleapis.com/auth/gmail.readonly", "https://www.googleapis.com/auth/calendar.events"]
  const googleAuth = { method: "oauth", oauth_profile: "mcp", scopes }
  const googleServer = { manifest: connector.manifest, auth: googleAuth, tools: "from_server" }
  const withScopes = (value: unknown) => googleBody({ ...googleServer, auth: { ...googleAuth, scopes: value } })

  return {
    schema: "ck-catalog-v1/plugin",
    cases: [
      sample("plugin_connector_and_derived_capability", connected, ok),
      sample("plugin_api_key", withConnector({ auth: { method: "api_key", key_provider: "linear" } }), ok),
      sample("plugin_none_at_title_and_guide_limits", {
        ...withCapability({ title: `${"a".repeat(38)}é` }),
        connector: { ...connector, auth: { method: "none" }, actions: { reads: 1, writes: 0 } },
      }, ok, { guideBytes: 16_384 }),
      sample("plugin_skills_and_flows_only", references, ok, { packages: requires }),
      sample("plugin_third_party_without_connector", references, ok, { packageName: thirdParty, packages: requires }),
      refuse("plugin_capability_without_connector", { ...empty, capability }, "body.capability"),
      refuse("plugin_connector_without_capability", { ...empty, connector }, "body.capability"),
      sample("plugin_capability_wrong_name", withCapability({ tag: "plugin:cortexkit.other/v1" }), refusesTag),
      sample("plugin_capability_zero_version", withCapability({ tag: "plugin:cortexkit.linear_issues/v0" }), refusesTag),
      sample("plugin_third_party_connector", withCapability({ tag: "plugin:example.linear_issues/v1" }), {
        ok: false, code: "plugin_connector_publisher", field: "body.connector",
      }, { packageName: thirdParty }),
      refuse("plugin_connector_manifest_not_in_files", withConnector({ manifest: "other.json" }), "body.connector.manifest"),
      refuse("plugin_auth_invalid_method", withConnector({ auth: { method: "password" } }), "body.connector.auth.method"),
      refuse("plugin_auth_secret_member", withConnector({ auth: { method: "api_key", api_key: "fake-demo-secret" } }), "body.connector.auth.api_key"),
      refuse("plugin_auth_invalid_oauth_profile", withConnector({ auth: { ...auth, oauth_profile: 123 } }), "body.connector.auth.oauth_profile"),
      refuse("plugin_api_key_missing_key_provider", withConnector({ auth: { method: "api_key" } }), "body.connector.auth.key_provider"),
      refuse("plugin_auth_key_provider_with_oauth", withConnector({ auth: { ...auth, key_provider: "linear" } }), "body.connector.auth.key_provider"),
      sample("plugin_api_key_provider_at_64_bytes", withConnector({ auth: { method: "api_key", key_provider: `linear_v2.k-${"a".repeat(52)}` } }), ok),
      refuse("plugin_api_key_empty_key_provider", withConnector({ auth: { method: "api_key", key_provider: "" } }), "body.connector.auth.key_provider"),
      refuse("plugin_api_key_provider_over_64_bytes", withConnector({ auth: { method: "api_key", key_provider: "a".repeat(65) } }), "body.connector.auth.key_provider"),
      refuse("plugin_api_key_provider_uppercase", withConnector({ auth: { method: "api_key", key_provider: "Linear" } }), "body.connector.auth.key_provider"),
      refuse("plugin_api_key_provider_slash", withConnector({ auth: { method: "api_key", key_provider: "linear/issues" } }), "body.connector.auth.key_provider"),
      refuse("plugin_connector_missing_actions", { ...connected, connector: { manifest: connector.manifest, auth } }, "body.connector.actions"),
      refuse("plugin_connector_actions_missing_writes", withConnector({ actions: { reads: 2 } }), "body.connector.actions.writes"),
      refuse("plugin_connector_actions_negative_reads", withConnector({ actions: { reads: -1, writes: 1 } }), "body.connector.actions.reads"),
      refuse("plugin_connector_actions_fractional_writes", withConnector({ actions: { reads: 2, writes: 0.5 } }), "body.connector.actions.writes"),
      refuse("plugin_capability_title_over_40_bytes", withCapability({ title: `${"a".repeat(39)}é` }), "body.capability.title"),
      refuse("plugin_capability_multiline_summary", withCapability({ summary: "Review issues.\nTriage backlog." }), "body.capability.summary"),
      refuse("plugin_guide_not_in_files", withCapability({ guide: "OTHER.md" }), "body.capability.guide"),
      refuse("plugin_guide_over_16_kib", connected, "body.capability.guide", { guideBytes: 16_385 }),
      refuse("plugin_missing_skills", { flows: [] }, "body.skills"),
      refuse("plugin_missing_flows", { skills: [] }, "body.flows"),
      refuse("plugin_skills_not_array", { ...empty, skills: skill }, "body.skills"),
      refuse("plugin_flows_not_array", { ...empty, flows: flow }, "body.flows"),
      refuse("plugin_unlisted_skill", { ...empty, skills: [skill] }, "body.skills[]"),
      refuse("plugin_unlisted_flow", { ...empty, flows: [flow] }, "body.flows[]"),
      refuse("plugin_duplicate_skill", { ...empty, skills: [skill, skill] }, "body.skills", { packages: requires }),
      refuse("plugin_duplicate_flow", { ...empty, flows: [flow, flow] }, "body.flows", { packages: requires }),
      { ...sample("plugin_tools_from_server", notionBody(fromServer), ok, notion), browse_entry_plugin: { tools: "from_server" } },
      refuse("plugin_tools_from_server_with_actions", notionBody({ ...connector, auth: fromServer.auth, tools: "from_server" }), "body.connector.actions", notion),
      refuse("plugin_tools_unknown_value", notionBody(listedTools), "body.connector.tools", notion),
      refuse("plugin_tools_not_a_string", notionBody({ ...listedTools, tools: true }), "body.connector.tools", notion),
      refuse("plugin_tools_unknown_value_with_actions", notionBody({ ...listedTools, actions: connector.actions }), "body.connector.tools", notion),
      sample("plugin_oauth_scopes_from_server", googleBody(googleServer), ok, google),
      sample("plugin_oauth_scopes_listed_tools", googleBody({ manifest: connector.manifest, auth: googleAuth, actions: { reads: 1, writes: 1 } }), ok, google),
      refuse("plugin_scopes_api_key", googleBody({ ...googleServer, auth: { method: "api_key", key_provider: "google", scopes } }), "body.connector.auth.scopes", google),
      refuse("plugin_scopes_none", googleBody({ ...googleServer, auth: { method: "none", scopes } }), "body.connector.auth.scopes", google),
      refuse("plugin_scopes_null", withScopes(null), "body.connector.auth.scopes", google),
      refuse("plugin_scopes_not_array", withScopes("scope"), "body.connector.auth.scopes", google),
      refuse("plugin_scopes_empty", withScopes([]), "body.connector.auth.scopes", google),
      refuse("plugin_scopes_65_entries", withScopes(Array.from({ length: 65 }, (_, i) => `scope${i}`)), "body.connector.auth.scopes", google),
      refuse("plugin_scopes_number", withScopes([scopes[0], 42]), "body.connector.auth.scopes[1]", google),
      refuse("plugin_scopes_empty_entry", withScopes([""]), "body.connector.auth.scopes[0]", google),
      refuse("plugin_scopes_space", withScopes(["scope with space"]), "body.connector.auth.scopes[0]", google),
      refuse("plugin_scopes_double_quote", withScopes(['scope"name']), "body.connector.auth.scopes[0]", google),
      refuse("plugin_scopes_backslash", withScopes(["scope\\name"]), "body.connector.auth.scopes[0]", google),
      refuse("plugin_scopes_non_ascii", withScopes(["scopé"]), "body.connector.auth.scopes[0]", google),
      refuse("plugin_scopes_257_bytes", withScopes(["a".repeat(257)]), "body.connector.auth.scopes[0]", google),
      refuse("plugin_scopes_duplicate", withScopes([scopes[0], scopes[0]]), "body.connector.auth.scopes[1]", google),
      sample("plugin_scopes_at_limits", withScopes(["a".repeat(256), ...Array.from({ length: 63 }, (_, i) => `scope${i}`)]), ok, google),
      refuse("plugin_scopes_invalid_before_duplicate", withScopes(["scope", "scope", ""]), "body.connector.auth.scopes[2]", google),
      refuse("plugin_scopes_count_before_entry", withScopes(["", ...Array.from({ length: 64 }, (_, i) => `scope${i}`)]), "body.connector.auth.scopes", google),
      refuse("plugin_scopes_method_before_shape", googleBody({ ...googleServer, auth: { method: "none", scopes: null } }), "body.connector.auth.scopes", google),
    ],
  }
}

// ───────────────────────────── GitHub skills ─────────────────────────────

function githubSkillVectors() {
  const file = (path: string, bytes: string | Buffer, mode = "100644"): GithubSkillFile => ({
    path, mode, bytes_base64: (typeof bytes === "string" ? Buffer.from(bytes, "utf8") : bytes).toString("base64"),
  })
  const skillFile = (name: string) => file("SKILL.md", `---\nname: ${name}\ndescription: Synthetic test skill.\n---\n`)
  const hashCase = (name: string, files: GithubSkillFile[], accepted = true) => {
    const expect = githubSkillContentHash(files)
    expectSame(name, expect.ok ? { ok: true } : expect, accepted ? { ok: true } : { ok: false, code: "skill_source_unsupported" })
    return { name, files, expect }
  }
  const single = hashCase("single_file", [skillFile("note-sort")])
  const mixed = hashCase("nested_executable_utf8", [
    file("scripts/example.sh", "#!/bin/sh\nprintf '%s\\n' sample\n", "100755"),
    file("references/📝.txt", "UTF-8 path.\n"),
    file("references/Ｆ.txt", Buffer.from([255, 0, 138])),
    skillFile("folder-check"),
    file("references/nested/notes.md", "Nested reference.\n"),
  ])
  if (!single.expect.ok || !mixed.expect.ok) throw new Error("accepted skill folders must have hashes")
  const unsupported = (name: string, entry: GithubSkillFile) => hashCase(name, [...single.files, entry], false)
  const content_hashes = [
    single,
    mixed,
    unsupported("symlink_entry", file("references/link", "notes.md", "120000")),
    unsupported("submodule_entry", file("references/vendor", "", "160000")),
    unsupported("control_byte_in_path", file("references/bad\nname.md", "notes\n")),
    unsupported("delete_byte_in_path", file("references/bad\x7fname.md", "notes\n")),
  ]

  const reference = {
    skill: "github:example-org/demo-skills#folder-check",
    commit: "0123456789abcdef0123456789abcdef01234567",
    content_sha256: mixed.expect.content_sha256,
  }
  const { commit, ...withoutCommit } = reference
  const { content_sha256, ...withoutHash } = reference
  const badName = { ...reference, skill: "github:example-org/Demo-skills#folder-check" }
  const unknown = { ...reference, hint: "unused" }
  const outcome = (field?: string) => field === undefined ? { ok: true } : { ok: false, code: "manifest_invalid", detail: { field } }
  const refCase = (name: string, candidate: Record<string, unknown>, member?: string) => {
    const expect = outcome(member === undefined ? undefined : `${SKILL_ITEM}.${member}`)
    expectSame(name, outcome(githubSkillReferenceField(candidate)), expect)
    return { name, reference: candidate, expect }
  }
  const references = [
    refCase("valid_reference", reference),
    refCase("repo_punctuation", { ...reference, skill: "github:example-org/notes.v2_tools-pack#note-sort", content_sha256: single.expect.content_sha256 }),
    refCase("malformed_owner", { ...reference, skill: "github:example--org/demo-skills#folder-check" }, "skill"),
    refCase("uppercase_repo", badName, "skill"),
    refCase("dot_repo", { ...reference, skill: "github:example-org/.#folder-check" }, "skill"),
    refCase("dot_dot_repo", { ...reference, skill: "github:example-org/..#folder-check" }, "skill"),
    refCase("invalid_skill_folder", { ...reference, skill: "github:example-org/demo-skills#folder-check-" }, "skill"),
    refCase("missing_commit", withoutCommit, "commit"),
    refCase("short_commit", { ...reference, commit: commit.slice(0, 7) }, "commit"),
    refCase("non_hex_commit", { ...reference, commit: `${commit.slice(0, -1)}g` }, "commit"),
    refCase("uppercase_commit", { ...reference, commit: commit.toUpperCase() }, "commit"),
    refCase("missing_content_sha256", withoutHash, "content_sha256"),
    refCase("malformed_content_sha256", { ...reference, content_sha256: content_sha256.slice(0, -1) }, "content_sha256"),
    refCase("uppercase_content_sha256", { ...reference, content_sha256: content_sha256.toUpperCase() }, "content_sha256"),
    refCase("unknown_reference_member", unknown, "hint"),
  ]

  const catalogSkill = "@example-org/skill-local-notes"
  const packages = { [catalogSkill]: "^1" }
  const atDifferentCommit = { ...reference, commit: "f".repeat(40) }
  const mandatory = (ref: Record<string, unknown>) => ({ ...ref, need: "mandatory" })
  const bodyCase = (kind: "persona" | "plugin", name: string, skills: unknown[], field?: string, requires?: PackageRanges) => {
    const body = kind === "persona" ? { ...rootPersonaBody("PROMPT.md"), skills } : { skills, flows: [] }
    const { manifest_text } = amendedManifestCase(kind, name, body, field === undefined ? { ok: true } : manifestInvalid(field),
      requires, `@example-org/${kind}-notes`)
    return { name, manifest_text, expect: outcome(field) }
  }
  const bodies = [
    bodyCase("persona", "persona_github_and_catalog", [mandatory(reference), { skill: catalogSkill, need: "optional", delivery: "search" }], undefined, packages),
    bodyCase("plugin", "plugin_github_and_catalog", [catalogSkill, reference], undefined, packages),
    bodyCase("persona", "persona_bad_name", [mandatory({ ...reference, skill: "GitHub:example-org/demo-skills#folder-check" })], `${SKILL_ITEM}.skill`),
    bodyCase("plugin", "plugin_bad_name", [badName], `${SKILL_ITEM}.skill`),
    bodyCase("persona", "persona_missing_commit", [mandatory(withoutCommit)], `${SKILL_ITEM}.commit`),
    bodyCase("persona", "persona_missing_hash", [mandatory(withoutHash)], `${SKILL_ITEM}.content_sha256`),
    bodyCase("plugin", "plugin_missing_commit", [withoutCommit], `${SKILL_ITEM}.commit`),
    bodyCase("plugin", "plugin_missing_hash", [withoutHash], `${SKILL_ITEM}.content_sha256`),
    bodyCase("plugin", "plugin_unknown_member", [unknown], `${SKILL_ITEM}.hint`),
    bodyCase("persona", "persona_catalog_commit", [mandatory({ skill: catalogSkill, commit })], `${SKILL_ITEM}.commit`, packages),
    bodyCase("persona", "persona_catalog_hash", [mandatory({ skill: catalogSkill, content_sha256 })], `${SKILL_ITEM}.content_sha256`, packages),
    bodyCase("persona", "persona_duplicate_skill", [mandatory(reference), mandatory(atDifferentCommit)], "body.skills"),
    bodyCase("plugin", "plugin_duplicate_skill", [reference, atDifferentCommit], "body.skills"),
  ]
  return { schema: "ck-catalog-v1/github-skills", references, bodies, content_hashes }
}

// Shared SKILL.md front-matter rules for bundled plugin skills and skill
// packages. Front matter is UTF-8 YAML 1.2 read with the core schema (so
// `name: yes` is the string "yes" and `name: 1` is a number) between `---` lines,
// at most 8,192 bytes between those lines, forming one mapping with no aliases,
// anchors, duplicate keys or tags outside the core schema. Bun.YAML.parse uses
// that core schema but silently accepts duplicate keys, anchors, aliases and
// unknown tags, so a lexical pre-scan rejects those before Bun.YAML.parse checks
// the YAML syntax and the top-level mapping.
const CORE_SCHEMA_TAGS = new Set([
  "!!str", "!!int", "!!float", "!!bool", "!!null", "!!seq", "!!map",
  "!<tag:yaml.org,2002:str>", "!<tag:yaml.org,2002:int>", "!<tag:yaml.org,2002:float>",
  "!<tag:yaml.org,2002:bool>", "!<tag:yaml.org,2002:null>", "!<tag:yaml.org,2002:seq>",
  "!<tag:yaml.org,2002:map>",
])
const BLOCK_SCALAR_HEADER = /^[|>](?:[+-]\d?|\d[+-]?)?$/

interface YamlKeyContext {
  flow: boolean
  kind: "map" | "seq"
  indent: number
  keys: Set<string>
}

function decodeYamlScalar(raw: string): unknown {
  try {
    return Bun.YAML.parse(raw)
  } catch {
    return raw
  }
}

// Returns the front-matter mapping when the YAML is one core-schema mapping with
// no aliases, anchors, duplicate keys, document markers or directives and only
// core-schema tags; returns null otherwise.
function parseSkillFrontMatterYaml(yamlText: string): Record<string, unknown> | null {
  const lines = yamlText.replace(/\r\n/g, "\n").split("\n")
  const stack: YamlKeyContext[] = []
  let blockScalar: { indent: number | null; parentIndent: number } | null = null
  let plainContinuationIndent: number | null = null

  const isFlow = () => stack.some((context) => context.flow)
  const commitKey = (decoded: unknown, raw: string, col: number, flow: boolean): boolean => {
    const key = decoded === null || typeof decoded !== "object" ? String(decoded) : raw
    let set: Set<string> | null = null
    if (flow) {
      const top = stack[stack.length - 1]
      if (top && top.flow && top.kind === "map") set = top.keys
    } else {
      while (stack.length > 0 && !stack[stack.length - 1].flow && stack[stack.length - 1].indent > col) stack.pop()
      const top = stack[stack.length - 1]
      if (!top || top.flow || top.kind !== "map" || top.indent < col) {
        const context: YamlKeyContext = { flow: false, kind: "map", indent: col, keys: new Set() }
        stack.push(context)
        set = context.keys
      } else {
        set = top.keys
      }
    }
    if (set?.has(key)) return false
    set?.add(key)
    return true
  }

  for (let ln = 0; ln < lines.length; ln++) {
    const line = lines[ln]
    const trimmedLeft = line.replace(/^ +/, "")
    const lineIndent = line.length - trimmedLeft.length

    // Literal and folded block scalars hold opaque text, never YAML syntax.
    if (blockScalar) {
      if (trimmedLeft.trim() === "") continue
      let scalarIndent = blockScalar.indent
      if (scalarIndent === null) {
        if (lineIndent <= blockScalar.parentIndent) {
          blockScalar = null
        } else {
          scalarIndent = lineIndent
          blockScalar.indent = scalarIndent
        }
      }
      if (blockScalar && scalarIndent !== null && lineIndent >= scalarIndent) continue
      blockScalar = null
    }

    // Continuation lines of a multiline plain scalar are plain text as well;
    // Bun.YAML.parse below rejects any line that is not valid continuation.
    if (plainContinuationIndent !== null) {
      if (trimmedLeft.trim() === "") continue
      if (lineIndent > plainContinuationIndent && !isFlow() && !/^[^'"\[\]{}#]*:(?:\s|$)/.test(trimmedLeft)) continue
      plainContinuationIndent = null
    }

    if (lineIndent === 0) {
      if (line.startsWith("%")) return null
      if ((line.startsWith("---") || line.startsWith("...")) && (line.length === 3 || line[3] === " " || line[3] === "\t")) return null
    }

    let pos = lineIndent
    let lastTokenWasScalar = false
    let pendingKeyDecoded: unknown = null
    let pendingKeyRaw = ""
    let pendingKeyCol = lineIndent
    let afterNodeStart = true
    let lineParentIndent = lineIndent
    let trailingPlainValue: string | null = null

    while (pos < line.length) {
      const ch = line[pos]
      if (ch === " " || ch === "\t") {
        pos++
        continue
      }
      if (ch === "#" && (pos === lineIndent || line[pos - 1] === " " || line[pos - 1] === "\t")) break

      const flow = isFlow()
      const isValueColon = (at: number) => line[at] === ":" &&
        (at + 1 === line.length || line[at + 1] === " " || line[at + 1] === "\t" || (flow && ",[]{}'\"`".includes(line[at + 1])))

      if (ch === ":" && isValueColon(pos) && lastTokenWasScalar) {
        if (!commitKey(pendingKeyDecoded, pendingKeyRaw, pendingKeyCol, flow)) return null
        pos++
        lastTokenWasScalar = false
        afterNodeStart = true
        trailingPlainValue = null
        continue
      }
      if (ch === "-" && afterNodeStart && (pos + 1 === line.length || line[pos + 1] === " " || line[pos + 1] === "\t")) {
        if (!flow) {
          const dashCol = pos
          while (stack.length > 0 && !stack[stack.length - 1].flow && stack[stack.length - 1].indent >= dashCol) stack.pop()
          lineParentIndent = dashCol
        }
        pos++
        lastTokenWasScalar = false
        afterNodeStart = true
        trailingPlainValue = null
        continue
      }
      if (afterNodeStart && (ch === "&" || ch === "*")) return null
      if (afterNodeStart && ch === "!") {
        let end = pos + 1
        while (end < line.length && !" \t,[]{}".includes(line[end])) end++
        if (!CORE_SCHEMA_TAGS.has(line.slice(pos, end))) return null
        pos = end
        lastTokenWasScalar = false
        afterNodeStart = true
        trailingPlainValue = null
        continue
      }
      if (ch === "[" || ch === "{") {
        stack.push({ flow: true, kind: ch === "[" ? "seq" : "map", indent: -1, keys: new Set() })
        pos++
        lastTokenWasScalar = false
        afterNodeStart = true
        trailingPlainValue = null
        continue
      }
      if (ch === "]" || ch === "}") {
        for (let i = stack.length - 1; i >= 0; i--) {
          if (stack[i].flow) {
            stack.splice(i, 1)
            break
          }
        }
        pos++
        lastTokenWasScalar = false
        afterNodeStart = false
        trailingPlainValue = null
        continue
      }
      if (ch === "," && flow) {
        pos++
        lastTokenWasScalar = false
        afterNodeStart = true
        trailingPlainValue = null
        continue
      }
      if ((ch === "'" || ch === '"') && afterNodeStart) {
        const quote = ch
        const startPos = pos
        let i = pos + 1
        let closed = false
        while (i < line.length) {
          if (line[i] === "\\" && quote === '"') { i += 2; continue }
          if (line[i] === quote) {
            if (quote === "'" && line[i + 1] === "'") { i += 2; continue }
            closed = true
            break
          }
          i++
        }
        if (!closed) {
          let found = false
          while (++ln < lines.length) {
            const next = lines[ln]
            let j = 0
            while (j < next.length) {
              if (next[j] === "\\" && quote === '"') { j += 2; continue }
              if (next[j] === quote) {
                if (quote === "'" && next[j + 1] === "'") { j += 2; continue }
                found = true
                break
              }
              j++
            }
            if (found) break
          }
          if (!found) return null
          lastTokenWasScalar = false
          afterNodeStart = false
          trailingPlainValue = null
          break
        }
        const raw = line.slice(startPos, i + 1)
        pendingKeyDecoded = decodeYamlScalar(raw)
        pendingKeyRaw = raw
        pendingKeyCol = startPos
        pos = i + 1
        lastTokenWasScalar = true
        afterNodeStart = false
        trailingPlainValue = null
        continue
      }

      // Plain scalar run: quotes, '&', '*' and '!' inside it are ordinary text.
      const startPos = pos
      while (pos < line.length) {
        if (isValueColon(pos)) break
        if (line[pos] === "#" && (line[pos - 1] === " " || line[pos - 1] === "\t")) break
        if (flow && ",[]{}".includes(line[pos])) break
        pos++
      }
      if (pos === startPos) {
        // Stray flow punctuation or ':'; Bun.YAML.parse rejects it if malformed.
        pos++
        lastTokenWasScalar = false
        afterNodeStart = true
        trailingPlainValue = null
        continue
      }
      const raw = line.slice(startPos, pos).trim()
      pendingKeyDecoded = decodeYamlScalar(raw)
      pendingKeyRaw = raw
      pendingKeyCol = startPos
      lastTokenWasScalar = raw.length > 0
      afterNodeStart = false

      if (BLOCK_SCALAR_HEADER.test(raw) && !flow) {
        const before = line.slice(0, startPos).trimEnd()
        if (before === "" || before.endsWith(":") || (before.endsWith("-") && before.length === lineParentIndent + 1)) {
          blockScalar = { indent: null, parentIndent: lineParentIndent }
          trailingPlainValue = null
          lastTokenWasScalar = false
          afterNodeStart = false
          break
        }
      }
      trailingPlainValue = flow ? null : raw
    }

    plainContinuationIndent = trailingPlainValue !== null && blockScalar === null ? lineParentIndent : null
  }

  let parsed: unknown
  try {
    parsed = Bun.YAML.parse(yamlText)
  } catch {
    return null
  }
  if (!isObject(parsed)) return null
  return parsed
}

function parseSkillFrontMatter(input: string | Uint8Array): { ok: true; data: Record<string, unknown> } | { ok: false; reason: "front_matter_invalid" | "too_large" } {
  const bytes = typeof input === "string" ? Buffer.from(input, "utf8") : Buffer.from(input)
  if (!isUtf8(bytes)) return { ok: false, reason: "front_matter_invalid" }
  const text = bytes.toString("utf8")
  const firstNl = text.indexOf("\n")
  if (firstNl < 0 || text.slice(0, firstNl).replace(/\r$/, "") !== "---") return { ok: false, reason: "front_matter_invalid" }

  // Bytes between the opening and closing `---` lines include each inner line's newline.
  let pos = firstNl + 1
  let closeStart = -1
  while (pos <= text.length) {
    const nl = text.indexOf("\n", pos)
    const end = nl < 0 ? text.length : nl
    if (text.slice(pos, end).replace(/\r$/, "") === "---") {
      closeStart = pos
      break
    }
    if (nl < 0) break
    pos = nl + 1
  }
  if (closeStart < 0) return { ok: false, reason: "front_matter_invalid" }

  const innerText = text.slice(firstNl + 1, closeStart)
  if (Buffer.byteLength(innerText, "utf8") > 8192) return { ok: false, reason: "too_large" }
  const data = parseSkillFrontMatterYaml(innerText)
  if (!data) return { ok: false, reason: "front_matter_invalid" }
  return { ok: true, data }
}

export type SkillFrontMatterRule =
  | { kind: "plugin-skill"; folder: string }
  | { kind: "skill-package"; packageName: string }

type DocumentRefusalDetail = { document: string; field: string; reason: string }

export type SkillFrontMatterResult =
  | { ok: true; data: Record<string, unknown> }
  | { ok: false; detail: DocumentRefusalDetail }

// One front-matter checker for a plugin's bundled skills/<folder>/SKILL.md and a
// skill package's root SKILL.md. `document` is the archive path reported in refusals.
export function checkSkillFrontMatter(document: string, input: string | Uint8Array, rule: SkillFrontMatterRule): SkillFrontMatterResult {
  const refuse = (field: string, reason: string): SkillFrontMatterResult => ({ ok: false, detail: { document, field, reason } })
  const parsed = parseSkillFrontMatter(input)
  if (!parsed.ok) return refuse("", parsed.reason)
  const { data } = parsed

  if (!Object.hasOwn(data, "name")) return refuse("", "member_missing")
  if (typeof data.name !== "string") return refuse("/name", "wrong_type")
  // Short name without its skill- prefix; a name published without skill-
  // (such as mutation-proof) keeps its whole short name.
  const shortName = rule.kind === "plugin-skill" ? rule.folder : rule.packageName.slice(rule.packageName.lastIndexOf("/") + 1)
  const expectedName = rule.kind === "plugin-skill"
    ? shortName
    : shortName.startsWith(KIND_PREFIXES.skill) ? shortName.slice(KIND_PREFIXES.skill.length) : shortName
  if (data.name !== expectedName) return refuse("/name", rule.kind === "plugin-skill" ? "folder_mismatch" : "catalog_mismatch")

  if (rule.kind === "skill-package") {
    if (!Object.hasOwn(data, "description")) return refuse("", "member_missing")
    if (typeof data.description !== "string") return refuse("/description", "wrong_type")
    // Trimming only decides emptiness; the 1,024 limit counts Unicode code points
    // of the description as written, not UTF-16 units or UTF-8 bytes.
    const codePoints = Array.from(data.description).length
    if (data.description.trim().length === 0 || codePoints > 1024) return refuse("/description", "length_out_of_range")
  }
  return { ok: true, data }
}

export type SkillPackageOutcome =
  | { ok: true }
  | { ok: false; status: 422; error: { code: "manifest_invalid"; detail: DocumentRefusalDetail } }
  | { ok: false; status: 422; error: { code: "manifest_invalid"; detail: { field: string } } }

// Publish check for a skill package: ck.json must have kind "skill", entry
// "SKILL.md", an empty scripts list, audience "user" or "developer" and empty
// requires.packages, and SKILL.md must hold a valid front-matter name and
// description. ck.json refusals carry detail {field} (dotted path); SKILL.md
// refusals carry detail {document, field, reason}. `members` are the archive
// members other than ck.json.
export function verifySkillPackagePublish(manifestText: string, members: readonly { path: string; content: string | Uint8Array }[]): SkillPackageOutcome {
  const ckRefusal = (field: string): SkillPackageOutcome => ({ ok: false, status: 422, error: { code: "manifest_invalid", detail: { field } } })
  const envelope = verifyManifest(manifestText)
  if (!envelope.ok) return ckRefusal(envelope.field ?? "json")

  const parsed: unknown = parseStrictJson(manifestText)
  if (!isObject(parsed)) return ckRefusal("json")
  if (parsed.kind !== "skill") return ckRefusal("kind")
  if (typeof parsed.name !== "string") return ckRefusal("name")
  const body = isObject(parsed.body) ? parsed.body : null
  if (!body) return ckRefusal("body")

  if (body.entry !== "SKILL.md") return ckRefusal("body.entry")
  if (!Array.isArray(body.scripts) || body.scripts.length !== 0) return ckRefusal("body.scripts")
  if (!isObject(parsed.requires) || !isObject(parsed.requires.packages) || Object.keys(parsed.requires.packages).length > 0) {
    return ckRefusal("requires.packages")
  }
  if (body.audience !== "user" && body.audience !== "developer") return ckRefusal("body.audience")

  const skillMd = members.find((member) => member.path === "SKILL.md")
  if (!skillMd) return { ok: false, status: 422, error: { code: "manifest_invalid", detail: { document: "SKILL.md", field: "", reason: "member_missing" } } }
  const frontMatter = checkSkillFrontMatter("SKILL.md", skillMd.content, { kind: "skill-package", packageName: parsed.name })
  if (!frontMatter.ok) return { ok: false, status: 422, error: { code: "manifest_invalid", detail: frontMatter.detail } }
  return { ok: true }
}

function skillPackageVectors() {
  const skillName = "@example/skill-greeting"
  const description = "Use when greeting someone at the start of a conversation."
  const skillBody = "Say hello in one short sentence. Ask the person's name only if it is not known.\n"
  const skillMd = `---\nname: greeting\ndescription: ${description}\n---\n\n${skillBody}`
  const baseMembers = [
    { path: "SKILL.md", content: skillMd },
    { path: "scripts/greet.sh", content: "#!/bin/bash\nprintf 'Hello, %s!\\n' \"${1:-friend}\"\n" },
    { path: "references/phrases.md", content: "# Sample greetings\n\n- Hello!\n- Good to see you.\n" },
  ]
  const baseBody = { entry: "SKILL.md", audience: "user", scripts: [] as { path: string; runs_with: string }[] }
  const ok = { ok: true } as const
  const docRefusal = (field: string, reason: string) => ({
    ok: false as const,
    status: 422 as const,
    error: { code: "manifest_invalid" as const, detail: { document: "SKILL.md", field, reason } },
  })
  const ckRefusal = (field: string) => ({
    ok: false as const,
    status: 422 as const,
    error: { code: "manifest_invalid" as const, detail: { field } },
  })

  type SkillOverrides = {
    packageName?: string
    version?: string
    title?: string
    body?: Record<string, unknown>
    packages?: Record<string, string>
    skillMd?: string
  }
  const sample = (name: string, overrides: SkillOverrides, expect: unknown) => {
    const contentFiles = (overrides.skillMd === undefined ? baseMembers : [{ path: "SKILL.md", content: overrides.skillMd }, ...baseMembers.slice(1)]).map((file) => ({ ...file }))
    const pkg = makePackage(name, {
      schema: "ck-package/v1",
      name: overrides.packageName ?? skillName,
      version: overrides.version ?? "1.0.0",
      kind: "skill",
      title: overrides.title ?? "Friendly greeting",
      summary: "Greet a person with a warm short message",
      license: "MIT",
      source: "https://example.invalid/skill-greeting",
      requires: { capabilities: [], packages: overrides.packages ?? {} },
      body: overrides.body ?? baseBody,
    }, contentFiles)
    return { name, manifest_text: pkg.manifestText, members: contentFiles, expect }
  }

  // Front matter of an exact byte size between the opening and closing `---`
  // lines, padded by one YAML comment so the metadata itself stays valid.
  const sizedSkillMd = (targetBytes: number) => {
    const header = `name: greeting\ndescription: ${description}\n`
    const dots = targetBytes - Buffer.byteLength(header, "utf8") - 2
    if (dots < 0) throw new Error("front-matter padding target is too small")
    const inner = `${header}#${".".repeat(dots)}\n`
    if (Buffer.byteLength(inner, "utf8") !== targetBytes) throw new Error("front-matter byte count mismatch")
    return `---\n${inner}---\n\n${skillBody}`
  }

  // Descriptions of exact Unicode code-point counts: 2 code points of non-ASCII
  // text (one above U+FFFF) plus ASCII padding. At 1,024 code points the UTF-16
  // length is 1,025 and the UTF-8 length is 1,028, so a reader counting either
  // units or bytes wrongly refuses the 1,024 case.
  const countedDescription = (codePoints: number) => `é😀${"x".repeat(codePoints - 2)}`
  const withDescription = (value: string) => `---\nname: greeting\ndescription: ${value}\n---\n\n${skillBody}`

  const skillCases = [
    sample("valid_skill", {}, ok),
    // Later version of a name published before kind prefixes: name keeps the whole short name.
    sample("valid_unprefixed_name", { packageName: "@example/mutation-proof", version: "1.1.0", title: "Mutation proof", skillMd: `---\nname: mutation-proof\ndescription: ${description}\n---\n\n${skillBody}` }, ok),
    sample("valid_description_1024_code_points", { skillMd: withDescription(countedDescription(1024)) }, ok),
    sample("valid_front_matter_8192_bytes", { skillMd: sizedSkillMd(8192) }, ok),

    sample("name_missing", { skillMd: `---\ndescription: ${description}\n---\n\n${skillBody}` }, docRefusal("", "member_missing")),
    sample("name_not_string", { skillMd: `---\nname: 1\ndescription: ${description}\n---\n\n${skillBody}` }, docRefusal("/name", "wrong_type")),
    sample("name_catalog_mismatch", { skillMd: `---\nname: other-greeting\ndescription: ${description}\n---\n\n${skillBody}` }, docRefusal("/name", "catalog_mismatch")),
    sample("description_missing", { skillMd: `---\nname: greeting\n---\n\n${skillBody}` }, docRefusal("", "member_missing")),
    sample("description_not_string", { skillMd: `---\nname: greeting\ndescription: 1\n---\n\n${skillBody}` }, docRefusal("/description", "wrong_type")),
    sample("description_empty", { skillMd: `---\nname: greeting\ndescription: "   "\n---\n\n${skillBody}` }, docRefusal("/description", "length_out_of_range")),
    sample("description_1025_code_points", { skillMd: withDescription(countedDescription(1025)) }, docRefusal("/description", "length_out_of_range")),

    // The six broken-front-matter faults used by the plugin vectors, with this
    // package's valid name and description so each case has only one fault.
    sample("no_front_matter", { skillMd: skillBody }, docRefusal("", "front_matter_invalid")),
    sample("front_matter_alias", { skillMd: `---\nname: greeting\ndescription: *example\n---\n\n${skillBody}` }, docRefusal("", "front_matter_invalid")),
    sample("front_matter_anchor", { skillMd: `---\nname: greeting\ndescription: &example ${description}\n---\n\n${skillBody}` }, docRefusal("", "front_matter_invalid")),
    sample("front_matter_custom_tag", { skillMd: `---\nname: greeting\ndescription: ${description}\nmetadata: !example thing\n---\n\n${skillBody}` }, docRefusal("", "front_matter_invalid")),
    sample("front_matter_duplicate_key", { skillMd: `---\nname: greeting\nname: greeting\ndescription: ${description}\n---\n\n${skillBody}` }, docRefusal("", "front_matter_invalid")),
    sample("front_matter_list", { skillMd: `---\n- name: greeting\n  description: ${description}\n---\n\n${skillBody}` }, docRefusal("", "front_matter_invalid")),
    sample("front_matter_8193_bytes", { skillMd: sizedSkillMd(8193) }, docRefusal("", "too_large")),

    // ck.json refusals name only a dotted field; entry and scripts point at listed files so nothing else fails.
    sample("entry_not_skill_md", { body: { ...baseBody, entry: "references/phrases.md" } }, ckRefusal("body.entry")),
    sample("scripts_not_empty", { body: { ...baseBody, scripts: [{ path: "scripts/greet.sh", runs_with: "bash" }] } }, ckRefusal("body.scripts")),
    sample("requires_packages_not_empty", { packages: { "@example/skill-notes": "^1" } }, ckRefusal("requires.packages")),
  ]

  for (const entry of skillCases) {
    expectSame(entry.name, verifySkillPackagePublish(entry.manifest_text, entry.members), entry.expect)
  }

  const catalogSkill = "@example/skill-notes"
  const persona = amendedManifestCase("persona", "persona_names_catalog_skill", {
    ...rootPersonaBody("PROMPT.md"),
    skills: [{ skill: catalogSkill, need: "mandatory" }],
  }, { ok: true }, { [catalogSkill]: "^1" }, "@example/persona-notes")
  const cases = [...skillCases, persona]
  for (const entry of cases) {
    const manifest = parseStrictJson(entry.manifest_text) as { kind: string }
    if (manifest.kind !== "skill") expectSame(entry.name, verifyManifest(entry.manifest_text), { ok: true })
  }
  return {
    schema: "ck-catalog-v1/skill-package",
    cases,
  }
}

// ───────────────────────────── manifest unknown members ─────────────────────────────

// The closed ck.json envelope. Any member not listed here is refused at its
// own dotted path, so a publisher that merges record fields (notably
// flow_version) into the manifest learns which member does not belong.
const MANIFEST_FIELDS = ["schema", "name", "version", "kind", "title", "forked_from", "summary", "license", "source", "requires", "files", "body"]
const MANIFEST_REQUIRES_FIELDS = ["capabilities", "packages"]
const MANIFEST_FILES_FIELDS = ["path", "sha256", "bytes"]
const MANIFEST_SKILL_SCRIPT_FIELDS = ["path", "runs_with"]
// Amendment 12: optional top-level title on every package. A title is a UTF-8
// string of 1 to 64 bytes with no leading or trailing whitespace and none of
// the display-text controls (C0, DEL, C1, U+2028, U+2029, bidi controls).
export const CATALOG_TITLE_MAX_BYTES = 64
const CATALOG_TITLE_CONTROLS = /[\x00-\x1f\x7f-\x9f\u061c\u200e\u200f\u2028-\u202e\u2066-\u2069]/
export function isCatalogTitle(value: unknown): value is string {
  if (typeof value !== "string") return false
  const bytes = Buffer.byteLength(value, "utf8")
  if (bytes < 1 || bytes > CATALOG_TITLE_MAX_BYTES) return false
  if (CATALOG_TITLE_CONTROLS.test(value)) return false
  return value === value.trim()
}

// Amendment 14: optional top-level forked_from on every package. It names the
// published package a fork was copied from: exactly {name, version}. The name
// is a canonical published name in any scope, with no kind-prefix check, so a
// legacy unprefixed origin keeps its binding; the version is an exact package
// version with every core part at most 2^53 - 1. Returns the refused dotted
// field, or undefined when the origin is valid.
export function forkedFromField(value: unknown): string | undefined {
  if (!isObject(value)) return "forked_from"
  const extra = Object.keys(value).find((key) => key !== "name" && key !== "version")
  if (extra !== undefined) return `forked_from.${extra}`
  const { name, version } = value
  if (typeof name !== "string") return "forked_from.name"
  const mapped = mapName(name)
  if (!mapped.ok || mapped.canonical !== name) return "forked_from.name"
  if (typeof version !== "string" || Buffer.byteLength(version, "utf8") > PACKAGE_VERSION_MAX || !parseVersion(version)) {
    return "forked_from.version"
  }
  return undefined
}

// Amendment 13: optional install list on ck-catalog-defaults/v2. An install
// entry names an exact published version of a package in scope @cortexkit.
// Names are unique within the list; at most 16 entries.
export const INSTALL_MAX_ENTRIES = 16
const PACKAGE_VERSION_RE = /^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-((0|[1-9][0-9]*|[0-9]*[a-zA-Z-][0-9a-zA-Z-]*)(\.(0|[1-9][0-9]*|[0-9]*[a-zA-Z-][0-9a-zA-Z-]*))*))?$/
export function checkInstallList(value: unknown): { ok: true } | { ok: false; field: string } {
  if (value === undefined) return { ok: true }
  if (!Array.isArray(value)) return { ok: false, field: "install" }
  if (value.length > INSTALL_MAX_ENTRIES) return { ok: false, field: "install" }
  const seen = new Set<string>()
  for (const entry of value) {
    if (!isObject(entry)) return { ok: false, field: "install" }
    if (closedObjectField(entry, ["name", "version"]) !== undefined) return { ok: false, field: "install" }
    const { name, version } = entry
    if (typeof name !== "string" || typeof version !== "string") return { ok: false, field: "install" }
    const mapped = mapName(name)
    if (!mapped.ok || mapped.canonical !== name || mapped.scope !== "cortexkit") return { ok: false, field: "install" }
    if (Buffer.byteLength(version, "utf8") > PACKAGE_VERSION_MAX || !parseVersion(version)) return { ok: false, field: "install" }
    if (seen.has(name)) return { ok: false, field: "install" }
    seen.add(name)
  }
  return { ok: true }
}
// Allowed body members by package kind, matching the per-kind validators
// above. Memory-profile bodies stay open: Mnemonic Cortex owns the other keys.
const MANIFEST_BODY_FIELDS: Record<string, string[]> = {
  skill: ["entry", "audience", "scripts"],
  flow: ["manifest", "script", "module"],
  persona: ["prompt", "capabilities", "flows", "skills", "extends", "memory_profile", "implements", "delegates_to", "routing", "activation", "options"],
  role: ["prompt", "implements", "capabilities"],
  plugin: ["skills", "flows", "connector", "capability"],
}

// Check closed members, persona options, and file byte count spellings in ck.json.
// Invalid JSON or a top level that is not an object is refused at "json";
// unknown members and bad byte counts are refused at their dotted paths.
export function verifyManifest(manifestText: string): VerifyResult {
  let parsed: unknown
  const fileByteTokens = new Map<number, string>()
  try {
    parsed = parseJson(manifestText, fileByteTokens)
  } catch {
    return { ok: false, code: "manifest_invalid", field: "json" }
  }
  if (!isObject(parsed)) return { ok: false, code: "manifest_invalid", field: "json" }
  for (const key of Object.keys(parsed)) {
    if (!MANIFEST_FIELDS.includes(key)) return { ok: false, code: "manifest_invalid", field: key }
  }
  // Package versions longer than 64 bytes are refused at "version".
  if (typeof parsed.version === "string" && Buffer.byteLength(parsed.version, "utf8") > PACKAGE_VERSION_MAX) {
    return { ok: false, code: "manifest_invalid", field: "version" }
  }
  if (Object.hasOwn(parsed, "title") && !isCatalogTitle((parsed as Record<string, unknown>).title)) {
    return { ok: false, code: "manifest_invalid", field: "title" }
  }
  if (Object.hasOwn(parsed, "forked_from")) {
    const field = forkedFromField((parsed as Record<string, unknown>).forked_from)
    if (field !== undefined) return { ok: false, code: "manifest_invalid", field }
  }
  if (isObject(parsed.requires)) {
    for (const key of Object.keys(parsed.requires)) {
      if (!MANIFEST_REQUIRES_FIELDS.includes(key)) return { ok: false, code: "manifest_invalid", field: `requires.${key}` }
    }
  }
  if (isObject(parsed.body) && typeof parsed.kind === "string") {
    const allowed = MANIFEST_BODY_FIELDS[parsed.kind]
    if (allowed) {
      for (const key of Object.keys(parsed.body)) {
        if (!allowed.includes(key)) return { ok: false, code: "manifest_invalid", field: `body.${key}` }
      }
    }
    if (parsed.kind === "skill" && Array.isArray(parsed.body.scripts)) {
      for (const script of parsed.body.scripts) {
        if (!isObject(script)) continue
        for (const key of Object.keys(script)) {
          if (!MANIFEST_SKILL_SCRIPT_FIELDS.includes(key)) return { ok: false, code: "manifest_invalid", field: `body.scripts[].${key}` }
        }
      }
    }
    if (parsed.kind === "persona" && Object.hasOwn(parsed.body, "options")) {
      const field = personaOptionsField(parsed.body.options)
      if (field !== undefined) return manifestInvalid(field)
    }
  }
  if (Array.isArray(parsed.files)) {
    for (const [index, entry] of parsed.files.entries()) {
      if (!isObject(entry)) continue
      for (const key of Object.keys(entry)) {
        if (!MANIFEST_FILES_FIELDS.includes(key)) return { ok: false, code: "manifest_invalid", field: `files[].${key}` }
      }
      if (Object.hasOwn(entry, "bytes")) {
        const token = fileByteTokens.get(index)
        if (token === undefined || !/^(?:0|[1-9]\d*)$/.test(token) || !Number.isSafeInteger(Number(token))) {
          return { ok: false, code: "manifest_invalid", field: "files[].bytes" }
        }
      }
    }
  }
  return { ok: true }
}

type AbilityManifest = { name: string; body: Record<string, unknown>; files: ListedFiles }

function verifyAbilityPublish({ name, body, files }: AbilityManifest, members: Map<string, Buffer>, previous?: AbilityManifest): VerifyResult {
  const mapped = mapName(name)
  if (!mapped.ok || mapped.canonical !== name) throw new Error(`expected a canonical ability package name: ${name}`)
  if (!previous && !mapped.name.startsWith("ability-")) return { ok: false, code: "name_kind_mismatch", field: "name" }

  const bodyField = closedObjectField(body, ["ability", "capability"])
  if (bodyField) return manifestInvalid(`body.${bodyField}`)
  const { ability, capability } = body
  if (!isObject(ability)) return manifestInvalid("body.ability")
  const abilityField = closedObjectField(ability, ["module", "manifest", "actions", "platforms", "namespace"])
  if (abilityField) return manifestInvalid(`body.ability.${abilityField}`)
  const { module, manifest, actions, platforms, namespace } = ability
  if (typeof namespace !== "string" || !/^[a-z][a-z0-9_]{0,31}$/.test(namespace) ||
      ["constructor", "prototype", "then"].includes(namespace)) {
    return manifestInvalid("body.ability.namespace")
  }
  if (typeof module !== "string" || !module.endsWith(".wasm") || !listedFile(files, module)) {
    return manifestInvalid("body.ability.module")
  }
  if (typeof manifest !== "string" || manifest.split("/").at(-1) !== "ability.json" || !listedFile(files, manifest)) {
    return manifestInvalid("body.ability.manifest")
  }
  if (!isObject(actions)) return manifestInvalid("body.ability.actions")
  const actionsField = closedObjectField(actions, ["reads", "acts"])
  if (actionsField) return manifestInvalid(`body.ability.actions.${actionsField}`)
  for (const key of ["reads", "acts"]) {
    const count = actions[key]
    if (typeof count !== "number" || !Number.isInteger(count) || count < 0) return manifestInvalid(`body.ability.actions.${key}`)
  }
  if (!Array.isArray(platforms) || platforms.length === 0 || new Set(platforms).size !== platforms.length ||
      !platforms.every((platform) => platform === "macos" || platform === "linux" || platform === "windows")) {
    return manifestInvalid("body.ability.platforms")
  }

  const result = verifyPublishedCapability("ability", name, capability, files)
  if (!result.ok) return result
  const guide = members.get(result.guidePath)
  if (!guide || guide.length === 0 || guide.length > 16_384 || !isUtf8(guide) || !guide.includes(namespace)) {
    return manifestInvalid("body.capability.guide")
  }
  if (previous) {
    if (previous.name !== name) throw new Error(`publish history is for a different ability package: ${previous.name}`)
    const prior = verifyPublishedCapability("ability", previous.name, previous.body.capability, previous.files)
    if (!prior.ok) throw new Error(`invalid prior capability for ${name}`)
    if (BigInt(result.tagVersion) < BigInt(prior.tagVersion)) {
      return { ok: false, code: "capability_version_lowered", field: "body.capability.tag" }
    }
  }
  return { ok: true }
}

function unknownMemberVectors() {
  const flowManifest = JSON.parse(FLOW_PACKAGE.manifestText) as Record<string, unknown>
  const manifestText = (manifest: Record<string, unknown>) => `${JSON.stringify(manifest, null, 2)}\n`
  const flowBody = flowManifest.body as Record<string, unknown>
  const flowFiles = flowManifest.files as Record<string, unknown>[]
  const skillText = SKILL_PACKAGE.manifestText
  type MemberCase = { name: string; note: string; manifest_text: string; expect: { code: "manifest_invalid"; detail: { field: string } } | { ok: true } }
  // "1.0.0-" is 6 bytes, so 58 a's fill the 64-byte version limit exactly.
  const versionAtLimit = `1.0.0-${"a".repeat(58)}`
  const versionOverLimit = `1.0.0-${"a".repeat(59)}`
  if (Buffer.byteLength(versionAtLimit, "utf8") !== 64 || Buffer.byteLength(versionOverLimit, "utf8") !== 65) {
    throw new Error("version limit fixtures")
  }
  const skillFileBytes = (name: string, token: string, note: string): MemberCase => ({
    name,
    note,
    manifest_text: skillText.replace(/"bytes": \d+/, `"bytes": ${token}`),
    expect: { code: "manifest_invalid", detail: { field: "files[].bytes" } },
  })
  const cases: MemberCase[] = [
    {
      name: "flow_top_level_flow_version",
      note: "flow_version belongs to the signed record, whose version the approval binds; the manifest carries the flow entry instead",
      manifest_text: manifestText({ ...flowManifest, flow_version: 1 }),
      expect: { code: "manifest_invalid", detail: { field: "flow_version" } },
    },
    {
      name: "flow_unknown_body_member",
      note: "prompt is a persona and role body member, not a flow one",
      manifest_text: manifestText({ ...flowManifest, body: { ...flowBody, prompt: "PROMPT.md" } }),
      expect: { code: "manifest_invalid", detail: { field: "body.prompt" } },
    },
    {
      name: "flow_unknown_files_member",
      note: "a tar mode leaked into the first files element",
      manifest_text: manifestText({ ...flowManifest, files: flowFiles.map((entry, index) => (index === 0 ? { ...entry, mode: "0644" } : entry)) }),
      expect: { code: "manifest_invalid", detail: { field: "files[].mode" } },
    },
    {
      name: "manifest_truncated_json",
      note: "cut bytes are not JSON, so no member can be named",
      manifest_text: manifestText(flowManifest).slice(0, 64),
      expect: { code: "manifest_invalid", detail: { field: "json" } },
    },
    {
      name: "manifest_top_level_array",
      note: "valid JSON whose top level is not an object names no member either",
      manifest_text: "[]\n",
      expect: { code: "manifest_invalid", detail: { field: "json" } },
    },
    {
      name: "skill_unknown_script_member",
      note: "a skill script does not allow a timeout member",
      manifest_text: skillText.replace('"runs_with": "bash"', '"runs_with": "bash",\n        "timeout": 1'),
      expect: { code: "manifest_invalid", detail: { field: "body.scripts[].timeout" } },
    },
    skillFileBytes("skill_file_bytes_fractional", "1.0", "a byte count cannot use a decimal point, even when the value is integral"),
    skillFileBytes("skill_file_bytes_exponent", "1e0", "a byte count cannot use exponent notation"),
    skillFileBytes("skill_file_bytes_negative_zero", "-0", "a byte count cannot have a minus sign, even for zero"),
    skillFileBytes("skill_file_bytes_above_safe_integer", "9007199254740992", "a byte count cannot exceed 2^53 - 1"),
    {
      name: "skill_summary_unpaired_surrogate",
      note: "an escaped unpaired surrogate does not represent valid Unicode text",
      manifest_text: skillText.replace(/"summary": "[^"]*"/, '"summary": "\\ud800"'),
      expect: { code: "manifest_invalid", detail: { field: "json" } },
    },
    {
      name: "skill_version_at_64_bytes",
      note: "a version of exactly 64 bytes is accepted",
      manifest_text: skillText.replace('"version": "1.0.0"', `"version": "${versionAtLimit}"`),
      expect: { ok: true },
    },
    {
      name: "skill_version_over_64_bytes",
      note: "a version of 65 bytes is refused at version",
      manifest_text: skillText.replace('"version": "1.0.0"', `"version": "${versionOverLimit}"`),
      expect: { code: "manifest_invalid", detail: { field: "version" } },
    },
  ]
  for (const c of cases) {
    const expected = "ok" in c.expect ? c.expect : { ok: false, code: c.expect.code, field: c.expect.detail.field }
    expectSame(c.name, verifyManifest(c.manifest_text), expected)
  }
  return { schema: "ck-catalog-v1/unknown-member", cases }
}

function manifestTitleVectors() {
  // Amendment 12: optional top-level title on every package. The title is
  // display text only: 1 to 64 UTF-8 bytes, no leading or trailing
  // whitespace, none of the display-text controls.
  const personaName = "@cortexkit/persona-session-code-web"
  const personaVersion = "1.0.1"
  const flowName = "@cortexkit/flow-board-tidy"
  const flowVersion = "1.0.0"
  const flowId = (() => {
    const mapped = mapName(flowName)
    if (!mapped.ok) throw new Error("manifest title: flow name must map")
    return mapped.id
  })()
  const personaBody = rootPersonaBody("PROMPT.md")
  const flowBody = { manifest: "flow.json", script: "flow.js" }
  const personaFiles = [{ path: "PROMPT.md", content: "# Test-vector persona prompt\n" }]
  const flowFiles = [
    { path: "flow.json", content: `${JSON.stringify({ format: 1, id: flowId, version: 3, purpose: "Test-vector flow" }, null, 2)}\n` },
    { path: "flow.js", content: "// test-vector flow script\n" },
  ]
  const title64 = `${"a".repeat(62)}\u00e9`
  const title65 = `${"a".repeat(63)}\u00e9`
  if (Buffer.byteLength(title64, "utf8") !== 64) throw new Error("manifest title: 64-byte fixture")
  if (Buffer.byteLength(title65, "utf8") !== 65) throw new Error("manifest title: 65-byte fixture")
  if (Buffer.byteLength("a".repeat(65), "utf8") !== 65) throw new Error("manifest title: 65-byte ascii fixture")
  const sample = (
    name: string,
    kind: "persona" | "flow",
    packageName: string,
    version: string,
    title: string,
    expect: VerifyResult,
  ) => {
    const isPersona = kind === "persona"
    const pkg = makePackage(name, {
      schema: "ck-package/v1",
      name: packageName,
      version,
      kind,
      title,
      summary: isPersona ? "Test-vector persona prompt" : "Test-vector flow",
      license: "MIT",
      source: `https://example.invalid/${kind}`,
      requires: { capabilities: [], packages: {} },
      body: isPersona ? personaBody : flowBody,
    }, isPersona ? personaFiles : flowFiles)
    const parsed = JSON.parse(pkg.manifestText) as { title?: unknown }
    if (parsed.title !== title) throw new Error(`${name}: manifest title was not preserved`)
    expectSame(name, verifyManifest(pkg.manifestText), expect)
    return {
      name,
      manifest_text: pkg.manifestText,
      ...(expect.ok ? { browse_entry: { title } } : {}),
      expect,
    }
  }
  const ok = { ok: true } as const
  // Amendment 14: optional top-level forked_from on every package. An accepted
  // origin lands in the manifest with no browse change; each refusal names its
  // dotted field. The legacy origin is @cortexkit/mutation-proof, a skill name
  // published before the kind-prefix rule that keeps its unprefixed name, so it
  // proves fork origins skip the first-publish prefix check.
  const overlongVersion = `1.0.0-${"a".repeat(59)}`
  if (Buffer.byteLength(overlongVersion, "utf8") !== 65) throw new Error("manifest forked_from: overlong version fixture")
  const forkedSample = (
    name: string,
    kind: "persona" | "flow",
    packageName: string,
    version: string,
    forkedFrom: unknown,
    expect: VerifyResult,
  ) => {
    const isPersona = kind === "persona"
    const pkg = makePackage(name, {
      schema: "ck-package/v1",
      name: packageName,
      version,
      kind,
      forked_from: forkedFrom,
      summary: isPersona ? "Test-vector persona prompt" : "Test-vector flow",
      license: "MIT",
      source: `https://example.invalid/${kind}`,
      requires: { capabilities: [], packages: {} },
      body: isPersona ? personaBody : flowBody,
    }, isPersona ? personaFiles : flowFiles)
    const parsed = JSON.parse(pkg.manifestText) as { forked_from?: unknown }
    expectSame(name, parsed.forked_from, forkedFrom)
    expectSame(name, verifyManifest(pkg.manifestText), expect)
    return { name, manifest_text: pkg.manifestText, expect }
  }
  return {
    schema: "ck-catalog-v1/manifest",
    cases: [
      sample("manifest_title_persona", "persona", personaName, personaVersion, "Code and web", ok),
      sample("manifest_title_flow", "flow", flowName, flowVersion, "Board tidy", ok),
      sample("manifest_title_empty", "persona", personaName, personaVersion, "", manifestInvalid("title")),
      sample("manifest_title_65_bytes", "persona", personaName, personaVersion, "a".repeat(65), manifestInvalid("title")),
      sample("manifest_title_leading_space", "persona", personaName, personaVersion, " Code and web", manifestInvalid("title")),
      sample("manifest_title_trailing_space", "persona", personaName, personaVersion, "Code and web ", manifestInvalid("title")),
      sample("manifest_title_newline", "persona", personaName, personaVersion, "Code\nand web", manifestInvalid("title")),
      sample("manifest_title_bidi", "persona", personaName, personaVersion, "Code\u202E and web", manifestInvalid("title")),
      sample("manifest_title_64_bytes_utf8", "persona", personaName, personaVersion, title64, ok),
      sample("manifest_title_65_bytes_utf8", "persona", personaName, personaVersion, title65, manifestInvalid("title")),
      forkedSample("manifest_forked_from_persona", "persona", personaName, personaVersion, { name: "@cortexkit/persona-swe-head", version: "1.2.0" }, ok),
      forkedSample("manifest_forked_from_other_scope", "persona", personaName, personaVersion, { name: "@acme/persona-writer", version: "3.1.4" }, ok),
      forkedSample("manifest_forked_from_legacy_name", "persona", personaName, personaVersion, { name: "@cortexkit/mutation-proof", version: "1.0.0" }, ok),
      forkedSample("manifest_forked_from_flow", "flow", flowName, flowVersion, { name: "@acme/flow-board-tidy", version: "1.0.0" }, ok),
      forkedSample("manifest_forked_from_not_object", "persona", personaName, personaVersion, "@cortexkit/persona-swe-head@1.2.0", manifestInvalid("forked_from")),
      forkedSample("manifest_forked_from_null", "persona", personaName, personaVersion, null, manifestInvalid("forked_from")),
      forkedSample("manifest_forked_from_missing_name", "persona", personaName, personaVersion, { version: "1.2.0" }, manifestInvalid("forked_from.name")),
      forkedSample("manifest_forked_from_bad_name", "persona", personaName, personaVersion, { name: "not a name", version: "1.2.0" }, manifestInvalid("forked_from.name")),
      forkedSample("manifest_forked_from_noncanonical_name", "persona", personaName, personaVersion, { name: "@CortexKit/persona-swe-head", version: "1.2.0" }, manifestInvalid("forked_from.name")),
      forkedSample("manifest_forked_from_extra_member", "persona", personaName, personaVersion, { name: "@cortexkit/persona-swe-head", version: "1.2.0", extra: "copied" }, manifestInvalid("forked_from.extra")),
      forkedSample("manifest_forked_from_missing_version", "persona", personaName, personaVersion, { name: "@cortexkit/persona-swe-head" }, manifestInvalid("forked_from.version")),
      forkedSample("manifest_forked_from_range_version", "persona", personaName, personaVersion, { name: "@cortexkit/persona-swe-head", version: "^1.2.0" }, manifestInvalid("forked_from.version")),
      forkedSample("manifest_forked_from_version_above_safe_integer", "persona", personaName, personaVersion, { name: "@cortexkit/persona-swe-head", version: "9007199254740992.0.0" }, manifestInvalid("forked_from.version")),
      forkedSample("manifest_forked_from_overlong_version", "persona", personaName, personaVersion, { name: "@cortexkit/persona-swe-head", version: overlongVersion }, manifestInvalid("forked_from.version")),
    ],
  }
}

function abilityPackageVectors() {
  const calendar = "@cortexkit/ability-calendar-read"
  const demo = "@cortexkit/ability-calendar-demo"
  const thirdParty = "@example-lab/ability-calendar-read"
  const ability = { module: "ability.wasm", manifest: "ability.json", actions: { reads: 0, acts: 0 }, platforms: ["macos"], namespace: "calendar" }
  const capability = { tag: "ability:cortexkit.calendar_read/v1", title: "Calendar read", summary: "Read sample calendar entries.", guide: "GUIDE.md" }
  const guideText = "# Sample calendar ability\n"
  const withAbility = (overrides: Record<string, unknown>) => ({ ability: { ...ability, ...overrides }, capability })
  const withCapability = (overrides: Record<string, unknown>) => ({ ability, capability: { ...capability, ...overrides } })
  const sample = (name: string, body: Record<string, unknown>, expect: VerifyResult, options: {
    packageName?: string; packageVersion?: string; guideContent?: string | Buffer; moduleFile?: string; manifestFile?: string; abilityContent?: Buffer
    previous?: { name: string; manifest_text: string }
  } = {}) => {
    const pkg = makePackage(name, {
      schema: "ck-package/v1",
      name: options.packageName ?? calendar,
      version: options.packageVersion ?? (options.previous ? "1.1.0" : "1.0.0"),
      kind: "ability",
      summary: "Test-vector ability",
      license: "MIT",
      source: "https://example.invalid/ability",
      requires: { capabilities: [], packages: {} },
      body,
    }, [
      // The module is a placeholder; older cases also use a placeholder ability manifest.
      { path: options.moduleFile ?? ability.module, content: "\0asm\x01\0\0\0" },
      { path: options.manifestFile ?? ability.manifest, content: options.abilityContent ?? "{}\n" },
      { path: capability.guide, content: options.guideContent ?? guideText },
    ])
    const manifest = JSON.parse(pkg.manifestText) as AbilityManifest
    const previous = options.previous ? JSON.parse(options.previous.manifest_text) as AbilityManifest : undefined
    const archive = readArchive(pkg.archive)
    if (!archive.ok) throw new Error(`${name}: could not read the ability archive`)
    const guideBytes = archive.members.get(capability.guide)
    if (!guideBytes) throw new Error(`${name}: ability archive lacks the guide fixture`)
    expectSame(name, verifyAbilityPublish(manifest, archive.members, previous), expect)
    return {
      name,
      manifest_text: pkg.manifestText,
      guide_file: { path: capability.guide, bytes_base64: guideBytes.toString("base64") },
      ...(options.abilityContent && { ability_file: { path: options.manifestFile ?? ability.manifest, bytes_base64: options.abilityContent.toString("base64") } }),
      ...(options.previous && { previous_publish: options.previous.name }),
      expect,
    }
  }
  const ok = { ok: true } as const
  const refuse = (name: string, body: Record<string, unknown>, field: string, options?: Parameters<typeof sample>[3]) => sample(name, body, manifestInvalid(field), options)
  const refuseNamespace = (name: string, namespace: string) =>
    refuse(name, withAbility({ namespace }), "body.ability.namespace", { guideContent: `# Sample ability: ${namespace}\n` })
  const browseAbility = ({ actions, platforms, namespace }: typeof ability) => ({ ...actions, platforms, namespace })

  const allPlatforms = { ...ability, actions: { reads: 2, acts: 1 }, platforms: ["macos", "linux", "windows"] }
  const demoCapability = { ...capability, tag: "ability:cortexkit.calendar_demo/v2" }
  const demoPublish = sample("ability_all_platforms", { ability: allPlatforms, capability: demoCapability }, ok, { packageName: demo })
  const namedAbility = { ...ability, namespace: "calendar_read_only_operations_v1" }
  const namedPublish = sample("ability_namespace_and_guide", { ability: namedAbility, capability }, ok, {
    guideContent: `# Sample ability: ${namedAbility.namespace}\n`,
  })
  const joinedAbility = { ...ability, actions: { reads: 1, acts: 0 }, platforms: ["linux", "macos"], namespace: "demo_read" }
  const joinedCapability = { ...capability, tag: "ability:acme.demo_read/v1", title: "Demo reader" }
  const joinedManifest = readFileSync(join(VECTOR_DIR, "app-commands-v1/valid-manifest-ordinary/input.json"))

  return {
    schema: "ck-catalog-v1/ability-package",
    cases: [
      sample("ability_minimal", { ability, capability }, ok),
      { ...demoPublish, browse_entry_ability: browseAbility(allPlatforms) },
      sample("ability_third_party", withCapability({ tag: "ability:example_lab.calendar_read/v1" }), ok, { packageName: thirdParty }),
      { ...namedPublish, browse_entry_ability: browseAbility(namedAbility) },
      sample("ability_with_manifest_join", { ability: joinedAbility, capability: joinedCapability }, ok, {
        packageName: "@acme/ability-demo-read", packageVersion: "1.2.0", abilityContent: joinedManifest,
        guideContent: "# demo_read\n\nUse read to read an example.\n",
      }),
      sample("ability_wrong_prefix", { ability, capability }, { ok: false, code: "name_kind_mismatch", field: "name" }, { packageName: "@cortexkit/skill-calendar-read" }),
      refuse("ability_missing_ability", { capability }, "body.ability"),
      refuse("ability_missing_capability", { ability }, "body.capability"),
      refuse("ability_namespace_missing", withAbility({ namespace: undefined }), "body.ability.namespace"),
      refuseNamespace("ability_namespace_uppercase", "Calendar"),
      refuseNamespace("ability_namespace_leading_digit", "1calendar"),
      refuseNamespace("ability_namespace_over_32_bytes", `${namedAbility.namespace}x`),
      refuseNamespace("ability_namespace_then", "then"),
      sample("ability_capability_wrong_name", withCapability({ tag: "ability:cortexkit.other/v1" }), { ok: false, code: "capability_name_mismatch", field: "body.capability.tag" }),
      sample("ability_capability_version_lowered", {
        ability: allPlatforms,
        capability: { ...demoCapability, tag: "ability:cortexkit.calendar_demo/v1" },
      }, { ok: false, code: "capability_version_lowered", field: "body.capability.tag" }, { packageName: demo, previous: demoPublish }),
      refuse("ability_module_wrong_extension", withAbility({ module: "ability.bin" }), "body.ability.module", { moduleFile: "ability.bin" }),
      refuse("ability_manifest_wrong_basename", withAbility({ manifest: "other.json" }), "body.ability.manifest", { manifestFile: "other.json" }),
      refuse("ability_module_not_in_files", withAbility({ module: "missing.wasm" }), "body.ability.module"),
      refuse("ability_manifest_not_in_files", withAbility({ manifest: "missing/ability.json" }), "body.ability.manifest"),
      refuse("ability_guide_not_in_files", withCapability({ guide: "OTHER.md" }), "body.capability.guide"),
      refuse("ability_guide_empty", { ability, capability }, "body.capability.guide", { guideContent: "" }),
      refuse("ability_guide_over_16_kib", { ability, capability }, "body.capability.guide", { guideContent: guideText.padEnd(16_385) }),
      refuse("ability_guide_invalid_utf8", { ability, capability }, "body.capability.guide", { guideContent: Buffer.concat([Buffer.from(guideText), Buffer.from([0xff])]) }),
      refuse("ability_guide_missing_namespace", { ability, capability }, "body.capability.guide", { guideContent: "# Read sample entries\n" }),
      refuse("ability_guide_namespace_wrong_case", { ability, capability }, "body.capability.guide", { guideContent: "# Sample Calendar ability\n" }),
      refuse("ability_platforms_empty", withAbility({ platforms: [] }), "body.ability.platforms"),
      refuse("ability_platforms_duplicate", withAbility({ platforms: ["macos", "macos"] }), "body.ability.platforms"),
      refuse("ability_platforms_unknown", withAbility({ platforms: ["macos", "test-os"] }), "body.ability.platforms"),
      refuse("ability_actions_negative_reads", withAbility({ actions: { reads: -1, acts: 0 } }), "body.ability.actions.reads"),
      refuse("ability_actions_fractional_reads", withAbility({ actions: { reads: 0.5, acts: 0 } }), "body.ability.actions.reads"),
      refuse("ability_actions_negative_acts", withAbility({ actions: { reads: 0, acts: -1 } }), "body.ability.actions.acts"),
      refuse("ability_actions_fractional_acts", withAbility({ actions: { reads: 0, acts: 0.5 } }), "body.ability.actions.acts"),
    ],
  }
}

function flowCardFixture() {
  const subject = { name: "@cortexkit/flow-board-tidy", version: "1.0.0" }
  const agentId = "test-agent"
  const card_facts = {
    basal_id: "cortexkit--flow-board-tidy",
    // Basal's flow manifest version, the integer its approval binds to; not the catalog semver.
    version: 3,
    code_hash: sha256Hex("test-vector flow code"),
    audience: { kind: "agent", id: agentId },
    agent_id: agentId,
  }
  const reply = { ok: true, card_section: "Test-vector review for Board tidy.", card_facts }
  const facts = { prefrontal: card_facts }
  const answered_at_ms = 1_798_000_000_000
  return { reply, subject, facts, answered_at_ms }
}

function cardProofVectors() {
  const { reply, subject, facts, answered_at_ms } = flowCardFixture()
  const padded = { ...reply.card_facts, padding: "" }
  const unpaddedBytes = Buffer.byteLength(JSON.stringify(padded))
  const paddedFacts = (bytes: number) => ({ ...padded, padding: "x".repeat(bytes - unpaddedBytes) })
  return {
    schema: "ck-catalog-v1/card-proof",
    cases: [
      { name: "card_facts_pass_through", method: "catalog_consumer.check", reply, expect: { ok: true } },
      {
        name: "card_facts_at_16_kib",
        method: "catalog_consumer.check",
        reply: { ...reply, card_facts: paddedFacts(16_384) },
        expect: { ok: true },
      },
      {
        name: "card_facts_over_16_kib",
        method: "catalog_consumer.check",
        reply: { ...reply, card_facts: paddedFacts(16_385) },
        expect: { ok: false, code: "card_facts_too_large", field: "card_facts" },
      },
      ...[
        { state: "approved", subject, answered_at_ms, facts },
        { state: "declined", subject, answered_at_ms, facts },
        { state: "pending", subject, facts },
        { state: "expired", subject, facts },
        { state: "unknown" },
      ].map((reply) => ({ name: `card_status_${reply.state}`, method: "catalog.card_status", reply })),
    ],
  }
}

function cardPicksVectors() {
  const { reply, subject, facts, answered_at_ms } = flowCardFixture()
  const calendar = {
    kind: "ability",
    key: "calendar",
    label: "Calendars this pack may read",
    provider_module: "cerebellum",
    min: 1,
    max: 3,
    options: [
      // Cerebellum's ability-v1-vectors-2 sample contains only the first choice.
      // The remaining choices are synthetic.
      { id: "also-bound", label: "Work calendar" },
      { id: "cal-personal", label: "Personal (iCloud)" },
      { id: "cal-shared", label: "Shared calendar" },
    ],
  }
  const room = {
    kind: "destination",
    key: "digest",
    label: "Room for the daily digest",
    min: 1,
    max: 1,
    options: [{ id: "room-planning", label: "Planning" }, { id: "room-updates", label: "Updates" }],
  }
  const card_picks = { sections: [calendar, room] }
  const check = { ...reply, card_picks }
  const serve = (picks: typeof card_picks) => ({ card_picks: picks, picks_digest: sha256Hex(jcs(picks)) })
  const served = serve(card_picks)
  const selections = { calendar: [calendar.options[1].id, calendar.options[0].id], digest: [room.options[1].id] }
  const approve = { choice: "approve", selections, picks_digest: served.picks_digest }
  const optionalRoom = serve({ sections: [calendar, { ...room, min: 0 }] })
  const remainingCalendars = calendar.options.filter(({ id }) => id !== selections.calendar[0])
  const reRaised = serve({ sections: [
    { ...calendar, options: remainingCalendars, max: remainingCalendars.length }, room,
  ] })
  const invalidPick = (section: string) => ({ code: "pick_invalid", detail: { section } })
  const tooLarge = { code: "card_picks_too_large", detail: { field: "card_picks" } }
  return {
    schema: "ck-catalog-v1/card-picks",
    cases: [
      { name: "check_answer_with_picks", method: "catalog_consumer.check", reply: check, expect: { ok: true } },
      { name: "served_card", reply: served },
      { name: "approve_answer", request: approve, expect: { ok: true } },
      {
        name: "approve_answer_empty_optional_section",
        request: { ...approve, selections: { ...selections, digest: [] }, picks_digest: optionalRoom.picks_digest },
        expect: { ok: true },
        served_card: optionalRoom,
      },
      { name: "decline_answer", request: { choice: "decline" }, expect: { ok: true } },
      { name: "card_changed", request: approve, expect: { code: "card_changed", detail: {} }, served_card: reRaised },
      {
        name: "pick_invalid_unknown_id",
        request: { ...approve, selections: { ...selections, calendar: ["cal-unknown"] } },
        expect: invalidPick("calendar"),
      },
      {
        name: "pick_invalid_duplicate_id",
        request: { ...approve, selections: { ...selections, calendar: [calendar.options[0].id, calendar.options[0].id] } },
        expect: invalidPick("calendar"),
      },
      {
        name: "pick_invalid_too_many_picks",
        request: { ...approve, selections: { ...selections, digest: room.options.map(({ id }) => id) } },
        expect: invalidPick("digest"),
      },
      {
        name: "pick_invalid_missing_required_section",
        request: { ...approve, selections: { calendar: selections.calendar } },
        expect: invalidPick("digest"),
      },
      {
        name: "card_picks_too_many_sections",
        method: "catalog_consumer.check",
        reply: { ...check, card_picks: { sections: [
          ...card_picks.sections,
          ...Array.from({ length: 15 }, (_, i) => ({
            ...room, key: `digest-${i + 1}`, options: [{ id: `room-${i + 1}`, label: `Room ${i + 1}` }],
          })),
        ] } },
        expect: tooLarge,
      },
      {
        name: "card_picks_too_many_options",
        method: "catalog_consumer.check",
        reply: { ...check, card_picks: { sections: [
          { ...calendar, options: [
            ...calendar.options,
            ...Array.from({ length: 496 }, (_, i) => ({ id: `cal-extra-${i + 1}`, label: `Calendar ${i + 1}` })),
          ] }, room,
        ] } },
        expect: tooLarge,
      },
      {
        name: "card_status_approved",
        method: "catalog.card_status",
        reply: { state: "approved", subject, answered_at_ms, facts, picks_digest: served.picks_digest, selections: { prefrontal: selections } },
      },
    ],
  }
}

// ───────────────────────────── ck-record/v1 ─────────────────────────────

const RECORD_FIELDS = ["schema", "name", "version", "manifest_sha256", "archive_sha256", "archive_bytes", "public_key", "log_head"]

export function recordFor(pkg: VectorPackage, key: TestKey): Record<string, unknown> {
  const record: Record<string, unknown> = {
    schema: "ck-record/v1",
    name: pkg.manifest.name,
    version: pkg.manifest.version,
    manifest_sha256: sha256Hex(pkg.manifestText),
    archive_sha256: sha256Hex(pkg.archive),
    archive_bytes: pkg.archive.length,
    public_key: key.publicKeyHex,
    log_head: null,
  }
  if (pkg.flowJson) record.flow_version = pkg.flowJson.version
  return record
}

export type VerifyResult = { ok: true } | { ok: false; code: string; field?: string }

// The reference verifier, in the order the contract fixes: shape, signature,
// key trust, then the cross-checks against the manifest and archive bytes.
export function verifyRecord(recordText: string, signatureHex: string, pkg: VectorPackage, trustedFingerprints: string[]): VerifyResult {
  let parsed: unknown
  try {
    parsed = parseStrictJson(recordText)
  } catch {
    // Duplicate keys and non-canonical number tokens are both strict-parse failures.
    return { ok: false, code: "record_invalid", field: "json" }
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return { ok: false, code: "record_invalid", field: "json" }
  const r = parsed as Record<string, unknown>
  for (const key of Object.keys(r)) if (!RECORD_FIELDS.includes(key) && key !== "flow_version") return { ok: false, code: "record_invalid", field: key }
  for (const key of RECORD_FIELDS) if (!Object.hasOwn(r, key)) return { ok: false, code: "record_invalid", field: key }
  if (r.schema !== "ck-record/v1") return { ok: false, code: "record_invalid", field: "schema" }
  const mapped = typeof r.name === "string" ? mapName(r.name) : null
  if (!mapped?.ok || mapped.canonical !== r.name) return { ok: false, code: "record_invalid", field: "name" }
  if (typeof r.version !== "string" || Buffer.byteLength(r.version, "utf8") > PACKAGE_VERSION_MAX || !parseVersion(r.version)) {
    return { ok: false, code: "record_invalid", field: "version" }
  }
  for (const key of ["manifest_sha256", "archive_sha256", "public_key"]) if (!isLowerHex(r[key], 64)) return { ok: false, code: "record_invalid", field: key }
  if (!Number.isSafeInteger(r.archive_bytes) || (r.archive_bytes as number) <= 0) return { ok: false, code: "record_invalid", field: "archive_bytes" }
  if (Object.hasOwn(r, "flow_version") && (!Number.isSafeInteger(r.flow_version) || (r.flow_version as number) <= 0)) {
    return { ok: false, code: "record_invalid", field: "flow_version" }
  }
  if (!verifyHex(r.public_key as string, signingInput(DOMAIN_RECORD, jcs(r)), signatureHex)) return { ok: false, code: "signature_invalid" }
  if (!trustedFingerprints.includes(keyFingerprint(r.public_key as string))) return { ok: false, code: "key_unknown" }
  if (sha256Hex(pkg.manifestText) !== r.manifest_sha256) return { ok: false, code: "record_mismatch", field: "manifest_sha256" }
  if (sha256Hex(pkg.archive) !== r.archive_sha256) return { ok: false, code: "record_mismatch", field: "archive_sha256" }
  if (pkg.archive.length !== r.archive_bytes) return { ok: false, code: "record_mismatch", field: "archive_bytes" }
  const read = readArchive(pkg.archive)
  if (!read.ok) return { ok: false, code: "archive_invalid", field: read.rule }
  const members = read.members
  if (members.get("ck.json")?.toString("utf8") !== pkg.manifestText) return { ok: false, code: "record_mismatch", field: "ck.json" }
  if (pkg.manifest.name !== r.name) return { ok: false, code: "record_mismatch", field: "name" }
  if (pkg.manifest.version !== r.version) return { ok: false, code: "record_mismatch", field: "version" }
  const isFlow = pkg.manifest.kind === "flow"
  if (isFlow !== Object.hasOwn(r, "flow_version")) return { ok: false, code: "record_mismatch", field: "flow_version" }
  if (isFlow) {
    if (pkg.flowJson?.id !== mapped.id) return { ok: false, code: "record_mismatch", field: "flow.json id" }
    if (pkg.flowJson?.version !== r.flow_version) return { ok: false, code: "record_mismatch", field: "flow_version" }
  }
  const listed = new Set<string>()
  for (const entry of pkg.manifest.files as { path: string; sha256: string; bytes: number }[]) {
    const bytes = members.get(entry.path)
    if (!bytes || sha256Hex(bytes) !== entry.sha256 || bytes.length !== entry.bytes) return { ok: false, code: "files_mismatch", field: entry.path }
    listed.add(entry.path)
  }
  for (const path of members.keys()) if (path !== "ck.json" && !listed.has(path)) return { ok: false, code: "files_mismatch", field: path }
  return { ok: true }
}

function signCanonical(value: unknown, key: TestKey, domain: string): { canonical: string; signature: string } {
  const canonical = jcs(value)
  return { canonical, signature: signHex(key, signingInput(domain, canonical)) }
}

function flipFirstBit(signatureHex: string): string {
  return ((Number.parseInt(signatureHex.slice(0, 2), 16) ^ 0x01).toString(16).padStart(2, "0") + signatureHex.slice(2))
}

function packageOut(pkg: VectorPackage) {
  return {
    members: pkg.members.map((m) => ({ path: m.path, content: m.content, sha256: sha256Hex(m.content), bytes: Buffer.byteLength(m.content) })),
    manifest_text: pkg.manifestText,
    manifest_sha256: sha256Hex(pkg.manifestText),
    archive_base64: pkg.archive.toString("base64"),
    archive_sha256: sha256Hex(pkg.archive),
    archive_bytes: pkg.archive.length,
  }
}

function keyOut(key: TestKey) {
  return {
    WARNING: "TEST-ONLY KEY. The seed is published. Never trust anything signed by it outside these vectors.",
    label: key.label,
    seed_derivation: "SHA-256 of the UTF-8 bytes of seed_text",
    seed_text: key.seedText,
    seed_hex: key.seed.toString("hex"),
    public_key_hex: key.publicKeyHex,
    fingerprint: key.fingerprint,
  }
}

function jcsVectors() {
  const cases: { name: string; input_json: string; expect: string }[] = [
    {
      name: "keys_sort_by_utf16_code_units",
      input_json: '{"\\u20ac":"euro","\\r":"cr","\\ufb33":"hebrew","1":"one","\\ud83d\\ude00":"smiley","\\u0080":"c1","\\u00f6":"o-umlaut"}',
      // U+1F600 is the surrogate pair D83D DE00, which sorts before U+FB33 by
      // UTF-16 code units even though its code point is higher.
      expect: '{"\\r":"cr","1":"one","\u0080":"c1","\u00f6":"o-umlaut","\u20ac":"euro","\ud83d\ude00":"smiley","\ufb33":"hebrew"}',
    },
    {
      name: "string_escaping",
      input_json: '{"s":"tab\\t nl\\n quote\\" backslash\\\\ ctl\\u001f del\\u007f slash\\/ e\\u00e9"}',
      expect: '{"s":"tab\\t nl\\n quote\\" backslash\\\\ ctl\\u001f del\u007f slash/ e\u00e9"}',
    },
    {
      name: "nesting_whitespace_and_literals",
      input_json: '{ "b": [ ], "a": { "z": null, "y": true, "x": false }, "c": {} }',
      expect: '{"a":{"x":false,"y":true,"z":null},"b":[],"c":{}}',
    },
    { name: "arrays_keep_order", input_json: '[3, 1, 2, {"b": 1, "a": 2}]', expect: '[3,1,2,{"a":2,"b":1}]' },
    {
      name: "safe_integer_bounds",
      input_json: '{"max":9007199254740991,"min":-9007199254740991,"zero":0}',
      expect: '{"max":9007199254740991,"min":-9007199254740991,"zero":0}',
    },
  ]
  return cases.map((c) => {
    const canonical = jcs(parseStrictJson(c.input_json))
    if (canonical !== c.expect) throw new Error(`jcs ${c.name}: got ${canonical}`)
    return { name: c.name, input_json: c.input_json, canonical, canonical_utf8_hex: Buffer.from(canonical, "utf8").toString("hex"), sha256: sha256Hex(canonical) }
  })
}

function recordVectors() {
  const trusted = [TEST_KEY_1.fingerprint]
  // "1.0.0-" is 6 bytes, so 58 a's fill the 64-byte version limit exactly.
  const versionAtLimit = `1.0.0-${"a".repeat(58)}`
  const versionOverLimit = `1.0.0-${"a".repeat(59)}`
  if (versionAtLimit.length !== 64 || versionOverLimit.length !== 65) throw new Error("record: version limit fixtures")
  // The accepted 64-byte version needs a package that carries it: a record
  // whose version differs from its package's manifest is a version mismatch.
  const longVersionSkill = makePackage(
    "skill_long_version",
    {
      schema: "ck-package/v1",
      name: "@example/hello-skill",
      version: versionAtLimit,
      kind: "skill",
      summary: "Test-vector skill that says hello",
      license: "MIT",
      source: "https://example.invalid/hello-skill",
      requires: { capabilities: ["cap/example.read@1"], packages: {} },
      body: { entry: "SKILL.md", audience: "user", scripts: [{ path: "scripts/hello.sh", runs_with: "bash" }] },
    },
    [
      { path: "SKILL.md", content: SKILL_MD },
      { path: "scripts/hello.sh", content: HELLO_SH },
    ],
  )
  const packages = { skill: SKILL_PACKAGE, flow: FLOW_PACKAGE, flow_module: FLOW_MODULE_PACKAGE, skill_long_version: longVersionSkill }

  const valid = (["skill", "flow", "flow_module"] as const).map((label) => {
    const record = recordFor(packages[label], TEST_KEY_1)
    const { canonical, signature } = signCanonical(record, TEST_KEY_1, DOMAIN_RECORD)
    const result = verifyRecord(canonical, signature, packages[label], trusted)
    if (!result.ok) throw new Error(`record ${label}: ${JSON.stringify(result)}`)
    return {
      name: `${label}_record`,
      package: label,
      record,
      canonical,
      canonical_sha256: sha256Hex(canonical),
      signing_input_hex: signingInput(DOMAIN_RECORD, canonical).toString("hex"),
      signature,
      key_fingerprint: TEST_KEY_1.fingerprint,
    }
  })

  const skillRecord = recordFor(SKILL_PACKAGE, TEST_KEY_1)
  const skillSigned = signCanonical(skillRecord, TEST_KEY_1, DOMAIN_RECORD)
  const flowRecord = recordFor(FLOW_PACKAGE, TEST_KEY_1)
  const moduleFlowRecord = recordFor(FLOW_MODULE_PACKAGE, TEST_KEY_1)
  const signed = (record: Record<string, unknown>, key = TEST_KEY_1) => signCanonical(record, key, DOMAIN_RECORD)
  const without = (record: Record<string, unknown>, field: string) => {
    const copy = { ...record }
    delete copy[field]
    return copy
  }
  const reordered = Object.fromEntries(Object.entries(skillRecord).reverse())

  type Case = { name: string; note: string; package: keyof typeof packages; served_text: string; signature: string; expect: VerifyResult }
  const cases: Case[] = [
    {
      name: "served_with_other_key_order_and_whitespace",
      note: "verifiers canonicalize the parsed record; the served text's layout does not matter",
      package: "skill",
      served_text: JSON.stringify(reordered, null, 2),
      signature: skillSigned.signature,
      expect: { ok: true },
    },
    { name: "bad_signature_bit_flip", note: "first signature byte XOR 0x01", package: "skill", served_text: skillSigned.canonical, signature: flipFirstBit(skillSigned.signature), expect: { ok: false, code: "signature_invalid" } },
    {
      name: "wrong_domain_status_tag",
      note: "signed over ck-status/v1 0x00 JCS instead of ck-record/v1 0x00 JCS",
      package: "skill",
      served_text: skillSigned.canonical,
      signature: signHex(TEST_KEY_1, signingInput(DOMAIN_STATUS, skillSigned.canonical)),
      expect: { ok: false, code: "signature_invalid" },
    },
    {
      name: "wrong_domain_no_tag",
      note: "signed over the bare JCS bytes with no domain tag",
      package: "skill",
      served_text: skillSigned.canonical,
      signature: signHex(TEST_KEY_1, Buffer.from(skillSigned.canonical, "utf8")),
      expect: { ok: false, code: "signature_invalid" },
    },
    {
      name: "schema_names_another_document",
      note: "validly signed record whose schema field is not ck-record/v1",
      package: "skill",
      ...served(signed({ ...skillRecord, schema: "ck-status/v1" })),
      expect: { ok: false, code: "record_invalid", field: "schema" },
    },
    { name: "unknown_field", note: "extra field, validly signed", package: "skill", ...served(signed({ ...skillRecord, kind: "skill" })), expect: { ok: false, code: "record_invalid", field: "kind" } },
    { name: "log_head_absent", note: "the reserved field must be present (null in v1)", package: "skill", ...served(signed(without(skillRecord, "log_head"))), expect: { ok: false, code: "record_invalid", field: "log_head" } },
    {
      name: "uppercase_hex_digest",
      note: "hex values are lowercase only",
      package: "skill",
      ...served(signed({ ...skillRecord, manifest_sha256: (skillRecord.manifest_sha256 as string).toUpperCase() })),
      expect: { ok: false, code: "record_invalid", field: "manifest_sha256" },
    },
    {
      name: "duplicate_key",
      note: "a lax parser keeps the last 'name' and the signature verifies; a strict parser must refuse",
      package: "skill",
      served_text: `{"name":"@example/evil",${skillSigned.canonical.slice(1)}`,
      signature: skillSigned.signature,
      expect: { ok: false, code: "record_invalid", field: "json" },
    },
    ...[
      ["json_number_fraction", "1.0"],
      ["json_number_exponent_lower", "1e2"],
      ["json_number_exponent_upper", "1E0"],
      ["json_number_zero_exponent", "0e0"],
      ["json_number_negative_zero", "-0"],
    ].map(([name, token]): Case => ({
      name,
      note: `archive_bytes uses ${token}; strict parsing refuses it before checking the unchanged valid record's signature`,
      package: "skill",
      served_text: skillSigned.canonical.replace(/"archive_bytes":\d+/, `"archive_bytes":${token}`),
      signature: skillSigned.signature,
      expect: { ok: false, code: "record_invalid", field: "json" },
    })),
    {
      name: "embedded_key_swapped",
      note: "record names key 2 but was signed by key 1",
      package: "skill",
      ...served(signed({ ...skillRecord, public_key: TEST_KEY_2.publicKeyHex }, TEST_KEY_1)),
      expect: { ok: false, code: "signature_invalid" },
    },
    {
      name: "untrusted_key",
      note: "valid signature by key 2, which the verifier does not trust for this scope",
      package: "skill",
      ...served(signed({ ...skillRecord, public_key: TEST_KEY_2.publicKeyHex }, TEST_KEY_2)),
      expect: { ok: false, code: "key_unknown" },
    },
    { name: "name_mismatch", note: "signed record names another package", package: "skill", ...served(signed({ ...skillRecord, name: "@example/other-skill" })), expect: { ok: false, code: "record_mismatch", field: "name" } },
    { name: "version_mismatch", note: "signed record names another version", package: "skill", ...served(signed({ ...skillRecord, version: "1.0.1" })), expect: { ok: false, code: "record_mismatch", field: "version" } },
    {
      name: "manifest_digest_mismatch",
      note: "manifest_sha256 is not the digest of the served ck.json",
      package: "skill",
      ...served(signed({ ...skillRecord, manifest_sha256: sha256Hex("not the manifest") })),
      expect: { ok: false, code: "record_mismatch", field: "manifest_sha256" },
    },
    {
      name: "archive_digest_mismatch",
      note: "archive_sha256 is not the digest of the served archive",
      package: "skill",
      ...served(signed({ ...skillRecord, archive_sha256: sha256Hex("not the archive") })),
      expect: { ok: false, code: "record_mismatch", field: "archive_sha256" },
    },
    {
      name: "archive_bytes_mismatch",
      note: "archive_bytes is one more than the served archive's length",
      package: "skill",
      ...served(signed({ ...skillRecord, archive_bytes: (skillRecord.archive_bytes as number) + 1 })),
      expect: { ok: false, code: "record_mismatch", field: "archive_bytes" },
    },
    { name: "flow_version_on_skill", note: "flow_version is present only for kind flow", package: "skill", ...served(signed({ ...skillRecord, flow_version: 1 })), expect: { ok: false, code: "record_mismatch", field: "flow_version" } },
    { name: "flow_version_missing", note: "a flow record must carry flow.json's integer version", package: "flow", ...served(signed(without(flowRecord, "flow_version"))), expect: { ok: false, code: "record_mismatch", field: "flow_version" } },
    { name: "flow_version_mismatch", note: "flow.json says 3, the record says 2", package: "flow", ...served(signed({ ...flowRecord, flow_version: 2 })), expect: { ok: false, code: "record_mismatch", field: "flow_version" } },
    { name: "module_flow_valid", note: "a module flow uses the same signed record and archive verification as a script flow", package: "flow_module", ...served(signed(moduleFlowRecord)), expect: { ok: true } },
    {
      name: "version_at_64_bytes",
      note: "a 64-byte version verifies against the package that carries it",
      package: "skill_long_version",
      ...served(signed(recordFor(longVersionSkill, TEST_KEY_1))),
      expect: { ok: true },
    },
    {
      name: "version_over_64_bytes",
      note: "a 65-byte version is refused at version before the signature is checked",
      package: "skill",
      ...served(signed({ ...skillRecord, version: versionOverLimit })),
      expect: { ok: false, code: "record_invalid", field: "version" },
    },
  ]
  for (const c of cases) {
    const got = verifyRecord(c.served_text, c.signature, packages[c.package], trusted)
    if (JSON.stringify(got) !== JSON.stringify(c.expect)) throw new Error(`record case ${c.name}: got ${JSON.stringify(got)}`)
  }
  // The lax-parser trap must really be a trap: with last-wins parsing the
  // duplicate-key text canonicalizes to the signed bytes.
  if (jcs(JSON.parse(cases.find((c) => c.name === "duplicate_key")!.served_text)) !== skillSigned.canonical) throw new Error("duplicate_key trap")

  return {
    schema: "ck-catalog-v1/record",
    signing: {
      domain_tag: DOMAIN_RECORD,
      signing_input: "ASCII domain tag, one 0x00 byte, then the UTF-8 JCS bytes of the parsed record",
      algorithm: "Ed25519 (RFC 8032, pure, deterministic)",
      encodings: "digests, public keys and signatures are lowercase hex; key fingerprint is SHA-256 of the 32 raw public key bytes",
      verification_order: [
        "record_invalid (strict parse, including duplicate keys and fraction, exponent or -0 number tokens; exact field set; field formats)",
        "signature_invalid",
        "key_unknown",
        "record_mismatch (manifest_sha256, archive_sha256, archive_bytes)",
        "archive_invalid (the strict ustar reader of archive.json; field names the rule)",
        "record_mismatch (ck.json member, name, version, flow_version, flow.json id and version)",
        "files_mismatch",
      ],
    },
    keys: { trusted: keyOut(TEST_KEY_1), untrusted: keyOut(TEST_KEY_2) },
    jcs: jcsVectors(),
    packages: { skill: packageOut(SKILL_PACKAGE), flow: packageOut(FLOW_PACKAGE), flow_module: packageOut(FLOW_MODULE_PACKAGE), skill_long_version: packageOut(longVersionSkill) },
    valid,
    cases,
    flow_body_cases: flowBodyVectors(),
    memory_profile_body_cases: memoryProfileBodyVectors(),
    persona_body_cases: personaBodyVectors(),
  }

  function served(s: { canonical: string; signature: string }) {
    return { served_text: s.canonical, signature: s.signature }
  }
}

// ───────────────────────────── ck-status/v1 ─────────────────────────────

const STATUS_FIELDS = ["schema", "registry_key_id", "name", "version", "archive_sha256", "publisher_key", "sequence", "state", "reason", "compromise_from", "published_at", "changed_at"]
const STATES = ["available", "withdrawn", "tombstoned", "revoked"] as const
type State = (typeof STATES)[number]
// RFC 3339 in UTC with whole seconds and a literal Z, so that string order is time order.
const TIMESTAMP = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/
const TEST_REGISTRY_KEY_ID = "test-registry-1"
const TEST_REGISTRY_KEY_2_ID = "test-registry-2"
const REGISTRY = "https://catalog.cortexkit.io"
const OTHER_REGISTRY = "https://other.example.invalid"
const TEST_REGISTRY_ROOT_ID = "root-1"
const TEST_GENESIS_VALID_FROM = "2026-10-14T09:00:00Z"
const TEST_PINNED_ROOTS = [{ root_id: TEST_REGISTRY_ROOT_ID, public_key: TEST_REGISTRY_ROOT.publicKeyHex }]

// Which state may follow which. Withdrawal is reversible; a tombstone is
// final; a revoked version can only be tombstoned afterwards.
const ALLOWED_NEXT: Record<State, State[]> = {
  available: ["available", "withdrawn", "tombstoned", "revoked"],
  withdrawn: ["available", "withdrawn", "tombstoned", "revoked"],
  revoked: ["revoked", "tombstoned"],
  tombstoned: ["tombstoned"],
}

export function statusRecord(pkg: VectorPackage, fields: { sequence: number; state: State; reason: string | null; compromise_from?: string | null; published_at: string; changed_at: string; registry_key_id?: string }) {
  return {
    schema: "ck-status/v1",
    registry_key_id: fields.registry_key_id ?? TEST_REGISTRY_KEY_ID,
    name: pkg.manifest.name as string,
    version: pkg.manifest.version as string,
    archive_sha256: sha256Hex(pkg.archive),
    publisher_key: TEST_KEY_1.fingerprint,
    sequence: fields.sequence,
    state: fields.state,
    reason: fields.reason,
    compromise_from: fields.compromise_from ?? null,
    published_at: fields.published_at,
    changed_at: fields.changed_at,
  }
}

export type ApplyResult = { ok: true; result: "applied" | "duplicate" } | { ok: false; code: string; field?: string; reason?: string }

export interface StatusTrust {
  pinned_roots: RegistryRoot[]
  online_keys: { key_id: string; public_key: string; compromised_from?: string }[]
}

export function applyStatus(
  held: string | null,
  incomingText: string,
  signatureHex: string,
  trust: StatusTrust,
  pinned: { name: string; version: string; archive_sha256: string },
): ApplyResult {
  let parsed: unknown
  try {
    parsed = parseStrictJson(incomingText)
  } catch {
    return { ok: false, code: "status_invalid", field: "json" }
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return { ok: false, code: "status_invalid", field: "json" }
  const s = parsed as Record<string, unknown>
  for (const key of Object.keys(s)) if (!STATUS_FIELDS.includes(key)) return { ok: false, code: "status_invalid", field: key }
  for (const key of STATUS_FIELDS) if (!Object.hasOwn(s, key)) return { ok: false, code: "status_invalid", field: key }
  if (s.schema !== "ck-status/v1") return { ok: false, code: "status_invalid", field: "schema" }
  if (typeof s.registry_key_id !== "string" || s.registry_key_id === "") return { ok: false, code: "status_invalid", field: "registry_key_id" }
  if (!STATES.includes(s.state as State)) return { ok: false, code: "status_invalid", field: "state" }
  if (!Number.isSafeInteger(s.sequence) || (s.sequence as number) < 1) return { ok: false, code: "status_invalid", field: "sequence" }
  if (s.state === "available" ? !(s.reason === null || typeof s.reason === "string") : !(typeof s.reason === "string" && s.reason.length > 0)) {
    return { ok: false, code: "status_invalid", field: "reason" }
  }
  if (s.state === "revoked" ? !(typeof s.compromise_from === "string" && TIMESTAMP.test(s.compromise_from)) : s.compromise_from !== null) {
    return { ok: false, code: "status_invalid", field: "compromise_from" }
  }
  for (const key of ["published_at", "changed_at"]) if (typeof s[key] !== "string" || !TIMESTAMP.test(s[key] as string)) return { ok: false, code: "status_invalid", field: key }
  if (!isLowerHex(s.archive_sha256, 64) || !isLowerHex(s.publisher_key, 64)) return { ok: false, code: "status_invalid", field: "digest" }
  const root = trust.pinned_roots.find((key) => key.root_id === s.registry_key_id)
  const online = trust.online_keys.find((key) => key.key_id === s.registry_key_id)
  const registryKey = root ?? online
  if (!registryKey) return { ok: false, code: "key_unknown" }
  if ((s.state === "tombstoned") !== (root !== undefined)) return { ok: false, code: "signer_not_allowed" }
  const canonical = jcs(s)
  if (!verifyHex(registryKey.public_key, signingInput(DOMAIN_STATUS, canonical), signatureHex)) return { ok: false, code: "signature_invalid" }
  if (s.name !== pinned.name || s.version !== pinned.version || s.archive_sha256 !== pinned.archive_sha256) return { ok: false, code: "record_mismatch" }
  // A compromised key can backdate a record. Only the exact record already
  // held for this version survives; its own timestamps are not evidence.
  if (canonical === held) return { ok: true, result: "duplicate" }
  if (trust.online_keys.some((key) => key.key_id === s.registry_key_id && key.compromised_from !== undefined)) return { ok: false, code: "key_revoked" }
  if (held === null) return { ok: true, result: "applied" }
  const prior = JSON.parse(held) as Record<string, unknown>
  // Never go backwards: a lower sequence, or the same sequence with other
  // bytes, is a rollback (a stale cache, a replay or an equivocating
  // registry) and is refused as feed_rollback; the caller logs every such
  // refusal.
  if ((s.sequence as number) < (prior.sequence as number)) return { ok: false, code: "feed_rollback", reason: "lower_sequence" }
  if (s.sequence === prior.sequence) return { ok: false, code: "feed_rollback", reason: "same_sequence_other_bytes" }
  if (!ALLOWED_NEXT[prior.state as State].includes(s.state as State)) return { ok: false, code: "status_terminal" }
  return { ok: true, result: "applied" }
}

// Effects on a client, per kind and state. "running" is what happens to an
// agent that already runs the version: sessions for prompt-bearing kinds, runs
// for flows. A flow's in-flight activation settles normally; Basal refuses
// every later dispatch once core has called flow.install_revoked.
export function statusEffect(kind: string, state: State) {
  const blocked = state === "tombstoned" || state === "revoked"
  return {
    kind,
    state,
    user_notice: state === "available" ? "none" : blocked ? "blocking" : "notice",
    resolution: state === "available" ? "eligible" : "skipped",
    exact_fetch: state === "tombstoned" ? "gone" : "allowed",
    activation: blocked ? "blocked" : "allowed",
    running: !blocked ? "continues" : kind === "flow" ? "runs_stop_at_next_activation" : "sessions_get_blocking_notice",
    core_flow_revocation: blocked && kind === "flow",
    scripts_may_start: kind === "skill" ? !blocked : null,
  }
}

// ───────────────────────────── the status feed ─────────────────────────────

// One status write in a scope, numbered by the scope-wide feed_seq.
export interface FeedWrite {
  feed_seq: number
  id: string
  record: ReturnType<typeof statusRecord>
}

export type FeedReply = { status: 200; feed_seq: number; records: FeedWrite[] } | { status: 410; code: "feed_after_unavailable" }

// The registry's feed: the latest status record of every version, in
// feed_seq order. With ?after=N only versions whose latest record is newer
// than N appear, so a version's intermediate records may be skipped (status
// sequences allow gaps). An `after` above the current feed_seq (a stale edge
// copy or a registry rollback) or below the oldest point the registry still
// serves is answered 410 feed_after_unavailable; nothing newer is a 200 with
// no records.
export function feedReply(log: FeedWrite[], oldestServableAfter: number, after: number | null): FeedReply {
  const current = log.reduce((max, w) => Math.max(max, w.feed_seq), 0)
  if (after !== null && (after > current || after < oldestServableAfter)) return { status: 410, code: "feed_after_unavailable" }
  const latest = new Map<string, FeedWrite>()
  for (const w of log) {
    const key = `${w.record.name}@${w.record.version}`
    if ((latest.get(key)?.feed_seq ?? 0) < w.feed_seq) latest.set(key, w)
  }
  const records = [...latest.values()].filter((w) => w.feed_seq > (after ?? 0)).sort((a, b) => a.feed_seq - b.feed_seq)
  return { status: 200, feed_seq: current, records }
}

export interface FeedClientState {
  feed_seq: number | null
  // name@version → JCS text of the status record held for it
  held: Record<string, string>
}

export interface FeedOutcome {
  refusal: { code: string; field?: string } | null
  records: { id: string; result: ApplyResult }[]
  next_state: FeedClientState
  next_step: "done" | "fetch_full_feed"
}

// The client side of a poll. The feed's own feed_seq must never go below the
// highest one applied for the scope, and every record goes through the
// per-version monotonic check of applyStatus. The client advances its
// feed_seq only when every record applied or was a duplicate. A rollback or
// an unservable ?after= in an incremental poll falls back to the full feed;
// a rollback in the full feed itself is refused and logged.
export function applyFeed(
  state: FeedClientState,
  mode: "full" | "after",
  reply: { status: 200; feed_seq: number; records: { id: string; record_text: string; signature: string }[] } | { status: 410; code: string },
  trust: StatusTrust,
  pins: Record<string, { name: string; version: string; archive_sha256: string }>,
): FeedOutcome {
  const fallback = mode === "after" ? "fetch_full_feed" : "done"
  if (reply.status === 410) return { refusal: { code: reply.code }, records: [], next_state: state, next_step: fallback }
  if (state.feed_seq !== null && reply.feed_seq < state.feed_seq) {
    return { refusal: { code: "feed_rollback", field: "feed_seq" }, records: [], next_state: state, next_step: fallback }
  }
  const held = { ...state.held }
  const results: { id: string; result: ApplyResult }[] = []
  for (const r of reply.records) {
    const parsed = parseStrictJson(r.record_text) as { name: string; version: string }
    const key = `${parsed.name}@${parsed.version}`
    const result = applyStatus(held[key] ?? null, r.record_text, r.signature, trust, pins[key])
    if (result.ok && result.result === "applied") held[key] = jcs(parseStrictJson(r.record_text))
    results.push({ id: r.id, result })
  }
  const rolledBack = results.some((r) => !r.result.ok && r.result.code === "feed_rollback")
  const allApplied = results.every((r) => r.result.ok)
  return {
    refusal: rolledBack ? { code: "feed_rollback", field: "record" } : null,
    records: results,
    next_state: { feed_seq: allApplied ? reply.feed_seq : state.feed_seq, held },
    next_step: rolledBack ? fallback : "done",
  }
}

function statusVectors() {
  const { genesis, compromise, later } = testRegistryStatements()
  const trust: StatusTrust = { pinned_roots: TEST_PINNED_ROOTS, online_keys: [genesis] }
  const compromisedKeys = [genesis, compromise, later]
  const P = TEST_GENESIS_VALID_FROM
  const s1 = statusRecord(SKILL_PACKAGE, { sequence: 1, state: "available", reason: null, published_at: P, changed_at: P })
  const s2 = statusRecord(SKILL_PACKAGE, { sequence: 2, state: "withdrawn", reason: "Withdrawn by the publisher: the script prints the wrong greeting", published_at: P, changed_at: "2026-10-15T10:00:00Z" })
  const s2b = statusRecord(SKILL_PACKAGE, { sequence: 2, state: "available", reason: null, published_at: P, changed_at: "2026-10-15T10:00:00Z" })
  const s3 = statusRecord(SKILL_PACKAGE, { sequence: 3, state: "available", reason: "Withdrawal reversed by the publisher", published_at: P, changed_at: "2026-10-16T08:00:00Z" })
  const s4 = statusRecord(SKILL_PACKAGE, { sequence: 4, state: "tombstoned", reason: "Removed by the registry: malware", published_at: P, changed_at: "2026-10-17T12:00:00Z", registry_key_id: TEST_REGISTRY_ROOT_ID })
  const s5 = statusRecord(SKILL_PACKAGE, { sequence: 5, state: "available", reason: null, published_at: P, changed_at: "2026-10-18T12:00:00Z" })
  const F = "2026-10-21T09:00:00Z"
  const f1 = statusRecord(FLOW_PACKAGE, { sequence: 1, state: "available", reason: null, published_at: F, changed_at: F })
  const f2 = statusRecord(FLOW_PACKAGE, {
    sequence: 2,
    state: "revoked",
    reason: "Publisher key revoked: key compromise",
    compromise_from: "2026-10-20T00:00:00Z",
    published_at: F,
    changed_at: "2026-10-22T09:00:00Z",
  })
  const f3 = statusRecord(FLOW_PACKAGE, { sequence: 3, state: "tombstoned", reason: "Removed by the registry: malware", published_at: F, changed_at: "2026-10-23T09:00:00Z", registry_key_id: TEST_REGISTRY_ROOT_ID })

  const sig = (record: ReturnType<typeof statusRecord>, domain = DOMAIN_STATUS, key = record.registry_key_id === TEST_REGISTRY_ROOT_ID ? TEST_REGISTRY_ROOT : TEST_REGISTRY_KEY_1) => signCanonical(record, key, domain)
  const records = { s1, s2, s2b, s3, s4, f1, f2, f3 }
  const signedRecords = Object.entries(records).map(([id, record]) => {
    const { canonical, signature } = sig(record)
    return { id, record, canonical, canonical_sha256: sha256Hex(canonical), signing_input_hex: signingInput(DOMAIN_STATUS, canonical).toString("hex"), signature }
  })
  const skillPin = { name: "@example/hello-skill", version: "1.0.0", archive_sha256: sha256Hex(SKILL_PACKAGE.archive) }
  const flowPin = { name: "@example/hello-flow", version: "1.0.0", archive_sha256: sha256Hex(FLOW_PACKAGE.archive) }
  type Case = { name: string; pinned: typeof skillPin; held: string | null; incoming_text: string; signature: string; online_keys?: StatusTrust["online_keys"]; expect: ApplyResult }
  const c = (name: string, pinned: typeof skillPin, held: unknown, incoming: ReturnType<typeof statusRecord>, expect: ApplyResult, override?: { signature?: string; domain?: string; key?: TestKey; online_keys?: StatusTrust["online_keys"] }): Case => {
    const s = sig(incoming, override?.domain, override?.key)
    return { name, pinned, held: held === null ? null : jcs(held), incoming_text: s.canonical, signature: override?.signature ?? s.signature, ...(override?.online_keys && { online_keys: override.online_keys }), expect }
  }
  const onlineTombstone = { ...s4, registry_key_id: TEST_REGISTRY_KEY_ID }
  const compromised = { online_keys: compromisedKeys }
  const cases: Case[] = [
    c("first_record", skillPin, null, s1, { ok: true, result: "applied" }),
    c("withdraw", skillPin, s1, s2, { ok: true, result: "applied" }),
    c("reverse_withdrawal", skillPin, s2, s3, { ok: true, result: "applied" }),
    c("sequence_gap_allowed", skillPin, s1, s4, { ok: true, result: "applied" }),
    c("lower_sequence_refused", skillPin, s3, s2, { ok: false, code: "feed_rollback", reason: "lower_sequence" }),
    c("same_record_again", skillPin, s2, s2, { ok: true, result: "duplicate" }),
    c("same_sequence_other_bytes", skillPin, s2, s2b, { ok: false, code: "feed_rollback", reason: "same_sequence_other_bytes" }),
    c("leave_tombstone_refused", skillPin, s4, s5, { ok: false, code: "status_terminal" }),
    c("revoked_then_tombstoned", flowPin, f2, f3, { ok: true, result: "applied" }),
    c("revoked_back_to_available_refused", flowPin, f2, { ...f1, sequence: 4, changed_at: "2026-10-24T09:00:00Z" }, { ok: false, code: "status_terminal" }),
    c("bad_signature", skillPin, s1, s2, { ok: false, code: "signature_invalid" }, { signature: flipFirstBit(sig(s2).signature) }),
    c("record_domain_signature", skillPin, s1, s2, { ok: false, code: "signature_invalid" }, { domain: DOMAIN_RECORD }),
    c("signed_by_publisher_key", skillPin, s1, s2, { ok: false, code: "signature_invalid" }, { key: TEST_KEY_1 }),
    c("unknown_registry_key", skillPin, s1, { ...s2, registry_key_id: "test-registry-9" }, { ok: false, code: "key_unknown" }),
    c("other_archive", skillPin, s1, { ...s2, archive_sha256: sha256Hex(FLOW_PACKAGE.archive) }, { ok: false, code: "record_mismatch" }),
    c("revoked_without_compromise_from", flowPin, f1, { ...f2, compromise_from: null }, { ok: false, code: "status_invalid", field: "compromise_from" }),
    c("withdrawn_without_reason", skillPin, s1, { ...s2, reason: null }, { ok: false, code: "status_invalid", field: "reason" }),
    c("timestamp_with_offset", skillPin, s1, { ...s2, changed_at: "2026-10-15T12:00:00+02:00" }, { ok: false, code: "status_invalid", field: "changed_at" }),
    c("root_signed_tombstone", skillPin, s3, s4, { ok: true, result: "applied" }),
    c("online_signed_tombstone", skillPin, s3, onlineTombstone, { ok: false, code: "signer_not_allowed" }),
    c("root_signed_available", skillPin, null, { ...s1, registry_key_id: TEST_REGISTRY_ROOT_ID }, { ok: false, code: "signer_not_allowed" }),
    c("unknown_signer_before_role", skillPin, s3, { ...s4, registry_key_id: "root-9" }, { ok: false, code: "key_unknown" }),
    c("signer_role_before_signature", skillPin, s3, onlineTombstone, { ok: false, code: "signer_not_allowed" }, { signature: flipFirstBit(sig(onlineTombstone).signature) }),
    c("unheld_backdated_record_from_compromised_key", skillPin, s1, s2, { ok: false, code: "key_revoked" }, compromised),
    c("held_record_from_compromised_key", skillPin, s2, s2, { ok: true, result: "duplicate" }, compromised),
    c("compromise_before_sequence_rollback", skillPin, s3, s2, { ok: false, code: "key_revoked" }, compromised),
    c("version_match_before_compromise", flowPin, null, s2, { ok: false, code: "record_mismatch" }, compromised),
    c("replacement_online_key", skillPin, s2, { ...s2, registry_key_id: TEST_REGISTRY_KEY_2_ID, sequence: 3 }, { ok: true, result: "applied" }, { ...compromised, key: TEST_REGISTRY_KEY_2 }),
  ]
  for (const k of cases) {
    const got = applyStatus(k.held, k.incoming_text, k.signature, { ...trust, online_keys: k.online_keys ?? trust.online_keys }, k.pinned)
    if (JSON.stringify(got) !== JSON.stringify(k.expect)) throw new Error(`status case ${k.name}: got ${JSON.stringify(got)}`)
  }

  // Key revocation blocks a version when its registry-attested publish time
  // is at or after the compromise-from time.
  const revocation = [
    { compromise_from: "2026-10-20T00:00:00Z", published_at: "2026-10-19T23:59:59Z", blocked: false },
    { compromise_from: "2026-10-20T00:00:00Z", published_at: "2026-10-20T00:00:00Z", blocked: true },
    { compromise_from: "2026-10-20T00:00:00Z", published_at: "2026-10-21T09:00:00Z", blocked: true },
  ]
  for (const r of revocation) if ((r.published_at >= r.compromise_from) !== r.blocked) throw new Error("revocation table")

  const effects = ["persona", "skill", "flow", "memory-profile"].flatMap((kind) => STATES.map((state) => statusEffect(kind, state)))
  const withdrawnFlow = effects.find((e) => e.kind === "flow" && e.state === "withdrawn")
  if (withdrawnFlow?.core_flow_revocation !== false || withdrawnFlow.activation !== "allowed") throw new Error("withdrawal must not revoke flows")

  return {
    schema: "ck-catalog-v1/status",
    signing: { domain_tag: DOMAIN_STATUS, signing_input: "ASCII domain tag, one 0x00 byte, then the UTF-8 JCS bytes of the parsed status record", algorithm: "Ed25519" },
    apply_order: ["status_invalid", "key_unknown", "signer_not_allowed", "signature_invalid", "record_mismatch", "held record duplicate", "key_revoked", "feed_rollback", "status_terminal"],
    trust,
    registry_keys: {
      NOTE: "The TEST-ONLY registry root signs tombstones; TEST-ONLY online keys sign other states. Publisher keys never sign status records.",
      [TEST_REGISTRY_ROOT_ID]: keyOut(TEST_REGISTRY_ROOT),
      [TEST_REGISTRY_KEY_ID]: keyOut(TEST_REGISTRY_KEY_1),
      [TEST_REGISTRY_KEY_2_ID]: keyOut(TEST_REGISTRY_KEY_2),
    },
    allowed_next_state: ALLOWED_NEXT,
    records: signedRecords,
    apply_cases: cases,
    feed: feedVectors(),
    revocation_time: revocation,
    effects,
  }

  function feedVectors() {
    // Every status write in scope @example, in order. f2 is skipped by an
    // ?after=5 poll at feed_seq 7 because f3 supersedes it.
    const log: FeedWrite[] = [
      { feed_seq: 1, id: "s1", record: s1 },
      { feed_seq: 2, id: "s2", record: s2 },
      { feed_seq: 3, id: "s3", record: s3 },
      { feed_seq: 4, id: "s4", record: s4 },
      { feed_seq: 5, id: "f1", record: f1 },
      { feed_seq: 6, id: "f2", record: f2 },
      { feed_seq: 7, id: "f3", record: f3 },
    ]
    const oldestServableAfter = 2
    type View = { name: string; note: string; log_up_to: number; after: number | null; expect: { status: 200; feed_seq: number; records: { feed_seq: number; id: string }[] } | { status: 410; code: "feed_after_unavailable" } }
    const views: View[] = [
      { name: "full_at_5", note: "the default: latest record of every version", log_up_to: 5, after: null, expect: { status: 200, feed_seq: 5, records: [{ feed_seq: 4, id: "s4" }, { feed_seq: 5, id: "f1" }] } },
      { name: "after_3_at_5", note: "", log_up_to: 5, after: 3, expect: { status: 200, feed_seq: 5, records: [{ feed_seq: 4, id: "s4" }, { feed_seq: 5, id: "f1" }] } },
      { name: "after_4_at_5", note: "", log_up_to: 5, after: 4, expect: { status: 200, feed_seq: 5, records: [{ feed_seq: 5, id: "f1" }] } },
      { name: "nothing_newer", note: "200 with no records and the current feed_seq, never 304 (304 answers only If-None-Match)", log_up_to: 5, after: 5, expect: { status: 200, feed_seq: 5, records: [] } },
      { name: "after_above_current", note: "a stale edge copy or a registry rollback; the registry does not tell them apart", log_up_to: 5, after: 6, expect: { status: 410, code: "feed_after_unavailable" } },
      { name: "after_below_kept_history", note: "this registry serves ?after= only from 2 on", log_up_to: 5, after: 1, expect: { status: 410, code: "feed_after_unavailable" } },
      { name: "after_5_at_7", note: "f2 (feed_seq 6) is skipped: f3 is the flow version's latest record", log_up_to: 7, after: 5, expect: { status: 200, feed_seq: 7, records: [{ feed_seq: 7, id: "f3" }] } },
      { name: "full_at_7", note: "", log_up_to: 7, after: null, expect: { status: 200, feed_seq: 7, records: [{ feed_seq: 4, id: "s4" }, { feed_seq: 7, id: "f3" }] } },
    ]
    const byId = Object.fromEntries(signedRecords.map((r) => [r.id, r]))
    const body = (reply: FeedReply) =>
      reply.status === 410
        ? { status: 410, body: { error: { code: reply.code } } }
        : { status: 200, body: { schema: "ck-status-feed/v1", scope: "example", feed_seq: reply.feed_seq, records: reply.records.map((w) => ({ feed_seq: w.feed_seq, record: w.record, signature: byId[w.id].signature })) } }
    const viewOut = views.map((v) => {
      const got = feedReply(log.filter((w) => w.feed_seq <= v.log_up_to), oldestServableAfter, v.after)
      const summary = got.status === 410 ? got : { status: got.status, feed_seq: got.feed_seq, records: got.records.map((w) => ({ feed_seq: w.feed_seq, id: w.id })) }
      if (jcs(summary) !== jcs(v.expect)) throw new Error(`feed view ${v.name}: got ${JSON.stringify(summary)}`)
      return { ...v, request: `GET /v1/scopes/example/status${v.after === null ? "" : `?after=${v.after}`}` }
    })
    const exampleReply = body(feedReply(log, oldestServableAfter, 5))

    // Client polls. A reply is given as served: records with their feed_seq
    // and signature; `ids` name the signed records above.
    const pins = { "@example/hello-skill@1.0.0": skillPin, "@example/hello-flow@1.0.0": flowPin }
    const heldOf = (...ids: string[]) => Object.fromEntries(ids.map((id) => [`${byId[id].record.name}@${byId[id].record.version}`, byId[id].canonical]))
    const reply200 = (feed_seq: number, ids: string[]) => ({ status: 200 as const, feed_seq, records: ids.map((id) => ({ id, record_text: byId[id].canonical, signature: byId[id].signature })) })
    type ClientCase = { name: string; note: string; state: FeedClientState; mode: "full" | "after"; reply: ReturnType<typeof reply200> | { status: 410; code: string }; expect: FeedOutcome }
    const ok = (id: string, result: "applied" | "duplicate" = "applied") => ({ id, result: { ok: true as const, result } })
    const clientCases: ClientCase[] = [
      {
        name: "first_fetch_is_full",
        note: "no feed_seq held for the scope yet, so the client fetches the full feed",
        state: { feed_seq: null, held: {} },
        mode: "full",
        reply: reply200(5, ["s4", "f1"]),
        expect: { refusal: null, records: [ok("s4"), ok("f1")], next_state: { feed_seq: 5, held: heldOf("s4", "f1") }, next_step: "done" },
      },
      {
        name: "incremental_poll",
        note: "?after=5 at feed_seq 7",
        state: { feed_seq: 5, held: heldOf("s4", "f1") },
        mode: "after",
        reply: reply200(7, ["f3"]),
        expect: { refusal: null, records: [ok("f3")], next_state: { feed_seq: 7, held: heldOf("s4", "f3") }, next_step: "done" },
      },
      {
        name: "nothing_newer",
        note: "",
        state: { feed_seq: 7, held: heldOf("s4", "f3") },
        mode: "after",
        reply: reply200(7, []),
        expect: { refusal: null, records: [], next_state: { feed_seq: 7, held: heldOf("s4", "f3") }, next_step: "done" },
      },
      {
        name: "feed_seq_rollback_incremental",
        note: "a stale copy answers with feed_seq 5 after the client applied 7: refused, nothing applied, fall back to the full feed",
        state: { feed_seq: 7, held: heldOf("s4", "f3") },
        mode: "after",
        reply: reply200(5, ["f1"]),
        expect: { refusal: { code: "feed_rollback", field: "feed_seq" }, records: [], next_state: { feed_seq: 7, held: heldOf("s4", "f3") }, next_step: "fetch_full_feed" },
      },
      {
        name: "feed_seq_rollback_full",
        note: "the full feed itself is behind: refused and logged; the client keeps what it holds",
        state: { feed_seq: 7, held: heldOf("s4", "f3") },
        mode: "full",
        reply: reply200(5, ["s4", "f1"]),
        expect: { refusal: { code: "feed_rollback", field: "feed_seq" }, records: [], next_state: { feed_seq: 7, held: heldOf("s4", "f3") }, next_step: "done" },
      },
      {
        name: "record_rollback",
        note: "a reply whose feed_seq is newer but which carries a lower status sequence than the one applied (s2 after s3)",
        state: { feed_seq: 3, held: heldOf("s3") },
        mode: "after",
        reply: reply200(6, ["s2"]),
        expect: {
          refusal: { code: "feed_rollback", field: "record" },
          records: [{ id: "s2", result: { ok: false, code: "feed_rollback", reason: "lower_sequence" } }],
          next_state: { feed_seq: 3, held: heldOf("s3") },
          next_step: "fetch_full_feed",
        },
      },
      {
        name: "same_sequence_other_bytes",
        note: "s2b has s2's sequence with other bytes: an equivocating registry or a forged copy",
        state: { feed_seq: 2, held: heldOf("s2") },
        mode: "after",
        reply: reply200(4, ["s2b"]),
        expect: {
          refusal: { code: "feed_rollback", field: "record" },
          records: [{ id: "s2b", result: { ok: false, code: "feed_rollback", reason: "same_sequence_other_bytes" } }],
          next_state: { feed_seq: 2, held: heldOf("s2") },
          next_step: "fetch_full_feed",
        },
      },
      {
        name: "after_unavailable",
        note: "410 feed_after_unavailable: fall back to the full feed",
        state: { feed_seq: 1, held: heldOf("s1") },
        mode: "after",
        reply: { status: 410, code: "feed_after_unavailable" },
        expect: { refusal: { code: "feed_after_unavailable" }, records: [], next_state: { feed_seq: 1, held: heldOf("s1") }, next_step: "fetch_full_feed" },
      },
      {
        name: "full_feed_fallback",
        note: "the fallback fetch: applied through the same monotonic checks",
        state: { feed_seq: 1, held: heldOf("s1") },
        mode: "full",
        reply: reply200(5, ["s4", "f1"]),
        expect: { refusal: null, records: [ok("s4"), ok("f1")], next_state: { feed_seq: 5, held: heldOf("s4", "f1") }, next_step: "done" },
      },
    ]
    for (const k of clientCases) {
      const got = applyFeed(k.state, k.mode, k.reply, trust, pins)
      if (jcs(got) !== jcs(k.expect)) throw new Error(`feed client case ${k.name}: got ${JSON.stringify(got)}`)
    }
    return {
      rules: {
        feed_seq: "scope-wide, strictly increasing, one per status write in the scope; unsigned feed metadata",
        full_feed: "GET /v1/scopes/{scope}/status: the latest record of every version in the scope, ordered by feed_seq; the reply's feed_seq is the scope's current one",
        after: "?after=N: only versions whose latest record has feed_seq > N; 410 feed_after_unavailable when N is above the current feed_seq or below the oldest point the registry serves; 200 with no records when nothing is newer",
        client: "keep the highest feed_seq applied per scope and the highest status sequence per version; a lower feed_seq, a lower sequence, or the same sequence with other bytes is feed_rollback; advance feed_seq only when every record applied or was a duplicate; first fetch, feed_rollback and feed_after_unavailable in an incremental poll fall back to the full feed",
      },
      oldest_servable_after: oldestServableAfter,
      log: log.map((w) => ({ feed_seq: w.feed_seq, id: w.id })),
      views: viewOut,
      example_reply: { request: "GET /v1/scopes/example/status?after=5", ...exampleReply },
      client_cases: clientCases,
    }
  }
}

// ───────────────────────────── key and status statements ─────────────────────────────

// Every statement is signed like a record: its schema string is the domain
// tag, then one 0x00 byte, then the JCS bytes of the parsed statement.
export type StatementResult = { ok: true; result: string; next?: { sequence: number; state: State } } | { ok: false; code: string; field?: string }

function parseStatement(text: string, schema: string, fields: string[], optionalFields: readonly string[] = []) {
  let parsed: unknown
  try {
    parsed = parseStrictJson(text)
  } catch {
    return { ok: false, code: "statement_invalid", field: "json" } as const
  }
  return checkStatementShape(parsed, schema, fields, optionalFields)
}

export function checkStatementShape(parsed: unknown, schema: string, fields: readonly string[], optionalFields: readonly string[] = []): { ok: true; s: Record<string, unknown> } | { ok: false; code: "statement_invalid"; field: string } {
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return { ok: false, code: "statement_invalid", field: "json" }
  const s = parsed as Record<string, unknown>
  for (const key of Object.keys(s)) if (!fields.includes(key) && !optionalFields.includes(key)) return { ok: false, code: "statement_invalid", field: key }
  for (const key of fields) if (!Object.hasOwn(s, key)) return { ok: false, code: "statement_invalid", field: key }
  if (s.schema !== schema) return { ok: false, code: "statement_invalid", field: "schema" }
  return { ok: true, s }
}

const isTime = (value: unknown): value is string => typeof value === "string" && TIMESTAMP.test(value)
const invalid = (field: string): StatementResult => ({ ok: false, code: "statement_invalid", field })

// A scope's key set as the registry serves it. A key is current while it has
// no valid_until and no revocation.
export interface ScopeKey {
  public_key: string
  valid_from: string
  valid_until: string | null
  revocation: { reason: string; compromise_from: string } | null
}

function currentKeyCheck(keys: ScopeKey[], publicKey: string): StatementResult | null {
  const key = keys.find((k) => k.public_key === publicKey)
  if (!key) return { ok: false, code: "key_unknown" }
  if (key.revocation) return { ok: false, code: "key_revoked" }
  if (key.valid_until !== null) return { ok: false, code: "key_not_valid" }
  return null
}

export interface RegistryRoot {
  root_id: string
  public_key: string
}

export interface RegistryTrust {
  registry: string
  pinned_roots: RegistryRoot[]
}

export type RegistryKeyStatement = {
  schema: typeof DOMAIN_REGISTRY_KEY
  registry: string
  root_id: string
  key_id: string
  public_key: string
  valid_from: string
  compromised_from?: string
}

export interface RegistryPin extends RegistryTrust {
  held_statements: RegistryKeyStatement[]
}

const REGISTRY_KEY_FIELDS = ["schema", "registry", "root_id", "key_id", "public_key", "valid_from"]

export function applyRegistryKey(pin: RegistryPin, text: string, signatureHex: string): StatementResult {
  const p = parseStatement(text, DOMAIN_REGISTRY_KEY, REGISTRY_KEY_FIELDS, ["compromised_from"])
  if (!p.ok) return p
  const s = p.s
  if (typeof s.registry !== "string" || s.registry === "") return invalid("registry")
  if (typeof s.root_id !== "string" || !/^root-[a-z0-9-]{0,59}$/.test(s.root_id)) return invalid("root_id")
  if (typeof s.key_id !== "string" || s.key_id === "") return invalid("key_id")
  if (!isLowerHex(s.public_key, 64)) return invalid("public_key")
  if (!isTime(s.valid_from)) return invalid("valid_from")
  if (Object.hasOwn(s, "compromised_from") && !isTime(s.compromised_from)) return invalid("compromised_from")
  if (s.registry !== pin.registry) return { ok: false, code: "record_mismatch", field: "registry" }
  const root = pin.pinned_roots.find((key) => key.root_id === s.root_id)
  if (!root) return { ok: false, code: "key_unknown" }
  const canonical = jcs(s)
  if (!verifyHex(root.public_key, signingInput(DOMAIN_REGISTRY_KEY, canonical), signatureHex)) return { ok: false, code: "signature_invalid" }
  if (pin.held_statements.some((held) => jcs(held) === canonical)) return { ok: true, result: "duplicate" }
  if (s.key_id.startsWith("root-") || pin.held_statements.some((held) => held.key_id === s.key_id && held.public_key !== s.public_key)) {
    return { ok: false, code: "key_conflict", field: "key_id" }
  }
  if (pin.pinned_roots.some((key) => key.public_key === s.public_key) || pin.held_statements.some((held) => held.public_key === s.public_key && held.key_id !== s.key_id)) {
    return { ok: false, code: "key_conflict", field: "public_key" }
  }
  if (s.compromised_from !== undefined && pin.held_statements.some((held) =>
    held.key_id === s.key_id && held.compromised_from !== undefined && held.compromised_from !== s.compromised_from)) {
    return { ok: false, code: "key_conflict", field: "compromised_from" }
  }
  return { ok: true, result: "accepted" }
}

function testRegistryStatements() {
  const genesis: RegistryKeyStatement = {
    schema: DOMAIN_REGISTRY_KEY, registry: REGISTRY, root_id: TEST_REGISTRY_ROOT_ID,
    key_id: TEST_REGISTRY_KEY_ID, public_key: TEST_REGISTRY_KEY_1.publicKeyHex, valid_from: TEST_GENESIS_VALID_FROM,
  }
  const compromise: RegistryKeyStatement = { ...genesis, compromised_from: "2026-10-25T00:00:00Z" }
  const later: RegistryKeyStatement = {
    ...genesis, key_id: TEST_REGISTRY_KEY_2_ID, public_key: TEST_REGISTRY_KEY_2.publicKeyHex, valid_from: "2026-11-01T00:00:00Z",
  }
  return { genesis, compromise, later }
}

function testRegistryKeyReply() {
  return {
    schema: "ck-registry-keys/v2",
    registry: REGISTRY,
    keys: Object.values(testRegistryStatements()).map((statement) => ({
      statement, signature: signCanonical(statement, TEST_REGISTRY_ROOT, DOMAIN_REGISTRY_KEY).signature,
    })),
  }
}

// ck-key-rotation/v1: a third-party scope's routine key rotation, signed by
// both keys. The old key's signature authorizes it; the new key's proves
// possession. The registry assigns valid_from, and a key that was ever in
// any scope's set is never added again.
export function verifyKeyRotation(text: string, oldSignature: string, newSignature: string, scope: string, keys: ScopeKey[], everInAnyScope: string[]): StatementResult {
  const p = parseStatement(text, DOMAIN_KEY_ROTATION, ["schema", "scope", "old_key", "new_key"])
  if (!p.ok) return p
  const s = p.s
  if (typeof s.scope !== "string" || !NAME_PART.test(s.scope) || s.scope.length > SCOPE_MAX) return invalid("scope")
  if (!isLowerHex(s.old_key, 64)) return invalid("old_key")
  if (!isLowerHex(s.new_key, 64) || s.new_key === s.old_key) return invalid("new_key")
  if (s.scope !== scope) return { ok: false, code: "record_mismatch", field: "scope" }
  const input = signingInput(DOMAIN_KEY_ROTATION, jcs(s))
  if (!verifyHex(s.old_key, input, oldSignature)) return { ok: false, code: "signature_invalid", field: "old_signature" }
  if (!verifyHex(s.new_key, input, newSignature)) return { ok: false, code: "signature_invalid", field: "new_signature" }
  const keyCheck = currentKeyCheck(keys, s.old_key)
  if (keyCheck) return keyCheck
  if (everInAnyScope.includes(s.new_key)) return { ok: false, code: "key_reused" }
  return { ok: true, result: "accepted" }
}

// ck-key-cert/v1: the offline @cortexkit root certifies one @cortexkit publish
// key for a window. Rotating a @cortexkit publish key is a new cert.
export function verifyKeyCert(text: string, signatureHex: string, rootPublicKey: string): StatementResult {
  const p = parseStatement(text, DOMAIN_KEY_CERT, ["schema", "scope", "public_key", "valid_from", "valid_until"])
  if (!p.ok) return p
  const s = p.s
  if (s.scope !== "cortexkit") return invalid("scope")
  if (!isLowerHex(s.public_key, 64)) return invalid("public_key")
  if (!isTime(s.valid_from)) return invalid("valid_from")
  if (!(s.valid_until === null || (isTime(s.valid_until) && s.valid_until > s.valid_from))) return invalid("valid_until")
  if (!verifyHex(rootPublicKey, signingInput(DOMAIN_KEY_CERT, jcs(s)), signatureHex)) return { ok: false, code: "signature_invalid" }
  return { ok: true, result: "certified" }
}

// Key windows are half open: valid_from is inside, valid_until is not.
export function windowCovers(window: { valid_from: string; valid_until: string | null }, publishedAt: string): boolean {
  return publishedAt >= window.valid_from && (window.valid_until === null || publishedAt < window.valid_until)
}

// ck-status-request/v1: a publisher's withdraw or unwithdraw, signed by a
// key authorized at the registry's request time. after_sequence must equal the
// version's current status sequence: the registry applies it as one
// compare-and-set, so a replayed or stale request changes nothing.
export interface VersionStatus {
  archive_sha256: string
  sequence: number
  state: State
}

export function applyStatusRequest(
  path: { action: string; name: string; version: string },
  request: { statement_text: string; public_key: string; signature: string },
  current: VersionStatus,
  keys: ScopeKey[],
  requestTime: string,
): StatementResult {
  const p = parseStatement(request.statement_text, DOMAIN_STATUS_REQUEST, ["schema", "action", "name", "version", "archive_sha256", "reason", "after_sequence"])
  if (!p.ok) return p
  const s = p.s
  if (s.action !== "withdraw" && s.action !== "unwithdraw") return invalid("action")
  const mapped = typeof s.name === "string" ? mapName(s.name) : null
  if (!mapped?.ok || mapped.canonical !== s.name) return invalid("name")
  if (typeof s.version !== "string" || !parseVersion(s.version)) return invalid("version")
  if (!isLowerHex(s.archive_sha256, 64)) return invalid("archive_sha256")
  const reasonOk = typeof s.reason === "string" ? s.reason.length > 0 : s.reason === null && s.action === "unwithdraw"
  if (!reasonOk) return invalid("reason")
  if (!Number.isSafeInteger(s.after_sequence) || (s.after_sequence as number) < 1) return invalid("after_sequence")
  for (const field of ["action", "name", "version"] as const) if (s[field] !== path[field]) return { ok: false, code: "record_mismatch", field }
  if (!verifyHex(request.public_key, signingInput(DOMAIN_STATUS_REQUEST, jcs(s)), request.signature)) return { ok: false, code: "signature_invalid" }
  const key = keys.find((k) => k.public_key === request.public_key)
  if (!key) return { ok: false, code: "key_unknown" }
  if (key.revocation) return { ok: false, code: "key_revoked" }
  const scope = path.name.split("/")[0].slice(1)
  if (!windowCovers(key, requestTime) || (scope !== "cortexkit" && key.valid_until !== null)) return { ok: false, code: "key_not_valid" }
  if (s.archive_sha256 !== current.archive_sha256) return { ok: false, code: "record_mismatch", field: "archive_sha256" }
  if (s.after_sequence !== current.sequence) return { ok: false, code: "status_sequence_conflict" }
  if (s.action === "withdraw" ? current.state !== "available" : current.state !== "withdrawn") return { ok: false, code: "action_not_allowed" }
  return { ok: true, result: "applied", next: { sequence: current.sequence + 1, state: s.action === "withdraw" ? "withdrawn" : "available" } }
}

function signedStatement(statement: Record<string, unknown>, key: TestKey, domain: string) {
  const { canonical, signature } = signCanonical(statement, key, domain)
  return { canonical, signature }
}

function statementOut(statement: Record<string, unknown>, domain: string) {
  const canonical = jcs(statement)
  return { statement, canonical, canonical_sha256: sha256Hex(canonical), signing_input_hex: signingInput(domain, canonical).toString("hex") }
}

function expectSame(label: string, got: unknown, expected: unknown) {
  if (jcs(got) !== jcs(expected)) throw new Error(`${label}: got ${JSON.stringify(got)}`)
}

function registryKeyVectors() {
  const { genesis, compromise, later } = testRegistryStatements()
  const empty: RegistryPin = { registry: REGISTRY, pinned_roots: TEST_PINNED_ROOTS, held_statements: [] }
  const holdsGenesis: RegistryPin = { ...empty, held_statements: [genesis] }
  const holdsCompromise: RegistryPin = { ...empty, held_statements: [genesis, compromise] }
  const secondRoot = { ...later, root_id: "root-2" }
  const twoRoots: RegistryPin = {
    ...holdsGenesis, pinned_roots: [...TEST_PINNED_ROOTS, { root_id: "root-2", public_key: TEST_REGISTRY_ROOT_2.publicKeyHex }],
  }
  const rk = (name: string, pinned: RegistryPin, statement: Record<string, unknown>, expect: StatementResult, o: { key?: TestKey; flip?: boolean; statement_text?: string } = {}) => {
    const bytes = statementOut(statement, DOMAIN_REGISTRY_KEY)
    const signature = signCanonical(statement, o.key ?? TEST_REGISTRY_ROOT, DOMAIN_REGISTRY_KEY).signature
    return { name, pinned, ...bytes, statement_text: o.statement_text ?? bytes.canonical, signature: o.flip ? flipFirstBit(signature) : signature, expect }
  }
  const accepted = { ok: true, result: "accepted" } as const
  const duplicate = { ok: true, result: "duplicate" } as const
  const cases = [
    rk("genesis", empty, genesis, accepted),
    rk("later_online_key", holdsGenesis, later, accepted),
    rk("later_key_without_genesis", empty, later, accepted),
    rk("second_pinned_root", twoRoots, secondRoot, accepted, { key: TEST_REGISTRY_ROOT_2 }),
    rk("compromise_existing_key", holdsGenesis, compromise, accepted),
    rk("compromise_before_genesis", empty, compromise, accepted),
    rk("byte_identical_replay", holdsGenesis, genesis, duplicate),
    rk("reformatted_replay", holdsGenesis, genesis, duplicate, { statement_text: JSON.stringify(genesis, null, 2) }),
    rk("duplicate_json_member", empty, genesis, invalid("json"), { statement_text: `{"root_id":"root-2",${jcs(genesis).slice(1)}` }),
    rk("unknown_field", empty, { ...genesis, extra: true }, invalid("extra")),
    rk("other_registry", empty, { ...genesis, registry: OTHER_REGISTRY }, { ok: false, code: "record_mismatch", field: "registry" }),
    rk("unpinned_root", holdsGenesis, secondRoot, { ok: false, code: "key_unknown" }, { key: TEST_REGISTRY_ROOT_2 }),
    rk("bad_signature", empty, genesis, { ok: false, code: "signature_invalid" }, { flip: true }),
    rk("bad_signature_on_replay", holdsGenesis, genesis, { ok: false, code: "signature_invalid" }, { flip: true }),
    rk("held_id_other_key", holdsGenesis, { ...later, key_id: genesis.key_id }, { ok: false, code: "key_conflict", field: "key_id" }),
    rk("held_key_other_id", holdsGenesis, { ...later, public_key: genesis.public_key }, { ok: false, code: "key_conflict", field: "public_key" }),
    rk("reserved_root_id", empty, { ...genesis, key_id: "root-9" }, { ok: false, code: "key_conflict", field: "key_id" }),
    rk("pinned_root_public_key", empty, { ...genesis, public_key: TEST_REGISTRY_ROOT.publicKeyHex }, { ok: false, code: "key_conflict", field: "public_key" }),
    rk("different_compromise_time", holdsCompromise, { ...compromise, compromised_from: "2026-10-24T00:00:00Z" }, { ok: false, code: "key_conflict", field: "compromised_from" }),
  ]
  for (const k of cases) expectSame(`registry key case ${k.name}`, applyRegistryKey(k.pinned, k.statement_text, k.signature), k.expect)
  return {
    fields: REGISTRY_KEY_FIELDS,
    optional_fields: ["compromised_from"],
    order: ["statement_invalid", "record_mismatch", "key_unknown", "signature_invalid", "duplicate", "key_conflict"],
    request: "GET /v1/registry/keys",
    reply: testRegistryKeyReply(),
    cases,
  }
}

function statementsVectors() {
  // ── ck-key-rotation/v1 ──
  const K1 = TEST_KEY_1
  const K2 = TEST_KEY_2
  const K3 = TEST_KEY_3
  const current = (key: TestKey, o: Partial<ScopeKey> = {}): ScopeKey => ({ public_key: key.publicKeyHex, valid_from: "2026-01-01T00:00:00Z", valid_until: null, revocation: null, ...o })
  const rotation = { schema: DOMAIN_KEY_ROTATION, scope: "example", old_key: K1.publicKeyHex, new_key: K3.publicKeyHex }
  type RotCase = { name: string; note: string; scope: string; scope_keys: ScopeKey[]; ever_in_any_scope: string[]; served: { statement: Record<string, unknown>; old_signature: string; new_signature: string }; expect: StatementResult }
  const rot = (
    name: string,
    note: string,
    statement: Record<string, unknown>,
    signers: [TestKey, TestKey],
    expect: StatementResult,
    o: { keys?: ScopeKey[]; ever?: string[]; domain?: string; flipOld?: boolean } = {},
  ): RotCase => {
    const domain = o.domain ?? DOMAIN_KEY_ROTATION
    const oldSig = signedStatement(statement, signers[0], domain).signature
    return {
      name,
      note,
      scope: "example",
      scope_keys: o.keys ?? [current(K1)],
      ever_in_any_scope: o.ever ?? [K1.publicKeyHex],
      served: { statement, old_signature: o.flipOld ? flipFirstBit(oldSig) : oldSig, new_signature: signedStatement(statement, signers[1], domain).signature },
      expect,
    }
  }
  const rotationCases: RotCase[] = [
    rot("cross_signed", "old key authorizes, new key proves possession", rotation, [K1, K3], { ok: true, result: "accepted" }),
    rot("old_signature_bit_flip", "", rotation, [K1, K3], { ok: false, code: "signature_invalid", field: "old_signature" }, { flipOld: true }),
    rot("new_signature_by_old_key", "no proof that the submitter holds the new key", rotation, [K1, K1], { ok: false, code: "signature_invalid", field: "new_signature" }),
    rot("record_domain_tag", "both signatures made under ck-record/v1", rotation, [K1, K3], { ok: false, code: "signature_invalid", field: "old_signature" }, { domain: DOMAIN_RECORD }),
    rot("old_key_not_in_scope", "key 2 signs correctly but is not in @example's set", { ...rotation, old_key: K2.publicKeyHex }, [K2, K3], { ok: false, code: "key_unknown" }),
    rot("old_key_revoked", "a revoked key cannot hand over its scope", rotation, [K1, K3], { ok: false, code: "key_revoked" }, {
      keys: [current(K1, { revocation: { reason: "key compromise", compromise_from: "2026-10-20T00:00:00Z" } })],
    }),
    rot("old_key_retired", "only a current key can rotate", rotation, [K1, K3], { ok: false, code: "key_not_valid" }, { keys: [current(K1, { valid_until: "2026-06-01T00:00:00Z" })] }),
    rot("new_key_was_in_a_scope", "a key ever in any scope's set is never added again", rotation, [K1, K3], { ok: false, code: "key_reused" }, { ever: [K1.publicKeyHex, K3.publicKeyHex] }),
    rot("same_key", "", { ...rotation, new_key: K1.publicKeyHex }, [K1, K1], { ok: false, code: "statement_invalid", field: "new_key" }),
    rot("other_scope", "submitted for @example but names @acme", { ...rotation, scope: "acme" }, [K1, K3], { ok: false, code: "record_mismatch", field: "scope" }),
    rot("carries_valid_from", "the registry assigns valid_from; the statement may not", { ...rotation, valid_from: "2026-10-14T09:00:00Z" }, [K1, K3], { ok: false, code: "statement_invalid", field: "valid_from" }),
  ]
  for (const k of rotationCases) {
    const got = verifyKeyRotation(jcs(k.served.statement), k.served.old_signature, k.served.new_signature, k.scope, k.scope_keys, k.ever_in_any_scope)
    expectSame(`rotation case ${k.name}`, got, k.expect)
  }

  // ── ck-key-cert/v1 ──
  const ROOT = TEST_ROOT_KEY
  const C1 = TEST_CORTEXKIT_KEY_1
  const C2 = TEST_CORTEXKIT_KEY_2
  const cert1 = { schema: DOMAIN_KEY_CERT, scope: "cortexkit", public_key: C1.publicKeyHex, valid_from: "2026-10-01T00:00:00Z", valid_until: "2027-04-01T00:00:00Z" }
  // The successor overlaps its predecessor's last month: rotating a
  // @cortexkit publish key is simply a new cert.
  const cert2 = { schema: DOMAIN_KEY_CERT, scope: "cortexkit", public_key: C2.publicKeyHex, valid_from: "2027-03-01T00:00:00Z", valid_until: null }
  type CertCase = { name: string; note: string; served: { statement: Record<string, unknown>; signature: string }; expect: StatementResult }
  const cc = (name: string, note: string, statement: Record<string, unknown>, key: TestKey, expect: StatementResult, domain = DOMAIN_KEY_CERT): CertCase => ({
    name,
    note,
    served: { statement, signature: signedStatement(statement, key, domain).signature },
    expect,
  })
  const certCases: CertCase[] = [
    cc("bounded_cert", "", cert1, ROOT, { ok: true, result: "certified" }),
    cc("open_ended_cert", "valid_until null: valid until a later cert or a revocation", cert2, ROOT, { ok: true, result: "certified" }),
    cc("self_certified", "signed by the certified key itself", cert1, C1, { ok: false, code: "signature_invalid" }),
    cc("signed_by_registry_key", "the registry can never make a key trusted", cert1, TEST_REGISTRY_KEY_1, { ok: false, code: "signature_invalid" }),
    cc("signed_by_publisher_key", "", cert1, K1, { ok: false, code: "signature_invalid" }),
    cc("record_domain_tag", "root signature under ck-record/v1", cert1, ROOT, { ok: false, code: "signature_invalid" }, DOMAIN_RECORD),
    cc("other_scope", "the root certifies @cortexkit keys only", { ...cert1, scope: "example" }, ROOT, { ok: false, code: "statement_invalid", field: "scope" }),
    cc("empty_window", "valid_until must be later than valid_from", { ...cert1, valid_until: cert1.valid_from }, ROOT, { ok: false, code: "statement_invalid", field: "valid_until" }),
    cc("uppercase_public_key", "", { ...cert1, public_key: C1.publicKeyHex.toUpperCase() }, ROOT, { ok: false, code: "statement_invalid", field: "public_key" }),
    cc("unknown_field", "", { ...cert1, name: "@cortexkit/swe-head" }, ROOT, { ok: false, code: "statement_invalid", field: "name" }),
  ]
  for (const k of certCases) expectSame(`cert case ${k.name}`, verifyKeyCert(jcs(k.served.statement), k.served.signature, ROOT.publicKeyHex), k.expect)
  const windowCases = [
    { cert: "bounded_cert", published_at: "2026-09-30T23:59:59Z", expect: { ok: false, code: "key_not_valid" } },
    { cert: "bounded_cert", published_at: "2026-10-01T00:00:00Z", expect: { ok: true } },
    { cert: "bounded_cert", published_at: "2027-03-31T23:59:59Z", expect: { ok: true } },
    { cert: "bounded_cert", published_at: "2027-04-01T00:00:00Z", expect: { ok: false, code: "key_not_valid" } },
    { cert: "open_ended_cert", published_at: "2027-02-28T23:59:59Z", expect: { ok: false, code: "key_not_valid" } },
    { cert: "open_ended_cert", published_at: "2030-01-01T00:00:00Z", expect: { ok: true } },
  ]
  for (const w of windowCases) {
    const cert = w.cert === "bounded_cert" ? cert1 : cert2
    expectSame(`cert window ${w.published_at}`, windowCovers(cert, w.published_at) ? { ok: true } : { ok: false, code: "key_not_valid" }, w.expect)
  }

  // ── ck-status-request/v1 ──
  const skillArchive = sha256Hex(SKILL_PACKAGE.archive)
  const withdraw = {
    schema: DOMAIN_STATUS_REQUEST,
    action: "withdraw",
    name: "@example/hello-skill",
    version: "1.0.0",
    archive_sha256: skillArchive,
    reason: "The script prints the wrong greeting",
    after_sequence: 1,
  }
  const unwithdraw = { ...withdraw, action: "unwithdraw", reason: null, after_sequence: 2 }
  const defaultRequestTime = "2026-11-01T00:00:00Z"
  const certifiedWithdraw = { ...withdraw, name: "@cortexkit/hello-skill" }
  const certifiedUnwithdraw = { ...unwithdraw, name: "@cortexkit/hello-skill" }
  const certifiedKey = current(C1, { valid_from: cert1.valid_from, valid_until: cert1.valid_until })
  const at = (sequence: number, state: State): VersionStatus => ({ archive_sha256: skillArchive, sequence, state })
  type ReqCase = {
    name: string
    note: string
    path: { action: string; name: string; version: string }
    request: { statement: Record<string, unknown>; public_key: string; signature: string }
    current: VersionStatus
    scope_keys: ScopeKey[]
    request_time?: string
    expect: StatementResult
  }
  const rq = (
    name: string,
    note: string,
    statement: Record<string, unknown>,
    currentStatus: VersionStatus,
    expect: StatementResult,
    o: { pathAction?: string; pathName?: string; key?: TestKey; keys?: ScopeKey[]; domain?: string; flip?: boolean; requestTime?: string } = {},
  ): ReqCase => {
    const key = o.key ?? K1
    const sigHex = signedStatement(statement, key, o.domain ?? DOMAIN_STATUS_REQUEST).signature
    return {
      name,
      note,
      path: { action: o.pathAction ?? (statement.action as string), name: o.pathName ?? "@example/hello-skill", version: "1.0.0" },
      request: { statement, public_key: key.publicKeyHex, signature: o.flip ? flipFirstBit(sigHex) : sigHex },
      current: currentStatus,
      scope_keys: o.keys ?? [current(K1)],
      ...(o.requestTime === undefined ? {} : { request_time: o.requestTime }),
      expect,
    }
  }
  const requestCases: ReqCase[] = [
    rq("withdraw", "", withdraw, at(1, "available"), { ok: true, result: "applied", next: { sequence: 2, state: "withdrawn" } }),
    rq("unwithdraw", "reason may be null when reversing a withdrawal", unwithdraw, at(2, "withdrawn"), { ok: true, result: "applied", next: { sequence: 3, state: "available" } }),
    rq("replayed_withdraw", "the same signed request after it applied", withdraw, at(2, "withdrawn"), { ok: false, code: "status_sequence_conflict" }),
    rq("replayed_after_reversal", "the state would allow a withdrawal again, but the sequence has moved on", withdraw, at(3, "available"), { ok: false, code: "status_sequence_conflict" }),
    rq("after_sequence_ahead", "", { ...withdraw, after_sequence: 5 }, at(1, "available"), { ok: false, code: "status_sequence_conflict" }),
    rq("withdraw_withdrawn", "", { ...withdraw, after_sequence: 2 }, at(2, "withdrawn"), { ok: false, code: "action_not_allowed" }),
    rq("unwithdraw_available", "", { ...unwithdraw, after_sequence: 1 }, at(1, "available"), { ok: false, code: "action_not_allowed" }),
    rq("withdraw_tombstoned", "", { ...withdraw, after_sequence: 4 }, at(4, "tombstoned"), { ok: false, code: "action_not_allowed" }),
    rq("withdraw_without_reason", "", { ...withdraw, reason: null }, at(1, "available"), { ok: false, code: "statement_invalid", field: "reason" }),
    rq("unknown_action", "", { ...withdraw, action: "delete" }, at(1, "available"), { ok: false, code: "statement_invalid", field: "action" }, { pathAction: "withdraw" }),
    rq("after_sequence_zero", "", { ...withdraw, after_sequence: 0 }, at(1, "available"), { ok: false, code: "statement_invalid", field: "after_sequence" }),
    rq("posted_to_other_path", "a withdraw statement sent to /unwithdraw", withdraw, at(1, "available"), { ok: false, code: "record_mismatch", field: "action" }, { pathAction: "unwithdraw" }),
    rq("bit_flip", "", withdraw, at(1, "available"), { ok: false, code: "signature_invalid" }, { flip: true }),
    rq("record_domain_tag", "signed under ck-record/v1", withdraw, at(1, "available"), { ok: false, code: "signature_invalid" }, { domain: DOMAIN_RECORD }),
    rq("key_outside_scope", "valid signature by a key not in @example's set", withdraw, at(1, "available"), { ok: false, code: "key_unknown" }, { key: K2 }),
    rq("revoked_key", "", withdraw, at(1, "available"), { ok: false, code: "key_revoked" }, {
      keys: [current(K1, { revocation: { reason: "key compromise", compromise_from: "2026-10-20T00:00:00Z" } })],
    }),
    rq("retired_key", "a rotated-out key can no longer act for the scope", withdraw, at(1, "available"), { ok: false, code: "key_not_valid" }, {
      keys: [current(K1, { valid_until: "2026-06-01T00:00:00Z" }), current(K3, { valid_from: "2026-06-01T00:00:00Z" })],
    }),
    rq("other_archive", "", { ...withdraw, archive_sha256: sha256Hex(FLOW_PACKAGE.archive) }, at(1, "available"), { ok: false, code: "record_mismatch", field: "archive_sha256" }),
    rq("finite_cert_withdraw_inside_window", "the root-certified key may withdraw at valid_from", certifiedWithdraw, at(1, "available"), { ok: true, result: "applied", next: { sequence: 2, state: "withdrawn" } }, {
      key: C1, keys: [certifiedKey], pathName: certifiedWithdraw.name, requestTime: cert1.valid_from,
    }),
    rq("finite_cert_unwithdraw_inside_window", "the root-certified key may unwithdraw just before valid_until", certifiedUnwithdraw, at(2, "withdrawn"), { ok: true, result: "applied", next: { sequence: 3, state: "available" } }, {
      key: C1, keys: [certifiedKey], pathName: certifiedUnwithdraw.name, requestTime: "2027-03-31T23:59:59Z",
    }),
    rq("finite_cert_withdraw_at_valid_until", "valid_until is exclusive", certifiedWithdraw, at(1, "available"), { ok: false, code: "key_not_valid" }, {
      key: C1, keys: [certifiedKey], pathName: certifiedWithdraw.name, requestTime: cert1.valid_until,
    }),
    rq("finite_cert_unwithdraw_at_valid_until", "valid_until is exclusive", certifiedUnwithdraw, at(2, "withdrawn"), { ok: false, code: "key_not_valid" }, {
      key: C1, keys: [certifiedKey], pathName: certifiedUnwithdraw.name, requestTime: cert1.valid_until,
    }),
    rq("finite_cert_withdraw_before_valid_from", "the certificate is not yet valid", certifiedWithdraw, at(1, "available"), { ok: false, code: "key_not_valid" }, {
      key: C1, keys: [certifiedKey], pathName: certifiedWithdraw.name, requestTime: "2026-09-30T23:59:59Z",
    }),
    rq("finite_cert_unwithdraw_before_valid_from", "the certificate is not yet valid", certifiedUnwithdraw, at(2, "withdrawn"), { ok: false, code: "key_not_valid" }, {
      key: C1, keys: [certifiedKey], pathName: certifiedUnwithdraw.name, requestTime: "2026-09-30T23:59:59Z",
    }),
  ]
  for (const k of requestCases) {
    const got = applyStatusRequest(k.path, { statement_text: jcs(k.request.statement), public_key: k.request.public_key, signature: k.request.signature }, k.current, k.scope_keys, k.request_time ?? defaultRequestTime)
    expectSame(`status request case ${k.name}`, got, k.expect)
  }

  return {
    schema: "ck-catalog-v1/statements",
    signing: {
      signing_input: "ASCII schema string as the domain tag, one 0x00 byte, then the UTF-8 JCS bytes of the parsed statement",
      algorithm: "Ed25519 (RFC 8032, pure, deterministic)",
      key_windows: "half open: valid_from is inside, valid_until is not",
    },
    keys: {
      WARNING: "Every key below is TEST-ONLY with a published seed. Registry roots, online status keys, the publisher-certification root and publisher keys are separate.",
      root: keyOut(ROOT),
      registry_roots: { [TEST_REGISTRY_ROOT_ID]: keyOut(TEST_REGISTRY_ROOT), "root-2": keyOut(TEST_REGISTRY_ROOT_2) },
      registry_status: [keyOut(TEST_REGISTRY_KEY_1), keyOut(TEST_REGISTRY_KEY_2)],
      cortexkit_publish: [keyOut(C1), keyOut(C2)],
      publishers: [keyOut(K1), keyOut(K2), keyOut(K3)],
    },
    [DOMAIN_REGISTRY_KEY]: registryKeyVectors(),
    "ck-key-rotation/v1": {
      fields: ["schema", "scope", "old_key", "new_key"],
      served_as: "{statement, old_signature, new_signature}; both signatures over the same signing input",
      order: ["statement_invalid", "record_mismatch (scope)", "signature_invalid (old_signature, then new_signature)", "key_unknown / key_revoked / key_not_valid (old key must be current)", "key_reused (registry only)"],
      valid: { ...statementOut(rotation, DOMAIN_KEY_ROTATION), old_signature: signedStatement(rotation, K1, DOMAIN_KEY_ROTATION).signature, new_signature: signedStatement(rotation, K3, DOMAIN_KEY_ROTATION).signature },
      cases: rotationCases,
    },
    "ck-key-cert/v1": {
      fields: ["schema", "scope", "public_key", "valid_from", "valid_until"],
      served_as: "{statement, signature} beside each @cortexkit key in GET /v1/scopes/cortexkit; verified against the compiled-in root public key",
      valid: [
        { name: "bounded_cert", ...statementOut(cert1, DOMAIN_KEY_CERT), signature: signedStatement(cert1, ROOT, DOMAIN_KEY_CERT).signature },
        { name: "open_ended_cert", ...statementOut(cert2, DOMAIN_KEY_CERT), signature: signedStatement(cert2, ROOT, DOMAIN_KEY_CERT).signature },
      ],
      cases: certCases,
      window_cases: windowCases,
    },
    "ck-status-request/v1": {
      fields: ["schema", "action", "name", "version", "archive_sha256", "reason", "after_sequence"],
      served_as: "POST /v1/packages/{scope}/{name}/{version}/withdraw or /unwithdraw with body {statement, public_key, signature}",
      order: [
        "statement_invalid",
        "record_mismatch (action, name, version against the path)",
        "signature_invalid",
        "key_unknown / key_revoked / key_not_valid (a current key of the scope or an in-window root-certified @cortexkit key)",
        "record_mismatch (archive_sha256)",
        "status_sequence_conflict (after_sequence must equal the current sequence)",
        "action_not_allowed (withdraw only from available, unwithdraw only from withdrawn)",
      ],
      valid: [
        { ...statementOut(withdraw, DOMAIN_STATUS_REQUEST), public_key: K1.publicKeyHex, signature: signedStatement(withdraw, K1, DOMAIN_STATUS_REQUEST).signature },
        { ...statementOut(unwithdraw, DOMAIN_STATUS_REQUEST), public_key: K1.publicKeyHex, signature: signedStatement(unwithdraw, K1, DOMAIN_STATUS_REQUEST).signature },
      ],
      cases: requestCases,
      default_request_time: defaultRequestTime,
    },
  }
}

// ───────────────────────────── archive strictness ─────────────────────────────

function archiveVectors() {
  const base = SKILL_PACKAGE.members.map((m) => tarEntry(m.path, m.content))
  const valid = writeTar(base)
  if (!valid.equals(SKILL_PACKAGE.archive)) throw new Error("archive: writer does not reproduce the skill archive")
  const blockSpan = (e: TarEntry) => 512 + Math.ceil(e.data.length / 512) * 512
  const offsetOf = (entries: TarEntry[], index: number) => entries.slice(0, index).reduce((n, e) => n + blockSpan(e), 0)
  const withHeader = (index: number, extra: Partial<HeaderSpec>) => base.map((e, i) => (i === index ? { header: { ...e.header, ...extra }, data: e.data } : e))
  const end = valid.length - 1024 // offset of the terminator in the valid archive
  const ckSize = base[0].data.length
  const base256Size = Buffer.alloc(12)
  base256Size[0] = 0x80
  base256Size.writeUIntBE(ckSize, 6, 6)
  const spacedSize = Buffer.from(` ${ckSize.toString(8).padStart(10, "0")}\0`, "latin1")
  const alteredName = Buffer.from(valid)
  alteredName[0] = "d".charCodeAt(0) // ck.json -> dk.json without recomputing the checksum
  const nonZeroBlock = Buffer.alloc(512)
  nonZeroBlock[100] = 0x01
  const pad = (count: number) => Array.from({ length: count }, (_, i) => tarEntry(`pad/${String(i + 1).padStart(4, "0")}`, ""))
  const appended = (...extra: TarEntry[]) => writeTar([...base, ...extra])
  const paxBody = "16 path=ck.json\n"
  if (paxBody.length !== 16) throw new Error("archive: pax record length")
  const longPath = { prefix: "p".repeat(155), name: "n".repeat(100) }

  type Expect = { ok: true; member_count: number } | { ok: false; code: "archive_invalid"; rule: ArchiveRule; offset?: number; member?: string; typeflag?: string }
  type Case = { name: string; note: string; archive: Buffer; build?: Record<string, unknown>; expect: Expect }
  const refuse = (rule: ArchiveRule, extra: { offset?: number; member?: string; typeflag?: string } = {}): Expect => ({ ok: false, code: "archive_invalid", rule, ...extra })
  const cases: Case[] = [
    { name: "valid_with_trailing_zero_padding", note: "zero bytes after the terminator are allowed (tar's 10 KiB record padding)", archive: Buffer.concat([valid, Buffer.alloc(2048)]), expect: { ok: true, member_count: 3 } },
    { name: "header_checksum_off_by_one", note: "the stored checksum is the true sum plus one", archive: writeTar(withHeader(0, { checksumDelta: 1 })), expect: refuse("header_checksum", { offset: 0 }) },
    { name: "header_altered_after_checksum", note: "one name byte changed; the checksum still describes the old header", archive: alteredName, expect: refuse("header_checksum", { offset: 0 }) },
    { name: "gnu_magic", note: "old GNU format: magic 'ustar ' and version ' \\0'", archive: writeTar(withHeader(0, { magic: "ustar ", version: " \0" })), expect: refuse("magic", { offset: 0 }) },
    { name: "wrong_version", note: "magic 'ustar\\0' with version '01'", archive: writeTar(withHeader(0, { version: "01" })), expect: refuse("magic", { offset: 0 }) },
    { name: "v7_no_magic", note: "pre-POSIX header: magic and version all zero", archive: writeTar(withHeader(0, { magic: "\0\0\0\0\0\0", version: "\0\0" })), expect: refuse("magic", { offset: 0 }) },
    { name: "base256_size", note: "size as GNU base-256 (first byte 0x80, value big-endian)", archive: writeTar(withHeader(0, { sizeField: base256Size })), expect: refuse("size_encoding", { offset: 0 }) },
    { name: "size_with_leading_space", note: "octal digits must start at the field's first byte", archive: writeTar(withHeader(0, { sizeField: spacedSize })), expect: refuse("size_encoding", { offset: 0 }) },
    { name: "terminator_missing", note: "archive ends right after the last member", archive: valid.subarray(0, end), expect: refuse("terminator_missing", { offset: end }) },
    { name: "terminator_one_block", note: "only one of the two zero blocks", archive: valid.subarray(0, end + 512), expect: refuse("terminator_missing", { offset: end }) },
    {
      name: "member_after_single_zero_block",
      note: "one zero block is not an end; a member after it is refused",
      archive: Buffer.concat([writeTar(base, Buffer.alloc(512)), writeTar([tarEntry("late.txt", "late\n")])]),
      expect: refuse("terminator_missing", { offset: end }),
    },
    { name: "non_zero_after_terminator", note: "offset is the first non-zero byte after the terminator", archive: Buffer.concat([valid, nonZeroBlock]), expect: refuse("trailing_data", { offset: valid.length + 100 }) },
    {
      name: "pax_extended_header",
      note: "typeflag x before ck.json",
      archive: writeTar([tarEntry("PaxHeaders/ck.json", paxBody, { typeflag: "x" }), ...base]),
      expect: refuse("member_type", { offset: 0, typeflag: "x" }),
    },
    {
      name: "gnu_long_name",
      note: "typeflag L (GNU long name)",
      archive: writeTar([tarEntry("././@LongLink", "ck.json\0", { typeflag: "L" }), ...base]),
      expect: refuse("member_type", { offset: 0, typeflag: "L" }),
    },
    { name: "symlink", note: "typeflag 2", archive: appended(tarEntry("evil", "", { typeflag: "2", linkname: "/etc/passwd" })), expect: refuse("member_type", { offset: end, typeflag: "2" }) },
    { name: "hard_link", note: "typeflag 1", archive: appended(tarEntry("again.json", "", { typeflag: "1", linkname: "ck.json" })), expect: refuse("member_type", { offset: end, typeflag: "1" }) },
    { name: "directory_entry", note: "typeflag 5", archive: appended(tarEntry("scripts/", "", { typeflag: "5" })), expect: refuse("member_type", { offset: end, typeflag: "5" }) },
    { name: "dot_dot_path", note: "", archive: appended(tarEntry("../evil", "x\n")), expect: refuse("path_invalid", { offset: end, member: "../evil" }) },
    { name: "absolute_path", note: "", archive: appended(tarEntry("/etc/passwd", "x\n")), expect: refuse("path_invalid", { offset: end, member: "/etc/passwd" }) },
    { name: "non_ascii_path", note: "one latin-1 byte 0xe9", archive: appended(tarEntry("\u00e9.md", "x\n")), expect: refuse("path_invalid", { offset: end, member: "\u00e9.md" }) },
    {
      name: "path_over_255_bytes",
      note: "prefix 155 + '/' + name 100 = 256 bytes: fits the header fields but not the 255-byte cap",
      archive: appended({ header: { ...longPath, size: 2 }, data: Buffer.from("x\n") }),
      expect: refuse("path_too_long", { offset: end, member: `${longPath.prefix}/${longPath.name}` }),
    },
    { name: "duplicate_member", note: "", archive: appended(tarEntry("SKILL.md", "again\n")), expect: refuse("path_duplicate", { offset: end, member: "SKILL.md" }) },
    { name: "case_collision", note: "equal under ASCII lower-casing", archive: appended(tarEntry("skill.md", "again\n")), expect: refuse("path_collision", { offset: end, member: "skill.md" }) },
    {
      name: "truncated_member",
      note: "the header claims 4096 bytes; 10 follow",
      archive: Buffer.concat([writeTar(base, Buffer.alloc(0)), tarHeader({ path: "big.txt", size: 4096 }), Buffer.from("0123456789")]),
      expect: refuse("truncated", { offset: end, member: "big.txt" }),
    },
    { name: "ck_json_missing", note: "", archive: writeTar(base.slice(1)), expect: refuse("ck_json_missing") },
    {
      name: "members_at_limit",
      note: "1,000 members in all",
      archive: writeTar([...base, ...pad(997)]),
      build: { base: "valid", append_empty_members: { path_format: "pad/NNNN, NNNN a 4-digit decimal counting from 0001", first: "pad/0001", last: "pad/0997" } },
      expect: { ok: true, member_count: 1000 },
    },
    {
      name: "too_many_members",
      note: "1,001 members: refused at the 1,001st header",
      archive: writeTar([...base, ...pad(998)]),
      build: { base: "valid", append_empty_members: { path_format: "pad/NNNN, NNNN a 4-digit decimal counting from 0001", first: "pad/0001", last: "pad/0998" } },
      expect: refuse("too_many_members", { offset: offsetOf([...base, ...pad(998)], 1000), member: "pad/0998" }),
    },
    { name: "flow_archive", note: "the script flow package archive of record.json", archive: FLOW_PACKAGE.archive, expect: { ok: true, member_count: 3 } },
    { name: "flow_module_archive", note: "the module flow package archive of record.json; flow.wasm is never run", archive: FLOW_MODULE_PACKAGE.archive, expect: { ok: true, member_count: 3 } },
  ]
  for (const c of cases) {
    const r = readArchive(c.archive)
    const got = r.ok ? { ok: true, member_count: r.members.size } : r
    expectSame(`archive case ${c.name}`, got, c.expect)
  }
  const validRead = readArchive(valid)
  if (!validRead.ok) throw new Error("archive: valid archive refused")

  const pathCases: [string, PathRule | null, string][] = [
    ["SKILL.md", null, ""],
    ["scripts/hello.sh", null, ""],
    ["a".repeat(100), null, "100 bytes: fits the name field alone"],
    ["a".repeat(101), "path_not_ustar", "a single component over 100 bytes can never be split"],
    [`d/${"n".repeat(101)}`, "path_not_ustar", "the last component is over 100 bytes"],
    [`${"p".repeat(155)}/${"n".repeat(99)}`, null, "255 bytes: prefix 155, name 99"],
    [`${"p".repeat(155)}/${"n".repeat(100)}`, "path_too_long", "256 bytes: would fit the fields, but over the 255-byte cap"],
    [`${"p".repeat(156)}/${"n".repeat(50)}`, "path_not_ustar", "the only split leaves a 156-byte prefix"],
    [`${"p".repeat(100)}/${"q".repeat(53)}/${"n".repeat(100)}`, null, "255 bytes split at the second '/': prefix 154, name 100"],
    ["../evil", "path_invalid", "'..' component"],
    ["a/./b", "path_invalid", "'.' component"],
    ["a//b", "path_invalid", "empty component"],
    ["/etc/passwd", "path_invalid", "leading '/'"],
    ["dir/", "path_invalid", "trailing '/'"],
    ["a\\b", "path_invalid", "backslash"],
    ["a b", "path_invalid", "space"],
    ["\u00e9.md", "path_invalid", "non-ASCII"],
    ["", "path_invalid", "empty"],
  ]
  const pathOut = pathCases.map(([path, rule, note]) => {
    const got = checkPath(path)
    expectSame(`path ${JSON.stringify(path)}`, got, rule === null ? { ok: true } : { ok: false, rule })
    return { path, path_bytes: Buffer.byteLength(path), note, expect: got, ustar_split: got.ok ? ustarSplit(path) : null }
  })

  return {
    schema: "ck-catalog-v1/archive",
    rules: {
      refusal: "{code: 'archive_invalid', rule, offset?, member?, typeflag?}; offset is the byte offset of the header block concerned (or of the terminator, or of the first non-zero trailing byte); member is the path once it has been read",
      max_members: MAX_MEMBERS,
      max_path_bytes: PATH_MAX,
      reader_order: [
        "fewer than 512 bytes left: terminator_missing",
        "a zero block: the next block must also be zero (else terminator_missing), then every later byte must be zero (else trailing_data); done",
        "header_checksum: the checksum field is octal digits from its first byte, then only NUL or space; it must equal the sum of the 512 header bytes with the checksum field read as 8 spaces",
        "magic: bytes 257-262 'ustar\\0' and bytes 263-264 '00'",
        "member_type: typeflag '0' or NUL only",
        "size_encoding: the size field is octal digits from its first byte, then only NUL or space (no base-256)",
        "path = prefix + '/' + name when prefix is non-empty, else name (each field up to its first NUL); path_invalid, then path_too_long",
        "too_many_members: more than 1,000 members",
        "path_duplicate, then path_collision (equal under ASCII lower-casing)",
        "truncated: the member's data runs past the end of the archive",
        "after the terminator: ck_json_missing",
      ],
      path_rules: "also applied to every files[].path in ck.json (manifest_invalid) and by the packer: components of [A-Za-z0-9._-], no empty, '.' or '..' component (path_invalid); at most 255 bytes (path_too_long); storable as a ustar name of at most 100 bytes, optionally after a prefix of at most 155 bytes ending at a '/' (path_not_ustar)",
    },
    writer: {
      header:
        "512 bytes, zero-filled, then: name (offset 0, 100 bytes) and prefix (345, 155) from the ustar split; mode (100) '0000644\\0'; uid (108) and gid (116) '0000000\\0'; size (124) 11 octal digits then NUL; mtime (136) '00000000000\\0'; typeflag (156) '0'; magic (257) 'ustar\\0'; version (263) '00'; checksum (148) 6 octal digits, NUL, space, computed with the checksum field read as 8 spaces",
      split: "a path of at most 100 bytes goes in name; a longer one splits at the first '/' that leaves at most 100 bytes after it and at most 155 before it",
      data: "member bytes, then zero padding to a 512-byte boundary",
      end: "two 512-byte zero blocks and nothing after",
    },
    valid: {
      note: "the skill package archive of record.json",
      archive_base64: valid.toString("base64"),
      archive_sha256: sha256Hex(valid),
      archive_bytes: valid.length,
      members: [...validRead.members].map(([path, bytes]) => ({ path, sha256: sha256Hex(bytes), bytes: bytes.length })),
    },
    cases: cases.map((c) => ({
      name: c.name,
      note: c.note,
      ...(c.build ? { build: c.build } : { archive_base64: c.archive.toString("base64") }),
      archive_sha256: sha256Hex(c.archive),
      archive_bytes: c.archive.length,
      expect: c.expect,
    })),
    path_cases: pathOut,
  }
}

// ───────────────────────────── starter bundle ─────────────────────────────

function starterBundleVectors() {
  const created = "2026-11-01T00:00:00Z"
  const persona = makePackage(
    "starter-persona",
    {
      schema: "ck-package/v1",
      name: "@cortexkit/starter-persona",
      version: "1.0.0",
      kind: "persona",
      summary: "A minimal first-party starter persona",
      license: "MIT",
      source: "https://example.invalid/starter-persona",
      requires: { capabilities: [], packages: {} },
      body: {
        prompt: "PERSONA.md",
        implements: [],
        delegates_to: {},
        capabilities: [],
        skills: [],
        flows: [],
      },
    },
    [{ path: "PERSONA.md", content: "# Starter persona\n\nA minimal test-vector persona.\n" }],
  )
  const skill = makePackage(
    "starter-skill",
    {
      schema: "ck-package/v1",
      name: "@cortexkit/starter-skill",
      version: "1.0.0",
      kind: "skill",
      summary: "A minimal first-party starter skill",
      license: "MIT",
      source: "https://example.invalid/starter-skill",
      requires: { capabilities: [], packages: {} },
      body: { entry: "SKILL.md", audience: "user", scripts: [] },
    },
    [{ path: "SKILL.md", content: "# Starter skill\n\nA minimal test-vector skill.\n" }],
  )
  const publisher = TEST_CORTEXKIT_KEY_1
  const root = TEST_ROOT_KEY
  const registry = TEST_REGISTRY_KEY_1
  const packages = [persona, skill]
  const certificate = {
    schema: DOMAIN_KEY_CERT,
    scope: "cortexkit",
    public_key: publisher.publicKeyHex,
    valid_from: "2026-10-01T00:00:00Z",
    valid_until: "2027-04-01T00:00:00Z",
  }
  const certificateSignature = signCanonical(certificate, root, DOMAIN_KEY_CERT)
  const signedCertificate = { statement: certificate, signature: certificateSignature.signature }
  const certificateText = jcs(signedCertificate)

  const packageVectors = packages.map((pkg) => {
    const record = recordFor(pkg, publisher)
    const recordSigned = signCanonical(record, publisher, DOMAIN_RECORD)
    const status = {
      ...statusRecord(pkg, { sequence: 1, state: "available", reason: null, published_at: created, changed_at: created }),
      publisher_key: publisher.fingerprint,
    }
    const statusSigned = signCanonical(status, registry, DOMAIN_STATUS)
    const recordEnvelope = { record, signature: recordSigned.signature }
    const statusEnvelope = { record: status, signature: statusSigned.signature }
    const recordFile = { record: recordEnvelope, status: statusEnvelope }
    const packageName = pkg.manifest.name!.toString().split("/")[1]
    const recordPath = `records/cortexkit/${packageName}/${pkg.manifest.version}.json`
    const archivePath = `archives/${sha256Hex(pkg.archive)}.tar`
    return {
      pkg,
      recordPath,
      archivePath,
      record,
      recordCanonical: recordSigned.canonical,
      recordSignature: recordSigned.signature,
      recordSigningInputHex: signingInput(DOMAIN_RECORD, recordSigned.canonical).toString("hex"),
      status,
      statusCanonical: statusSigned.canonical,
      statusSignature: statusSigned.signature,
      statusSigningInputHex: signingInput(DOMAIN_STATUS, statusSigned.canonical).toString("hex"),
      recordFile,
      recordFileText: jcs(recordFile),
    }
  })

  const bundleDocument = {
    schema: DOMAIN_STARTER_BUNDLE,
    created,
    records: packageVectors.map((v) => ({
      name: v.pkg.manifest.name,
      version: v.pkg.manifest.version,
      archive_sha256: sha256Hex(v.pkg.archive),
      record_member_sha256: sha256Hex(v.recordFileText),
      record: v.recordPath,
      archive: v.archivePath,
    })),
  }
  const bundleCanonical = jcs(bundleDocument)
  const bundleSigningInput = signingInput(DOMAIN_STARTER_BUNDLE, bundleCanonical)
  const bundleSignature = signHex(publisher, bundleSigningInput)
  const entries: TarEntry[] = [
    tarEntry("bundle.json", bundleCanonical),
    tarEntry("bundle.cert.json", certificateText),
    ...packageVectors.map((v) => tarEntry(v.recordPath, v.recordFileText)),
    ...packageVectors.map((v) => tarEntry(v.archivePath, v.pkg.archive)),
    tarEntry("bundle.sig", bundleSignature),
  ]
  const archiveFor = (items: TarEntry[]) => writeTar(items)
  const validArchive = archiveFor(entries)
  const packageByName = new Map(packageVectors.map((v) => [v.pkg.manifest.name as string, v.pkg]))
  const statusTrust: StatusTrust = { pinned_roots: [], online_keys: [{ key_id: TEST_REGISTRY_KEY_ID, public_key: registry.publicKeyHex }] }

  type BundleArchiveRule = ArchiveRule | "member_unlisted"
  type BundleResult = { ok: true } | { ok: false; code?: string; field?: string; rule?: BundleArchiveRule; offset?: number; member?: string; typeflag?: string }
  const refused = (code: string, extra: { field?: string; rule?: BundleArchiveRule; offset?: number; member?: string; typeflag?: string } = {}): BundleResult => ({ ok: false, code, ...extra })
  const offsetOfMember = (bytes: Buffer, target: string): number | null => {
    let at = 0
    while (at + 512 <= bytes.length) {
      const header = bytes.subarray(at, at + 512)
      if (header.every((byte) => byte === 0)) return null
      const size = octalField(header.subarray(124, 136))
      if (size === null) return null
      const name = textField(header, 0, 100)
      const prefix = textField(header, 345, 155)
      if ((prefix ? `${prefix}/${name}` : name) === target) return at
      at += 512 + Math.ceil(size / 512) * 512
    }
    return null
  }
  const verifyBundle = (bytes: Buffer): BundleResult => {
    const read = readArchive(bytes, null)
    if (!read.ok) return read
    const members = read.members
    if (!members.has("bundle.json")) return { ok: false }
    let parsed: unknown
    try {
      parsed = parseStrictJson(members.get("bundle.json")!.toString("utf8"))
    } catch {
      return { ok: false }
    }
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return { ok: false }
    const bundle = parsed as { schema?: unknown; created?: unknown; records?: unknown }
    if (bundle.schema !== DOMAIN_STARTER_BUNDLE || typeof bundle.created !== "string" || !Array.isArray(bundle.records)) return { ok: false }

    const certBytes = members.get("bundle.cert.json")
    if (!certBytes) return refused("key_unknown")
    let certEnvelope: unknown
    try {
      certEnvelope = parseStrictJson(certBytes.toString("utf8"))
    } catch {
      return { ok: false }
    }
    if (typeof certEnvelope !== "object" || certEnvelope === null || Array.isArray(certEnvelope)) return { ok: false }
    const cert = certEnvelope as { statement?: Record<string, unknown>; signature?: string }
    if (!cert.statement || typeof cert.signature !== "string") return { ok: false }
    const certResult = verifyKeyCert(jcs(cert.statement), cert.signature, root.publicKeyHex)
    if (!certResult.ok) return refused(certResult.code, "field" in certResult ? { field: certResult.field } : {})
    if (!windowCovers(cert.statement as { valid_from: string; valid_until: string | null }, bundle.created)) return refused("key_not_valid")

    const signature = members.get("bundle.sig")?.toString("ascii")
    if (!signature || !verifyHex(cert.statement.public_key as string, signingInput(DOMAIN_STARTER_BUNDLE, jcs(bundle)), signature)) {
      return refused("signature_invalid")
    }

    const expectedMembers = new Set(["bundle.json", "bundle.cert.json", "bundle.sig"])
    for (const item of bundle.records) {
      if (typeof item !== "object" || item === null || Array.isArray(item)) return { ok: false }
      const row = item as { name?: unknown; version?: unknown; archive_sha256?: unknown; record_member_sha256?: unknown; record?: unknown; archive?: unknown }
      if (typeof row.name !== "string" || typeof row.version !== "string" || typeof row.archive_sha256 !== "string" || typeof row.record_member_sha256 !== "string" || typeof row.record !== "string" || typeof row.archive !== "string") return { ok: false }
      expectedMembers.add(row.record)
      expectedMembers.add(row.archive)
      const nameParts = row.name.slice(1).split("/")
      const expectedRecordPath = `records/${nameParts[0]}/${nameParts[1]}/${row.version}.json`
      if (row.record !== expectedRecordPath) return { ok: false }
      const recordBytes = members.get(row.record)
      if (!recordBytes) return refused("record_invalid", { field: "record" })
      if (sha256Hex(recordBytes) !== row.record_member_sha256) {
        return refused("record_mismatch", { field: "record_member_sha256", member: row.record })
      }
      const componentArchive = members.get(row.archive)
      if (!componentArchive || sha256Hex(componentArchive) !== row.archive_sha256 || row.archive !== `archives/${row.archive_sha256}.tar`) {
        return refused("record_mismatch", { field: "archive_sha256" })
      }
      const sourcePackage = packageByName.get(row.name)
      if (!sourcePackage || sourcePackage.manifest.version !== row.version) return { ok: false }
      const recordText = recordBytes.toString("utf8")
      let recordFile: unknown
      try {
        recordFile = parseStrictJson(recordText)
      } catch {
        return refused("record_invalid", { field: "json" })
      }
      if (typeof recordFile !== "object" || recordFile === null || Array.isArray(recordFile)) return refused("record_invalid", { field: "json" })
      const document = recordFile as { record?: { record?: Record<string, unknown>; signature?: string }; status?: { record?: Record<string, unknown>; signature?: string } }
      if (!document.record?.record || typeof document.record.signature !== "string") return refused("record_invalid", { field: "record" })
      if (!document.status?.record || typeof document.status.signature !== "string") return refused("status_invalid", { field: "status" })

      const recordResult = verifyRecord(
        jcs(document.record.record),
        document.record.signature,
        { ...sourcePackage, archive: componentArchive },
        [keyFingerprint(cert.statement.public_key as string)],
      )
      if (!recordResult.ok) return refused(recordResult.code, "field" in recordResult ? { field: recordResult.field } : {})
      const statusResult = applyStatus(
        null,
        jcs(document.status.record),
        document.status.signature,
        statusTrust,
        { name: row.name, version: row.version, archive_sha256: row.archive_sha256 },
      )
      if (!statusResult.ok) return refused(statusResult.code, "field" in statusResult ? { field: statusResult.field } : {})
      if (document.status.record.publisher_key !== keyFingerprint(document.record.record.public_key as string)) return refused("record_mismatch", { field: "publisher_key" })
    }
    for (const path of members.keys()) {
      if (expectedMembers.has(path)) continue
      const offset = offsetOfMember(bytes, path)
      if (offset === null) return { ok: false }
      return refused("archive_invalid", { rule: "member_unlisted", offset, member: path })
    }
    return { ok: true }
  }

  type BundleCase = { name: string; note: string; archive: Buffer; expect: BundleResult }
  const replaceEntry = (path: string, data: string | Buffer, extra: Partial<HeaderSpec> = {}) =>
    entries.map((entry) => (entry.header.path === path ? tarEntry(path, data, extra) : entry))
  const corruptComponentArchive = Buffer.from(packageVectors[0].pkg.archive)
  corruptComponentArchive[512 + 1] ^= 0x01
  const firstRecord = packageVectors[0]
  const changedStatusRecord = {
    ...firstRecord.recordFile,
    status: {
      ...firstRecord.recordFile.status,
      record: {
        ...firstRecord.recordFile.status.record,
        sequence: firstRecord.recordFile.status.record.sequence + 1,
      },
    },
  }
  const missingStatus = { ...firstRecord.recordFile } as Record<string, unknown>
  delete missingStatus.status
  const missingStatusText = jcs(missingStatus)
  const missingStatusBundle = {
    ...bundleDocument,
    records: bundleDocument.records.map((row) => row.record === firstRecord.recordPath
      ? { ...row, record_member_sha256: sha256Hex(missingStatusText) }
      : row),
  }
  const missingStatusBundleCanonical = jcs(missingStatusBundle)
  const missingStatusBundleSignature = signHex(publisher, signingInput(DOMAIN_STARTER_BUNDLE, missingStatusBundleCanonical))
  const missingStatusEntries = entries.map((entry) => {
    if (entry.header.path === firstRecord.recordPath) return tarEntry(firstRecord.recordPath, missingStatusText)
    if (entry.header.path === "bundle.json") return tarEntry("bundle.json", missingStatusBundleCanonical)
    if (entry.header.path === "bundle.sig") return tarEntry("bundle.sig", missingStatusBundleSignature)
    return entry
  })
  const unrootedCert = {
    schema: DOMAIN_KEY_CERT,
    scope: "cortexkit",
    public_key: TEST_CORTEXKIT_KEY_2.publicKeyHex,
    valid_from: "2026-10-01T00:00:00Z",
    valid_until: null,
  }
  const unrootedCertSignature = signCanonical(unrootedCert, publisher, DOMAIN_KEY_CERT).signature
  const unrootedBundleSignature = signHex(TEST_CORTEXKIT_KEY_2, bundleSigningInput)
  const firstHeader = entries[0]
  const pathEscapeEntry = tarEntry("../outside.txt", "outside\n")
  const cases: BundleCase[] = [
    {
      name: "bad_bundle_signature",
      note: "the first signature byte is flipped; bundle.json and the root-certified signer are unchanged",
      archive: archiveFor(replaceEntry("bundle.sig", flipFirstBit(bundleSignature))),
      expect: refused("signature_invalid"),
    },
    {
      name: "bundle_key_not_root_certified",
      note: "the bundle signer is publisher key 2, but its certificate was signed by publish key 1 instead of the root",
      archive: archiveFor(replaceEntry("bundle.cert.json", jcs({ statement: unrootedCert, signature: unrootedCertSignature })).map((entry) => (entry.header.path === "bundle.sig" ? tarEntry("bundle.sig", unrootedBundleSignature) : entry))),
      expect: refused("signature_invalid"),
    },
    {
      name: "archive_sha256_mismatch",
      note: "one byte of the first component archive changes while bundle.json retains its original digest",
      archive: archiveFor(replaceEntry(firstRecord.archivePath, corruptComponentArchive)),
      expect: refused("record_mismatch", { field: "archive_sha256" }),
    },
    {
      name: "record_member_bytes_changed",
      note: "the first record member's status sequence changes while bundle.json and bundle.sig remain unchanged",
      archive: archiveFor(replaceEntry(firstRecord.recordPath, jcs(changedStatusRecord))),
      expect: refused("record_mismatch", { field: "record_member_sha256", member: firstRecord.recordPath }),
    },
    {
      name: "record_missing_status",
      note: "the first signed record file omits its latest status envelope",
      archive: archiveFor(missingStatusEntries),
      expect: refused("status_invalid", { field: "status" }),
    },
    {
      name: "non_ustar_entry",
      note: "bundle.json has a non-POSIX ustar magic while its header checksum remains valid",
      archive: archiveFor(replaceEntry("bundle.json", firstHeader.data, { magic: "ustar " })),
      expect: refused("archive_invalid", { rule: "magic", offset: 0 }),
    },
    {
      name: "path_escaping_entry",
      note: "a regular-file member uses a parent-directory path",
      archive: archiveFor([...entries, pathEscapeEntry]),
      expect: refused("archive_invalid", { rule: "path_invalid", offset: validArchive.length - 1024, member: "../outside.txt" }),
    },
    {
      name: "extra_unlisted_file",
      note: "a regular file is added without a reference from bundle.json",
      archive: archiveFor([...entries, tarEntry("unlisted.txt", "not listed\n")]),
      expect: { ok: false, code: "archive_invalid", rule: "member_unlisted", offset: validArchive.length - 1024, member: "unlisted.txt" },
    },
  ]
  for (const c of cases) expectSame(`starter bundle case ${c.name}`, verifyBundle(c.archive), c.expect)
  expectSame("starter bundle valid", verifyBundle(validArchive), { ok: true })

  const validRead = readArchive(validArchive, null)
  if (!validRead.ok || !validRead.members.has("bundle.json")) throw new Error("starter bundle: valid archive refused")

  const invalidPersonaManifest = {
    ...persona.manifest,
    body: { ...(persona.manifest.body as Record<string, unknown>), memory_scope: "project" },
  }
  const personaFileList = persona.manifest.files as { path: string }[]
  expectSame("valid starter persona body", amendedManifestField("persona", persona.manifest.body as Record<string, unknown>, {}, personaFileList) ?? null, null)
  expectSame("persona body carrying removed memory_scope", amendedManifestField("persona", invalidPersonaManifest.body, {}, personaFileList), "body.memory_scope")
  const invalidPersonaManifestText = `${JSON.stringify(invalidPersonaManifest, null, 2)}\n`

  return {
    schema: "ck-catalog-v1/starter-bundle",
    domain: DOMAIN_STARTER_BUNDLE,
    format: {
      bundle_json: "JCS {schema, created, records: [{name, version, archive_sha256, record_member_sha256, record, archive}]} where record_member_sha256 hashes the exact record member bytes and record/archive are member paths",
      record_member: "JCS {record: {record, signature}, status: {record, signature}}",
      certificate_member: "bundle.cert.json is JCS {statement, signature} for ck-key-cert/v1, signed by the TEST-ONLY root",
      signature_member: "bundle.sig is 128 lowercase hexadecimal ASCII bytes",
      archive: "one strict ustar archive; component archives remain their own raw strict ustar bytes",
    },
    signing: {
      algorithm: "Ed25519 (RFC 8032, pure, deterministic)",
      signing_input: "ASCII(ck-starter-bundle/v1) || 0x00 || UTF-8(JCS(bundle.json))",
      signing_input_hex: bundleSigningInput.toString("hex"),
      canonical_bundle_json: bundleCanonical,
      signature: bundleSignature,
    },
    keys: {
      WARNING: "TEST-ONLY keys derived from published fixed seed text; never trust them outside these vectors.",
      root: keyOut(root),
      publish: keyOut(publisher),
      registry_status: keyOut(registry),
    },
    valid: {
      created,
      bundle_json: bundleDocument,
      bundle_json_jcs: bundleCanonical,
      bundle_signature: bundleSignature,
      bundle_signing_input_hex: bundleSigningInput.toString("hex"),
      bundle_archive_base64: validArchive.toString("base64"),
      bundle_archive_sha256: sha256Hex(validArchive),
      bundle_archive_bytes: validArchive.length,
      members: [...validRead.members].map(([path, bytes]) => ({ path, sha256: sha256Hex(bytes), bytes: bytes.length })),
      certificate: {
        statement: certificate,
        canonical: certificateSignature.canonical,
        signing_input_hex: signingInput(DOMAIN_KEY_CERT, certificateSignature.canonical).toString("hex"),
        signature: certificateSignature.signature,
      },
      packages: packageVectors.map((v) => ({
        name: v.pkg.manifest.name,
        version: v.pkg.manifest.version,
        kind: v.pkg.manifest.kind,
        record_path: v.recordPath,
        record_file: v.recordFile,
        archive_path: v.archivePath,
        archive_base64: v.pkg.archive.toString("base64"),
        archive_sha256: sha256Hex(v.pkg.archive),
        archive_bytes: v.pkg.archive.length,
        record: {
          value: v.record,
          canonical: v.recordCanonical,
          signing_input_hex: v.recordSigningInputHex,
          signature: v.recordSignature,
        },
        status: {
          value: v.status,
          canonical: v.statusCanonical,
          signing_input_hex: v.statusSigningInputHex,
          signature: v.statusSignature,
        },
      })),
    },
    cases: cases.map((c) => ({
      name: c.name,
      note: c.note,
      bundle_archive_base64: c.archive.toString("base64"),
      bundle_archive_sha256: sha256Hex(c.archive),
      bundle_archive_bytes: c.archive.length,
      expect: c.expect,
    })),
    persona_manifest_cases: [
      {
        name: "persona_body_memory_scope",
        note: "Persona bodies are closed, so memory authorization is not declared by the package.",
        manifest_text: invalidPersonaManifestText,
        expect: refused("manifest_invalid"),
      },
    ],
  }
}

// ───────────────────────────── semver dialect ─────────────────────────────

export interface Version {
  major: number
  minor: number
  patch: number
  pre: (string | number)[]
}

const NUM = "(0|[1-9]\\d*)"
const PRE_ID = "(?:0|[1-9]\\d*|\\d*[a-zA-Z-][0-9a-zA-Z-]*)"
const PRE = `${PRE_ID}(?:\\.${PRE_ID})*`
const VERSION_RE = new RegExp(`^${NUM}\\.${NUM}\\.${NUM}(?:-(${PRE}))?$`)
const PARTIAL_RE = new RegExp(`^${NUM}(?:\\.${NUM}(?:\\.${NUM}(?:-(${PRE}))?)?)?$`)

// Core parts are at most 2^53 - 1; a larger part is invalid everywhere a
// version appears. Compared as BigInt, never via Number(), which rounds.
// Numeric prerelease identifiers are not bounded by this rule.
const MAX_SAFE_CORE_PART = 9007199254740991n
function isSafeCorePart(part: string): boolean {
  try {
    return BigInt(part) <= MAX_SAFE_CORE_PART
  } catch {
    return false
  }
}

function numbers(parts: (string | undefined)[]): number[] | null {
  const present = parts.filter((p): p is string => p !== undefined)
  for (const part of present) {
    if (!isSafeCorePart(part)) return null
  }
  return present.map(Number)
}

function preIds(pre: string | undefined): (string | number)[] {
  return pre === undefined ? [] : pre.split(".").map((id) => (/^\d+$/.test(id) ? Number(id) : id))
}

// Package versions are SemVer 2.0.0 without build metadata, with every core part at most 2^53 - 1.
export function parseVersion(text: string): Version | null {
  const m = VERSION_RE.exec(text)
  if (!m) return null
  const n = numbers([m[1], m[2], m[3]])
  if (!n) return null
  return { major: n[0], minor: n[1], patch: n[2], pre: preIds(m[4]) }
}

export function compareVersions(a: Version, b: Version): number {
  for (const key of ["major", "minor", "patch"] as const) if (a[key] !== b[key]) return a[key] < b[key] ? -1 : 1
  if (!a.pre.length || !b.pre.length) return b.pre.length - a.pre.length
  for (let i = 0; i < Math.max(a.pre.length, b.pre.length); i++) {
    const x = a.pre[i]
    const y = b.pre[i]
    if (x === undefined) return -1
    if (y === undefined) return 1
    if (x === y) continue
    if (typeof x === "number" && typeof y === "number") return x < y ? -1 : 1
    if (typeof x === "number") return -1
    if (typeof y === "number") return 1
    return x < y ? -1 : 1
  }
  return 0
}

const v = (major: number, minor: number, patch: number): Version => ({ major, minor, patch, pre: [] })

// One comparator as a half-open or closed interval over release versions, or
// an exact version (the only form that may name a prerelease).
interface Bound {
  lo: Version | null
  loInclusive: boolean
  hi: Version | null
  hiInclusive: boolean
  exact: Version | null
}

function comparator(text: string): Bound | null {
  if (text === "*") return { lo: null, loInclusive: true, hi: null, hiInclusive: false, exact: null }
  const m = /^(\^|~|>=|<=|>|<|=)?(.+)$/.exec(text)
  if (!m) return null
  const op = m[1] ?? ""
  const p = PARTIAL_RE.exec(m[2])
  if (!p) return null
  const n = numbers([p[1], p[2], p[3]])
  if (!n) return null
  const k = n.length
  const pre = p[4]
  if (pre !== undefined && op !== "" && op !== "=") return null // prereleases only by exact name
  const lo = v(n[0], n[1] ?? 0, n[2] ?? 0)
  const next = k === 1 ? v(n[0] + 1, 0, 0) : v(n[0], n[1] + 1, 0) // first version above a partial
  const range = (lower: Version | null, loInclusive: boolean, upper: Version | null, hiInclusive: boolean): Bound => ({ lo: lower, loInclusive, hi: upper, hiInclusive, exact: null })
  switch (op) {
    case "":
    case "=":
      return k === 3 ? { lo: null, loInclusive: true, hi: null, hiInclusive: false, exact: { ...lo, pre: preIds(pre) } } : range(lo, true, next, false)
    case "^":
      if (n[0] > 0 || k === 1) return range(lo, true, v(n[0] + 1, 0, 0), false)
      if (n[1] > 0 || k === 2) return range(lo, true, v(0, n[1] + 1, 0), false)
      return range(lo, true, v(0, 0, n[2] + 1), false)
    case "~":
      return k === 1 ? range(lo, true, v(n[0] + 1, 0, 0), false) : range(lo, true, v(n[0], n[1] + 1, 0), false)
    case ">=":
      return range(lo, true, null, false)
    case ">":
      return k === 3 ? range(lo, false, null, false) : range(next, true, null, false)
    case "<":
      return range(null, true, lo, false)
    case "<=":
      return k === 3 ? range(null, true, lo, true) : range(null, true, next, false)
  }
  return null
}

export type Range = Bound[][]

// range := set ("||" set)*, set := comparator (whitespace comparator)*
export function parseRange(text: string): Range | null {
  if (text.trim() === "") return null
  const sets: Bound[][] = []
  for (const set of text.split("||")) {
    const parts = set.trim().split(/\s+/)
    if (parts.length === 1 && parts[0] === "") return null
    if (parts.length > 1 && parts.includes("*")) return null
    const bounds = parts.map(comparator)
    if (bounds.some((b) => b === null)) return null
    // A prerelease must be the only comparator in its ||-set, even when other bounds are redundant.
    if (bounds.length > 1 && bounds.some((b) => b?.exact?.pre.length)) return null
    sets.push(bounds as Bound[])
  }
  return sets
}

function inBound(version: Version, b: Bound): boolean {
  if (b.exact) return compareVersions(version, b.exact) === 0
  if (b.lo) {
    const c = compareVersions(version, b.lo)
    if (c < 0 || (c === 0 && !b.loInclusive)) return false
  }
  if (b.hi) {
    const c = compareVersions(version, b.hi)
    if (c > 0 || (c === 0 && !b.hiInclusive)) return false
  }
  return true
}

export function satisfies(version: Version, range: Range): boolean {
  if (version.pre.length) return range.some((set) => set.length === 1 && set[0].exact !== null && compareVersions(version, set[0].exact) === 0)
  return range.some((set) => set.every((b) => inBound(version, b)))
}

// ───────────────────────────── resolver ─────────────────────────────

// Capability areas and verbs start with a lowercase letter and contain no
// hyphens; @N versions are distinct capability tokens.
export const CAPABILITY_TOKEN = /^cap\/[a-z][a-z0-9]*(\.[a-z][a-z0-9]*)?@[1-9][0-9]*$/
const CAPABILITY_NAME_MAX = 64
const SUBC_CAPABILITY_NAME = /^[a-z][a-z0-9]*(-[a-z0-9]+)*\/v[1-9][0-9]*$/

function capabilityTokenToManifest(token: string): string | null {
  if (!CAPABILITY_TOKEN.test(token)) return null
  const [tokenBody, version] = token.slice(4).split("@")
  const [area, verb] = tokenBody.split(".")
  const name = `cap-${area}${verb ? `-${verb}` : ""}`
  if (name.length > CAPABILITY_NAME_MAX) return null
  return `${name}/v${version}`
}

function capabilityManifestToToken(capability: string): string | null {
  const match = /^cap-([a-z][a-z0-9]*)(?:-([a-z][a-z0-9]*))?\/v([1-9][0-9]*)$/.exec(capability)
  if (!match) return null
  const [, area, verb, version] = match
  const name = capability.slice(0, capability.indexOf("/v"))
  if (name.length > CAPABILITY_NAME_MAX) return null
  return `cap/${area}${verb ? `.${verb}` : ""}@${version}`
}

type Kind = "persona" | "role" | "skill" | "flow" | "memory-profile"
type RefField = "extends" | "skills" | "flows" | "memory_profile" | "delegates_to"
const REF_KIND: Record<RefField, Kind> = { extends: "persona", skills: "skill", flows: "flow", memory_profile: "memory-profile", delegates_to: "role" }
type BodyRef = { field: RefField; package: string }
type PersonaRefFields = Partial<Record<RefField, unknown>>
type PackageRanges = Record<string, string>

const hasBuiltinPrefix = (value: unknown): value is `builtin:${string}` => typeof value === "string" && value.startsWith("builtin:")

// Only package inheritance produces an extends reference for the resolver.
function validatePersonaRefs(body: PersonaRefFields, packages: PackageRanges) {
  const invalid = (field: string) => ({ ok: false as const, code: "manifest_invalid", field })
  let ref: BodyRef | undefined
  if (Object.hasOwn(body, "extends")) {
    const target = body.extends
    if (!isCanonicalName(target)) return invalid("body.extends")
    ref = { field: "extends", package: target }
  }
  for (const field of ["memory_profile", "skills", "flows", "delegates_to"] as const) {
    const value = body[field]
    if (hasBuiltinPrefix(value) || (typeof value === "object" && value !== null && Object.values(value).some(hasBuiltinPrefix))) {
      return invalid(`body.${field}`)
    }
  }
  if (Object.keys(packages).some(hasBuiltinPrefix)) return invalid("requires.packages")
  return { ok: true as const, ref }
}

export interface RegistryVersion {
  version: string
  kind: Kind
  role?: MemoryProfileRole
  status: State
  requires: { capabilities: string[]; packages: PackageRanges }
  body?: Record<string, unknown> & { extends?: string }
  refs?: BodyRef[]
}

export type Refusal = { code: string; [detail: string]: unknown }
export type Resolution = { ok: true; picks: Record<string, string>; moves?: Record<string, { from: string | null; to: string | null; direction: string }> } | { ok: false; refusal: Refusal }

const byName = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0)

// Deterministic, non-backtracking resolution. Ranges accumulate: once a picked
// version has asked for a range, that range stays for the rest of the
// resolution even if the asker's own pick later moves. The candidate set for a
// package therefore only shrinks, picks only move down, and the loop ends.
type RootInput = { package: string; range: string } | { packages: Record<string, string>; agentRoots?: string[] }

export function resolve(
  registry: Record<string, RegistryVersion[]>,
  root: RootInput,
  localCapabilities: string[],
  currentPins?: Record<string, string>,
): Resolution {
  const ROOT = "(root)"
  const rootPackages = "packages" in root ? root.packages : { [root.package]: root.range }
  const rootNames = Object.keys(rootPackages).sort(byName)
  const ranges = new Map<string, Map<string, string>>()
  for (const pkg of rootNames) ranges.set(pkg, new Map([[ROOT, rootPackages[pkg]]]))
  const eligible = (pkg: string) =>
    registry[pkg].filter((rv) => rv.status === "available" && rv.requires.capabilities.every((t) => localCapabilities.includes(t)))
  let picks = new Map<string, RegistryVersion>()
  for (;;) {
    // One pass: walk breadth-first from the synthetic root through this pass's
    // picks, dependencies in name order. Each package is picked against every
    // range recorded so far, and its own ranges are recorded before its
    // dependencies are visited.
    picks = new Map()
    let added = false
    const queue = [...rootNames]
    while (queue.length) {
      const pkg = queue.shift()!
      if (picks.has(pkg)) continue
      if (hasBuiltinPrefix(pkg) || !registry[pkg]) return { ok: false, refusal: { code: "package_not_found", package: pkg } }
      const asked = [...(ranges.get(pkg) ?? new Map()).entries()].sort(([a], [b]) => byName(a, b))
      const parsed: Range[] = []
      for (const [by, text] of asked) {
        const r = parseRange(text)
        if (!r) return { ok: false, refusal: { code: "range_invalid", package: pkg, range: text, requested_by: by } }
        parsed.push(r)
      }
      const usable = eligible(pkg)
      const candidates = usable.filter((rv) => parsed.every((r) => satisfies(parseVersion(rv.version)!, r)))
      if (!candidates.length) {
        const each = parsed.every((r) => usable.some((rv) => satisfies(parseVersion(rv.version)!, r)))
        const detail = asked.map(([by, range]) => ({ requested_by: by, range }))
        return { ok: false, refusal: { code: asked.length > 1 && each ? "range_conflict" : "no_matching_version", package: pkg, ranges: detail } }
      }
      candidates.sort((a, b) => compareVersions(parseVersion(b.version)!, parseVersion(a.version)!))
      const pick = candidates[0]
      if (pick.body && pick.kind !== "persona") return { ok: false, refusal: { code: "manifest_invalid", package: pkg, field: "body.extends" } }
      const checked = validatePersonaRefs(pick.body ?? {}, pick.requires.packages)
      if (!checked.ok) return { ok: false, refusal: { code: checked.code, package: pkg, field: checked.field } }
      const builtinRef = pick.refs?.find((ref) => hasBuiltinPrefix(ref.package))
      if (builtinRef) return { ok: false, refusal: { code: "manifest_invalid", package: pkg, field: `body.${builtinRef.field}` } }
      picks.set(pkg, checked.ref ? { ...pick, refs: [...(pick.refs ?? []), checked.ref] } : pick)
      for (const [dep, text] of Object.entries(pick.requires.packages)) {
        const by = `${pkg}@${pick.version}`
        const recorded = ranges.get(dep) ?? new Map<string, string>()
        if (!recorded.has(by)) {
          recorded.set(by, text)
          ranges.set(dep, recorded)
          added = true
        }
      }
      queue.push(...Object.keys(pick.requires.packages).sort(byName))
    }
    if (!added) break
  }

  // Cycles: depth-first from each synthetic-root package, in name order;
  // dependencies in name order; the first back edge is reported as the path
  // that closes it.
  const stack: string[] = []
  const done = new Set<string>()
  const findCycle = (pkg: string): string[] | null => {
    const at = stack.indexOf(pkg)
    if (at >= 0) return [...stack.slice(at), pkg]
    if (done.has(pkg)) return null
    stack.push(pkg)
    for (const dep of Object.keys(picks.get(pkg)!.requires.packages).sort(byName)) {
      const cycle = findCycle(dep)
      if (cycle) return cycle
    }
    stack.pop()
    done.add(pkg)
    return null
  }
  for (const pkg of rootNames) {
    const cycle = findCycle(pkg)
    if (cycle) return { ok: false, refusal: { code: "dependency_cycle", cycle } }
  }

  // Body fields may only name packages from the same manifest's dependency
  // list, and each must resolve to the kind that field expects.
  const names = [...picks.keys()].sort(byName)
  for (const pkg of names) {
    for (const ref of picks.get(pkg)!.refs ?? []) {
      if (!Object.hasOwn(picks.get(pkg)!.requires.packages, ref.package)) return { ok: false, refusal: { code: "body_ref_missing", package: pkg, field: `body.${ref.field}`, ref: ref.package } }
    }
  }
  for (const pkg of names) {
    for (const ref of picks.get(pkg)!.refs ?? []) {
      const kind = picks.get(ref.package)!.kind
      if (kind !== REF_KIND[ref.field]) return { ok: false, refusal: { code: "kind_mismatch", package: pkg, field: `body.${ref.field}`, ref: ref.package, expected: REF_KIND[ref.field], found: kind } }
    }
  }

  const agentRoleRefusal = (pkg: string): Refusal | undefined => {
    const { role } = picks.get(pkg)!
    // The original kind-only fixtures do not carry a role.
    if (role !== undefined && role !== "agent") return { code: "role_mismatch", detail: { package: pkg, role, expected: "agent" } }
  }
  for (const pkg of names) {
    for (const ref of picks.get(pkg)!.refs ?? []) {
      if (ref.field !== "memory_profile") continue
      const refusal = agentRoleRefusal(ref.package)
      if (refusal) return { ok: false, refusal }
    }
  }

  // Pinned dependencies enter the synthetic root's ranges, not the agent's slot.
  const agentRoots = "agentRoots" in root && root.agentRoots ? [...root.agentRoots].sort(byName) : rootNames
  const slotPacks = new Set<string>()
  for (const pkg of agentRoots) {
    const { kind, role, refs } = picks.get(pkg)!
    if (kind === "memory-profile") {
      const refusal = agentRoleRefusal(pkg)
      if (refusal) return { ok: false, refusal }
      if (role === "agent") slotPacks.add(pkg)
    }
    for (const ref of refs ?? []) {
      if (ref.field === "memory_profile" && picks.get(ref.package)!.role === "agent") slotPacks.add(ref.package)
    }
  }
  if (slotPacks.size > 1) return { ok: false, refusal: { code: "kind_slot_taken" } }

  const out = Object.fromEntries(names.map((pkg) => [pkg, picks.get(pkg)!.version]))
  if (!currentPins) return { ok: true, picks: out }
  const moves: Record<string, { from: string | null; to: string | null; direction: string }> = {}
  for (const pkg of [...new Set([...Object.keys(currentPins), ...names])].sort(byName)) {
    const from = currentPins[pkg] ?? null
    const to = out[pkg] ?? null
    const direction =
      from === null ? "added" : to === null ? "removed" : (["down", "same", "up"] as const)[Math.sign(compareVersions(parseVersion(to)!, parseVersion(from)!)) + 1]
    moves[pkg] = { from, to, direction }
  }
  return { ok: true, picks: out, moves }
}

function buildSyntheticRootRanges(
  registry: Record<string, RegistryVersion[]>,
  roots: Record<string, string>,
  subjectRoots: string[],
  currentPins: Record<string, string>,
): Record<string, string> {
  const rootNames = Object.keys(roots).sort(byName)
  const subjects = new Set(subjectRoots)
  for (const subject of subjects) {
    if (!Object.hasOwn(roots, subject)) throw new Error(`subject root ${subject} is not in roots`)
  }

  const pinnedClosure = (startingRoots: string[]) => {
    const reached = new Set<string>()
    const queue = [...startingRoots].sort(byName)
    while (queue.length) {
      const pkg = queue.shift()!
      if (reached.has(pkg)) continue
      reached.add(pkg)
      const pinnedVersion = currentPins[pkg]
      if (pinnedVersion === undefined) continue
      const pinned = registry[pkg]?.find((version) => version.version === pinnedVersion)
      if (!pinned) continue
      queue.push(...Object.keys(pinned.requires.packages).filter((dep) => currentPins[dep] !== undefined).sort(byName))
    }
    return reached
  }

  const nonSubjectReachable = pinnedClosure(rootNames.filter((root) => !subjects.has(root)))
  const subjectSet = new Set(subjectRoots)
  for (const pkg of Object.keys(currentPins)) {
    if (!Object.hasOwn(roots, pkg) && !nonSubjectReachable.has(pkg)) subjectSet.add(pkg)
  }

  const rootRanges: Record<string, string> = {}
  for (const root of rootNames) {
    if (subjects.has(root)) {
      rootRanges[root] = roots[root]
    } else {
      const pinnedVersion = currentPins[root]
      if (pinnedVersion === undefined) throw new Error(`non-subject root ${root} has no current pin`)
      rootRanges[root] = `=${pinnedVersion}`
    }
  }
  for (const pkg of Object.keys(currentPins).sort(byName)) {
    if (!subjectSet.has(pkg)) rootRanges[pkg] = `=${currentPins[pkg]}`
  }
  return Object.fromEntries(Object.entries(rootRanges).sort(([a], [b]) => byName(a, b)))
}

function resolveSeveralRoots(
  registry: Record<string, RegistryVersion[]>,
  roots: Record<string, string>,
  subjectRoots: string[],
  currentPins: Record<string, string>,
  localCapabilities: string[],
): { rootRanges: Record<string, string>; result: Resolution } {
  const rootRanges = buildSyntheticRootRanges(registry, roots, subjectRoots, currentPins)
  const result = resolve(registry, { packages: rootRanges, agentRoots: Object.keys(roots) }, localCapabilities, currentPins)
  if (result.ok || (result.refusal.code !== "range_conflict" && result.refusal.code !== "no_matching_version")) return { rootRanges, result }

  const pkg = result.refusal.package
  if (typeof pkg !== "string") return { rootRanges, result }
  const pinnedVersion = currentPins[pkg]
  if (pinnedVersion === undefined || rootRanges[pkg] !== `=${pinnedVersion}`) return { rootRanges, result }
  const pinned = parseVersion(pinnedVersion)
  const constraints = Array.isArray(result.refusal.ranges) ? result.refusal.ranges as { requested_by: string; range: string }[] : []
  const conflict = constraints.find(({ requested_by, range }) => {
    if (requested_by === "(root)" && range === `=${pinnedVersion}`) return false
    const parsed = parseRange(range)
    return pinned !== null && parsed !== null && !satisfies(pinned, parsed)
  })
  if (!conflict) return { rootRanges, result }
  return {
    rootRanges,
    result: {
      ok: false,
      refusal: { code: "pin_conflict", package: pkg, pinned_version: pinnedVersion, range: conflict.range, requested_by: conflict.requested_by },
    },
  }
}

function resolverVectors() {
  const rv = (version: string, o: { kind?: Kind; role?: MemoryProfileRole; status?: State; caps?: string[]; deps?: Record<string, string>; refs?: { field: RefField; package: string }[] } = {}): RegistryVersion => ({
    version,
    kind: o.kind ?? "persona",
    ...(o.role ? { role: o.role } : {}),
    status: o.status ?? "available",
    requires: { capabilities: o.caps ?? [], packages: o.deps ?? {} },
    ...(o.refs ? { refs: o.refs } : {}),
  })

  const rangeCases: [string, string, boolean][] = [
    ["^1", "1.0.0", true], ["^1", "1.9.3", true], ["^1", "2.0.0", false], ["^1", "0.9.0", false],
    ["^1.2", "1.2.0", true], ["^1.2", "1.1.9", false],
    ["^1.2.3", "1.2.3", true], ["^1.2.3", "1.2.2", false], ["^1.2.3", "1.99.0", true],
    ["^0.2.3", "0.2.9", true], ["^0.2.3", "0.3.0", false],
    ["^0.0.3", "0.0.3", true], ["^0.0.3", "0.0.4", false],
    ["^0.0", "0.0.9", true], ["^0.0", "0.1.0", false],
    ["^0", "0.9.9", true], ["^0", "1.0.0", false],
    ["~1", "1.9.0", true], ["~1.2", "1.2.9", true], ["~1.2", "1.3.0", false], ["~1.2.3", "1.2.2", false], ["~1.2.3", "1.2.9", true],
    ["1", "1.5.0", true], ["1.2", "1.2.7", true], ["1.2", "1.3.0", false], ["1.2.3", "1.2.3", true], ["1.2.3", "1.2.4", false], ["=1.2.3", "1.2.3", true], ["=1.2", "1.2.5", true],
    [">=1.2.3", "2.0.0", true], [">1.2.3", "1.2.3", false], [">1.2", "1.2.9", false], [">1.2", "1.3.0", true],
    ["<1.2", "1.1.9", true], ["<1.2", "1.2.0", false], ["<=1.2", "1.2.9", true], ["<=1.2", "1.3.0", false], ["<=1.2.3", "1.2.3", true], ["<=1.2.3", "1.2.4", false],
    [">=1.2.0 <1.4.0", "1.3.9", true], [">=1.2.0 <1.4.0", "1.4.0", false],
    ["^1 || ^3", "3.1.0", true], ["^1 || ^3", "2.0.0", false], ["^1||^3", "1.0.0", true],
    ["*", "5.0.0", true], ["*", "0.0.0", true], ["*", "1.0.0-beta.1", false],
    ["^1", "1.3.0-beta.1", false], ["<1.3.0", "1.3.0-beta.1", false], ["1.3.0", "1.3.0-beta.1", false],
    ["1.3.0-beta.1", "1.3.0-beta.1", true], ["=1.3.0-beta.1", "1.3.0-beta.1", true], ["1.3.0-beta.1", "1.3.0-beta.2", false], ["1.3.0-beta.1", "1.3.0", false],
    ["1.3.0-beta.1 || ^2", "1.3.0-beta.1", true],
    ["=9007199254740991.0.0", "9007199254740991.0.0", true],
  ]
  const ranges = rangeCases.map(([range, version, expected]) => {
    const r = parseRange(range)
    const ver = parseVersion(version)
    if (!r || !ver) throw new Error(`range vector ${range} ${version} does not parse`)
    if (satisfies(ver, r) !== expected) throw new Error(`range vector ${range} ${version}: expected ${expected}`)
    return { range, version, satisfies: expected }
  })
  const invalidRanges = ["", " ", "latest", "^", "1.x", "1.2.*", "v1.2.3", ">= 1.2.3", "1.2 - 1.4", "^1.2.3-beta.1", ">=1.0.0-rc.1", "~1.2.3-beta", "1.3.0-beta.1 >=1.0.0", "1.2.3+build", "01.2.3", "* >1", "1 ||"].map((range) => {
    if (parseRange(range) !== null) throw new Error(`range ${JSON.stringify(range)} should be invalid`)
    return { range, code: "range_invalid" }
  })
  const precedence = ["1.0.0-alpha", "1.0.0-alpha.1", "1.0.0-alpha.beta", "1.0.0-beta", "1.0.0-beta.2", "1.0.0-beta.11", "1.0.0-rc.1", "1.0.0", "1.0.1", "1.1.0", "1.10.0", "2.0.0"]
  for (let i = 1; i < precedence.length; i++) {
    if (compareVersions(parseVersion(precedence[i - 1])!, parseVersion(precedence[i])!) >= 0) throw new Error(`precedence ${precedence[i]}`)
  }
  const invalidVersions = ["1.0", "1", "1.0.0+build.1", "01.0.0", "1.0.0-01", "v1.0.0", "1.0.0-", "1.0.0-beta..1", "1.0.0 ", "9007199254740992.0.0", "0.9007199254740992.0", "0.0.9007199254740992"].map((version) => {
    if (parseVersion(version) !== null) throw new Error(`version ${version} should be invalid`)
    return { version, code: "version_invalid" }
  })

  type Case = {
    name: string
    note: string
    local_capabilities: string[]
    registry: Record<string, RegistryVersion[]>
    expect: Resolution
  } & (
    | { root: { package: string; range: string }; current_pins?: Record<string, string> }
    | {
        roots: Record<string, string>
        subject_roots: string[]
        current_pins: Record<string, string>
        synthetic_root: { requires: { packages: Record<string, string> } }
      }
  )
  const head = "@x/head"
  const caps: string[] = []
  const cases: Case[] = [
    { name: "highest_in_range", note: "", local_capabilities: caps, registry: { [head]: [rv("1.0.0"), rv("1.2.0"), rv("2.0.0")] }, root: { package: head, range: "^1" }, expect: { ok: true, picks: { [head]: "1.2.0" } } },
    {
      name: "withdrawn_skipped",
      note: "",
      local_capabilities: caps,
      registry: { [head]: [rv("1.1.0"), rv("1.2.0", { status: "withdrawn" })] },
      root: { package: head, range: "^1" },
      expect: { ok: true, picks: { [head]: "1.1.0" } },
    },
    {
      name: "tombstoned_and_revoked_skipped",
      note: "",
      local_capabilities: caps,
      registry: { [head]: [rv("1.1.0"), rv("1.2.0", { status: "revoked" }), rv("1.3.0", { status: "tombstoned" })] },
      root: { package: head, range: "^1" },
      expect: { ok: true, picks: { [head]: "1.1.0" } },
    },
    {
      name: "exact_range_on_withdrawn_version",
      note: "resolution skips a withdrawn version even when the range names it exactly; an existing pin to it keeps working, outside resolution",
      local_capabilities: caps,
      registry: { [head]: [rv("1.1.0"), rv("1.2.0", { status: "withdrawn" })] },
      root: { package: head, range: "1.2.0" },
      expect: { ok: false, refusal: { code: "no_matching_version", package: head, ranges: [{ requested_by: "(root)", range: "1.2.0" }] } },
    },
    { name: "prerelease_not_picked_by_range", note: "", local_capabilities: caps, registry: { [head]: [rv("1.2.0"), rv("1.3.0-beta.1")] }, root: { package: head, range: "^1" }, expect: { ok: true, picks: { [head]: "1.2.0" } } },
    {
      name: "prerelease_named_exactly",
      note: "",
      local_capabilities: caps,
      registry: { [head]: [rv("1.2.0"), rv("1.3.0-beta.1")] },
      root: { package: head, range: "1.3.0-beta.1" },
      expect: { ok: true, picks: { [head]: "1.3.0-beta.1" } },
    },
    {
      name: "capability_filter",
      note: "1.3.0 needs a token no local module declares; tokens match by exact string",
      local_capabilities: ["cap/flow.template@1"],
      registry: { [head]: [rv("1.2.0", { caps: ["cap/flow.template@1"] }), rv("1.3.0", { caps: ["cap/flow.template@2"] })] },
      root: { package: head, range: "^1" },
      expect: { ok: true, picks: { [head]: "1.2.0" } },
    },
    {
      name: "capability_unmet",
      note: "",
      local_capabilities: ["cap/flow.template@1"],
      registry: { [head]: [rv("1.3.0", { caps: ["cap/flow.template@2"] })] },
      root: { package: head, range: "^1" },
      expect: { ok: false, refusal: { code: "no_matching_version", package: head, ranges: [{ requested_by: "(root)", range: "^1" }] } },
    },
    {
      name: "persona_closure",
      note: "every body reference is in requires.packages and resolves to the expected kind; the delegate keeps its legacy name because prefixes are checked only on first publish",
      local_capabilities: caps,
      registry: {
        [head]: [
          rv("1.0.0", {
            deps: { "@x/base": "^1", "@x/skill-a": "^2", "@x/flow-a": "^4", "@x/mason": "^1", "@x/memory": "^1" },
            refs: [
              { field: "extends", package: "@x/base" },
              { field: "skills", package: "@x/skill-a" },
              { field: "flows", package: "@x/flow-a" },
              { field: "delegates_to", package: "@x/mason" },
              { field: "memory_profile", package: "@x/memory" },
            ],
          }),
        ],
        "@x/base": [rv("1.0.0"), rv("1.4.1")],
        "@x/skill-a": [rv("2.0.0", { kind: "skill" }), rv("2.1.0", { kind: "skill" }), rv("3.0.0", { kind: "skill" })],
        "@x/flow-a": [rv("4.2.0", { kind: "flow" })],
        "@x/mason": [rv("1.0.0", { kind: "role" })],
        "@x/memory": [rv("1.0.0", { kind: "memory-profile" })],
      },
      root: { package: head, range: "^1" },
      expect: { ok: true, picks: { "@x/base": "1.4.1", "@x/flow-a": "4.2.0", [head]: "1.0.0", "@x/mason": "1.0.0", "@x/memory": "1.0.0", "@x/skill-a": "2.1.0" } },
    },
    {
      name: "persona_extends_builtin",
      note: "a v2 root persona has no extends, so it adds no resolver reference or package dependency",
      local_capabilities: caps,
      registry: { [head]: [{ ...rv("1.0.0"), body: rootPersonaBody("PROMPT.md") }] },
      root: { package: head, range: "^1" },
      expect: { ok: true, picks: { [head]: "1.0.0" } },
    },
    {
      name: "shared_dependency_intersection",
      note: "one version per package: c must satisfy both ^1.2 and ~1.3",
      local_capabilities: caps,
      registry: {
        [head]: [rv("1.0.0", { deps: { "@x/a": "^1", "@x/b": "^1" } })],
        "@x/a": [rv("1.0.0", { deps: { "@x/c": "^1.2" } })],
        "@x/b": [rv("1.0.0", { deps: { "@x/c": "~1.3" } })],
        "@x/c": [rv("1.2.0"), rv("1.3.0"), rv("1.3.5"), rv("1.4.0")],
      },
      root: { package: head, range: "^1" },
      expect: { ok: true, picks: { "@x/a": "1.0.0", "@x/b": "1.0.0", "@x/c": "1.3.5", [head]: "1.0.0" } },
    },
    {
      name: "conflicting_ranges",
      note: "each range alone has a version; together none: refused by name",
      local_capabilities: caps,
      registry: {
        [head]: [rv("1.0.0", { deps: { "@x/a": "^1", "@x/b": "^1" } })],
        "@x/a": [rv("1.0.0", { deps: { "@x/c": "^1" } })],
        "@x/b": [rv("1.0.0", { deps: { "@x/c": "^2" } })],
        "@x/c": [rv("1.0.0"), rv("2.0.0")],
      },
      root: { package: head, range: "^1" },
      expect: {
        ok: false,
        refusal: { code: "range_conflict", package: "@x/c", ranges: [{ requested_by: "@x/a@1.0.0", range: "^1" }, { requested_by: "@x/b@1.0.0", range: "^2" }] },
      },
    },
    {
      name: "later_range_moves_pick_down",
      note: "a@1.1.0 asks for c ~1.0, so c resolves to 1.0.5, not the highest ^1 version",
      local_capabilities: caps,
      registry: {
        [head]: [rv("1.0.0", { deps: { "@x/a": "^1", "@x/c": "^1" } })],
        "@x/a": [rv("1.0.0"), rv("1.1.0", { deps: { "@x/c": "~1.0" } })],
        "@x/c": [rv("1.0.5"), rv("1.1.0")],
      },
      root: { package: head, range: "^1" },
      expect: { ok: true, picks: { "@x/a": "1.1.0", "@x/c": "1.0.5", [head]: "1.0.0" } },
    },
    {
      name: "superseded_ranges_kept",
      note: "b@1.1.0 asked for a <1.1 before b moved down; that range stays, so a ends at 1.0.0 although a backtracking solver could pick a 1.1.0",
      local_capabilities: caps,
      registry: {
        [head]: [rv("1.0.0", { deps: { "@x/a": "^1", "@x/b": "^1" } })],
        "@x/a": [rv("1.0.0", { deps: { "@x/b": "<1.1" } }), rv("1.1.0")],
        "@x/b": [rv("1.0.0"), rv("1.1.0", { deps: { "@x/a": "<1.1" } })],
      },
      root: { package: head, range: "^1" },
      expect: { ok: true, picks: { "@x/a": "1.0.0", "@x/b": "1.0.0", [head]: "1.0.0" } },
    },
    {
      name: "cycle",
      note: "",
      local_capabilities: caps,
      registry: { [head]: [rv("1.0.0", { deps: { "@x/a": "^1" } })], "@x/a": [rv("1.0.0", { deps: { "@x/b": "^1" } })], "@x/b": [rv("1.0.0", { deps: { "@x/a": "^1" } })] },
      root: { package: head, range: "^1" },
      expect: { ok: false, refusal: { code: "dependency_cycle", cycle: ["@x/a", "@x/b", "@x/a"] } },
    },
    {
      name: "self_dependency",
      note: "",
      local_capabilities: caps,
      registry: { [head]: [rv("1.0.0", { deps: { [head]: "^1" } })] },
      root: { package: head, range: "^1" },
      expect: { ok: false, refusal: { code: "dependency_cycle", cycle: [head, head] } },
    },
    {
      name: "unknown_package",
      note: "",
      local_capabilities: caps,
      registry: { [head]: [rv("1.0.0", { deps: { "@x/missing": "^1" } })] },
      root: { package: head, range: "^1" },
      expect: { ok: false, refusal: { code: "package_not_found", package: "@x/missing" } },
    },
    {
      name: "invalid_dependency_range",
      note: "",
      local_capabilities: caps,
      registry: { [head]: [rv("1.0.0", { deps: { "@x/a": "1.x" } })], "@x/a": [rv("1.0.0")] },
      root: { package: head, range: "^1" },
      expect: { ok: false, refusal: { code: "range_invalid", package: "@x/a", range: "1.x", requested_by: "@x/head@1.0.0" } },
    },
    {
      name: "invalid_root_range",
      note: "",
      local_capabilities: caps,
      registry: { [head]: [rv("1.0.0")] },
      root: { package: head, range: "latest" },
      expect: { ok: false, refusal: { code: "range_invalid", package: head, range: "latest", requested_by: "(root)" } },
    },
    {
      name: "body_ref_not_in_requires",
      note: "a body field names a package the dependency list lacks",
      local_capabilities: caps,
      registry: { [head]: [rv("1.0.0", { refs: [{ field: "skills", package: "@x/skill-a" }] })], "@x/skill-a": [rv("1.0.0", { kind: "skill" })] },
      root: { package: head, range: "^1" },
      expect: { ok: false, refusal: { code: "body_ref_missing", package: head, field: "body.skills", ref: "@x/skill-a" } },
    },
    {
      name: "body_ref_wrong_kind",
      note: "skills names a persona package",
      local_capabilities: caps,
      registry: { [head]: [rv("1.0.0", { deps: { "@x/skill-a": "^1" }, refs: [{ field: "skills", package: "@x/skill-a" }] })], "@x/skill-a": [rv("1.0.0")] },
      root: { package: head, range: "^1" },
      expect: { ok: false, refusal: { code: "kind_mismatch", package: head, field: "body.skills", ref: "@x/skill-a", expected: "skill", found: "persona" } },
    },
    {
      name: "downgrade_after_withdrawal",
      note: "the pinned 1.3.0 was withdrawn; an explicit upgrade re-resolves and the pin moves down",
      local_capabilities: caps,
      registry: {
        [head]: [rv("1.2.0", { deps: { "@x/a": "^1" } }), rv("1.3.0", { status: "withdrawn", deps: { "@x/a": "~1.1" } })],
        "@x/a": [rv("1.1.0"), rv("1.2.0")],
      },
      root: { package: head, range: "^1" },
      current_pins: { [head]: "1.3.0", "@x/a": "1.1.0" },
      expect: {
        ok: true,
        picks: { "@x/a": "1.2.0", [head]: "1.2.0" },
        moves: { "@x/a": { from: "1.1.0", to: "1.2.0", direction: "up" }, [head]: { from: "1.3.0", to: "1.2.0", direction: "down" } },
      },
    },
    {
      name: "dependency_dropped",
      note: "",
      local_capabilities: caps,
      registry: { [head]: [rv("1.0.0", { deps: { "@x/old": "^1" } }), rv("1.1.0")], "@x/old": [rv("1.0.0")] },
      root: { package: head, range: "^1" },
      current_pins: { [head]: "1.0.0", "@x/old": "1.0.0" },
      expect: { ok: true, picks: { [head]: "1.1.0" }, moves: { [head]: { from: "1.0.0", to: "1.1.0", direction: "up" }, "@x/old": { from: "1.0.0", to: null, direction: "removed" } } },
    },
    {
      name: "install_preserves_existing_pins",
      note: "installing B pins existing root A and shared dependency D exactly, while B and its new dependency E are added",
      local_capabilities: caps,
      registry: {
        "@x/a": [rv("1.0.0", { deps: { "@x/d": "^1.0.0" } })],
        "@x/b": [rv("1.0.0", { deps: { "@x/d": "^1.0.0", "@x/e": "^1.0.0" } })],
        "@x/d": [rv("1.0.0"), rv("1.1.0")],
        "@x/e": [rv("1.0.0")],
      },
      roots: { "@x/a": "^1.0.0", "@x/b": "^1.0.0" },
      subject_roots: ["@x/b"],
      current_pins: { "@x/a": "1.0.0", "@x/d": "1.0.0" },
      synthetic_root: { requires: { packages: { "@x/a": "=1.0.0", "@x/b": "^1.0.0", "@x/d": "=1.0.0" } } },
      expect: {
        ok: true,
        picks: { "@x/a": "1.0.0", "@x/b": "1.0.0", "@x/d": "1.0.0", "@x/e": "1.0.0" },
        moves: {
          "@x/a": { from: "1.0.0", to: "1.0.0", direction: "same" },
          "@x/b": { from: null, to: "1.0.0", direction: "added" },
          "@x/d": { from: "1.0.0", to: "1.0.0", direction: "same" },
          "@x/e": { from: null, to: "1.0.0", direction: "added" },
        },
      },
    },
    {
      name: "install_pin_conflict",
      note: "B's D range conflicts with D's exact installed pin, so install refuses instead of moving D",
      local_capabilities: caps,
      registry: {
        "@x/a": [rv("1.0.0", { deps: { "@x/d": "^1.0.0" } })],
        "@x/b": [rv("1.0.0", { deps: { "@x/d": "^1.1.0", "@x/e": "^1.0.0" } })],
        "@x/d": [rv("1.0.0"), rv("1.1.0")],
        "@x/e": [rv("1.0.0")],
      },
      roots: { "@x/a": "^1.0.0", "@x/b": "^1.0.0" },
      subject_roots: ["@x/b"],
      current_pins: { "@x/a": "1.0.0", "@x/d": "1.0.0" },
      synthetic_root: { requires: { packages: { "@x/a": "=1.0.0", "@x/b": "^1.0.0", "@x/d": "=1.0.0" } } },
      expect: {
        ok: false,
        refusal: { code: "pin_conflict", package: "@x/d", pinned_version: "1.0.0", range: "^1.1.0", requested_by: "@x/b@1.0.0" },
      },
    },
    {
      name: "named_upgrade_keeps_shared_dependency_pinned",
      note: "upgrading A lets A move, but C also reaches D so D remains pinned at 1.0.0",
      local_capabilities: caps,
      registry: {
        "@x/a": [rv("1.0.0", { deps: { "@x/d": "^1.0.0" } }), rv("1.1.0", { deps: { "@x/d": "^1.0.0" } })],
        "@x/c": [rv("1.0.0", { deps: { "@x/d": "^1.0.0" } })],
        "@x/d": [rv("1.0.0"), rv("1.1.0")],
      },
      roots: { "@x/a": "^1.0.0", "@x/c": "^1.0.0" },
      subject_roots: ["@x/a"],
      current_pins: { "@x/a": "1.0.0", "@x/c": "1.0.0", "@x/d": "1.0.0" },
      synthetic_root: { requires: { packages: { "@x/a": "^1.0.0", "@x/c": "=1.0.0", "@x/d": "=1.0.0" } } },
      expect: {
        ok: true,
        picks: { "@x/a": "1.1.0", "@x/c": "1.0.0", "@x/d": "1.0.0" },
        moves: {
          "@x/a": { from: "1.0.0", to: "1.1.0", direction: "up" },
          "@x/c": { from: "1.0.0", to: "1.0.0", direction: "same" },
          "@x/d": { from: "1.0.0", to: "1.0.0", direction: "same" },
        },
      },
    },
    {
      name: "upgrade_all_moves_shared_dependency",
      note: "both roots are subjects, so no root outside the upgrade pins shared dependency D",
      local_capabilities: caps,
      registry: {
        "@x/a": [rv("1.0.0", { deps: { "@x/d": "^1.0.0" } }), rv("1.1.0", { deps: { "@x/d": "^1.0.0" } })],
        "@x/c": [rv("1.0.0", { deps: { "@x/d": "^1.0.0" } })],
        "@x/d": [rv("1.0.0"), rv("1.1.0")],
      },
      roots: { "@x/a": "^1.0.0", "@x/c": "^1.0.0" },
      subject_roots: ["@x/a", "@x/c"],
      current_pins: { "@x/a": "1.0.0", "@x/c": "1.0.0", "@x/d": "1.0.0" },
      synthetic_root: { requires: { packages: { "@x/a": "^1.0.0", "@x/c": "^1.0.0" } } },
      expect: {
        ok: true,
        picks: { "@x/a": "1.1.0", "@x/c": "1.0.0", "@x/d": "1.1.0" },
        moves: {
          "@x/a": { from: "1.0.0", to: "1.1.0", direction: "up" },
          "@x/c": { from: "1.0.0", to: "1.0.0", direction: "same" },
          "@x/d": { from: "1.0.0", to: "1.1.0", direction: "up" },
        },
      },
    },
    {
      name: "persona_memory_profile_agent",
      note: "a persona's agent pack resolves, and that pack can depend on a base pack",
      local_capabilities: caps,
      registry: {
        [head]: [rv("1.0.0", { deps: { "@x/memory": "^1" }, refs: [{ field: "memory_profile", package: "@x/memory" }] })],
        "@x/memory": [rv("1.0.0", { kind: "memory-profile", role: "agent", deps: { "@x/memory-base": "^1" } })],
        "@x/memory-base": [rv("1.0.0", { kind: "memory-profile", role: "base" })],
      },
      root: { package: head, range: "^1" },
      expect: { ok: true, picks: { [head]: "1.0.0", "@x/memory": "1.0.0", "@x/memory-base": "1.0.0" } },
    },
    {
      name: "persona_memory_profile_project",
      note: "a persona's memory_profile cannot name a project pack even though its kind matches",
      local_capabilities: caps,
      registry: {
        [head]: [rv("1.0.0", { deps: { "@x/memory": "^1" }, refs: [{ field: "memory_profile", package: "@x/memory" }] })],
        "@x/memory": [rv("1.0.0", { kind: "memory-profile", role: "project" })],
      },
      root: { package: head, range: "^1" },
      expect: { ok: false, refusal: { code: "role_mismatch", detail: { package: "@x/memory", role: "project", expected: "agent" } } },
    },
    {
      name: "persona_memory_profile_base",
      note: "a persona's memory_profile cannot place a base pack in its memory slot",
      local_capabilities: caps,
      registry: {
        [head]: [rv("1.0.0", { deps: { "@x/memory": "^1" }, refs: [{ field: "memory_profile", package: "@x/memory" }] })],
        "@x/memory": [rv("1.0.0", { kind: "memory-profile", role: "base" })],
      },
      root: { package: head, range: "^1" },
      expect: { ok: false, refusal: { code: "role_mismatch", detail: { package: "@x/memory", role: "base", expected: "agent" } } },
    },
    {
      name: "memory_profile_base_root",
      note: "a base pack is dependency-only and cannot be installed as an agent root",
      local_capabilities: caps,
      registry: { "@x/memory": [rv("1.0.0", { kind: "memory-profile", role: "base" })] },
      root: { package: "@x/memory", range: "^1" },
      expect: { ok: false, refusal: { code: "role_mismatch", detail: { package: "@x/memory", role: "base", expected: "agent" } } },
    },
    {
      name: "memory_profile_agent_slot_taken",
      note: "installing another agent pack refuses because the installed persona already fills the agent's memory slot",
      local_capabilities: caps,
      registry: {
        [head]: [rv("1.0.0", { deps: { "@x/memory": "^1" }, refs: [{ field: "memory_profile", package: "@x/memory" }] })],
        "@x/memory": [rv("1.0.0", { kind: "memory-profile", role: "agent" })],
        "@x/memory-other": [rv("1.0.0", { kind: "memory-profile", role: "agent" })],
      },
      roots: { [head]: "^1", "@x/memory-other": "^1" },
      subject_roots: ["@x/memory-other"],
      current_pins: { [head]: "1.0.0", "@x/memory": "1.0.0" },
      synthetic_root: { requires: { packages: { [head]: "=1.0.0", "@x/memory": "=1.0.0", "@x/memory-other": "^1" } } },
      expect: { ok: false, refusal: { code: "kind_slot_taken" } },
    },
  ]
  for (const c of cases) {
    let got: Resolution
    if ("root" in c) {
      got = resolve(c.registry, c.root, c.local_capabilities, c.current_pins)
    } else {
      const { rootRanges, result } = resolveSeveralRoots(c.registry, c.roots, c.subject_roots, c.current_pins, c.local_capabilities)
      const expectedRanges = c.synthetic_root.requires.packages
      if (JSON.stringify(rootRanges) !== JSON.stringify(expectedRanges)) {
        throw new Error(`resolver case ${c.name}: synthetic root ranges ${JSON.stringify(rootRanges)} did not match ${JSON.stringify(expectedRanges)}`)
      }
      got = result
    }
    if (JSON.stringify(got) !== JSON.stringify(c.expect)) throw new Error(`resolver case ${c.name}: got ${JSON.stringify(got)}`)
  }
  const tokenValid = ["cap/code.read@1", "cap/shell@1", "cap/flow.template@2", "cap/code.read@10"]
  const tokenInvalid = ["code.read@1", "cap/code.read", "cap/code.read@0", "cap/code.read@01", "cap/Code.read@1", "cap/code.read.all@1", "cap/code_read@1", "flow-templates/v1", "cap/.read@1", "cap/code.@1", "cap/memory-profile.read@1", "cap/code-x.read@1", "cap/code.re-ad@1", "cap/1code.read@1", "cap/code.1read@1"]
  for (const t of tokenValid) if (!CAPABILITY_TOKEN.test(t)) throw new Error(`token ${t} should be valid`)
  for (const t of tokenInvalid) if (CAPABILITY_TOKEN.test(t)) throw new Error(`token ${t} should be invalid`)
  for (const c of cases) for (const t of [...c.local_capabilities, ...Object.values(c.registry).flatMap((vs) => vs.flatMap((x) => x.requires.capabilities))]) {
    if (!CAPABILITY_TOKEN.test(t)) throw new Error(`resolver case ${c.name}: token ${t} breaks the grammar`)
  }
  const capabilityPairs = [
    { token: "cap/code.read@1", capability: "cap-code-read/v1" },
    { token: "cap/shell@1", capability: "cap-shell/v1" },
    { token: "cap/flow.template@2", capability: "cap-flow-template/v2" },
    { token: "cap/code.read@10", capability: "cap-code-read/v10" },
    { token: `cap/${"a".repeat(60)}@1`, capability: `cap-${"a".repeat(60)}/v1` },
  ]
  const tokenTooLong = `cap/${"a".repeat(61)}@1`
  const capabilityNotAToken = ["cap-a-b-c/v1", "cap-/v1", "cap-code-/v1", "flow-scopes/v1", "cap-code-read/v0", "cap-Code-read/v1"]
  for (const { token, capability } of capabilityPairs) {
    const name = capability.slice(0, capability.indexOf("/v"))
    if (capabilityTokenToManifest(token) !== capability) throw new Error(`capability mapping ${token} should produce ${capability}`)
    if (capabilityManifestToToken(capability) !== token) throw new Error(`capability mapping ${capability} should produce ${token}`)
    if (!SUBC_CAPABILITY_NAME.test(capability) || name.length > CAPABILITY_NAME_MAX) {
      throw new Error(`capability mapping ${capability} does not satisfy the subc name rule`)
    }
  }
  const tooLongName = `cap-${"a".repeat(61)}`
  if (!CAPABILITY_TOKEN.test(tokenTooLong) || tooLongName.length !== 65 || capabilityTokenToManifest(tokenTooLong) !== null) {
    throw new Error(`capability token ${tokenTooLong} should be refused for exceeding the manifest name limit`)
  }
  if (capabilityManifestToToken(`${tooLongName}/v1`) !== null) {
    throw new Error("capability manifest name over 64 characters should not map to a token")
  }
  for (const capability of capabilityNotAToken) {
    if (capabilityManifestToToken(capability) !== null) throw new Error(`capability ${capability} should not map to a token`)
  }
  return {
    schema: "ck-catalog-v1/resolver",
    rules: {
      versions: "SemVer 2.0.0 without build metadata; every core part (major, minor, patch) is at most 2^53 - 1 everywhere a version appears",
      capability_token: CAPABILITY_TOKEN.source,
      range_grammar: 'range := set ("||" set)*; set := comparator (whitespace comparator)*; comparator := "*" | op? partial; op := ^ ~ >= <= > < =; partial := N | N.N | N.N.N | N.N.N-prerelease',
      prerelease: "a prerelease version satisfies a range only when one ||-set is exactly that version (bare or =); a prerelease anywhere else in a range is range_invalid",
      eligibility: "status available, and every requires.capabilities token is declared by a local module (exact string match)",
      algorithm: "in passes: walk breadth-first from the root, dependencies in name order; pick each package once per pass as the highest eligible version satisfying every range recorded for it so far, then record that version's requires.packages ranges (keyed by requester name@version). Stop after a pass that records nothing new. Recorded ranges are never removed. Then check cycles, then body references.",
      pin_stability: "the synthetic root requires every current pin at =version except subject roots and pinned dependencies no non-subject root reaches; install subjects only the new root, named upgrade subjects that root, and upgrade all subjects every root. A conflicting exact pin refuses pin_conflict.",
      refusal_detail: "ranges are listed sorted by requested_by; '(root)' is the spec's own range; other requesters are name@version",
      picks_order: "picks and moves are objects keyed by package name in ascending order",
    },
    ranges,
    invalid_ranges: invalidRanges,
    precedence_ascending: precedence,
    invalid_versions: invalidVersions,
    capability_tokens: { valid: tokenValid, invalid: tokenInvalid },
    capability_manifest_mapping: { pairs: capabilityPairs, token_too_long: tokenTooLong, capability_not_a_token: capabilityNotAToken },
    cases,
  }
}

// ───────────────────────────── files ─────────────────────────────

export const JSON_FILES = ["names.json", "persona-v2.json", "role.json", "plugin.json", "github-skills.json", "skill-package.json", "ability-package.json", "card-proof.json", "card-picks.json", "record.json", "archive.json", "status.json", "statements.json", "resolver.json", "starter-bundle.json", "unknown-member.json", "manifest.json", "defaults/defaults-v2.json", "defaults/existing-project-keeps-record.json", "defaults/display-text.json"] as const
export const IMPORTED_SHA256 = {
  "refusals/refusals.json": "7f761655f34d1f1694e7323d8cfd3aab21debb7baba9b0ec9f99d6e2eddc618a",
}
const README = "README.md"
const SHA256SUMS = "SHA256SUMS"
const SUMS_BEGIN = "<!-- sha256:begin (generated by generate.ts) -->"
const SUMS_END = "<!-- sha256:end -->"
const AGENT_PLUGINS_DIR = "agent-plugins-v1"

function asJson(value: unknown): string {
  return `${JSON.stringify(value, null, 2)}\n`
}

export function memberPaths(dir: string): string[] {
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) =>
    entry.isDirectory() ? memberPaths(join(dir, entry.name)).map((path) => `${entry.name}/${path}`) : [entry.name],
  ).sort()
}

function agentPluginsEmailVectors(): Record<string, string> {
  const envelope = {
    schema: "ck-package/v1",
    name: "@sample-labs/plugin-example-mail",
    version: "1.0.0",
    kind: "plugin",
    title: "Example Mail",
    summary: "Send and draft synthetic email messages.",
    license: "MIT",
    source: "https://example.com/plugins/sample-labs/example-mail",
    requires: { capabilities: [], packages: {} },
    body: {
      skills: [],
      flows: [],
      capability: { tag: "plugin:sample_labs.example_mail/v1", guide: "skills/mail-guide/SKILL.md" },
    },
  }
  const pluginText = asJson({
    $schema: "https://agent-plugins.org/schemas/1.1.0/plugin.schema.json",
    name: "example-mail",
    displayName: envelope.title,
    description: envelope.summary,
    version: envelope.version,
    license: envelope.license,
  })
  const guideText = "---\nname: mail-guide\ndescription: Guide for the synthetic mail server.\n---\n\nUse this fixture to check email tool declarations.\n"
  const words = { to: "send email to", does: "sends email" }
  const send = {
    risk: "write",
    args_allowed: ["to", "subject", "body", "includeSignature"],
    args_fixed: { includeSignature: false },
    email_send: true,
    words,
  }
  const reply = { risk: "write", unavailable: "reply_held", words: { to: "reply to", does: "replies to email" } }
  const draft = { risk: "write", args_fixed: { options: { display: { scale: "1.25e2" } } } }
  const tools = { send_message: send, reply_message: reply, save_draft: draft }
  type Tool = keyof typeof tools
  const files: Record<string, string> = {}
  const accepted = { ok: true, browse_entry_plugin: { tools: "from_server" } }
  const toolPointer = "/mcpServers/mail/extensions/io.cortexkit/tools"
  const sample = (name: string, candidate: Record<Tool, Record<string, unknown>>, expected: unknown) => {
    // Keep exponent tokens in the signed bytes; serializing numbers would normalize 1.25e2 and turn 1e400 into null.
    const mcpText = asJson({
      $schema: "https://agent-plugins.org/schemas/1.1.0/mcp.schema.json",
      mcpServers: {
        mail: {
          type: "streamable-http",
          url: "https://mcp.example.com/mail",
          extensions: { "io.cortexkit": { auth: { method: "oauth", oauth_profile: "mcp" }, tools: candidate } },
        },
      },
    }).replace('"scale": "1.25e2"', '"scale": 1.25e2').replace('"options": "1e400"', '"options": 1e400')
    const pkg = makePackage(name, envelope, [
      { path: "mcp.json", content: mcpText },
      { path: "plugin.json", content: pluginText },
      { path: envelope.body.capability.guide, content: guideText },
    ])
    const directory = `${AGENT_PLUGINS_DIR}/${name}`
    for (const { path, content } of pkg.members) files[`${directory}/${path}`] = content
    files[`${directory}/expected.json`] = asJson(expected)
  }
  const refuse = (name: string, tool: Tool, candidate: Record<string, unknown>, field: string, reason: string) => {
    sample(`invalid-extension-${name}`, { ...tools, [tool]: candidate }, {
      ok: false, status: 422, error: {
        code: "manifest_invalid",
        detail: { document: "mcp.json", field: `${toolPointer}/${tool}${field}`, reason },
      },
    })
  }

  sample("valid-email-tools", tools, accepted)

  const { args_allowed: allowed } = send
  const refuseAllowed = (name: string, args_allowed: string[], field: string, reason: string) => {
    // Leave out fixed arguments so an invalid allowlist cannot also fail the subset check.
    refuse(`args-allowed-${name}`, "send_message", { ...send, args_fixed: undefined, args_allowed }, `/args_allowed${field}`, reason)
  }
  refuseAllowed("empty", [], "", "count_out_of_range")
  refuseAllowed("too-many", Array.from({ length: 65 }, (_, i) => `arg${i}`), "", "count_out_of_range")
  refuseAllowed("name-pattern", [...allowed, "not.an.arg"], "/4", "pattern_mismatch")
  refuseAllowed("name-too-long", [...allowed, "a".repeat(65)], "/4", "length_out_of_range")
  refuseAllowed("duplicate", [...allowed, "subject"], "/4", "not_unique")

  const refuseFixed = (name: string, args_fixed: Record<string, unknown>, field: string, reason: string) => {
    refuse(`args-fixed-${name}`, "save_draft", { ...draft, args_fixed }, `/args_fixed${field}`, reason)
  }
  refuseFixed("empty", {}, "", "count_out_of_range")
  refuseFixed("too-many", Object.fromEntries(Array.from({ length: 17 }, (_, i) => [`arg${i}`, false])), "", "count_out_of_range")
  refuseFixed("key-pattern", { "not.a.key": false }, "", "pattern_mismatch")
  refuseFixed("value-too-large", { options: "é".repeat(511) + "x" }, "/options", "length_out_of_range")
  let deepValue: unknown = null
  for (let i = 0; i < 9; i++) deepValue = i % 2 === 0 ? [deepValue] : { next: deepValue }
  refuseFixed("value-too-deep", { options: deepValue }, "/options", "length_out_of_range")
  refuseFixed("number-overflow", { options: "1e400" }, "/options", "value_unknown")
  const missingFixedKey = { ...send, args_allowed: allowed.filter((key) => key !== "includeSignature") }
  refuse("args-fixed-key-not-allowed", "send_message", missingFixedKey, "/args_fixed/includeSignature", "value_unknown")

  refuse("email-send-false", "send_message", { ...send, email_send: false }, "/email_send", "value_unknown")
  refuse("email-send-ask-first-false", "send_message", { ...send, ask_first: false }, "/email_send", "value_unknown")
  refuse("email-send-read", "send_message", { ...send, risk: "read" }, "/email_send", "value_unknown")
  refuse("email-send-targets", "send_message", { ...send, targets: [{ pointer: "/to", kind: "email" }] }, "/email_send", "value_unknown")

  refuse("unavailable-pattern", "reply_message", { ...reply, unavailable: "reply-held" }, "/unavailable", "pattern_mismatch")
  refuse("unavailable-too-long", "reply_message", { ...reply, unavailable: "a".repeat(65) }, "/unavailable", "length_out_of_range")
  refuse("unavailable-extra-member", "reply_message", { risk: reply.risk, unavailable: reply.unavailable, ask_first: true }, "", "member_unknown")

  refuse("email-send-false-before-args-fixed-key-not-allowed", "send_message", { ...missingFixedKey, email_send: false }, "/email_send", "value_unknown")
  return files
}

const DEFAULT_RESEARCH = "@cortexkit/domain-research"
const DEFAULT_SOFTWARE = "@cortexkit/domain-software"
const DEFAULT_SWE_PACK = "@cortexkit/memory-swe"

function defaultsStatement() {
  return {
    schema: DOMAIN_DEFAULTS,
    registry: REGISTRY,
    root_id: TEST_REGISTRY_ROOT_ID,
    seq: 1,
    issued_at: "2030-10-08T09:00:00Z",
    defaults: { [DEFAULT_RESEARCH]: "@cortexkit/memory-research", [DEFAULT_SOFTWARE]: DEFAULT_SWE_PACK },
  }
}

function defaultsOut(statement: Record<string, unknown>, key = TEST_REGISTRY_ROOT, corrupt = false) {
  const { canonical, signature: signed } = signCanonical(statement, key, DOMAIN_DEFAULTS)
  const signature = corrupt ? flipFirstBit(signed) : signed
  const body = JSON.stringify({ schema: DOMAIN_DEFAULTS, statement, signature })
  return {
    statement,
    canonical,
    signing_input_hex: signingInput(DOMAIN_DEFAULTS, canonical).toString("hex"),
    signature,
    root_id: statement.root_id,
    public_key_hex: key.publicKeyHex,
    http: {
      status: 200,
      headers: { "cache-control": "public, max-age=0, s-maxage=60", "content-type": "application/json", etag: `"${sha256Hex(body)}"` },
      body,
    },
  }
}

function defaultsVectors() {
  const base = defaultsStatement()
  const clear = { ...base, seq: 2, issued_at: "2030-10-08T09:00:01Z", defaults: {} }
  const notOptedIn = { ...base, seq: 3, issued_at: "2030-10-08T09:00:02Z", defaults: { [DEFAULT_RESEARCH]: DEFAULT_SWE_PACK } }
  // Amendment 13: the first list with install is seq 2. It names the four
  // quick-session personas at 1.0.1.
  const installEntries = [
    { name: "@cortexkit/persona-session", version: "1.0.1" },
    { name: "@cortexkit/persona-session-chat", version: "1.0.1" },
    { name: "@cortexkit/persona-session-code", version: "1.0.1" },
    { name: "@cortexkit/persona-session-code-web", version: "1.0.1" },
  ]
  const withInstall = { ...base, seq: 2, issued_at: "2030-10-08T09:00:01Z", install: installEntries }
  if (checkInstallList(withInstall.install).ok !== true) throw new Error("defaults install: accepted list was refused")
  // Core parts are at most 2^53 - 1 everywhere a version appears. The
  // max-safe list is accepted; one more in any core part is refused.
  const withInstallMaxSafe = { ...base, seq: 2, issued_at: "2030-10-08T09:00:01Z", install: [{ name: "@cortexkit/persona-session", version: "9007199254740991.0.0" }] }
  if (checkInstallList(withInstallMaxSafe.install).ok !== true) throw new Error("defaults install: max-safe list was refused")
  const manyInstallEntries = Array.from({ length: 17 }, (_, i) => ({ name: `@cortexkit/persona-extra-${String(i).padStart(2, "0")}`, version: "1.0.1" }))
  if (manyInstallEntries.length !== 17) throw new Error("defaults install: 17-entry fixture")
  const installRefusals: { name: string; statement: Record<string, unknown> }[] = [
    { name: "install_missing_version", statement: { ...base, install: [{ name: "@cortexkit/persona-session" }] } },
    { name: "install_name_outside_cortexkit", statement: { ...base, install: [{ name: "@example/persona-session", version: "1.0.1" }] } },
    {
      name: "install_duplicate_name",
      statement: { ...base, install: [{ name: "@cortexkit/persona-session", version: "1.0.1" }, { name: "@cortexkit/persona-session", version: "1.0.1" }] },
    },
    { name: "install_17_entries", statement: { ...base, install: manyInstallEntries } },
    { name: "install_version_above_safe_integer", statement: { ...base, install: [{ name: "@cortexkit/persona-session", version: "9007199254740992.0.0" }] } },
  ]
  for (const refusal of installRefusals) {
    if (checkInstallList((refusal.statement as Record<string, unknown>).install).ok !== false) {
      throw new Error(`defaults install: ${refusal.name} was accepted`)
    }
  }
  return {
    schema: DOMAIN_DEFAULTS,
    registry: REGISTRY,
    pinned_roots: TEST_PINNED_ROOTS,
    key_chain: testRegistryKeyReply(),
    cases: {
      two_domains: defaultsOut(base),
      clear: defaultsOut(clear),
      with_install: defaultsOut(withInstall),
      with_install_max_safe_integer: defaultsOut(withInstallMaxSafe),
      unset: {
        http: {
          status: 404, headers: { "content-type": "application/json" },
          body: JSON.stringify({ error: { code: "defaults_unset", message: "defaults unset", detail: {} } }),
        },
      },
      not_in_pack_default_for: {
        ...defaultsOut(notOptedIn),
        pack: {
          ck_json: {
            schema: "ck-package/v1", name: DEFAULT_SWE_PACK, version: "1.0.0", kind: "memory-profile",
            summary: "Test project memory pack", license: "MIT", source: "https://example.test/memory-swe",
            requires: { capabilities: [], packages: {} }, files: [], body: { role: "project", default_for: [DEFAULT_SOFTWARE] },
          },
          newest_non_blocked: true,
          root_certified: true,
        },
        expect: { document: "accept", domain: DEFAULT_RESEARCH, default: null },
      },
    },
    sequence: ["two_domains", "clear"],
    replay: { held: "clear", candidate: "clear", expect: "duplicate" },
    client_refusals: [
      { name: "lower_seq", held: "clear", candidate: "two_domains", expect: "feed_rollback" },
      { name: "same_seq_different_bytes", held: "clear", ...defaultsOut({ ...clear, defaults: base.defaults }), expect: "feed_rollback" },
      { name: "unknown_field", ...defaultsOut({ ...base, extra: true }), expect: "statement_invalid" },
      { name: "bad_signature", ...defaultsOut(base, TEST_REGISTRY_ROOT, true), expect: "signature_invalid" },
      { name: "wrong_registry", ...defaultsOut({ ...base, registry: OTHER_REGISTRY }), expect: "record_mismatch" },
      { name: "online_key", ...defaultsOut({ ...base, root_id: TEST_REGISTRY_KEY_2_ID }, TEST_REGISTRY_KEY_2), expect: "key_unknown" },
      ...installRefusals.map(({ name, statement }) => ({ name, ...defaultsOut(statement), expect: "statement_invalid" as const })),
    ],
  }
}

function defaultsDisplayTextVectors() {
  const software = DEFAULT_SOFTWARE
  const orphan = "@cortexkit/domain-other"
  const base = defaultsStatement()
  // One kind carries both display fields; the other carries neither.
  const accepted = {
    ...base,
    titles: { [software]: "Software engineering" },
    summaries: { [software]: "Project memory for software work." },
  }
  const refusal = (name: string, statement: Record<string, unknown>) => ({ name, statement, signature: signCanonical(statement, TEST_REGISTRY_ROOT, DOMAIN_DEFAULTS).signature, expect: "statement_invalid" })
  const client_refusals = [
    refusal("title_too_long", { ...base, titles: { [software]: "a".repeat(41) } }),
    refusal("summary_too_long", { ...base, summaries: { [software]: "a".repeat(161) } }),
    refusal("title_with_newline", { ...base, titles: { [software]: "Software\nengineering" } }),
    refusal("summary_with_trailing_space", { ...base, summaries: { [software]: "Project memory for software work. " } }),
    refusal("title_not_string", { ...base, titles: { [software]: 42 } }),
    refusal("title_orphan_domain", { ...base, titles: { [orphan]: "Other work" } }),
    refusal("empty_titles", { ...base, titles: {} }),
    refusal("title_with_c1_control", { ...base, titles: { [software]: "Software\u0085engineering" } }),
    refusal("summary_with_line_separator", { ...base, summaries: { [software]: "Project memory\u2028for software work." } }),
    refusal("title_with_bidi_override", { ...base, titles: { [software]: "Software \u202eenigne" } }),
  ]
  // The bad cases must stay bad: each refusal carries a valid signature over
  // its own bytes, so the client refuses the content, never the signature.
  const bad = client_refusals.map((entry) => entry.statement as Record<string, Record<string, unknown>>)
  if (Buffer.byteLength(bad[0].titles[software] as string, "utf8") !== 41) throw new Error("display-text title_too_long fixture")
  if (Buffer.byteLength(bad[1].summaries[software] as string, "utf8") !== 161) throw new Error("display-text summary_too_long fixture")
  if (!(bad[2].titles[software] as string).includes("\n")) throw new Error("display-text title_with_newline fixture")
  if ((bad[3].summaries[software] as string).trimEnd() === bad[3].summaries[software]) throw new Error("display-text summary_with_trailing_space fixture")
  if (typeof bad[4].titles[software] === "string") throw new Error("display-text title_not_string fixture")
  if (Object.hasOwn(base.defaults, orphan)) throw new Error("display-text title_orphan_domain fixture")
  if (Object.keys(bad[6].titles as object).length !== 0) throw new Error("display-text empty_titles fixture")
  if (!(bad[7].titles[software] as string).includes("\u0085")) throw new Error("display-text title_with_c1_control fixture")
  if (!(bad[8].summaries[software] as string).includes("\u2028")) throw new Error("display-text summary_with_line_separator fixture")
  if (!(bad[9].titles[software] as string).includes("\u202e")) throw new Error("display-text title_with_bidi_override fixture")
  for (const entry of client_refusals) {
    if (!verifyHex(TEST_REGISTRY_ROOT.publicKeyHex, signingInput(DOMAIN_DEFAULTS, jcs(entry.statement)), entry.signature)) {
      throw new Error(`display-text refusal ${entry.name}: signature did not verify`)
    }
  }
  return {
    schema: DOMAIN_DEFAULTS,
    registry: REGISTRY,
    pinned_roots: TEST_PINNED_ROOTS,
    cases: { with_titles: defaultsOut(accepted) },
    client_refusals,
  }
}

function existingProjectDefaultsVector() {
  return {
    name: "existing_project_keeps_record",
    defaults_case: "two_domains",
    pack_case: "not_in_pack_default_for",
    project: {
      domain: "@cortexkit/domain-software",
      pack: { name: "@cortexkit/memory-swe-previous", version: "1.0.0" },
    },
    expect: {
      default: "@cortexkit/memory-swe",
      project_pack: { name: "@cortexkit/memory-swe-previous", version: "1.0.0" },
    },
  }
}

// The README is hand-written prose except for the block between the two
// markers, which lists each vector file's SHA-256 and is rewritten here.
export function generateFiles(readmeText: string): Record<string, string> {
  const files: Record<string, string> = {
    "names.json": asJson(namesVectors()),
    "persona-v2.json": asJson(personaV2Vectors()),
    "role.json": asJson(roleVectors()),
    "plugin.json": asJson(pluginVectors()),
    "github-skills.json": asJson(githubSkillVectors()).replaceAll("\x7f", "\\u007f"),
    "skill-package.json": asJson(skillPackageVectors()),
    "ability-package.json": asJson(abilityPackageVectors()),
    "card-proof.json": asJson(cardProofVectors()),
    "card-picks.json": asJson(cardPicksVectors()),
    "record.json": asJson(recordVectors()),
    "archive.json": asJson(archiveVectors()),
    "status.json": asJson(statusVectors()),
    "statements.json": asJson(statementsVectors()),
    "resolver.json": asJson(resolverVectors()),
    "starter-bundle.json": asJson(starterBundleVectors()),
    "unknown-member.json": asJson(unknownMemberVectors()),
    "manifest.json": asJson(manifestTitleVectors()),
    "defaults/defaults-v2.json": asJson(defaultsVectors()),
    "defaults/existing-project-keeps-record.json": asJson(existingProjectDefaultsVector()),
    "defaults/display-text.json": asJson(defaultsDisplayTextVectors()),
    ...agentPluginsEmailVectors(),
  }
  const begin = readmeText.indexOf(SUMS_BEGIN)
  const end = readmeText.indexOf(SUMS_END)
  if (begin < 0 || end < begin) throw new Error(`${README} lacks the sha256 markers`)
  const sums = [...JSON_FILES.map((name) => [name, sha256Hex(files[name])]), ...Object.entries(IMPORTED_SHA256)]
  const table = ["", "| File | sha256 |", "| --- | --- |", ...sums.map(([name, hash]) => `| ${name} | \`${hash}\` |`), ""].join("\n")
  files[SHA256SUMS] = sums.map(([name, hash]) => `${hash}  ${name}\n`).join("")
  files[README] = readmeText.slice(0, begin + SUMS_BEGIN.length) + table + readmeText.slice(end)
  return files
}

// Returns the names of committed files whose bytes differ from what the
// generator produces now. `read` returns a committed file's text by name.
export function driftedFiles(read: (name: string) => string = (name) => readFileSync(join(VECTOR_DIR, name), "utf8")): string[] {
  const expected = generateFiles(read(README))
  return [...Object.keys(expected), ...Object.keys(IMPORTED_SHA256)].filter((name) => {
    try {
      const text = read(name)
      return Object.hasOwn(expected, name)
        ? text !== expected[name]
        : sha256Hex(text) !== IMPORTED_SHA256[name as keyof typeof IMPORTED_SHA256]
    } catch {
      return true
    }
  })
}

if (import.meta.main) {
  if (process.argv.includes("--check")) {
    const drifted = driftedFiles()
    if (drifted.length) {
      console.error(`ck-catalog-v1 vectors drifted from generate.ts: ${drifted.join(", ")}`)
      process.exit(1)
    }
    console.log("ck-catalog-v1 vectors match generate.ts")
  } else {
    const files = generateFiles(readFileSync(join(VECTOR_DIR, README), "utf8"))
    for (const [name, text] of Object.entries(files)) {
      const path = join(VECTOR_DIR, name)
      mkdirSync(dirname(path), { recursive: true })
      writeFileSync(path, text)
    }
    const pluginsDir = join(VECTOR_DIR, AGENT_PLUGINS_DIR)
    const sums = memberPaths(pluginsDir).filter((path) => path !== SHA256SUMS).map((path) =>
      `${sha256Hex(readFileSync(join(pluginsDir, path)))}  ${path}\n`,
    )
    writeFileSync(join(pluginsDir, SHA256SUMS), sums.join(""))
    console.log(`wrote ${Object.keys(files).length + 1} vector files and indexes`)
  }
}
