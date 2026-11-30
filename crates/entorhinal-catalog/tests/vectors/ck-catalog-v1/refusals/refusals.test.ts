import { describe, expect, test } from "bun:test"
import { readFileSync } from "node:fs"
import { join } from "node:path"
import { VECTOR_DIR } from "../generate"

// Pinned spellings of CLOUD's publish refusals, copied byte for byte from
// cortexkit-cloud. Each case is otherwise valid and signed with exactly one
// manifest defect, so every reply is a 422 manifest_invalid naming the
// defective field: a member's field uses `[]`, a failed container names the
// container.
const sample = JSON.parse(readFileSync(join(VECTOR_DIR, "refusals", "refusals.json"), "utf8")) as {
  schema: string
  cases: {
    name: string
    expect: { code: string; field: string }
    reply: { status: number; headers: Record<string, string>; body: string }
  }[]
}

const FIELDS = [
  ["bad-files-path", "files[].path"],
  ["bad-files-sha256", "files[].sha256"],
  ["bad-files-bytes", "files[].bytes"],
  ["files-not-array", "files"],
  ["bad-scripts-path", "body.scripts[].path"],
  ["scripts-not-array", "body.scripts"],
] as const

describe("ck-catalog-v1 publish refusals", () => {
  test("pins the six CLOUD refusal cases in order", () => {
    expect(sample.schema).toBe("ck-catalog-refusals/v1")
    expect(sample.cases.map((entry) => [entry.name, entry.expect.field])).toEqual(
      FIELDS.map(([name, field]) => [name, field]),
    )
  })

  for (const [name, field] of FIELDS) {
    test(`refuses ${name} with a 422 manifest_invalid naming ${field}`, () => {
      const found = sample.cases.find((entry) => entry.name === name)!
      expect(found.expect).toEqual({ code: "manifest_invalid", field })
      expect(found.reply.status).toBe(422)
      const body = JSON.parse(found.reply.body) as { error: { code: string; detail: { field: string } } }
      expect(body.error.code).toBe("manifest_invalid")
      expect(body.error.detail.field).toBe(field)
    })
  }
})
