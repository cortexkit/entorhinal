#!/usr/bin/env python3
"""Write portable theme packages and one isolated change per refusal."""

import hashlib
import json
from pathlib import Path
import struct
import zlib


ROOT = Path(__file__).resolve().parent
KiB = 1024
PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"
WASM = b"\0asm\x01\0\0\0"


def encoded(value):
    return (json.dumps(value, indent=2, sort_keys=True) + "\n").encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def put(path, data):
    path = ROOT / path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)


def png_chunk(kind, data):
    return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))


def png_header(width, height):
    return PNG_SIGNATURE + png_chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 0, 0, 0, 0))


def png(width, height, gray):
    pixels = (b"\0" + bytes([gray]) * width) * height
    return png_header(width, height) + png_chunk(b"IDAT", zlib.compress(pixels, 9)) + png_chunk(b"IEND", b"")


def jpeg():
    # One gray block: the DC difference and end-of-block codes are both 0.
    def segment(marker, data):
        return bytes([255, marker]) + struct.pack(">H", len(data) + 2) + data

    table = bytes([1] + [0] * 16)
    return (b"\xff\xd8" + segment(0xDB, b"\0" + bytes([1] * 64))
            + segment(0xC0, b"\x08\0\x08\0\x08\x01\x01\x11\0")
            + segment(0xC4, b"\0" + table + b"\x10" + table)
            + segment(0xDA, b"\x01\x01\0\0\x3f\0") + b"\x3f\xff\xd9")


def manifest(files):
    return {
        "schema": "ck-package/v1", "name": "@fixture/theme-grid", "version": "1.0.0",
        "kind": "theme", "title": "Grid", "summary": "Synthetic theme fixture",
        "license": "CC-BY-4.0", "source": "https://example.invalid/theme",
        "files": [info(path, data) for path, data in sorted(files.items())],
    }


def info(path, data):
    return {"path": path, "bytes": len(data), "sha256": digest(data)}


def package(name, files):
    ck = manifest(files)
    members = {**files, "ck.json": encoded(ck)}
    previews = {mode: info(path, members[path]) for mode in ("light", "dark")
                if (path := f"preview-{mode}.png") in members}
    for data in previews.values():
        del data["path"]
    for path, data in members.items():
        put(f"good/{name}/{path}", data)
    return {
        "directory": f"good/{name}",
        "facts": {"title": ck["title"], "modes": list(previews), "previews": previews,
                  "files": [info(p, d) for p, d in sorted(members.items()) if not p.startswith("preview-")]},
    }


def main():
    schema = {"schema": "alfonso.theme/v1"}
    minimum = {"theme.json": encoded(schema), "preview-light.png": png(1280, 800, 180)}
    full = {
        **minimum,
        # Unlike ck.json, a theme may hold fractions and members that no reader knows yet.
        "theme.json": encoded({**schema,
                               "light": {"colors": {"ink": "#171513", "link": None},
                                         "ground": {"kind": "picture", "file": "background-light.jpg", "veil": 0.28}},
                               "dark": {"ground": {"file": "background-dark.svg", "program": "pattern.wasm"}},
                               "shape": {"card": 16}, "space": {"inside": 1.15}, "later": [True, -0.5]}),
        "preview-dark.png": png(1280, 800, 30),
        "background-light.jpg": jpeg(),
        "background-dark.svg": b'<svg xmlns="http://www.w3.org/2000/svg" width="8" height="8">'
                               b'<rect width="8" height="8" fill="#222"/></svg>\n',
        "pattern.wasm": WASM + b"\0\x05\x04demo\x02\x01\0",
        "CHANGELOG.md": b"## 1.0.0\n- Initial fixture.\n",
    }
    good = [package("minimum", minimum), package("full", full)]
    bad = []

    def case(name, path, rule, limit, data=None, *, member=None, remove=None, size=None, base="minimum"):
        entry = {"name": name, "base": f"good/{base}", "path": path, "rule": rule, "limit": limit}
        if data is not None:
            entry["replacement"] = f"bad/{name}/{member or path}"
            put(entry["replacement"], data)
        if member is not None:
            entry["member"] = member
        if remove is not None:
            entry["remove"] = remove
        if size is not None:
            entry["size"] = size
        bad.append(entry)

    ck = manifest(minimum)
    case("manifest", "ck.json", "theme_manifest", "ck-package/v1 theme", encoded({**ck, "kind": "skill"}))
    case("body", "ck.json", "theme_body", 0, encoded({**ck, "body": None}))
    case("requires", "ck.json", "theme_requires", 0, encoded({**ck, "requires": {}}))
    case("prefix", "ck.json", "theme_name_prefix", "theme-", encoded({**ck, "name": "@fixture/not-theme"}))
    case("title", "ck.json", "theme_title", 64, encoded({k: v for k, v in ck.items() if k != "title"}))
    case("title-address", "ck.json", "theme_title_address", "no @, :// or www.", encoded({**ck, "title": "Grid WWW.example.invalid"}))
    case("summary-address", "ck.json", "theme_summary_address", "no @, :// or www.", encoded({**ck, "summary": "Grid @sample"}))
    case("license", "ck.json", "theme_license", "CC-BY-4.0", encoded({**ck, "license": "CC0-1.0"}))
    case("required-json", "theme.json", "theme_json_required", 1, remove="theme.json")
    case("required-preview", "preview-light.png", "theme_preview_required", 1, remove="preview-light.png")
    case("unexpected", "extra.txt", "theme_unexpected_file", 0, b"Extra\n")
    case("schema", "theme.json", "theme_json_schema", "alfonso.theme/v1", encoded({"schema": "unknown"}))
    case("duplicate-json", "theme.json", "theme_json_duplicate_key", 1,
         b'{"schema":"alfonso.theme/v1","extra":[{"k":1,"\\u006b":2}]}\n')
    case("ground-file", "theme.json", "theme_ground_file", "preview-light.png",
         encoded({**schema, "light": {"ground": {"file": "preview-light.png"}}}))
    case("ground-program", "theme.json", "theme_ground_program", "pattern.js",
         encoded({**schema, "dark": {"ground": {"program": "pattern.js"}}}))
    case("preview-size", "preview-light.png", "theme_preview_dimensions", {"width": 1280, "height": 800}, png(1279, 800, 180))
    case("png-header", "preview-light.png", "theme_png_header", "PNG IHDR", PNG_SIGNATURE + b"\0")
    case("jpeg-header", "background-light.jpg", "theme_jpeg_header", "JPEG SOF", b"\xff\xd8\xff\xd9")
    case("background-side", "background-light.png", "theme_background_side", 8192, png_header(8193, 1))
    case("background-pixels", "background-light.png", "theme_background_pixels", 50_000_000, png_header(6251, 8000))
    case("background-count", "background-light.png", "theme_background_count", 1, png(2, 2, 77), base="full")
    case("pattern-count", "pattern.wasm", "theme_pattern_count", 1, b"export {};\n", member="pattern.js", base="full")
    case("wasm-header", "pattern.wasm", "theme_wasm_header", 1, b"\0asm\x02\0\0\0")
    case("wasm-section", "pattern.wasm", "theme_wasm_section", "bounded v1 section", WASM + b"\0\xff\xff\xff\xff\x0f")
    case("wasm-import", "pattern.wasm", "theme_wasm_imports", 0, WASM + b"\x02\x07\x01\x01m\x01x\x00\x00")
    case("wasm-duplicate", "pattern.wasm", "theme_wasm_duplicate_section", 1, WASM + b"\x02\x01\0" * 2)

    for name, rule, limit, svg in [
        ("xml", "theme_svg_xml", "well-formed UTF-8 SVG", b"<svg><g></svg>"),
        ("element", "theme_svg_element", "SVG element allowlist", b'<svg xmlns:q="http://www.w3.org/2000/svg"><q:ScRiPt/></svg>'),
        ("attribute", "theme_svg_attribute", "no base, srcset, ping, action, formaction, poster or data", b'<svg xml:base="#local"/>'),
        ("handler", "theme_svg_event_handler", "no event handlers", b'<svg OnLoAd=""/>'),
        ("doctype", "theme_svg_doctype", "no document type", b"<!DOCTYPE svg><svg/>"),
        ("instruction", "theme_svg_processing_instruction", "XML declaration only", b"<?example sample?><svg/>"),
        # Inside url(), /**/ is part of the address and not a comment.
        ("url-comment", "theme_svg_style_url", "fragment or raster data picture", b'<svg><rect fill="url(/**/#a)"/></svg>'),
        ("address", "theme_svg_address", "fragment or raster data picture", b'<svg xmlns:xlink="http://www.w3.org/1999/xlink"><use xlink:href="&#47;sample"/></svg>'),
        ("at-rule", "theme_svg_css_at_rule", "no CSS at-rules", b'<svg><style><![CDATA[@media all {}]]></style></svg>'),
        ("css-function", "theme_svg_css_function", "no image-set(), image() or src()", b'<svg fill="image-set(sample)"/>'),
        ("css-escape", "theme_svg_css_escape", "no backslash", b'<svg fill="&#92;72 ed"/>'),
        ("style-url", "theme_svg_style_url", "fragment or raster data picture", b'<svg style="fill: U&#82;L(sample)"/>'),
    ]:
        namespaced = svg.replace(b"<svg", b'<svg xmlns="http://www.w3.org/2000/svg"', 1)
        case(f"svg-{name}", "background-light.svg", rule, limit, namespaced)

    for path, limit, build, base in [
        ("theme.json", 64 * KiB, "spaces", "minimum"),
        ("preview-light.png", 600 * KiB, "zero_padding", "minimum"),
        ("background-light.jpg", 4 * KiB * KiB, "zero_padding", "full"),
        ("pattern.wasm", KiB * KiB, "wasm_custom_section", "minimum"),
        ("pattern.js", 256 * KiB, "spaces", "minimum"),
    ]:
        case(f"bytes-{path}", path, "theme_bytes", limit, size={"build": build, "bytes": limit + 1}, base=base)

    put("install-target.json", encoded({
        "op": "catalog.install_target_set",
        "request": {"request_key": "fixture-theme", "add": [{"name": "@fixture/theme-grid", "version": "1.0.0"}], "remove": []},
        "package": "good/minimum",
        "refusal": {"code": "kind_not_allowed", "detail": {"field": "add", "name": "@fixture/theme-grid"}},
    }))
    put("expected.json", encoded({"good": good, "bad": bad}))
    paths = sorted(path for path in ROOT.rglob("*") if path.is_file() and path.name != "SHA256SUMS")
    put("SHA256SUMS", "".join(f"{digest(path.read_bytes())}  {path.relative_to(ROOT)}\n" for path in paths).encode())


if __name__ == "__main__":
    main()
