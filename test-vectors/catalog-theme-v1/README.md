# Catalog theme vectors (v1)

The Catalog service can use these inputs when checking uploads. Alfonso and
Catalog readers can use them to check the same member rules and the returned
facts after signature and archive verification. These are plain files, not
signed releases; the preview PNGs and JPEG are generated solid gray images.

Run `python3 test-vectors/catalog-theme-v1/generate.py` from the repository root
to regenerate the files and `SHA256SUMS`. Use the Python 3 standard library only.
Verify the checksums with `(cd test-vectors/catalog-theme-v1 && shasum -a 256 -c SHA256SUMS)`.

`expected.json` describes two good package directories and their facts: the
fewest required files and all optional file categories at once. A bad case
starts from `base`, applies `remove` or adds/replaces the file at `path` with
`replacement` (at `member` instead, if present). `path` always names the location
of the expected problem. When wrapping a bad member set in an archive, update
the `files` entries in `ck.json` to match; those entries are not the fault under
test. `ck.json` itself is not listed in `files`. The byte-limit cases specify a
`size` builder instead of storing a large file:

- `spaces`: pad the existing file with ASCII spaces, or start empty for JS.
- `zero_padding`: keep the supplied image headers and pad the file with zeros.
- `wasm_custom_section`: write the v1 header, then custom section ID 0, the
  unsigned LEB128 payload length and a payload of zeros (an empty custom name
  followed by padding). Choose the payload length so the file is exactly
  `size.bytes` long.

The expected value is one problem `{file: path, rule, limit}` in each case.
The `limit` is a byte count, a dimension/count, a permitted value, or the file
name from a bad ground reference. The reader need not know all the rules to
show the file. Publishing sorts problems by file, then rule, and includes at
most the first 50.

`install-target.json` names the request, package to provide and refusal to
expect when the ordinary install target is asked to install a theme.

| Rule | Meaning |
|---|---|
| `theme_manifest` | The standalone member checker could not read `ck.json` as a theme manifest |
| `theme_body` | `ck.json` may not have `body`, even if empty or null |
| `theme_requires` | `ck.json` may not have `requires`, even if empty or null |
| `theme_name_prefix` | The package name must start with `theme-` after the scope |
| `theme_title` | A theme needs a nonempty display title, at most 64 bytes |
| `theme_title_address` | The title must not contain `@`, `://` or `www.`, ignoring ASCII case |
| `theme_summary_address` | The summary must not contain `@`, `://` or `www.`, ignoring ASCII case |
| `theme_license` | The license must be `CC-BY-4.0` |
| `theme_json_required` | `theme.json` is missing |
| `theme_json_schema` | `theme.json` must be a JSON object with `schema: "alfonso.theme/v1"` |
| `theme_json_duplicate_key` | A member name occurs twice in one object in `theme.json` |
| `theme_ground_file` | A mode's `ground.file` must name one of the package's background files |
| `theme_ground_program` | A mode's `ground.program` must name the package's pattern file |
| `theme_preview_required` | Neither preview is present; reported at `preview-light.png` |
| `theme_unexpected_file` | The member is not in the theme's permitted file table |
| `theme_background_count` | More than one background for a mode; reported on each after the first in path order |
| `theme_pattern_count` | Both pattern files are present; reported at `pattern.wasm` |
| `theme_bytes` | The file exceeds its byte limit |
| `theme_png_header` | The PNG signature or complete IHDR with nonzero dimensions is missing |
| `theme_jpeg_header` | The JPEG segment walk does not reach a complete frame header with nonzero dimensions |
| `theme_preview_dimensions` | The preview is not exactly 1280 × 800 |
| `theme_background_side` | A PNG or JPEG background exceeds 8192 pixels on a side |
| `theme_background_pixels` | A PNG or JPEG background exceeds 50,000,000 pixels |
| `theme_wasm_header` | The Wasm v1 header is missing or invalid |
| `theme_wasm_section` | A section ID, length, or empty import encoding is malformed |
| `theme_wasm_duplicate_section` | A non-custom section appears twice |
| `theme_wasm_imports` | The import section declares entries |
| `theme_svg_xml` | The file is not well-formed UTF-8 SVG |
| `theme_svg_doctype` | The SVG contains a document type |
| `theme_svg_processing_instruction` | The SVG contains a processing instruction other than the initial XML declaration |
| `theme_svg_element` | An element is outside the SVG namespace or the allowed SVG element list |
| `theme_svg_event_handler` | An attribute's local name starts with `on` |
| `theme_svg_attribute` | An attribute's local name is `base`, `srcset`, `ping`, `action`, `formaction`, `poster` or `data` |
| `theme_svg_address` | An `href` or `src` is not a fragment or permitted raster data picture |
| `theme_svg_css_at_rule` | A style element or style attribute contains a CSS at-rule |
| `theme_svg_css_escape` | A style element or attribute contains a backslash |
| `theme_svg_css_function` | A style element or attribute contains `image-set(`, `image(` or `src(` |
| `theme_svg_style_url` | A style element or an attribute uses `url()` with a disallowed address |
