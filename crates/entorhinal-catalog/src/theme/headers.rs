use super::Rules;
use serde_json::json;

pub(super) fn png(bytes: &[u8]) -> Option<(u32, u32)> {
    let header = bytes.get(..33)?;
    if !header.starts_with(b"\x89PNG\r\n\x1a\n\0\0\0\x0dIHDR") {
        return None;
    }
    let width = u32::from_be_bytes(header[16..20].try_into().ok()?);
    let height = u32::from_be_bytes(header[20..24].try_into().ok()?);
    (width != 0 && height != 0).then_some((width, height))
}

pub(super) fn jpeg(bytes: &[u8]) -> Option<(u32, u32)> {
    let mut tail = bytes.strip_prefix(b"\xff\xd8")?;
    while let Some(rest) = tail.strip_prefix(b"\xff") {
        let (&marker, rest) = rest
            .split_at(rest.iter().take_while(|&&b| b == 0xff).count())
            .1
            .split_first()?;
        match marker {
            // End and scan markers cannot follow a missing frame header.
            0 | 0xd0..=0xda => return None,
            // The temporary-use marker has no segment length to consume.
            1 => {
                tail = rest;
                continue;
            }
            _ => {}
        }
        let length = usize::from(u16::from_be_bytes(rest.get(..2)?.try_into().ok()?));
        let segment = rest.get(2..length)?;
        tail = rest.get(length..)?;
        if matches!(marker, 0xc0..=0xc3 | 0xc5..=0xc7 | 0xc9..=0xcb | 0xcd..=0xcf) {
            let height = u16::from_be_bytes(segment.get(1..3)?.try_into().ok()?);
            let width = u16::from_be_bytes(segment.get(3..5)?.try_into().ok()?);
            let components = usize::from(*segment.get(5)?);
            return (width != 0
                && height != 0
                && components != 0
                && segment.len() == 6 + 3 * components)
                .then_some((u32::from(width), u32::from(height)));
        }
    }
    None
}

fn leb_u32(bytes: &mut &[u8]) -> Option<u32> {
    let mut value = 0;
    for shift in (0..=28).step_by(7) {
        let (&b, rest) = bytes.split_first()?;
        *bytes = rest;
        if shift == 28 && b > 0x0f {
            return None;
        }
        value |= u32::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return Some(value);
        }
    }
    None
}

pub(super) fn wasm_rules(bytes: &[u8]) -> Rules {
    let Some(mut tail) = bytes.strip_prefix(b"\0asm\x01\0\0\0") else {
        return vec![("theme_wasm_header", json!(1))];
    };
    let mut seen = [false; 14];
    let (mut duplicate, mut imports, mut malformed) = (false, false, false);
    while let Some((&id, mut rest)) = tail.split_first() {
        let Some((mut payload, next)) =
            leb_u32(&mut rest).and_then(|len| rest.split_at_checked(len as usize))
        else {
            malformed = true;
            break;
        };
        tail = next;
        if id != 0 {
            if let Some(already_seen) = seen.get_mut(usize::from(id)) {
                duplicate |= std::mem::replace(already_seen, true);
            } else {
                malformed = true;
            }
        }
        if id == 2 {
            match leb_u32(&mut payload) {
                Some(0) if payload.is_empty() => {}
                Some(n) if n != 0 => imports = true,
                _ => malformed = true,
            }
        }
    }
    let mut rules = Vec::new();
    if duplicate {
        rules.push(("theme_wasm_duplicate_section", json!(1)));
    }
    if imports {
        rules.push(("theme_wasm_imports", json!(0)));
    }
    if malformed {
        rules.push(("theme_wasm_section", json!("bounded v1 section")));
    }
    rules
}
