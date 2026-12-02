//! Stable volume identities are local approval evidence, never wire file IDs.

use std::{fs::Metadata, path::Path};

#[cfg(target_os = "macos")]
#[allow(unsafe_code)]
pub(crate) fn read(path: &Path, observed: &Metadata) -> Option<String> {
    use std::os::unix::fs::MetadataExt;
    use std::{fs::OpenOptions, os::fd::AsRawFd, os::unix::fs::OpenOptionsExt};

    extern "C" {
        fn fgetattrlist(
            fd: libc::c_int,
            attrs: *mut libc::attrlist,
            buffer: *mut libc::c_void,
            size: libc::size_t,
            options: libc::c_ulong,
        ) -> libc::c_int;
    }

    #[repr(C)]
    struct VolumeAttributes {
        length: u32,
        uuid: [u8; 16],
    }

    // Read the volume attribute from a handle to the same folder as the stat,
    // not from a second path lookup that could have crossed a new mount.
    let folder = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_EVTONLY)
        .open(path)
        .ok()?;
    let actual = folder.metadata().ok()?;
    if (actual.dev(), actual.ino()) != (observed.dev(), observed.ino()) {
        return None;
    }
    let mut attrs = libc::attrlist {
        bitmapcount: libc::ATTR_BIT_MAP_COUNT,
        reserved: 0,
        commonattr: 0,
        volattr: libc::ATTR_VOL_INFO | libc::ATTR_VOL_UUID,
        dirattr: 0,
        fileattr: 0,
        forkattr: 0,
    };
    let mut buffer = VolumeAttributes {
        length: 0,
        uuid: [0; 16],
    };
    let size = std::mem::size_of_val(&buffer);
    // The fd stays open and both pointers refer to writable C-layout objects.
    let result = unsafe {
        fgetattrlist(
            folder.as_raw_fd(),
            &mut attrs,
            std::ptr::from_mut(&mut buffer).cast(),
            size,
            0,
        )
    };
    if result != 0 || buffer.length as usize != size || buffer.uuid == [0; 16] {
        return None;
    }
    Some(format!("{:032x}", u128::from_be_bytes(buffer.uuid)))
}

#[cfg(target_os = "linux")]
pub(crate) fn read(_path: &Path, observed: &Metadata) -> Option<String> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};

    // Only trust a filesystem UUID which udev associates with this exact
    // block device. Overlay, network and other mounts may have no such link.
    let mut found = None;
    for entry in std::fs::read_dir("/dev/disk/by-uuid").ok()?.flatten() {
        let name = entry.file_name();
        let Some(uuid) = name.to_str().and_then(linux_uuid) else {
            continue;
        };
        let Ok(device) = entry.path().metadata() else {
            continue;
        };
        if device.file_type().is_block_device() && device.rdev() == observed.dev() {
            if found.as_ref().is_some_and(|previous| previous != &uuid) {
                return None;
            }
            found = Some(uuid);
        }
    }
    found
}

#[cfg(target_os = "linux")]
fn linux_uuid(name: &str) -> Option<String> {
    // Some udev links are named after shorter filesystem serials, not UUIDs.
    if name.len() != 36
        || !name.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        })
    {
        return None;
    }
    let uuid = name.replace('-', "").to_ascii_lowercase();
    (uuid != "00000000000000000000000000000000").then_some(uuid)
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub(crate) fn read(_path: &Path, _observed: &Metadata) -> Option<String> {
    None
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::linux_uuid;

    #[test]
    fn workspace_approval_linux_rejects_non_uuid_device_labels() {
        assert_eq!(
            linux_uuid("A12BC345-0123-4567-89ab-cdef12345678").as_deref(),
            Some("a12bc3450123456789abcdef12345678")
        );
        for name in ["00000000-0000-0000-0000-000000000000", "ABCD-1234"] {
            assert_eq!(linux_uuid(name), None);
        }
    }
}
