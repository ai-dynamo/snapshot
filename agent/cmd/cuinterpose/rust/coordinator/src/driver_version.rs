// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES.
// SPDX-License-Identifier: Apache-2.0

//! Read the version of the NVIDIA kernel driver on this host.

use std::path::Path;

pub(super) type Version = [u32; 3];

/// Cutoff for the `auto` restore order. In release 580.82.07 the Resource Manager
/// answers a repeated successful reply to a multicast team setup request with a release
/// request for that team, also while the team is in use. Release 580.105.08 and the
/// later releases we checked ignore such a reply for a team in use
/// (open-gpu-kernel-modules, `memorymulticastfabricTeamSetupResponseCallback`). Some
/// maintenance releases below this number carry the same change; they are treated like
/// releases without it.
pub(super) const FIRST_WITH_REPLY_GUARD: Version = [580, 105, 8];

const SOURCES: [&str; 2] = ["/sys/module/nvidia/version", "/proc/driver/nvidia/version"];

/// Parse `580.82.07` or `580.142`. A missing third component is zero.
pub(super) fn parse(token: &str) -> Option<Version> {
    let mut version = [0; 3];
    let mut count = 0;
    for part in token.split('.') {
        if count == version.len() || part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        version[count] = part.parse().ok()?;
        count += 1;
    }
    (count >= 2).then_some(version)
}

/// The driver version in a first line. `/sys/module/nvidia/version` holds the bare
/// number. `/proc/driver/nvidia/version` starts with `NVRM version: <description>
/// <number> <build>`. The first word that begins with a digit and contains a dot is the
/// number. If that word does not parse, the version is unknown: later words are build
/// details.
fn find(line: &str) -> Option<(String, Version)> {
    let token = line
        .split_whitespace()
        .find(|token| token.starts_with(|c: char| c.is_ascii_digit()) && token.contains('.'))?;
    parse(token).map(|version| (token.to_owned(), version))
}

/// The version from the first source whose first line holds one. Only that line is
/// decoded.
pub(super) fn read(sources: &[&Path]) -> Option<(String, Version)> {
    sources.iter().find_map(|path| {
        let bytes = std::fs::read(path).ok()?;
        let line = bytes.split(|byte| *byte == b'\n').next()?;
        find(std::str::from_utf8(line).ok()?)
    })
}

/// The loaded NVIDIA kernel module's version as text and as numbers.
pub(super) fn kernel_driver() -> Option<(String, Version)> {
    read(&SOURCES.map(Path::new))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_two_and_three_component_versions_only() {
        assert_eq!(parse("580.82.07"), Some([580, 82, 7]));
        assert_eq!(parse("580.142"), Some([580, 142, 0]));
        for text in [
            "",
            "580",
            "580.",
            ".82",
            "580..07",
            "580.82.07.1",
            "x86_64",
            "5.15.0-1",
            "v580.82",
        ] {
            assert_eq!(parse(text), None, "{text:?}");
        }
    }

    #[test]
    fn versions_compare_by_component() {
        assert_eq!(FIRST_WITH_REPLY_GUARD, [580, 105, 8]);
        assert!(parse("580.105.07").unwrap() < FIRST_WITH_REPLY_GUARD);
        assert!(parse("580.95.05").unwrap() < FIRST_WITH_REPLY_GUARD);
        assert!(parse("580.94.18").unwrap() < FIRST_WITH_REPLY_GUARD);
        assert!(parse("580.105.08").unwrap() >= FIRST_WITH_REPLY_GUARD);
        assert!(parse("580.142").unwrap() >= FIRST_WITH_REPLY_GUARD);
        assert!(parse("590.44.01").unwrap() >= FIRST_WITH_REPLY_GUARD);
        assert!(parse("570.211.01").unwrap() < FIRST_WITH_REPLY_GUARD);
    }

    #[test]
    fn reads_sysfs_then_procfs_and_reports_absence() {
        let directory = tempfile::tempdir().unwrap();
        let (sysfs, procfs, missing) = (
            directory.path().join("sys"),
            directory.path().join("proc"),
            directory.path().join("missing"),
        );
        std::fs::write(&sysfs, "580.82.07\n").unwrap();
        std::fs::write(
            &procfs,
            "NVRM version: NVIDIA UNIX Open Kernel Module for x86_64  580.178.04  Release Build  (builder@host)  Mon Nov  2 2026\nGCC version:  gcc version 12.3.0 (Ubuntu 12.3.0-1ubuntu1~22.04)\n",
        )
        .unwrap();
        assert_eq!(
            read(&[&sysfs, &procfs]),
            Some(("580.82.07".into(), [580, 82, 7]))
        );
        assert_eq!(
            read(&[&missing, &procfs]),
            Some(("580.178.04".into(), [580, 178, 4]))
        );
        assert_eq!(read(&[&missing]), None);
        std::fs::write(&sysfs, "unknown\n").unwrap();
        assert_eq!(read(&[&sysfs]), None);
        assert_eq!(
            read(&[&sysfs, &procfs]),
            Some(("580.178.04".into(), [580, 178, 4]))
        );
    }

    #[test]
    fn a_version_that_does_not_parse_is_unknown_and_only_the_first_line_is_decoded() {
        let directory = tempfile::tempdir().unwrap();
        let procfs = directory.path().join("proc");
        // The build date after a suffixed version must not be taken for the driver.
        std::fs::write(
            &procfs,
            "NVRM version: NVIDIA UNIX Open Kernel Module for x86_64  580.82.07-rc1  Release Build  2026.11.27\n",
        )
        .unwrap();
        assert_eq!(read(&[&procfs]), None);
        let mut bytes = b"NVRM version: NVIDIA UNIX x86_64 Kernel Module  580.82.07  Tue Sep  1 2026\nGCC version:  ".to_vec();
        bytes.extend([0xff, 0xfe, b'\n']);
        std::fs::write(&procfs, bytes).unwrap();
        assert_eq!(read(&[&procfs]), Some(("580.82.07".into(), [580, 82, 7])));
        std::fs::write(&procfs, "").unwrap();
        assert_eq!(read(&[&procfs]), None);
    }
}
