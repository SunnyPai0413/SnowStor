//! Hard-coded Syncthing / OS junk file ignore rules shared by the ingester.
//!
//! A path is ignored when any of its path segments matches one of:
//!
//! * prefix `.syncthing.`
//! * prefix `~syncthing~`
//! * exact `.stfolder`, `.stignore`, `.stversions`, `.DS_Store`
//! * prefix `._`
//! * exact `Thumbs.db` (ASCII case-insensitive)

use std::path::Path;

/// Return whether a single path segment is an ignored Syncthing/OS junk name.
pub fn is_ignored_name(segment: &str) -> bool {
    segment.starts_with(".syncthing.")
        || segment.starts_with("~syncthing~")
        || segment.starts_with("._")
        || matches!(
            segment,
            ".stfolder" | ".stignore" | ".stversions" | ".DS_Store"
        )
        || segment.eq_ignore_ascii_case("Thumbs.db")
}

/// Return whether any segment of `path` matches an ignored name.
pub fn is_ignored_path(path: impl AsRef<Path>) -> bool {
    path.as_ref().components().any(|component| {
        match component {
            std::path::Component::Normal(name) => name
                .to_str()
                .map(is_ignored_name)
                .unwrap_or(false),
            _ => false,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn ignored_names_cover_all_rules() {
        for name in [
            ".syncthing.foo",
            ".syncthing.",
            ".syncthing.tmp.bar",
            "~syncthing~file.tmp",
            "~syncthing~",
            ".stfolder",
            ".stignore",
            ".stversions",
            ".DS_Store",
            "._resource",
            "._",
            "._not-hidden",
            "Thumbs.db",
            "thumbs.db",
            "THUMBS.DB",
            "tHuMbS.Db",
        ] {
            assert!(is_ignored_name(name), "expected ignored name: {name:?}");
        }
    }

    #[test]
    fn regular_names_are_not_ignored() {
        for name in [
            "",
            "file.txt",
            "dir",
            "stfolder",
            "syncthing",
            "syncthing~file",
            ".stignore.bak",
            ".stversions-old",
            "DS_Store",
            "Thumbs.db.bak",
            "myThumbs.db",
            "thumbs.dbx",
            "photo.jpg",
        ] {
            assert!(!is_ignored_name(name), "expected kept name: {name:?}");
        }
    }

    #[test]
    fn ignored_path_checks_every_segment() {
        for path in [
            ".syncthing.tmp",
            "a/.syncthing.tmp/file.bin",
            "a/b/.stfolder",
            "a/.stignore",
            "a/b/.stversions/file",
            "a/b/.DS_Store",
            "a/._junk",
            "a/Thumbs.db",
            "a/THUMBS.DB",
            "~syncthing~x.part",
            "deep/nested/._file",
        ] {
            assert!(
                is_ignored_path(Path::new(path)),
                "expected ignored path: {path:?}"
            );
        }
    }

    #[test]
    fn regular_paths_are_not_ignored() {
        for path in [
            "",
            "a/b/file.txt",
            "photos/2026/img.jpg",
            ".hidden/file",
            "a/thumbs.txt",
            "a/Thumbs.db.bak",
            "a/stfolder/file",
        ] {
            assert!(
                !is_ignored_path(Path::new(path)),
                "expected kept path: {path:?}"
            );
        }
        let owned: PathBuf = PathBuf::from("a/b/file.txt");
        assert!(!is_ignored_path(&owned));
        assert!(!is_ignored_path(owned));
    }
}
