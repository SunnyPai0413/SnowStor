//! Hard-coded Syncthing / OS junk ignore rules.

use std::path::Path;

/// Return whether a single path segment is an ignored junk name.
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

/// Return whether any segment of `path` is ignored.
pub fn is_ignored_path(path: impl AsRef<Path>) -> bool {
    path.as_ref().components().any(|component| match component {
        std::path::Component::Normal(name) => name.to_str().map(is_ignored_name).unwrap_or(false),
        _ => false,
    })
}
