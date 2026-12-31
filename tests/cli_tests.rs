mod common;

use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

use common::*;
use snowstor::{BlobStore, EntityKind, NewEntityInput, ResolvedTreeEntry};

fn config_with_source(env: &Env, id: &str, tree: &str, source: &Path) -> PathBuf {
    let path = env.root().join(format!("{id}.toml"));
    let text = format!(
        "[paths]\ndata_root = \"{}\"\nsqlite_path = \"{}\"\n\n[[sources]]\nid = \"{id}\"\nmode = \"dropzone\"\ntree = \"{tree}\"\npath = \"{}\"\ncooldown_secs = 0\nsource_host = \"local\"\n",
        env.data_root().display(),
        env.sqlite_path().display(),
        source.display()
    );
    write_file(&path, text.as_bytes());
    path
}

fn tree_entry(env: &Env, tree: &str, vpath: &str) -> Option<ResolvedTreeEntry> {
    env.db
        .list_tree_entries(tree, Some(vpath))
        .unwrap()
        .into_iter()
        .find(|entry| entry.virtual_path == vpath)
}

fn entity_id_at(env: &Env, tree: &str, vpath: &str) -> Option<String> {
    tree_entry(env, tree, vpath)
        .and_then(|entry| entry.entity)
        .map(|entity| entity.id)
}

#[test]
fn materialize_incremental_idempotent_content_updates_and_dry_run() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    env.db.create_tree("other").unwrap();
    let (_, _, hello_blob1) =
        env.file_entity("main", "docs/hello.txt", b"hello materialize v1", 0o644);
    let (_, _, deep_blob) =
        env.file_entity("main", "docs/sub/deep.bin", b"deep materialize", 0o600);
    let (top_id, _, top_blob) = env.file_entity("main", "top.txt", b"top materialize", 0o644);
    env.group_entity("main", "docs");
    env.symlink_entity("main", "docs/link.txt", "hello.txt");
    env.symlink_entity("main", "docs/dangling.txt", "missing-target");
    let outside = env.root().join("outside-target.txt");
    write_file(&outside, b"outside sentinel");
    env.symlink_entity("main", "escape.txt", outside.to_str().unwrap());
    env.db.mount_tree_entry("main", "empty", None).unwrap();
    env.file_entity("other", "other.txt", b"other tree", 0o644);

    let views = env.data_root().join("views");
    let initial =
        "linked=3 unchanged=0 unlinked=0 dirs_created=3 dirs_removed=0 symlinks_updated=3";
    let dry = env.ok(&["materialize", "--tree", "main", "--dry-run"]);
    assert!(
        dry.contains(&format!("materialize dry_run=true {initial}")),
        "stdout: {dry}"
    );
    assert!(!views.exists(), "dry-run must not create views/");
    let apply = env.ok(&["materialize", "--tree", "main"]);
    assert!(
        apply.contains(&format!("materialize dry_run=false {initial}")),
        "stdout: {apply}"
    );
    assert!(!views.join("other").exists());
    let hello_view = env.view_path("main", "docs/hello.txt");
    assert_eq!(fs::read(&hello_view).unwrap(), b"hello materialize v1");
    assert_eq!(ino_of(&hello_view), ino_of(&hello_blob1));
    assert_eq!(
        ino_of(&env.view_path("main", "docs/sub/deep.bin")),
        ino_of(&deep_blob)
    );
    for dir in ["docs", "docs/sub", "empty"] {
        assert!(env.view_path("main", dir).is_dir());
    }
    assert_eq!(
        fs::read_dir(env.view_path("main", "empty"))
            .unwrap()
            .count(),
        0
    );
    assert_eq!(
        fs::read_link(env.view_path("main", "docs/link.txt")).unwrap(),
        PathBuf::from("hello.txt")
    );
    assert_eq!(
        fs::read_link(env.view_path("main", "docs/dangling.txt")).unwrap(),
        PathBuf::from("missing-target")
    );
    assert_eq!(
        fs::read_link(env.view_path("main", "escape.txt")).unwrap(),
        outside
    );
    assert_eq!(fs::read(&outside).unwrap(), b"outside sentinel");

    let second = env.ok(&["materialize", "--tree", "main"]);
    assert!(
        second.contains("materialize dry_run=false linked=0 unchanged=9 unlinked=0 dirs_created=0 dirs_removed=0 symlinks_updated=0"),
        "stdout: {second}"
    );
    assert_eq!(ino_of(&hello_view), ino_of(&hello_blob1));

    let (_, _, hello_blob2) = env.file_entity(
        "main",
        "docs/hello.txt",
        b"hello materialize v2 changed",
        0o644,
    );
    let changed = env.ok(&["materialize", "--tree", "main"]);
    assert!(
        changed.contains("materialize dry_run=false linked=1 unchanged=8 unlinked=0 dirs_created=0 dirs_removed=0 symlinks_updated=0"),
        "stdout: {changed}"
    );
    assert_eq!(
        fs::read(&hello_view).unwrap(),
        b"hello materialize v2 changed"
    );
    assert_eq!(ino_of(&hello_view), ino_of(&hello_blob2));

    env.symlink_entity("main", "docs/link.txt", "escape.txt");
    let retarget = env.ok(&["materialize", "--tree", "main"]);
    assert!(
        retarget.contains("materialize dry_run=false linked=0 unchanged=8 unlinked=0 dirs_created=0 dirs_removed=0 symlinks_updated=1"),
        "stdout: {retarget}"
    );
    assert_eq!(
        fs::read_link(env.view_path("main", "docs/link.txt")).unwrap(),
        PathBuf::from("escape.txt")
    );

    env.db
        .mount_tree_entry("main", "empty", Some(&top_id))
        .unwrap();
    let dir_to_file = env.ok(&["materialize", "--tree", "main"]);
    assert!(
        dir_to_file.contains("materialize dry_run=false linked=1 unchanged=8 unlinked=0 dirs_created=0 dirs_removed=0 symlinks_updated=0"),
        "stdout: {dir_to_file}"
    );
    assert_eq!(ino_of(&env.view_path("main", "empty")), ino_of(&top_blob));
    env.db.mount_tree_entry("main", "keep-empty", None).unwrap();
    let add_empty = env.ok(&["materialize", "--tree", "main"]);
    assert!(
        add_empty.contains("materialize dry_run=false linked=0 unchanged=9 unlinked=0 dirs_created=1 dirs_removed=0 symlinks_updated=0"),
        "stdout: {add_empty}"
    );

    env.db
        .remove_tree_entry("main", "docs/sub/deep.bin")
        .unwrap();
    env.db
        .remove_tree_entry("main", "docs/dangling.txt")
        .unwrap();
    env.db.remove_tree_entry("main", "escape.txt").unwrap();
    let cleanup = env.ok(&["materialize", "--tree", "main"]);
    assert!(
        cleanup.contains("materialize dry_run=false linked=0 unchanged=6 unlinked=3 dirs_created=0 dirs_removed=1 symlinks_updated=0"),
        "stdout: {cleanup}"
    );
    assert!(!env.view_path("main", "docs/sub").exists());
    assert!(!env.view_path("main", "docs/dangling.txt").exists());
    assert!(!env.view_path("main", "escape.txt").exists());
    assert!(env.view_path("main", "keep-empty").is_dir());
    assert!(env.view_path("main", "empty").is_file());

    env.file_entity("main", "dry.txt", b"dry run file", 0o644);
    env.db.remove_tree_entry("main", "top.txt").unwrap();
    let top_before = ino_of(&env.view_path("main", "top.txt"));
    let diff = "linked=1 unchanged=5 unlinked=1 dirs_created=0 dirs_removed=0 symlinks_updated=0";
    let dry2 = env.ok(&["materialize", "--tree", "main", "--dry-run"]);
    assert!(
        dry2.contains(&format!("materialize dry_run=true {diff}")),
        "stdout: {dry2}"
    );
    assert!(!env.view_path("main", "dry.txt").exists());
    assert_eq!(ino_of(&env.view_path("main", "top.txt")), top_before);
    let real = env.ok(&["materialize", "--tree", "main"]);
    assert!(
        real.contains(&format!("materialize dry_run=false {diff}")),
        "stdout: {real}"
    );
    assert_eq!(
        fs::read(env.view_path("main", "dry.txt")).unwrap(),
        b"dry run file"
    );
    assert!(!env.view_path("main", "top.txt").exists());
    let missing = env.fail(&["materialize", "--tree", "does-not-exist"]);
    assert!(missing.contains("tree not found"), "stderr: {missing}");
}

#[test]
fn materialize_file_to_directory_replacement_and_conflicts() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    env.file_entity("main", "docs", b"old docs file", 0o644);
    env.ok(&["materialize", "--tree", "main"]);
    env.db.remove_tree_entry("main", "docs").unwrap();
    let (_, _, readme_blob) = env.file_entity("main", "docs/readme.txt", b"readme content", 0o644);
    let docs_view = env.view_path("main", "docs");
    let before = ino_of(&docs_view);
    let expected =
        "linked=1 unchanged=0 unlinked=0 dirs_created=1 dirs_removed=0 symlinks_updated=0";
    let dry = env.ok(&["materialize", "--tree", "main", "--dry-run"]);
    assert!(
        dry.contains(&format!("materialize dry_run=true {expected}")),
        "stdout: {dry}"
    );
    assert_eq!(ino_of(&docs_view), before);
    assert_eq!(fs::read(&docs_view).unwrap(), b"old docs file");
    let apply = env.ok(&["materialize", "--tree", "main"]);
    assert!(
        apply.contains(&format!("materialize dry_run=false {expected}")),
        "stdout: {apply}"
    );
    assert!(docs_view.is_dir());
    let readme = docs_view.join("readme.txt");
    assert_eq!(fs::read(&readme).unwrap(), b"readme content");
    assert_eq!(ino_of(&readme), ino_of(&readme_blob));
    let idempotent = env.ok(&["materialize", "--tree", "main"]);
    assert!(
        idempotent.contains("materialize dry_run=false linked=0 unchanged=2 unlinked=0 dirs_created=0 dirs_removed=0 symlinks_updated=0"),
        "stdout: {idempotent}"
    );

    // Replacing a previously projected directory (containing stale hardlinked files,
    // symlinks, and empty subdirs) with a file or symlink must clean stale children
    // first instead of deadlocking.
    env.symlink_entity("main", "docs/old-link", "readme.txt");
    env.db
        .mount_tree_entry("main", "docs/empty-sub", None)
        .unwrap();
    env.ok(&["materialize", "--tree", "main"]);
    env.db.remove_tree_entry("main", "docs/readme.txt").unwrap();
    env.db.remove_tree_entry("main", "docs/old-link").unwrap();
    env.db.remove_tree_entry("main", "docs/empty-sub").unwrap();
    let (_, _, replaced_blob) = env.file_entity("main", "docs", b"docs is now a file", 0o644);
    let replace_out = env.ok(&["materialize", "--tree", "main"]);
    assert!(
        replace_out.contains("linked=1")
            && replace_out.contains("unlinked=2")
            && replace_out.contains("dirs_removed=1"),
        "stdout: {replace_out}"
    );
    assert!(docs_view.is_file());
    assert_eq!(ino_of(&docs_view), ino_of(&replaced_blob));
    assert_eq!(fs::read(&docs_view).unwrap(), b"docs is now a file");

    // A non-empty directory containing unmanaged regular files (nlink == 1) must
    // fail closed when a file or symlink is expected at that path.
    for symlink_expected in [false, true] {
        let env = Env::new();
        env.db.create_tree("main").unwrap();
        if symlink_expected {
            env.symlink_entity("main", "blocked", "target.txt");
        } else {
            env.file_entity("main", "blocked", b"file-content", 0o644);
        }
        let blocked = env.view_path("main", "blocked");
        write_file(&blocked.join("sentinel.txt"), b"keep file sentinel");
        write_file(&blocked.join("nested/keep.txt"), b"keep nested sentinel");
        let err = env.fail(&["materialize", "--tree", "main"]);
        assert!(
            err.contains("not empty") && err.contains("fail-closed"),
            "stderr: {err}"
        );
        assert!(blocked.is_dir());
        assert_eq!(
            fs::read(blocked.join("sentinel.txt")).unwrap(),
            b"keep file sentinel"
        );
        assert_eq!(
            fs::read(blocked.join("nested/keep.txt")).unwrap(),
            b"keep nested sentinel"
        );
    }
}

#[test]
fn materialize_rejects_replacing_or_removing_unmanaged_file() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let blocked = env.view_path("main", "blocked");
    write_file(&blocked, b"keep me");
    assert_eq!(fs::symlink_metadata(&blocked).unwrap().nlink(), 1);
    let before = ino_of(&blocked);
    let assert_preserved = || {
        for args in [
            &["materialize", "--tree", "main", "--dry-run"][..],
            &["materialize", "--tree", "main"],
        ] {
            let err = env.fail(args);
            assert!(
                err.contains("existing unmanaged entry at blocked (fail-closed)"),
                "stderr: {err}"
            );
            assert_eq!(ino_of(&blocked), before);
            assert_eq!(fs::read(&blocked).unwrap(), b"keep me");
        }
    };

    env.db.mount_tree_entry("main", "blocked", None).unwrap();
    assert_preserved();
    env.file_entity("main", "blocked", b"replacement", 0o644);
    assert_preserved();
    env.symlink_entity("main", "blocked", "target.txt");
    assert_preserved();
    // 活跃树中不再期望的条目也不能直接清理。
    env.db.remove_tree_entry("main", "blocked").unwrap();
    assert_preserved();
    env.file_entity("main", "blocked/child.txt", b"child", 0o644);
    assert_preserved();
}

#[test]
fn materialize_rejects_traversal_and_replaces_symlinked_parents() {
    let env = Env::new();
    let tree = env.db.create_tree("main").unwrap();
    sql_exec(
        env.sqlite_path(),
        &format!(
            "INSERT INTO tree_entries (tree_id, virtual_path, entity_id, updated_at) VALUES ({}, '../escape', NULL, '2026-01-01T00:00:00Z');",
            tree.id
        ),
    );
    let err = env.fail(&["materialize", "--tree", "main"]);
    assert!(
        err.contains("invalid virtual path") || err.contains("materialize"),
        "stderr: {err}"
    );
    assert!(!env.root().join("escape").exists());
    assert!(!env.data_root().join("views/main").exists());
    sql_exec(
        env.sqlite_path(),
        "DELETE FROM tree_entries WHERE virtual_path = '../escape';",
    );

    env.file_entity("main", "docs/hello.txt", b"hello safety", 0o644);
    let outside = env.root().join("outside-dir");
    write_file(&outside.join("sentinel.txt"), b"untouched");
    let main_view = env.data_root().join("views/main");
    fs::create_dir_all(&main_view).unwrap();
    let parent_link = main_view.join("docs");
    env.make_symlink(&parent_link, &outside);
    env.ok(&["materialize", "--tree", "main"]);
    assert!(fs::symlink_metadata(&parent_link).unwrap().is_dir());
    assert_eq!(
        fs::read(parent_link.join("hello.txt")).unwrap(),
        b"hello safety"
    );
    assert!(!outside.join("hello.txt").exists());
    assert_eq!(
        fs::read(outside.join("sentinel.txt")).unwrap(),
        b"untouched"
    );
}

#[test]
fn materialize_rejects_invalid_tree_name_in_db_without_mutation() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    env.file_entity("main", "keep.txt", b"keep content", 0o644);
    env.ok(&["materialize", "--tree", "main"]);
    let view = env.view_path("main", "keep.txt");
    assert_eq!(fs::read(&view).unwrap(), b"keep content");

    sql_exec(
        env.sqlite_path(),
        "INSERT INTO trees (name, created_at) VALUES ('../escape', '2026-01-01T00:00:00Z');",
    );
    let err = env.fail(&["materialize"]);
    assert!(err.contains("invalid tree name"), "stderr: {err}");
    assert_eq!(fs::read(&view).unwrap(), b"keep content");
    assert!(!env.root().join("escape").exists());

    let err = env.fail(&["materialize", "--tree", "../escape"]);
    assert!(err.contains("invalid tree name"), "stderr: {err}");
    assert!(!env.root().join("escape").exists());
}

#[test]
fn materialize_replaces_leaf_symlink_with_directory_and_allows_gc() {
    let env = Env::new();
    let outside = env.root().join("outside-dir");
    write_file(&outside.join("sentinel.txt"), b"untouched");
    env.symlink_entity("main", "dir", outside.to_str().unwrap());
    env.ok(&["materialize", "--tree", "main"]);
    let dir = env.view_path("main", "dir");
    env.db.remove_tree_entry("main", "dir").unwrap();
    env.db.mount_tree_entry("main", "dir", None).unwrap();

    let expected =
        "linked=0 unchanged=0 unlinked=0 dirs_created=1 dirs_removed=0 symlinks_updated=0";
    let dry = env.ok(&["materialize", "--tree", "main", "--dry-run"]);
    assert!(dry.contains(expected), "stdout: {dry}");
    assert_eq!(fs::read_link(&dir).unwrap(), outside);
    let apply = env.ok(&["materialize", "--tree", "main"]);
    assert!(apply.contains(expected), "stdout: {apply}");
    assert!(fs::symlink_metadata(&dir).unwrap().is_dir());
    let before = ino_of(&dir);
    let second = env.ok(&["materialize", "--tree", "main"]);
    assert!(
        second.contains(
            "linked=0 unchanged=1 unlinked=0 dirs_created=0 dirs_removed=0 symlinks_updated=0"
        ),
        "stdout: {second}"
    );
    assert_eq!(ino_of(&dir), before);

    // 让 GC 的全树投影直接处理同类冲突，同时覆盖显式 Group 目录。
    env.group_entity("main", "group");
    let group = env.view_path("main", "group");
    env.make_symlink(&group, &outside);
    env.ok(&["gc"]);
    assert!(fs::symlink_metadata(&group).unwrap().is_dir());
    assert_eq!(
        fs::read(outside.join("sentinel.txt")).unwrap(),
        b"untouched"
    );
}

#[test]
fn materialize_and_gc_replace_projected_symlink_with_nonempty_directory() {
    for args in [&["materialize", "--tree", "main"][..], &["gc"]] {
        let env = Env::new();
        let outside = env.root().join("outside-dir");
        write_file(&outside.join("file.txt"), b"untouched");
        env.symlink_entity("main", "sub", outside.to_str().unwrap());
        env.ok(&["materialize", "--tree", "main"]);
        let sub = env.view_path("main", "sub");
        assert_eq!(fs::read_link(&sub).unwrap(), outside);

        env.db.remove_tree_entry("main", "sub").unwrap();
        let (_, _, blob) = env.file_entity("main", "sub/file.txt", b"projected", 0o644);
        env.ok(args);
        assert!(fs::symlink_metadata(&sub).unwrap().is_dir());
        assert_eq!(ino_of(&sub.join("file.txt")), ino_of(&blob));
        assert_eq!(fs::read(outside.join("file.txt")).unwrap(), b"untouched");
    }
}

#[test]
fn materialize_preserves_independent_file_at_tree_root() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let root = env.data_root().join("views/main");
    write_file(&root, b"private");
    for args in [
        &["materialize", "--dry-run"][..],
        &["materialize", "--tree", "main"],
    ] {
        assert!(env.fail(args).contains("unmanaged"));
        assert_eq!(fs::read(&root).unwrap(), b"private");
    }
}

#[test]
fn materialize_rejects_symlinked_views_and_tree_roots() {
    for root in ["views", "views/main"] {
        let env = Env::new();
        env.db.create_tree("main").unwrap();
        env.db.mount_tree_entry("main", "dir", None).unwrap();
        let outside = env.root().join("outside-dir");
        write_file(&outside.join("sentinel.txt"), b"untouched");
        let link = env.data_root().join(root);
        env.make_symlink(&link, &outside);
        for args in [
            &["materialize", "--tree", "main", "--dry-run"][..],
            &["materialize", "--tree", "main"],
        ] {
            let err = env.fail(args);
            assert!(
                err.contains("symlink") && err.contains("fail-closed"),
                "stderr: {err}"
            );
            assert_eq!(fs::read_link(&link).unwrap(), outside);
            assert_eq!(fs::read_dir(&outside).unwrap().count(), 1);
            assert_eq!(
                fs::read(outside.join("sentinel.txt")).unwrap(),
                b"untouched"
            );
        }
    }
}

#[test]
fn materialize_all_cleans_deleted_trees_with_symlink_only_unlink() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    env.db.create_tree("gone").unwrap();
    env.db.create_tree("linkgone").unwrap();
    env.file_entity("main", "keep.txt", b"keep me", 0o644);
    env.file_entity("gone", "sub/file.txt", b"gone file", 0o644);
    env.file_entity("linkgone", "x.txt", b"linkgone file", 0o644);
    assert!(env
        .ok(&["materialize"])
        .contains("materialize dry_run=false"));
    let views = env.data_root().join("views");
    assert!(views.join("gone/sub/file.txt").is_file());

    sql_exec(
        env.sqlite_path(),
        "PRAGMA foreign_keys = ON; DELETE FROM trees WHERE name IN ('gone', 'linkgone');",
    );
    let outside = env.root().join("outside-dir");
    write_file(&outside.join("sentinel.txt"), b"outside sentinel");
    fs::remove_dir_all(views.join("gone/sub")).unwrap();
    env.make_symlink(&views.join("gone/sub"), &outside);
    fs::remove_dir_all(views.join("linkgone")).unwrap();
    env.make_symlink(&views.join("linkgone"), &outside);
    let invalid_view = views.join("BadName");
    write_file(&invalid_view.join("keep.txt"), b"invalid-name sentinel");

    let only_main = env.ok(&["materialize", "--tree", "main"]);
    assert!(only_main.contains("materialize dry_run=false"));
    assert!(is_symlink(&views.join("linkgone")));
    assert!(is_symlink(&views.join("gone/sub")));
    assert_eq!(
        fs::read(outside.join("sentinel.txt")).unwrap(),
        b"outside sentinel"
    );

    let independent = views.join("gone/private.txt");
    write_file(&independent, b"keep me");
    for args in [&["materialize", "--dry-run"][..], &["materialize"]] {
        assert!(env.fail(args).contains("unmanaged"));
        assert_eq!(fs::read(&independent).unwrap(), b"keep me");
        assert!(is_symlink(&views.join("gone/sub")));
    }
    fs::remove_file(independent).unwrap();

    let all = env.ok(&["materialize"]);
    assert!(
        all.contains("materialize dry_run=false linked=0 unchanged=1 unlinked=2 dirs_created=0 dirs_removed=1 symlinks_updated=0"),
        "stdout: {all}"
    );
    assert!(!views.join("gone").exists());
    assert!(!is_symlink(&views.join("linkgone")) && !views.join("linkgone").exists());
    assert_eq!(
        fs::read(outside.join("sentinel.txt")).unwrap(),
        b"outside sentinel"
    );
    assert!(views.join("main/keep.txt").is_file());
    assert_eq!(
        fs::read(invalid_view.join("keep.txt")).unwrap(),
        b"invalid-name sentinel"
    );
}

#[test]
fn cli_tree_entity_ingest_and_export_smoke() {
    let env = Env::new();
    assert!(env.ok(&["migrate"]).contains("schema_version: 4"));
    assert!(env
        .ok(&["tree", "create", "main"])
        .contains("created tree main"));
    assert!(env
        .fail(&["tree", "create", "main"])
        .contains("already exists"));
    assert!(env
        .ok(&["tree", "mount", "main", "empty-dir", "-"])
        .contains("mounted main/empty-dir -> NULL"));
    assert!(env.ok(&["tree", "list"]).contains("main"));
    let listed = env.ok(&["tree", "ls", "main"]);
    assert!(listed.contains("empty-dir\t-\tempty-dir"), "ls: {listed}");
    assert!(env
        .ok(&["tree", "rm-entry", "main", "empty-dir"])
        .contains("removed main/empty-dir"));
    assert!(env
        .ok(&["tree", "rm-entry", "main", "empty-dir"])
        .contains("not found"));
    assert!(env
        .ok(&["tree", "mount", "main", "empty/exported", "null"])
        .contains("mounted main/empty/exported -> NULL"));

    let src = env.source_dir("cli-src");
    let src_file = src.join("docs/hello.txt");
    write_file(&src_file, b"cli ingest content");
    set_mtime(&src_file, old_time(120));
    let config = config_with_source(&env, "cli", "main", &src);
    let mut ingest = env.cmd();
    ingest.arg("--config").arg(&config).arg("ingest");
    let out = ingest.output().unwrap();
    let stdout = assert_success(&out, "cli ingest");
    assert!(
        stdout.contains("source cli (tree main): files=1"),
        "stdout: {stdout}"
    );
    assert!(
        stdout.contains("sources_deleted=1") && stdout.contains("materialized=true"),
        "stdout: {stdout}"
    );
    assert!(!src_file.exists());
    let id = entity_id_at(&env, "main", "docs/hello.txt").unwrap();
    let other_id = env
        .file_entity("main", "other.txt", b"other entity", 0o644)
        .0;
    let ls_docs = env.ok(&["tree", "ls", "main", "docs"]);
    assert!(
        ls_docs.contains(&format!("docs/hello.txt\t{id}\tfile")),
        "ls: {ls_docs}"
    );

    let get = env.ok(&["entity", "get", &id]);
    assert!(get.contains(&format!("id: {id}")) && get.contains("kind: file"));
    assert!(get.contains("versions: 1"));
    let update = env.ok(&[
        "entity", "update", &id, "--mode", "600", "--uid", "123", "--gid", "456",
    ]);
    assert!(update.contains("updated entity"));
    let entity = env.db.get_entity(&id).unwrap().unwrap();
    assert_eq!(entity.meta.mode, 0o600);
    assert_eq!(entity.meta.uid, Some(123));
    assert_eq!(entity.meta.gid, Some(456));
    assert!(env
        .fail(&["entity", "update", &id, "--mode", "77777"])
        .contains("mode out of range"));
    assert!(env
        .fail(&["entity", "update", &id, "--mtime", "bad"])
        .contains("bad mtime"));

    let replacement = env.root().join("replacement.txt");
    write_file(&replacement, b"cli replaced content");
    fs::set_permissions(&replacement, fs::Permissions::from_mode(0o640)).unwrap();
    let before_ino = ino_of(&replacement);
    let rep = env.ok(&["entity", "replace", &id, replacement.to_str().unwrap()]);
    assert!(
        rep.contains("version 2") && rep.contains("size 20"),
        "stdout: {rep}"
    );
    assert_eq!(ino_of(&replacement), before_ino);
    assert_eq!(mode(&replacement), 0o640);
    let versions = env.ok(&["entity", "versions", &id]);
    assert!(versions.contains("1\t") && versions.contains("2\t"));
    assert_eq!(
        env.db.get_entity(&id).unwrap().unwrap().blob_hash,
        Some(hash_of(b"cli replaced content"))
    );

    assert!(env
        .ok(&["entity", "link", &id, &other_id, "contains"])
        .contains("linked"));
    assert!(env
        .fail(&["entity", "link", &other_id, &id])
        .contains("cycle detected"));
    let relations = env.ok(&["entity", "relations", &id]);
    assert!(relations.contains(&format!("{id}\t{other_id}\tcontains")));
    assert!(env
        .ok(&["entity", "unlink", &id, &other_id])
        .contains("unlinked"));
    assert!(env
        .ok(&["entity", "unlink", &id, &other_id])
        .contains("relation not found"));

    let dest = env.root().join("export-dest");
    env.ok(&[
        "entity",
        "update",
        &other_id,
        "--mode",
        "4755",
        "--mtime",
        "2020-05-06T07:08:09Z",
    ]);
    let exp = env.ok(&["export", "--tree", "main", "--dest", dest.to_str().unwrap()]);
    assert!(exp.contains("exported: files=2"), "export: {exp}");
    assert!(exp.contains("symlinks=0"), "export: {exp}");
    assert_eq!(
        fs::read(dest.join("docs/hello.txt")).unwrap(),
        b"cli replaced content"
    );
    assert_eq!(fs::read(dest.join("other.txt")).unwrap(), b"other entity");
    let exported_other_meta = fs::metadata(dest.join("other.txt")).unwrap();
    assert_eq!(
        exported_other_meta.permissions().mode() & 0o7777,
        0o0755,
        "export must strip setuid/setgid/sticky bits"
    );
    assert_eq!(
        chrono::DateTime::<chrono::Utc>::from(exported_other_meta.modified().unwrap()).timestamp(),
        chrono::DateTime::parse_from_rfc3339("2020-05-06T07:08:09Z")
            .unwrap()
            .timestamp()
    );
    assert!(dest.join("empty/exported").is_dir());
    let missing_dest = env.root().join("export-missing");
    assert!(env
        .fail(&[
            "export",
            "--tree",
            "main",
            "--virtual-path",
            "missing",
            "--dest",
            missing_dest.to_str().unwrap()
        ])
        .contains("virtual path not found"));
    assert!(!missing_dest.exists());
    let bad_dest = env.data_root().join("blobs/evil");
    let err = env.fail(&[
        "export",
        "--tree",
        "main",
        "--dest",
        bad_dest.to_str().unwrap(),
    ]);
    assert!(
        err.contains("refusing to export into the blob store"),
        "stderr: {err}"
    );
    assert!(!bad_dest.exists());
}

#[test]
fn cli_export_restores_read_only_dirs_and_nanosecond_mtimes() {
    let env = Env::new();
    let parent = env.group_entity("main", "service");
    let child = env.group_entity("main", "service/private");
    let (file, _, _) = env.file_entity("main", "service/private/data", b"payload", 0o640);
    let link = env.symlink_entity("main", "service/private/link", "data");
    let owner = fs::metadata(env.root()).unwrap();
    for (id, mode, nanos) in [
        (parent, 0o7555, 123_456_789),
        (child, 0o500, 987_654_321),
        (file, 0o4640, 111_222_333),
        (link, 0o000, 444_555_666),
    ] {
        env.db
            .patch_entity_meta(
                &id,
                Some(format!("2020-01-01T00:00:00.{nanos:09}Z")),
                Some(mode),
                Some(Some(owner.uid())),
                Some(Some(owner.gid())),
                None,
            )
            .unwrap();
    }

    // 整树和子树导出都应还原 service 本身，包括它作为 --dest 的情况。
    for subtree in [false, true] {
        let dest = env.root().join(if subtree { "sub" } else { "full" });
        let mut args = vec!["export", "--tree", "main", "--dest", dest.to_str().unwrap()];
        if subtree {
            args.extend(["--virtual-path", "service"]);
        }
        env.ok(&args);
        let service = if subtree { dest } else { dest.join("service") };
        let private = service.join("private");
        assert_eq!(fs::read(private.join("data")).unwrap(), b"payload");
        assert_eq!(
            fs::read_link(private.join("link")).unwrap(),
            Path::new("data")
        );
        for (path, mode, nanos) in [
            (&service, 0o555, 123_456_789),
            (&private, 0o500, 987_654_321),
            (&private.join("data"), 0o640, 111_222_333),
            (&private.join("link"), 0o777, 444_555_666),
        ] {
            let m = fs::symlink_metadata(path).unwrap();
            assert_eq!(m.mode() & 0o7777, mode, "{path:?}");
            assert_eq!(
                (m.mtime(), m.mtime_nsec()),
                (1_577_836_800, nanos),
                "{path:?}"
            );
            assert_eq!((m.uid(), m.gid()), (owner.uid(), owner.gid()), "{path:?}");
        }
        // TempDir 以普通用户运行时也要能清理只读目录。
        for path in [&service, &private] {
            fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
        }
    }
}

fn id_mapped_in_namespace(map_path: &str, id: u32) -> bool {
    let Ok(raw) = fs::read_to_string(map_path) else {
        return true;
    };
    raw.lines().any(|line| {
        let mut parts = line.split_whitespace();
        let (Some(start), Some(_), Some(len)) = (parts.next(), parts.next(), parts.next()) else {
            return false;
        };
        let (Ok(start), Ok(len)) = (start.parse::<u64>(), len.parse::<u64>()) else {
            return false;
        };
        let id = u64::from(id);
        id >= start && id < start.saturating_add(len)
    })
}

#[test]
fn cli_export_restores_distinct_owners_or_reports_eperm() {
    let env = Env::new();
    let dir = env.group_entity("main", "service");
    // 父目录 chown 失败时，已经收尾的只读子目录也必须能回滚。
    let child = env.group_entity("main", "service/private");
    env.db
        .patch_entity_meta(&child, None, Some(0o500), None, None, None)
        .unwrap();
    let (file, _, _) = env.file_entity("main", "service/private/data", b"payload", 0o640);
    let link = env.symlink_entity("main", "service/link", "private/data");
    let root = unsafe { libc::geteuid() } == 0;
    // Nix Linux 构建沙箱在单 UID user namespace 中不映射 uid/gid 0，fchown(0, 0) 会返回 EINVAL 而非 EPERM。
    let root_mapped = id_mapped_in_namespace("/proc/self/uid_map", 0)
        && id_mapped_in_namespace("/proc/self/gid_map", 0);
    for (id, path, op, uid, gid) in [
        (file, "service/private/data", "chown", 1111, 2111),
        (link, "service/link", "lchown", 1112, 2112),
        (dir, "service", "chown", 1113, 2113),
    ] {
        let (uid, gid) = if root { (uid, gid) } else { (0, 0) };
        env.db
            .patch_entity_meta(&id, None, None, Some(Some(uid)), Some(Some(gid)), None)
            .unwrap();
        let dest = env.root().join(&id);
        let args = ["export", "--tree", "main", "--dest", dest.to_str().unwrap()];
        if root {
            env.ok(&args);
            let m = fs::symlink_metadata(dest.join(path)).unwrap();
            assert_eq!((m.uid(), m.gid()), (uid, gid), "{path}");
            if op == "lchown" {
                let target = fs::metadata(dest.join(path)).unwrap();
                assert_eq!((target.uid(), target.gid()), (1111, 2111));
            }
        } else {
            let err = env.fail(&args);
            assert!(err.contains(&format!("{op} {path}")), "{err}");
            if root_mapped {
                assert!(err.contains("EPERM") && err.contains("root"), "{err}");
            } else {
                assert!(
                    err.contains("EINVAL")
                        && err.contains("user namespace")
                        && err.contains("root"),
                    "{err}"
                );
            }
            assert!(!dest.exists());
            assert!(!fs::read_dir(env.root()).unwrap().any(|e| e
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".snowstor-export")));
            env.db
                .patch_entity_meta(&id, None, None, Some(None), Some(None), None)
                .unwrap();
        }
    }
}

#[test]
fn cli_export_requires_new_destination_and_cleans_up_on_failure() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let (hello_id, hello_hash, _) =
        env.file_entity("main", "docs/hello.txt", b"export hello", 0o4755);
    env.db
        .patch_entity_meta(
            &hello_id,
            Some("2020-05-06T07:08:09Z".to_string()),
            None,
            None,
            None,
            None,
        )
        .unwrap();
    env.symlink_entity("main", "docs/link.txt", "hello.txt");
    env.symlink_entity("main", "dangling.txt", "missing-target");
    env.db
        .mount_tree_entry("main", "empty/nested", None)
        .unwrap();

    let dest = env.root().join("new-export");
    let exp = env.ok(&["export", "--tree", "main", "--dest", dest.to_str().unwrap()]);
    assert!(
        exp.contains("exported: files=1 directories=3 symlinks=2"),
        "stdout: {exp}"
    );
    let exported_file = dest.join("docs/hello.txt");
    assert_eq!(fs::read(&exported_file).unwrap(), b"export hello");
    let exported_meta = fs::metadata(&exported_file).unwrap();
    assert_eq!(
        exported_meta.permissions().mode() & 0o7777,
        0o0755,
        "export must strip special mode bits and keep 0o0777 permissions"
    );
    assert_eq!(
        chrono::DateTime::<chrono::Utc>::from(exported_meta.modified().unwrap()).timestamp(),
        chrono::DateTime::parse_from_rfc3339("2020-05-06T07:08:09Z")
            .unwrap()
            .timestamp()
    );
    assert!(is_symlink(&dest.join("docs/link.txt")));
    assert_eq!(
        fs::read_link(dest.join("docs/link.txt")).unwrap(),
        PathBuf::from("hello.txt")
    );
    assert!(is_symlink(&dest.join("dangling.txt")));
    assert_eq!(
        fs::read_link(dest.join("dangling.txt")).unwrap(),
        PathBuf::from("missing-target")
    );
    assert!(dest.join("empty/nested").is_dir());
    assert_eq!(fs::read_dir(dest.join("empty/nested")).unwrap().count(), 0);
    let staging_leftovers: Vec<_> = fs::read_dir(env.root())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with(".snowstor-export"))
        .collect();
    assert!(
        staging_leftovers.is_empty(),
        "export must not leave staging dirs behind: {staging_leftovers:?}"
    );

    // Existing destination directory must be rejected without modification.
    let err = env.fail(&["export", "--tree", "main", "--dest", dest.to_str().unwrap()]);
    assert!(err.contains("already exists"), "stderr: {err}");
    assert_eq!(fs::read(&exported_file).unwrap(), b"export hello");
    assert_eq!(
        fs::read_link(dest.join("docs/link.txt")).unwrap(),
        PathBuf::from("hello.txt")
    );
    // Existing destination file must also be rejected.
    let existing_file = env.root().join("existing-dest");
    write_file(&existing_file, b"existing file");
    let err = env.fail(&[
        "export",
        "--tree",
        "main",
        "--dest",
        existing_file.to_str().unwrap(),
    ]);
    assert!(err.contains("already exists"), "stderr: {err}");
    assert_eq!(fs::read(&existing_file).unwrap(), b"existing file");

    // Destinations inside the managed data_root or blobs/ must be rejected.
    let inside_root = env.data_root().join("inside-export");
    let err = env.fail(&[
        "export",
        "--tree",
        "main",
        "--dest",
        inside_root.to_str().unwrap(),
    ]);
    assert!(
        err.contains("refusing to export into the managed data root"),
        "stderr: {err}"
    );
    assert!(!inside_root.exists());
    let inside_blobs = env.data_root().join("blobs/evil");
    let err = env.fail(&[
        "export",
        "--tree",
        "main",
        "--dest",
        inside_blobs.to_str().unwrap(),
    ]);
    assert!(
        err.contains("refusing to export into the blob store"),
        "stderr: {err}"
    );
    assert!(!inside_blobs.exists());

    // Mid-flight failure (missing blob) must leave neither destination nor staging dirs.
    let blob = env.store.blob_path(&hello_hash);
    fs::remove_file(&blob).unwrap();
    let failed_dest = env.root().join("failed-export");
    let err = env.fail(&[
        "export",
        "--tree",
        "main",
        "--dest",
        failed_dest.to_str().unwrap(),
    ]);
    assert!(err.contains("blob not found"), "stderr: {err}");
    assert!(!failed_dest.exists());
    let leftovers: Vec<_> = fs::read_dir(env.root())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with(".snowstor-export"))
        .collect();
    assert!(
        leftovers.is_empty(),
        "failed export must not leave staging dirs behind: {leftovers:?}"
    );
    assert!(staging_empty(&env.store));
}

#[test]
fn cli_search_ai_vectors_and_removed_surfaces() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let (id, _, _) = env.file_entity("main", "doc1.txt", b"doc one", 0o644);
    let (other, _, _) = env.file_entity("main", "doc2.txt", b"doc two", 0o644);
    let set = env.ok(&[
        "ai",
        "set",
        &id,
        "--description",
        "hello world",
        "--tags",
        "fruit, red",
        "--tag",
        "fresh",
        "--status",
        "done",
        "--model",
        "m1",
    ]);
    assert!(
        set.contains("status=done") && set.contains(r#"["fruit","red","fresh"]"#),
        "stdout: {set}"
    );
    assert!(env
        .ok(&[
            "ai",
            "set",
            &other,
            "--description",
            "pending doc",
            "--status",
            "pending",
            "--model",
            "m2"
        ])
        .contains("status=pending"));
    let pending = env.ok(&["ai", "pending"]);
    assert!(
        pending.contains(&other) && !pending.contains(&id),
        "stdout: {pending}"
    );
    let search = env.ok(&["search", "hello"]);
    assert!(
        search.contains("limit: 50") && search.contains(&id),
        "stdout: {search}"
    );
    assert!(env
        .ok(&["search", "hello", "--limit", "0"])
        .contains("limit: 1"));
    assert!(env
        .ok(&["search", "hello", "--limit", "999"])
        .contains("limit: 200"));

    let set_vec = env.ok(&[
        "ai", "set-vec", "--entity", &id, "--model", "ext", "--vec", "[3,4]",
    ]);
    assert!(set_vec.contains(&format!("set-vec {id}: model=ext dim=2")));
    let stored = env.db.get_ai_embedding(&id).unwrap().unwrap();
    assert!((stored.embedding[0] - 0.6).abs() < 1e-6 && (stored.embedding[1] - 0.8).abs() < 1e-6);
    let vec_file = env.root().join("vector.json");
    write_file(&vec_file, b"[0,5]");
    assert!(env
        .ok(&[
            "ai",
            "set-vec",
            "--entity",
            &other,
            "--model",
            "ext",
            "--file",
            vec_file.to_str().unwrap()
        ])
        .contains(&format!("set-vec {other}: model=ext dim=2")));
    assert!(env
        .fail(&["ai", "set-vec", "--entity", &id, "--model", "ext", "--vec", "[]"])
        .contains("must not be empty"));
    assert!(env
        .fail(&["ai", "set-vec", "--entity", &id, "--model", "ext", "--vec", "[0,0]"])
        .contains("non-zero finite L2 norm"));

    let vs = env.ok(&["ai", "vec-search", "--vec", "[6,8]", "--limit", "5"]);
    assert!(
        vs.contains("limit: 5") && vs.contains("backend: exact-cosine"),
        "stdout: {vs}"
    );
    assert!(vs.find(&format!("{id}\t")).unwrap() < vs.find(&format!("{other}\t")).unwrap());
    assert!(env
        .ok(&["ai", "vec-search", "--vec", "[6,8]", "--limit", "0"])
        .contains("limit: 1"));
    assert!(env
        .fail(&["ai", "vec-search", "--vec", "[0,0]"])
        .contains("non-zero finite L2 norm"));
    assert!(env.ok(&["ai", "clear", &id]).contains("true"));
    assert!(env.db.get_ai_semantics(&id).unwrap().is_none());
    assert!(env.db.get_ai_embedding(&id).unwrap().is_none());

    for (args, needle) in [
        (vec!["serve"], "serve"),
        (vec!["ai", "embed"], "embed"),
        (
            vec!["--http-bind", "127.0.0.1:9999", "migrate"],
            "http-bind",
        ),
    ] {
        let err = env.fail(&args);
        assert!(err.contains(needle), "stderr for {args:?}: {err}");
    }
}

#[test]
fn cli_repo_safety_rejects_missing_or_unmigrated_store_without_writes() {
    let env = Env::new();
    let base = env.root().join("uninit");
    let data_root = base.join("data");
    let sqlite = data_root.join("snowstor.sqlite");

    // Case 1: neither data_root nor SQLite exists.
    for args in [vec!["gc"], vec!["materialize"]] {
        let mut cmd = snow_cmd();
        cmd.arg("--data-root")
            .arg(&data_root)
            .arg("--sqlite-path")
            .arg(&sqlite)
            .args(&args);
        let err = assert_failure(
            &cmd.output().unwrap(),
            &format!("snow {args:?} on missing store"),
        );
        assert!(
            err.contains("data_root") || err.contains("No such file"),
            "stderr: {err}"
        );
        assert!(
            !data_root.exists(),
            "failed command must not create data_root"
        );
        assert!(
            !sqlite.exists(),
            "failed command must not create an empty SQLite database"
        );
    }

    // Case 2: data_root with blobs/views exists, but SQLite is missing.
    let store = BlobStore::new(&data_root).unwrap();
    let hash = put_blob(&store, b"precious blob");
    let blob_path = store.blob_path(&hash);
    let view_file = data_root.join("views/main/keep.txt");
    write_file(&view_file, b"precious view");
    write_file(
        &data_root.join(".snowstor-store-id"),
        format!("{}\n", "a".repeat(32)).as_bytes(),
    );
    drop(store);
    assert!(!sqlite.exists());

    for args in [vec!["gc"], vec!["gc", "--dry-run"], vec!["materialize"]] {
        let mut cmd = snow_cmd();
        cmd.arg("--data-root")
            .arg(&data_root)
            .arg("--sqlite-path")
            .arg(&sqlite)
            .args(&args);
        let err = assert_failure(
            &cmd.output().unwrap(),
            &format!("snow {args:?} with missing sqlite"),
        );
        assert!(
            err.contains("database file not found") || err.contains("migrate"),
            "stderr: {err}"
        );
        assert!(!sqlite.exists(), "missing SQLite must never be created");
        assert!(blob_path.is_file(), "blob must be preserved");
        assert_eq!(fs::read(&blob_path).unwrap(), b"precious blob");
        assert_eq!(fs::read(&view_file).unwrap(), b"precious view");
    }

    // Case 3: SQLite file exists but was never migrated (no schema_migrations).
    let unmigrated = base.join("unmigrated.sqlite");
    write_file(&unmigrated, b"");
    let mut cmd = snow_cmd();
    cmd.arg("--data-root")
        .arg(&data_root)
        .arg("--sqlite-path")
        .arg(&unmigrated)
        .arg("gc");
    let err = assert_failure(&cmd.output().unwrap(), "snow gc with unmigrated sqlite");
    assert!(
        err.contains("migrate") || err.contains("schema_migrations"),
        "stderr: {err}"
    );
    assert!(blob_path.is_file());
    assert_eq!(fs::read(&view_file).unwrap(), b"precious view");
}

#[test]
fn cli_repo_safety_rejects_store_id_mismatch() {
    let env_a = Env::new();
    let env_b = Env::new();
    env_a.db.create_tree("main").unwrap();
    let (_, _, blob_a) = env_a.file_entity("main", "keep.txt", b"store a content", 0o644);
    env_a.ok(&["materialize", "--tree", "main"]);
    let view_a = env_a.view_path("main", "keep.txt");
    assert_eq!(fs::read(&view_a).unwrap(), b"store a content");

    for args in [vec!["gc"], vec!["materialize"]] {
        let mut cmd = snow_cmd();
        cmd.arg("--data-root")
            .arg(env_a.data_root())
            .arg("--sqlite-path")
            .arg(env_b.sqlite_path())
            .args(&args);
        let err = assert_failure(
            &cmd.output().unwrap(),
            &format!("snow {args:?} with mismatched store"),
        );
        assert!(err.contains("store identity mismatch"), "stderr: {err}");
        assert!(blob_a.is_file());
        assert_eq!(fs::read(&blob_a).unwrap(), b"store a content");
        assert_eq!(fs::read(&view_a).unwrap(), b"store a content");
    }

    // Ingest must refuse before touching configured source files.
    let src = env_a.source_dir("mismatch-src");
    let source_file = src.join("precious.txt");
    write_file(&source_file, b"precious source");
    set_mtime(&source_file, old_time(120));
    let cfg = env_a.root().join("mismatch.toml");
    let text = format!(
        "[paths]\ndata_root = \"{}\"\nsqlite_path = \"{}\"\n\n[[sources]]\nid = \"mis\"\nmode = \"dropzone\"\ntree = \"main\"\npath = \"{}\"\ncooldown_secs = 0\n",
        env_a.data_root().display(),
        env_b.sqlite_path().display(),
        src.display()
    );
    write_file(&cfg, text.as_bytes());
    let mut cmd = snow_cmd();
    cmd.arg("--config").arg(&cfg).arg("ingest");
    let out = cmd.output().unwrap();
    let err = assert_failure(&out, "snow ingest with mismatched store");
    assert!(err.contains("store identity mismatch"), "stderr: {err}");
    assert!(source_file.is_file());
    assert_eq!(fs::read(&source_file).unwrap(), b"precious source");
    assert!(blob_a.is_file());
    assert_eq!(fs::read(&view_a).unwrap(), b"store a content");
}

#[test]
fn cli_gc_dry_run_prune_orphans_reports_exact_and_makes_no_writes() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let (_, active_hash, active_blob) =
        env.file_entity("main", "active.txt", b"active content", 0o644);
    env.ok(&["materialize"]);
    let view_file = env.view_path("main", "active.txt");
    assert_eq!(fs::read(&view_file).unwrap(), b"active content");

    let orphan_payload = b"orphan exclusive payload";
    let orphan_hash = put_blob(&env.store, orphan_payload);
    env.db
        .ensure_blob(&orphan_hash, orphan_payload.len() as u64)
        .unwrap();
    let orphan_entity = env
        .db
        .create_entity(
            NewEntityInput::new(EntityKind::File, file_meta(0o644))
                .with_blob_hash(orphan_hash.clone()),
        )
        .unwrap();
    let shared_orphan = env
        .db
        .create_entity(
            NewEntityInput::new(EntityKind::File, file_meta(0o644))
                .with_blob_hash(active_hash.clone()),
        )
        .unwrap();
    sql_exec(
        env.sqlite_path(),
        &format!(
            "UPDATE entities SET updated_at = '2020-01-01T00:00:00Z' WHERE id IN ('{}', '{}');",
            orphan_entity.id, shared_orphan.id
        ),
    );
    let stray_payload = b"stray unreferenced blob";
    let stray_hash = put_blob(&env.store, stray_payload);
    let old = old_time(30 * 24 * 3600);
    let orphan_blob = env.store.blob_path(&orphan_hash);
    let stray_blob = env.store.blob_path(&stray_hash);
    set_mtime(&active_blob, old);
    set_mtime(&orphan_blob, old);
    set_mtime(&stray_blob, old);

    let view_before = ino_of(&view_file);
    let expected_bytes = orphan_payload.len() as u64 + stray_payload.len() as u64;
    let dry = env.ok(&["gc", "--dry-run", "--prune-orphans"]);
    assert!(dry.contains("gc dry_run=true"), "stdout: {dry}");
    assert!(dry.contains("blobs_scanned=3"), "stdout: {dry}");
    assert!(dry.contains("orphan_blobs=2"), "stdout: {dry}");
    assert!(dry.contains("blobs_deleted=0"), "stdout: {dry}");
    assert!(
        dry.contains(&format!("bytes_reclaimed={expected_bytes}")),
        "stdout: {dry}"
    );
    assert!(
        dry.contains("orphans: total=2 eligible=2 pruned=0"),
        "stdout: {dry}"
    );

    // dry-run must be read-only: no entities, blobs, views, or staging touched.
    assert!(env.db.get_entity(&orphan_entity.id).unwrap().is_some());
    assert!(env.db.get_entity(&shared_orphan.id).unwrap().is_some());
    assert!(env.db.get_blob(&orphan_hash).unwrap().is_some());
    assert!(active_blob.is_file());
    assert_eq!(fs::read(&active_blob).unwrap(), b"active content");
    assert_eq!(fs::read(&orphan_blob).unwrap(), orphan_payload);
    assert_eq!(fs::read(&stray_blob).unwrap(), stray_payload);
    assert_eq!(ino_of(&view_file), view_before);
    assert_eq!(fs::read(&view_file).unwrap(), b"active content");
    assert!(staging_empty(&env.store));

    let real = env.ok(&["gc", "--prune-orphans"]);
    assert!(real.contains("orphan_blobs=2"), "stdout: {real}");
    assert!(real.contains("blobs_deleted=2"), "stdout: {real}");
    assert!(
        real.contains("orphans: total=2 eligible=2 pruned=2"),
        "stdout: {real}"
    );
    assert!(!orphan_blob.exists());
    assert!(!stray_blob.exists());
    assert!(active_blob.is_file());
    assert!(env.db.get_entity(&orphan_entity.id).unwrap().is_none());
    assert!(env.db.get_entity(&shared_orphan.id).unwrap().is_none());
    assert!(env.db.get_blob(&orphan_hash).unwrap().is_none());
    assert_eq!(fs::read(&view_file).unwrap(), b"active content");
}

#[test]
fn cli_config_precedence_cli_env_toml_defaults_isolated() {
    let env = Env::new();
    let root = env.root();
    let write_toml = |name: &str, data_root: &Path, with_sqlite: bool| -> (PathBuf, PathBuf) {
        let cfg = root.join(name);
        let sqlite = data_root.join("custom.sqlite");
        let paths = if with_sqlite {
            format!(
                "[paths]\ndata_root = \"{}\"\nsqlite_path = \"{}\"\n",
                data_root.display(),
                sqlite.display()
            )
        } else {
            format!("[paths]\ndata_root = \"{}\"\n", data_root.display())
        };
        write_file(&cfg, paths.as_bytes());
        (cfg, sqlite)
    };
    let cli_root = root.join("cli-data");
    let env_root = root.join("env-data");
    let toml_root = root.join("toml-data");
    let other_root = root.join("other-data");
    let (toml_cfg, toml_sqlite) = write_toml("toml.toml", &toml_root, true);
    let (other_cfg, _other_sqlite) = write_toml("other.toml", &other_root, true);
    let env_cfg_root = root.join("env-cfg-data");
    let (env_cfg, _) = write_toml("env.toml", &env_cfg_root, false);

    // CLI flags override env vars, which override TOML config.
    let cli_sqlite = cli_root.join("cli.sqlite");
    let mut cmd = snow_cmd();
    cmd.current_dir(root)
        .arg("--config")
        .arg(&toml_cfg)
        .arg("--data-root")
        .arg(&cli_root)
        .arg("--sqlite-path")
        .arg(&cli_sqlite)
        .arg("migrate")
        .env("SNOWSTOR_CONFIG", &other_cfg)
        .env("SNOWSTOR_DATA_ROOT", &env_root)
        .env("SNOWSTOR_SQLITE_PATH", env_root.join("env.sqlite"));
    assert_success(&cmd.output().unwrap(), "config cli precedence");
    assert!(cli_sqlite.is_file());
    assert!(!env_root.exists() && !toml_root.exists() && !other_root.exists());

    // Explicit --config beats SNOWSTOR_CONFIG env var.
    let mut cmd = snow_cmd();
    cmd.current_dir(root)
        .arg("--config")
        .arg(&toml_cfg)
        .arg("migrate")
        .env("SNOWSTOR_CONFIG", &other_cfg);
    assert_success(&cmd.output().unwrap(), "config explicit over env config");
    assert!(toml_sqlite.is_file() && !other_root.exists());

    // SNOWSTOR_DATA_ROOT env var overrides TOML data_root.
    let mut cmd = snow_cmd();
    cmd.current_dir(root)
        .arg("migrate")
        .env("SNOWSTOR_CONFIG", &env_cfg)
        .env("SNOWSTOR_DATA_ROOT", &env_root);
    assert_success(&cmd.output().unwrap(), "env over config");
    assert!(env_root.join("snowstor.sqlite").is_file());
    assert!(!env_cfg_root.exists());

    // SNOWSTOR_SQLITE_PATH env var alone is honored.
    let env_sqlite = root.join("env.sqlite");
    let mut cmd = snow_cmd();
    cmd.current_dir(root)
        .arg("migrate")
        .env("SNOWSTOR_SQLITE_PATH", &env_sqlite);
    assert_success(&cmd.output().unwrap(), "env sqlite path");
    assert!(env_sqlite.is_file());

    // Built-in default paths apply when nothing is provided.
    let default_cwd = root.join("default-cwd");
    fs::create_dir_all(&default_cwd).unwrap();
    let mut cmd = snow_cmd();
    cmd.current_dir(&default_cwd).arg("migrate");
    assert_success(&cmd.output().unwrap(), "config default");
    assert!(default_cwd.join("snowstor-data/snowstor.sqlite").is_file());
}
