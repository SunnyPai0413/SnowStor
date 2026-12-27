mod common;

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use common::*;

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
    env.db.set_tree_entry("main", "empty", None).unwrap();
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

    env.db.set_tree_entry("main", "escape.txt", None).unwrap();
    let symlink_to_dir = env.ok(&["materialize", "--tree", "main"]);
    assert!(
        symlink_to_dir.contains("materialize dry_run=false linked=0 unchanged=8 unlinked=0 dirs_created=1 dirs_removed=0 symlinks_updated=0"),
        "stdout: {symlink_to_dir}"
    );
    assert!(env.view_path("main", "escape.txt").is_dir());
    assert_eq!(fs::read(&outside).unwrap(), b"outside sentinel");

    env.db
        .set_tree_entry("main", "empty", Some(&top_id))
        .unwrap();
    let dir_to_file = env.ok(&["materialize", "--tree", "main"]);
    assert!(
        dir_to_file.contains("materialize dry_run=false linked=1 unchanged=8 unlinked=0 dirs_created=0 dirs_removed=0 symlinks_updated=0"),
        "stdout: {dir_to_file}"
    );
    assert_eq!(ino_of(&env.view_path("main", "empty")), ino_of(&top_blob));
    env.db.set_tree_entry("main", "keep-empty", None).unwrap();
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
        cleanup.contains("materialize dry_run=false linked=0 unchanged=6 unlinked=2 dirs_created=0 dirs_removed=2 symlinks_updated=0"),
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
    env.db.remove_tree_entry("main", "docs").unwrap();
    let (_, _, readme_blob) = env.file_entity("main", "docs/readme.txt", b"readme content", 0o644);
    let docs_view = env.view_path("main", "docs");
    write_file(&docs_view, b"on-disk file content");
    let before = ino_of(&docs_view);
    let expected =
        "linked=1 unchanged=0 unlinked=0 dirs_created=1 dirs_removed=0 symlinks_updated=0";
    let dry = env.ok(&["materialize", "--tree", "main", "--dry-run"]);
    assert!(
        dry.contains(&format!("materialize dry_run=true {expected}")),
        "stdout: {dry}"
    );
    assert_eq!(ino_of(&docs_view), before);
    assert_eq!(fs::read(&docs_view).unwrap(), b"on-disk file content");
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
        .set_tree_entry("main", "docs/empty-sub", None)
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
fn materialize_rejects_traversal_and_symlinked_parents() {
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
    let err = env.fail(&["materialize", "--tree", "main"]);
    assert!(
        err.contains("symlink") || err.contains("fail-closed"),
        "stderr: {err}"
    );
    assert!(!outside.join("hello.txt").exists());
    assert_eq!(
        fs::read(outside.join("sentinel.txt")).unwrap(),
        b"untouched"
    );
    assert_eq!(fs::read_link(&parent_link).unwrap(), outside);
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
    assert!(env.ok(&["migrate"]).contains("schema_version: 1"));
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
    assert!(!src_file.exists());
    let id = env
        .db
        .get_tree_entry("main", "docs/hello.txt")
        .unwrap()
        .unwrap()
        .entity_id
        .unwrap();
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
    assert!(exp.contains("empty_directories=1"), "export: {exp}");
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
    assert!(env
        .fail(&[
            "export",
            "--tree",
            "main",
            "--virtual-path",
            "missing",
            "--dest",
            dest.to_str().unwrap()
        ])
        .contains("virtual path not found"));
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
    let stored = env.db.get_embedding(&id).unwrap().unwrap();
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
        .contains("non-zero L2 norm"));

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
        .contains("non-zero L2 norm"));
    assert!(env.ok(&["ai", "clear", &id]).contains("true"));
    assert!(env.db.get_ai_semantic(&id).unwrap().is_none());
    assert!(env.db.get_embedding(&id).unwrap().is_none());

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
