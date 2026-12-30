mod common;
use common::*;
use snowstor::{BlobHash, EntityKind, NewEntityInput};
use std::{collections::BTreeMap, fs};

fn export(e: &Env, after: Option<i64>) -> String {
    match after {
        Some(n) => e.ok(&["sync", "export", "--after-seq", &n.to_string()]),
        None => e.ok(&["sync", "export"]),
    }
}

fn seq(e: &Env) -> i64 {
    let conn = rusqlite::Connection::open(e.sqlite_path()).unwrap();
    conn.query_row(
        "SELECT COALESCE((SELECT CAST(value AS INTEGER) FROM store_meta WHERE key='sync_seq'),0)",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

fn prepare(from: &Env, to: &Env, snapshot: &str) -> Vec<String> {
    let bundle = to.root().join("bundle");
    let missing = to.root().join("missing");
    write_file(&bundle, snapshot.as_bytes());
    to.ok(&[
        "sync",
        "plan",
        "--bundle",
        bundle.to_str().unwrap(),
        "--out-missing",
        missing.to_str().unwrap(),
    ]);
    let files = fs::read_to_string(missing).unwrap();
    for rel in files.lines() {
        let source = from.store.blobs_root().join(rel);
        write_file(
            &to.root().join("incoming").join(rel),
            &fs::read(source).unwrap(),
        );
    }
    files.lines().map(String::from).collect()
}

fn apply(e: &Env) -> std::process::Output {
    e.cmd()
        .args(["sync", "apply", "--bundle"])
        .arg(e.root().join("bundle"))
        .arg("--incoming-dir")
        .arg(e.root().join("incoming"))
        .arg("--print-export-seq")
        .output()
        .unwrap()
}

fn pull(from: &Env, to: &Env, snapshot: &str) -> i64 {
    prepare(from, to, snapshot);
    assert_success(&apply(to), "sync apply")
        .trim()
        .parse()
        .unwrap()
}

fn full(from: &Env, to: &Env) -> i64 {
    pull(from, to, &export(from, None))
}

fn paths(e: &Env, tree: &str) -> BTreeMap<String, String> {
    e.db.list_tree_entries(tree, None)
        .unwrap()
        .into_iter()
        .map(|r| (r.virtual_path, r.entity.map(|e| e.id).unwrap_or_default()))
        .collect()
}

fn replace(e: &Env, id: &str, bytes: &[u8], year: u32) -> BlobHash {
    let hash = put_blob(&e.store, bytes);
    let meta = file_meta(0o600).replace("2026", &year.to_string());
    e.db.replace_entity_blob(id, &hash, bytes.len() as u64, Some(&meta))
        .unwrap();
    hash
}

fn versions(e: &Env, id: &str) -> Vec<BlobHash> {
    e.db.list_entity_versions(id)
        .unwrap()
        .into_iter()
        .map(|v| v.blob_hash)
        .collect()
}

fn stable(a: &Env, b: &Env) {
    full(a, b);
    full(b, a);
    let before = (seq(a), seq(b));
    full(b, a);
    full(a, b);
    assert_eq!((seq(a), seq(b)), before);
}

#[test]
fn incremental_dependencies_frozen_tree_filtered_export_and_empty_echo() {
    let (a, b) = (Env::new(), Env::new());
    let (id, first, _) = a.file_entity("incoming", "old", b"first", 0o644);
    let second = replace(&a, &id, b"second", 2026);
    a.db.create_tree("album").unwrap();
    sql_exec(a.sqlite_path(),"UPDATE trees SET sync_seq=0; UPDATE tree_entries SET sync_seq=0; UPDATE entities SET sync_seq=0;");
    let n = seq(&a);
    assert_eq!(export(&a, Some(n)).lines().count(), 2);
    a.db.mount_tree_entry("album", "new", Some(&id)).unwrap();
    let snap = export(&a, Some(n));
    assert!(!snap.contains("incoming"));
    assert_eq!(prepare(&a, &b, &snap).len(), 2);
    assert_success(&apply(&b), "apply");
    assert_eq!(versions(&b, &id), [first, second]);
    assert_eq!(fs::read(b.view_path("album", "new")).unwrap(), b"second");
    let n = full(&a, &b);
    let before = seq(&a);
    let duplicate = NewEntityInput::new(EntityKind::Group, file_meta(0o755)).with_id(&id);
    assert!(a.db.create_entity(duplicate).is_err());
    assert_eq!(seq(&a), before);
    replace(&a, &id, b"third", 2027);
    let delta = export(&a, Some(n));
    assert!(delta.contains("incoming") && delta.contains("album"));
    let single = a.ok(&[
        "sync",
        "export",
        "--after-seq",
        &n.to_string(),
        "--trees",
        "incoming",
    ]);
    assert!(!single.contains("album"));
    assert_eq!(prepare(&a, &b, &single).len(), 1);
    assert_success(&apply(&b), "partial");
    for (tree, path) in [("incoming", "old"), ("album", "new")] {
        assert_eq!(fs::read(b.view_path(tree, path)).unwrap(), b"third");
    }
    let n = seq(&a);
    a.db.patch_entity_meta(&id, None, Some(0o640), None, None, None)
        .unwrap();
    pull(&a, &b, &export(&a, Some(n)));
    assert_eq!(b.db.get_entity(&id).unwrap().unwrap().meta.mode, 0o640);
    stable(&a, &b);
    let n = seq(&a);
    assert_eq!(pull(&a, &b, &export(&a, Some(n))), n);
}

#[test]
fn same_path_uses_mtime_mount_time_then_id_and_respects_conflict_deletion() {
    for case in 0..3 {
        let (a, b) = (Env::new(), Env::new());
        let (left, _, _) = a.file_entity("main", "dir/a.tar.gz", b"left", 0o644);
        let (right, _, _) = b.file_entity("main", "dir/a.tar.gz", b"right", 0o644);
        for (e, year) in [(&a, 2024), (&b, if case == 2 { 2024 } else { 2025 })] {
            sql_exec(
                e.sqlite_path(),
                &format!("UPDATE tree_entries SET updated_at='{year}-01-01T00:00:00.000000000Z'"),
            );
        }
        if case == 0 {
            a.db.update_entity_meta(&left, &file_meta(0o644).replace("2026", "2027"))
                .unwrap();
        }
        let (winner, loser) = if case == 0 || (case == 2 && left > right) {
            (&left, &right)
        } else {
            (&right, &left)
        };
        let conflict = format!("dir/a.tar.conflict-{}.gz", &loser[..8]);
        let (sa, sb) = (export(&a, None), export(&b, None));
        pull(&a, &b, &sa);
        pull(&b, &a, &sb);
        stable(&a, &b);
        let entries = paths(&a, "main");
        assert_eq!(entries, paths(&b, "main"));
        assert_eq!(entries.len(), 2);
        assert_eq!(&entries["dir/a.tar.gz"], winner);
        assert_eq!(&entries[&conflict], loser);
        a.db.remove_tree_entry("main", &conflict).unwrap();
        full(&a, &b);
        pull(&a, &b, &sa);
        pull(&b, &a, &sb);
        stable(&a, &b);
        assert_eq!(paths(&b, "main").len(), 1);
    }
}

#[test]
fn fork_preserves_whole_losing_history_in_either_pull_order() {
    for reverse in [false, true] {
        let (a, b) = (Env::new(), Env::new());
        let (id, v1, _) = a.file_entity("main", "photo.jpg", b"v1", 0o644);
        full(&a, &b);
        let v2a = replace(&a, &id, b"v2a", 2024);
        let v3a = replace(&a, &id, b"v3a", 2025);
        let v2b = replace(&b, &id, b"v2b", 2027);
        let path = format!("photo.conflict-{}.jpg", &v2a.hex()[..8]);
        if reverse {
            full(&a, &b);
            full(&b, &a);
        } else {
            full(&b, &a);
            full(&a, &b);
        }
        stable(&a, &b);
        assert_eq!(paths(&a, "main"), paths(&b, "main"));
        for e in [&a, &b] {
            let entries = paths(e, "main");
            assert_eq!(entries.len(), 2);
            assert_eq!(entries["photo.jpg"], id);
            assert_eq!(versions(e, &id), [v1.clone(), v2b.clone()]);
            assert_eq!(
                versions(e, &entries[&path]),
                [v1.clone(), v2a.clone(), v3a.clone()]
            );
            assert_eq!(fs::read(e.view_path("main", &path)).unwrap(), b"v3a");
        }
    }
}

#[test]
fn directories_win_over_files_and_symlinks_with_or_without_group() {
    let (a, b) = (Env::new(), Env::new());
    let (id, _, _) = a.file_entity("main", ".dot", b"file", 0o644);
    let link = a.symlink_entity("main", "target", "../outside");
    let group = b.group_entity("main", "target");
    b.file_entity("main", ".dot/x/y/z", b"child", 0o644);
    b.file_entity("main", "target/sub", b"other", 0o644);
    a.ok(&["materialize"]);
    b.ok(&["materialize"]);
    let (sa, sb) = (export(&a, None), export(&b, None));
    pull(&a, &b, &sa);
    pull(&b, &a, &sb);
    stable(&a, &b);
    let entries = paths(&a, "main");
    assert_eq!(entries, paths(&b, "main"));
    assert_eq!(entries["target"], group);
    assert_eq!(entries[&format!(".dot.conflict-{}", &id[..8])], id);
    assert_eq!(entries[&format!("target.conflict-{}", &link[..8])], link);
    assert_eq!(entries.len(), 5);
    assert_eq!(
        fs::read(a.view_path("main", ".dot/x/y/z")).unwrap(),
        b"child"
    );
}

#[test]
fn permanent_tombstones_use_mount_time_and_survive_gc_and_tree_deletion() {
    let (a, b) = (Env::new(), Env::new());
    let (id, _, _) = a.file_entity("main", "p", b"v1", 0o644);
    a.db.create_tree("other").unwrap();
    a.db.mount_tree_entry("other", "q", Some(&id)).unwrap();
    let n = full(&a, &b);
    a.db.remove_tree_entry("main", "p").unwrap();
    replace(&b, &id, b"v2", 2028);
    let stale = export(&b, None);
    pull(&a, &b, &export(&a, Some(n)));
    pull(&b, &a, &stale);
    stable(&a, &b);
    assert!(paths(&a, "main").is_empty() && paths(&b, "main").is_empty());
    assert_eq!(fs::read(a.view_path("other", "q")).unwrap(), b"v2");
    a.db.mount_tree_entry("main", "p", Some(&id)).unwrap();
    a.db.update_entity_meta(&id, &file_meta(0o644).replace("2026", "1990"))
        .unwrap();
    full(&a, &b);
    assert_eq!(paths(&b, "main")["p"], id);
    a.db.remove_tree_entry("main", "p").unwrap();
    let ts = b.db.list_tree_entries("main", None).unwrap()[0].updated_at;
    sql_exec(
        a.sqlite_path(),
        &format!(
            "UPDATE recyclebin SET deleted_at='{}'",
            ts.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
        ),
    );
    a.db.delete_tree("other").unwrap();
    a.ok(&["gc", "--prune-orphans", "--orphan-grace-secs", "0"]);
    full(&a, &b);
    assert!(paths(&b, "main").is_empty() && paths(&b, "other").is_empty());
    assert_eq!(
        export(&a, None).matches("\"type\":\"recyclebin\"").count(),
        2
    );
}

#[test]
fn damaged_missing_or_aliased_staging_never_publishes_and_retry_repairs_views() {
    let (a, b) = (Env::new(), Env::new());
    let (_, hash, _) = a.file_entity("main", "file", b"clean", 0o644);
    let snapshot = export(&a, None);
    let staged = b.root().join("incoming").join(hash.blob_rel_path());
    let target = b.store.blob_path(&hash);
    let view = b.view_path("main", "file");
    assert_eq!(
        prepare(&a, &b, &snapshot),
        [hash.blob_rel_path().to_str().unwrap()]
    );
    for bad in [b"bad!!".as_slice(), b"bad"] {
        write_file(&staged, bad);
        assert!(assert_failure(&apply(&b), "bad incoming").contains("mismatch"));
        assert!(!staged.exists() && !target.exists());
        assert_eq!(seq(&b), 0);
    }
    let outside = b.root().join("outside");
    write_file(&outside, b"clean");
    let orig = mode(&outside);
    for symlink in [true, false] {
        if symlink {
            std::os::unix::fs::symlink(&outside, &staged).unwrap();
        } else {
            fs::hard_link(&outside, &staged).unwrap();
        }
        assert_failure(&apply(&b), "unsafe incoming");
        assert_eq!(mode(&outside), orig);
        fs::remove_file(&staged).unwrap();
    }
    assert!(!target.exists() && b.db.get_blob(&hash).unwrap().is_none());
    write_file(&staged, b"clean");
    set_mtime(&staged, old_time(10000));
    write_file(&view, b"unmanaged");
    let failure = apply(&b);
    assert!(assert_failure(&failure, "unmanaged").contains("materialize failed"));
    assert!(failure.stdout.is_empty());
    assert_eq!(mode(&target), 0o444);
    assert!(target.metadata().unwrap().modified().unwrap() > old_time(60));
    assert!(b.db.get_blob(&hash).unwrap().is_some());
    let n = seq(&b);
    fs::remove_file(&view).unwrap();
    assert!(prepare(&a, &b, &snapshot).is_empty());
    assert_success(&apply(&b), "retry");
    assert_eq!(seq(&b), n);
    assert_eq!(ino_of(&view), ino_of(&target));
    fs::remove_file(&target).unwrap();
    assert_eq!(prepare(&a, &b, &snapshot).len(), 1);
    // Losing the blob name leaves a single-link file. The projector must not
    // overwrite that potentially unmanaged file, even after repairing the blob.
    assert!(assert_failure(&apply(&b), "single link").contains("unmanaged"));
    assert_eq!(fs::read(&target).unwrap(), b"clean");
    fs::rename(&view, b.root().join("saved")).unwrap();
    assert_success(&apply(&b), "retry repaired blob");
    assert_eq!(ino_of(&view), ino_of(&target));
}

#[test]
fn collision_rolls_back_all_metadata_and_keeps_verified_blobs() {
    let (a, b) = (Env::new(), Env::new());
    let (id, hash, _) = a.file_entity("main", "x.ext", b"lose", 0o644);
    let (other, _, _) = b.file_entity("main", "x.ext", b"win", 0o644);
    b.db.update_entity_meta(&other, &file_meta(0o644).replace("2026", "2027"))
        .unwrap();
    let target = format!("x.conflict-{}.ext", &id[..8]);
    b.group_entity("main", &target);
    let before = paths(&b, "main");
    let n = seq(&b);
    prepare(&a, &b, &export(&a, None));
    let err = assert_failure(&apply(&b), "collision");
    assert!(err.contains(&target) && err.contains(&id));
    assert_eq!(seq(&b), n);
    assert_eq!(paths(&b, "main"), before);
    assert!(b.db.get_entity(&id).unwrap().is_none());
    assert!(b.db.get_blob(&hash).unwrap().is_none());
    assert!(b.store.blob_path(&hash).exists());
    let c = Env::new();
    c.db.create_entity(NewEntityInput::new(EntityKind::Group, file_meta(0o755)).with_id(&id))
        .unwrap();
    prepare(&a, &c, &export(&a, None));
    assert!(assert_failure(&apply(&c), "kind collision").contains("kind collision"));
    assert!(c.db.list_trees().unwrap().is_empty());
}

#[test]
fn rejects_self_truncation_invalid_sets_and_schema_before_publish() {
    let (a, b) = (Env::new(), Env::new());
    a.file_entity("main", "a", b"one", 0o644);
    let snapshot = export(&a, None);
    let check = |e: &Env, s: &str| {
        let bundle = e.root().join("bundle");
        write_file(&bundle, s.as_bytes());
        e.fail(&[
            "sync",
            "plan",
            "--bundle",
            bundle.to_str().unwrap(),
            "--out-missing",
            e.root().join("missing").to_str().unwrap(),
        ]);
        assert_failure(&apply(e), "bad bundle")
    };
    assert!(check(&a, &snapshot).contains("store_id"));
    let empty = export(&a, Some(seq(&a)));
    assert!(check(&a, &empty).contains("store_id"));
    assert!(check(&b, &snapshot[..snapshot.rfind('{').unwrap()]).contains("footer"));
    check(
        &b,
        &snapshot.replace("\"schema_version\":3", "\"schema_version\":2"),
    );
    check(
        &b,
        &snapshot.replace("\"virtual_path\":\"a\"", "\"virtual_path\":\"../a\""),
    );
    check(&b, &snapshot.replace("\"records\":", "\"records\":99"));
    check(&b, &format!("{snapshot}{empty}"));
    assert_eq!(seq(&b), 0);
}

#[test]
fn mirror_is_local_clues_append_only_and_ingest_does_not_remount() {
    let (a, b) = (Env::new(), Env::new());
    let src = a.source_dir("src");
    a.db.create_tree("main").unwrap();
    let mirror = mirror("photos", "main", &src, 0);
    let input = src.join("x");
    write_file(&input, b"old");
    snowstor::ingest_source(&a.db, &a.store, &mirror).unwrap();
    let first = a.db.list_tree_entries("main", None).unwrap().remove(0);
    let id = first.entity.unwrap().id;
    let n = full(&a, &b);
    write_file(&input, b"new version");
    snowstor::ingest_source(&a.db, &a.store, &mirror).unwrap();
    let updated = a.db.list_tree_entries("main", None).unwrap().remove(0);
    assert_eq!(updated.updated_at, first.updated_at);
    let delta = export(&a, Some(n));
    pull(&a, &b, &delta);
    assert!(b.db.get_mirror_state("photos", "x").unwrap().is_none());
    assert!(a.db.get_mirror_state("photos", "x").unwrap().is_some());
    let clues = a.db.list_ingest_clues(&id).unwrap();
    assert!(!clues.is_empty());
    assert_eq!(b.db.list_ingest_clues(&id).unwrap(), clues);
    assert_eq!(versions(&b, &id).len(), 2);
    stable(&a, &b);
}

#[test]
fn plan_protects_the_store_and_apply_can_defer_projection() {
    let (a, b) = (Env::new(), Env::new());
    let (_, hash, _) = a.file_entity("main", "x", b"abc", 0o644);
    let snap = export(&a, None);
    let bundle = b.root().join("bundle");
    prepare(&a, &b, &snap);
    let staged = b.source_dir("incoming");
    let marker = b.data_root().join(snowstor::STORE_ID_FILE);
    for dest in [b.sqlite_path(), &marker, &bundle] {
        b.fail(&[
            "sync",
            "plan",
            "--bundle",
            bundle.to_str().unwrap(),
            "--out-missing",
            dest.to_str().unwrap(),
        ]);
    }
    b.ok(&[
        "sync",
        "apply",
        "--bundle",
        bundle.to_str().unwrap(),
        "--incoming-dir",
        staged.to_str().unwrap(),
        "--no-materialize",
    ]);
    assert!(!b.view_path("main", "x").exists());
    assert_eq!(b.db.get_blob(&hash).unwrap().unwrap().size, 3);
    assert_success(&apply(&b), "restore view");
    assert_eq!(fs::read(b.view_path("main", "x")).unwrap(), b"abc");
    write_file(&bundle, snap.replace("\"size\":3", "\"size\":4").as_bytes());
    let err = b.fail(&[
        "sync",
        "plan",
        "--bundle",
        bundle.to_str().unwrap(),
        "--out-missing",
        b.root().join("missing").to_str().unwrap(),
    ]);
    assert!(err.contains("size mismatch"));
    assert!(assert_failure(&apply(&b), "size mismatch").contains("size mismatch"));
}

#[test]
fn explicit_group_beats_empty_directory_and_later_group_wins() {
    let (a, b) = (Env::new(), Env::new());
    a.db.create_tree("main").unwrap();
    a.db.mount_tree_entry("main", "empty", None).unwrap();
    let group = b.group_entity("main", "empty");
    let older = b.group_entity("main", "both");
    let newer = a.group_entity("main", "both");
    a.db.update_entity_meta(&newer, &file_meta(0o700).replace("2026", "2027"))
        .unwrap();
    stable(&a, &b);
    assert_eq!(paths(&a, "main"), paths(&b, "main"));
    assert_eq!(paths(&a, "main")["empty"], group);
    assert_eq!(paths(&a, "main")["both"], newer);
    assert!(b.db.get_entity(&older).unwrap().is_some());
    assert!(b.view_path("main", "empty").is_dir());
}
