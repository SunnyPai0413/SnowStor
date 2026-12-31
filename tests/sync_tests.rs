mod common;
use common::*;
use snowstor::{BlobHash, EntityKind, NewEntityInput};
use std::{collections::BTreeMap, fs};

fn export(e: &Env, after: Option<i64>) -> String {
    match after {
        Some(n) => e.ok(&[
            "sync",
            "export",
            "--after-store-id",
            &e.db.get_store_id().unwrap().unwrap(),
            "--after-seq",
            &n.to_string(),
        ]),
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
        .arg("--print-cursor")
        .output()
        .unwrap()
}

fn pull(from: &Env, to: &Env, snapshot: &str) -> i64 {
    prepare(from, to, snapshot);
    let cursor = assert_success(&apply(to), "sync apply");
    let (store, seq) = cursor.trim().split_once(' ').unwrap();
    assert_eq!(store, from.db.get_store_id().unwrap().unwrap());
    seq.parse().unwrap()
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
fn incremental_dependencies_shared_entities_and_empty_echo() {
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
    assert_eq!(prepare(&a, &b, &delta).len(), 1);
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
fn same_path_ignores_shared_mtime_uses_mount_time_then_id_and_respects_conflict_deletion() {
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
            a.db.create_tree("other").unwrap();
            a.db.mount_tree_entry("other", "shared", Some(&left))
                .unwrap();
            let shared = paths(&a, "other")["shared"].clone();
            a.db.update_entity_meta(&shared, &file_meta(0o644).replace("2026", "2027"))
                .unwrap();
        }
        let (winner, loser) = if case == 2 && left > right {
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
        sql_exec(
            b.sqlite_path(),
            "UPDATE entity_versions SET created_at='2001-01-01T00:00:00.000000000Z'",
        );
        let v2a = replace(&a, &id, b"v2a", 2024);
        let v3a = replace(&a, &id, b"v3a", 2025);
        let v2b = replace(&b, &id, b"v2b", 2027);
        let path = format!("photo.conflict-{}.jpg", &v2a.hex()[..8]);
        let stale = export(&a, None);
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
            for owner in [&id, &entries[&path]] {
                assert_eq!(
                    e.db.list_entity_versions(owner).unwrap()[0]
                        .created_at
                        .to_rfc3339(),
                    "2001-01-01T00:00:00+00:00"
                );
            }
            assert_eq!(fs::read(e.view_path("main", &path)).unwrap(), b"v3a");
        }
        let n = seq(&b);
        pull(&a, &b, &stale);
        assert_eq!(n, seq(&b));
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
    assert!(paths(&b, "main").is_empty() && b.db.get_tree_by_name("other").unwrap().is_none());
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
fn collision_preserves_both_and_continues_batch() {
    let (a, b) = (Env::new(), Env::new());
    let (id, hash, _) = a.file_entity("main", "x.ext", b"lose", 0o644);
    let (other, _, _) = b.file_entity("main", "x.ext", b"win", 0o644);
    b.db.update_entity_meta(&other, &file_meta(0o644).replace("2026", "2027"))
        .unwrap();
    let target = format!("x.conflict-{}.ext", &id[..8]);
    b.group_entity("main", &target);
    a.file_entity("main", "unrelated", b"other", 0o644);
    prepare(&a, &b, &export(&a, None));
    let result = apply(&b);
    assert_success(&result, "collision");
    assert!(stderr_of(&result).contains("occupied"));
    assert!(b.view_path("main", &target).is_dir());
    assert!(b.view_path("main", "unrelated").is_file());
    assert!(paths(&b, "main").values().any(|i| i == &id));
    assert!(b.db.get_blob(&hash).unwrap().is_some());
    stable(&a, &b);
    assert_eq!(paths(&a, "main"), paths(&b, "main"));
    let c = Env::new();
    c.db.create_entity(NewEntityInput::new(EntityKind::Group, file_meta(0o755)).with_id(&id))
        .unwrap();
    prepare(&a, &c, &export(&a, None));
    let result = apply(&c);
    assert_success(&result, "kind collision");
    assert!(stderr_of(&result).contains("entity collision"));
    assert_eq!(
        c.db.get_entity(&id).unwrap().unwrap().kind,
        EntityKind::File
    );
    stable(&a, &c);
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
        &snapshot.replace("\"schema_version\":4", "\"schema_version\":2"),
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
fn plan_protects_the_store_and_apply_always_projects() {
    let (a, b) = (Env::new(), Env::new());
    let (_, hash, _) = a.file_entity("main", "x", b"abc", 0o644);
    let snap = export(&a, None);
    let bundle = b.root().join("bundle");
    prepare(&a, &b, &snap);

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
    assert_success(&apply(&b), "project");
    assert!(b.view_path("main", "x").is_file());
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

fn supplements(e: &Env, id: &str) -> String {
    rusqlite::Connection::open(e.sqlite_path()).unwrap().query_row(
        "SELECT coalesce(group_concat(data_json),'') FROM entity_supplements WHERE entity_id=?1",[id],|r|r.get(0)).unwrap()
}

fn annotate(e: &Env, id: &str, text: &str, v: &[f32]) {
    e.db.upsert_ai_semantics(snowstor::AiSemanticInput {
        entity_id: id.into(),
        description: Some(text.into()),
        tags_json: Some(format!("[\"{text}\"]")),
        status: snowstor::AiSemanticStatus::Done,
        model: Some(format!("model-{text}")),
    })
    .unwrap();
    e.db.set_ai_embedding(id, &format!("vec-{text}"), v)
        .unwrap();
}

#[test]
fn unmounted_entities_standalone_blobs_ai_relations_and_explicit_deletes() {
    let (a, b) = (Env::new(), Env::new());
    let n = full(&a, &b);
    let hash = put_blob(&a.store, b"original");
    a.db.ensure_blob(&hash, 8).unwrap();
    let id =
        a.db.create_entity(
            NewEntityInput::new(EntityKind::File, file_meta(0o644)).with_blob_hash(hash.clone()),
        )
        .unwrap()
        .id;
    let loose = put_blob(&a.store, b"loose");
    a.db.ensure_blob(&loose, 5).unwrap();
    let parent =
        a.db.create_entity(NewEntityInput::new(EntityKind::Group, file_meta(0o755)))
            .unwrap()
            .id;
    a.db.create_tree("empty").unwrap();
    let n = pull(&a, &b, &export(&a, Some(n)));
    assert!(b.view_path("empty", "").is_dir());
    assert_eq!(versions(&b, &id), [hash]);
    assert_eq!(fs::read(b.store.blob_path(&loose)).unwrap(), b"loose");
    a.db.add_relation(&parent, &id, "first").unwrap();
    annotate(&a, &id, "original", &[1., 2., 3.]);
    let n = pull(&a, &b, &export(&a, Some(n)));
    assert_eq!(
        b.db.list_relations(&id).unwrap(),
        a.db.list_relations(&id).unwrap()
    );
    assert_eq!(
        a.db.get_ai_semantics(&id).unwrap(),
        b.db.get_ai_semantics(&id).unwrap()
    );
    assert_eq!(
        a.db.get_ai_embedding(&id).unwrap(),
        b.db.get_ai_embedding(&id).unwrap()
    );
    assert_eq!(
        b.db.search_semantics("original", None)
            .unwrap()
            .results
            .len(),
        1
    );
    a.db.add_relation(&parent, &id, "second").unwrap();
    a.db.patch_ai_semantics(
        &id,
        Some("revised".into()),
        None,
        Some(snowstor::AiSemanticStatus::Ignored),
        None,
    )
    .unwrap();
    a.db.set_ai_embedding(&id, "new", &[1., 0.]).unwrap();
    let stale = export(&a, None);
    let n = pull(&a, &b, &export(&a, Some(n)));
    assert_eq!(b.db.list_relations(&id).unwrap()[0].rel_name, "second");
    assert_eq!(
        b.db.get_ai_semantics(&id).unwrap(),
        a.db.get_ai_semantics(&id).unwrap()
    );
    assert_eq!(
        b.db.get_ai_embedding(&id).unwrap(),
        a.db.get_ai_embedding(&id).unwrap()
    );
    a.db.clear_ai_semantics(&id).unwrap();
    a.db.remove_relation(&parent, &id).unwrap();
    a.db.delete_tree("empty").unwrap();
    let deletion = export(&a, Some(n));
    pull(&a, &b, &deletion);
    pull(&a, &b, &stale);
    stable(&a, &b);
    for e in [&a, &b] {
        assert!(e.db.get_tree_by_name("empty").unwrap().is_none());
        assert!(!e.view_path("empty", "").exists());
        assert!(e.db.list_relations(&parent).unwrap().is_empty());
        assert!(e.db.get_ai_semantics(&id).unwrap().is_none());
        assert!(e.db.get_ai_embedding(&id).unwrap().is_none());
        assert!(e
            .db
            .search_semantics("revised", None)
            .unwrap()
            .results
            .is_empty());
    }
    a.db.create_tree("empty").unwrap();
    a.db.add_relation(&parent, &id, "new").unwrap();
    annotate(&a, &id, "again", &[4., 1.]);
    full(&a, &b);
    pull(&a, &b, &deletion);
    assert!(b.view_path("empty", "").is_dir());
    assert_eq!(b.db.list_relations(&id).unwrap()[0].rel_name, "new");
    assert_eq!(
        b.db.get_ai_semantics(&id)
            .unwrap()
            .unwrap()
            .description
            .as_deref(),
        Some("again")
    );
}

#[test]
fn equal_hash_prefix_uses_earliest_time_and_propagates_incrementally() {
    let (a, b, c) = (Env::new(), Env::new(), Env::new());
    let (id, _, _) = a.file_entity("main", "x", b"one", 0o644);
    full(&a, &b);
    replace(&a, &id, b"same", 2027);
    replace(&b, &id, b"same", 2027);
    sql_exec(
        b.sqlite_path(),
        "UPDATE entity_versions SET created_at='2000-01-01T00:00:00.000000000Z' WHERE version=2",
    );
    replace(&a, &id, b"later", 2028);
    let n = full(&a, &c);
    full(&b, &a);
    assert!(seq(&a) > n);
    pull(&a, &c, &export(&a, Some(n)));
    for e in [&a, &c] {
        let history = e.db.list_entity_versions(&id).unwrap();
        assert_eq!(history.len(), 3);
        assert_eq!(history[1].created_at.timestamp(), 946684800);
    }
    let n = seq(&a);
    full(&b, &a);
    assert_eq!(seq(&a), n);
    stable(&a, &b);
}

#[test]
fn delete_vs_edit_preserves_modified_version_after_gc_even_when_edit_came_first() {
    for edit_first in [false, true] {
        let (a, b) = (Env::new(), Env::new());
        let (id, _, _) = a.file_entity("main", "old", b"1", 0o644);
        let n = full(&a, &b);
        let m = seq(&b);
        if edit_first {
            replace(&b, &id, b"edit", 2023);
        }
        a.db.remove_tree_entry("main", "old").unwrap();
        if !edit_first {
            replace(&b, &id, b"edit", 2023);
        }
        a.file_entity("main", "keep", b"keep", 0o644);
        let delta = export(&a, Some(n));
        if edit_first {
            pull(&b, &a, &export(&b, Some(m)));
        }
        prepare(&a, &b, &delta);
        let result = apply(&b);
        assert_success(&result, "delete vs edit");
        assert!(stderr_of(&result).contains("delete vs edit"));
        pull(&b, &a, &export(&b, Some(m)));
        stable(&a, &b);
        for e in [&a, &b] {
            e.ok(&["gc", "--prune-orphans", "--orphan-grace-secs", "0"]);
            assert!(!paths(e, "main").contains_key("old"));
            assert_eq!(fs::read(e.view_path("main", "keep")).unwrap(), b"keep");
            assert_eq!(versions(e, &id), [hash_of(b"1"), hash_of(b"edit")]);
            assert_eq!(
                fs::read(e.store.blob_path(&hash_of(b"edit"))).unwrap(),
                b"edit"
            );
        }
    }
}

#[test]
fn real_ingest_fork_moves_exclusive_clues_and_preserves_annotations() {
    for reverse in [false, true] {
        let (a, b) = (Env::new(), Env::new());
        let (id, _, _) = a.file_entity("main", "x", b"common", 0o644);
        full(&a, &b);
        for (e, host, content) in [(&a, "host-a", b"aaa"), (&b, "host-b", b"bbb")] {
            let dir = e.source_dir(host);
            write_file(&dir.join("x"), content);
            let mut source = mirror(host, "main", &dir, 0);
            source.source_host = host.into();
            snowstor::ingest_source(&e.db, &e.store, &source).unwrap();
            annotate(e, &id, host, &[1., 2.]);
        }
        let group =
            a.db.create_entity(NewEntityInput::new(EntityKind::Group, file_meta(0o755)))
                .unwrap();
        a.db.add_relation(&group.id, &id, "from-host-a").unwrap();
        a.db.update_entity_meta(&id, &file_meta(0o600).replace("2026", "2000"))
            .unwrap();
        b.db.update_entity_meta(&id, &file_meta(0o600).replace("2026", "2040"))
            .unwrap();
        if reverse {
            full(&a, &b);
        } else {
            full(&b, &a);
        }
        stable(&a, &b);
        for e in [&a, &b] {
            let path = format!("x.conflict-{}", &hash_of(b"aaa").hex()[..8]);
            let cid = paths(e, "main")[&path].clone();
            for (owner, host) in [(&cid, "host-a"), (&id, "host-b")] {
                let clues = e.db.list_ingest_clues(owner).unwrap();
                assert_eq!(clues.len(), 1);
                assert_eq!(clues[0].source_host, host);
                assert_eq!(clues[0].version, Some(2));
            }
            let raw = supplements(e, &cid);
            assert!(raw.contains("model-host-a"));
            assert!(raw.contains("from-host-a"));
            assert_eq!(e.db.list_relations(&id).unwrap()[0].parent_id, group.id);
        }
    }
}

#[test]
fn concurrent_ai_and_cycle_keep_both_payloads_and_do_not_block_files() {
    let (a, b) = (Env::new(), Env::new());
    let (id, _, _) = a.file_entity("main", "a", b"a", 0o644);
    let (other, _, _) = a.file_entity("main", "b", b"b", 0o644);
    full(&a, &b);
    a.db.add_relation(&id, &other, "left").unwrap();
    b.db.add_relation(&other, &id, "right").unwrap();
    annotate(&a, &id, "left", &[1., 0.]);
    annotate(&b, &id, "right", &[0., 1.]);
    a.file_entity("main", "other", b"extra", 0o644);
    let (sa, sb) = (export(&a, None), export(&b, None));
    pull(&a, &b, &sa);
    pull(&b, &a, &sb);
    stable(&a, &b);
    for e in [&a, &b] {
        assert!(e.view_path("main", "other").is_file());
        assert_eq!(e.db.list_relations(&id).unwrap().len(), 1);
        let conn = rusqlite::Connection::open(e.sqlite_path()).unwrap();
        assert_eq!(
            conn.query_row("SELECT count(*) FROM entity_relations", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            2
        );
        assert_eq!(
            e.db.list_relations(&id).unwrap(),
            a.db.list_relations(&id).unwrap()
        );
        assert_eq!(
            e.db.get_ai_semantics(&id)
                .unwrap()
                .unwrap()
                .description
                .as_deref(),
            Some("right")
        );
        let retained = supplements(e, &id);
        assert!(retained.contains("left") && retained.contains("vec-left"));
    }
    // Removing the selected edge must reactivate the formerly cyclic one on both nodes.
    let active = a.db.list_relations(&id).unwrap().pop().unwrap();
    a.db.remove_relation(&active.parent_id, &active.child_id)
        .unwrap();
    stable(&a, &b);
    for e in [&a, &b] {
        let edges = e.db.list_relations(&id).unwrap();
        assert_eq!(edges.len(), 1);
        assert_eq!(edges[0].parent_id, active.child_id);
    }
}

#[test]
fn store_identity_and_regression_fall_back_to_full_and_sql_failure_is_retryable() {
    let (a, b) = (Env::new(), Env::new());
    a.file_entity("main", "x", b"one", 0o644);
    let n = seq(&a);
    let snap = export(&a, None);
    assert_eq!(export(&a, Some(n + 1)), snap);
    let foreign = b.db.get_store_id().unwrap().unwrap();
    assert_eq!(
        a.ok(&[
            "sync",
            "export",
            "--after-store-id",
            &foreign,
            "--after-seq",
            &n.to_string()
        ]),
        snap
    );
    assert_eq!(export(&a, Some(n)).lines().count(), 2);
    prepare(&a, &b, &snap);
    sql_exec(b.sqlite_path(),"CREATE TRIGGER fail_insert BEFORE INSERT ON tree_entries BEGIN SELECT RAISE(ABORT,'injected write failure'); END;");
    let result = apply(&b);
    assert!(assert_failure(&result, "storage failure").contains("injected write failure"));
    assert!(result.stdout.is_empty());
    assert_eq!(seq(&b), 0);
    sql_exec(b.sqlite_path(), "DROP TRIGGER fail_insert;");
    assert_success(&apply(&b), "retry");
    assert_eq!(fs::read(b.view_path("main", "x")).unwrap(), b"one");
}

#[test]
fn clear_and_unlink_preserve_unseen_payload_even_at_same_timestamp() {
    let (a, b) = (Env::new(), Env::new());
    let (parent, _, _) = a.file_entity("main", "a", b"a", 0o644);
    let (id, _, _) = a.file_entity("main", "b", b"b", 0o644);
    a.db.add_relation(&parent, &id, "original").unwrap();
    annotate(&a, &id, "old", &[1., 0.]);
    let same_time = "UPDATE entity_relations SET updated_at='2020-01-01T00:00:00.000000000Z';
        UPDATE ai_semantics SET updated_at='2020-01-01T00:00:00.000000000Z';
        UPDATE ai_semantics_embeddings SET updated_at='2020-01-01T00:00:00.000000000Z'";
    sql_exec(a.sqlite_path(), same_time);
    let n = full(&a, &b);
    let m = seq(&b);
    b.db.add_relation(&parent, &id, "unseen-edge").unwrap();
    annotate(&b, &id, "unseen-description", &[0., 1.]);
    sql_exec(b.sqlite_path(), same_time);
    a.db.clear_ai_semantics(&id).unwrap();
    a.db.remove_relation(&parent, &id).unwrap();
    let (deletes, edits) = (export(&a, Some(n)), export(&b, Some(m)));
    pull(&a, &b, &deletes);
    pull(&b, &a, &edits);
    stable(&a, &b);
    for e in [&a, &b] {
        assert!(e.db.list_relations(&parent).unwrap().is_empty());
        assert!(e.db.get_ai_semantics(&id).unwrap().is_none());
        assert!(e.db.get_ai_embedding(&id).unwrap().is_none());
        assert!(supplements(e, &parent).contains("unseen-edge"));
        let saved = supplements(e, &id);
        assert!(saved.contains("unseen-description") && saved.contains("vec-unseen-description"));
    }
}

#[test]
fn tree_deletion_keeps_concurrent_mounts_and_gc_is_local() {
    let (a, b) = (Env::new(), Env::new());
    let (old, _, _) = a.file_entity("main", "old", b"old", 0o644);
    let n = full(&a, &b);
    let m = seq(&b);
    a.db.delete_tree("main").unwrap();
    b.file_entity("main", "new", b"new", 0o644);
    b.db.mount_tree_entry("main", "empty", None).unwrap();
    let (deletes, edits) = (export(&a, Some(n)), export(&b, Some(m)));
    pull(&a, &b, &deletes);
    pull(&b, &a, &edits);
    stable(&a, &b);
    for e in [&a, &b] {
        assert_eq!(paths(e, "main").len(), 2);
        assert!(e.view_path("main", "empty").is_dir());
        assert_eq!(fs::read(e.view_path("main", "new")).unwrap(), b"new");
    }
    let n = seq(&a);
    a.ok(&["gc", "--prune-orphans", "--orphan-grace-secs", "0"]);
    assert!(a.db.get_entity(&old).unwrap().is_none());
    assert_eq!(seq(&a), n);
    full(&a, &b);
    assert!(b.db.get_entity(&old).unwrap().is_some());
}

#[test]
fn conflict_path_too_long_retains_traceable_entity_through_gc() {
    let (a, b) = (Env::new(), Env::new());
    let path = "z".repeat(255);
    let (loser, hash, _) = a.file_entity("main", &path, b"loser", 0o644);
    let (winner, _, _) = b.file_entity("main", &path, b"winner", 0o644);
    a.file_entity("main", "other", b"other", 0o644);
    stable(&a, &b);
    for e in [&a, &b] {
        assert_eq!(paths(e, "main")[&path], winner);
        assert!(e.view_path("main", "other").is_file());
        assert!(supplements(e, &loser).contains(&path));
        e.ok(&["gc", "--prune-orphans", "--orphan-grace-secs", "0"]);
        assert_eq!(versions(e, &loser), std::slice::from_ref(&hash));
        assert_eq!(fs::read(e.store.blob_path(&hash)).unwrap(), b"loser");
    }
}

#[test]
fn failed_wal_write_reports_no_cursor_and_can_replay_published_blob() {
    use std::os::unix::process::CommandExt;
    let (a, b) = (Env::new(), Env::new());
    let (_, hash, _) = a.file_entity("main", "wal", b"saved", 0o644);
    prepare(&a, &b, &export(&a, None));
    let mut command = b.cmd();
    command
        .args(["sync", "apply", "--bundle"])
        .arg(b.root().join("bundle"))
        .arg("--incoming-dir")
        .arg(b.root().join("incoming"))
        .arg("--print-cursor");
    // Only the child is limited. SQLite must handle an actual failed write
    // while committing the WAL, after Blob promotion by rename.
    // SAFETY: only async-signal-safe libc operations run between fork and exec.
    unsafe {
        command.pre_exec(|| {
            let limit = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            if libc::signal(libc::SIGXFSZ, libc::SIG_IGN) == libc::SIG_ERR
                || libc::setrlimit(libc::RLIMIT_FSIZE, &limit) != 0
            {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let output = command.output().unwrap();
    let message = assert_failure(&output, "WAL write limit");
    assert!(
        message.contains("disk I/O error") || message.contains("database or disk is full"),
        "{message}"
    );
    assert!(output.stdout.is_empty());
    assert_eq!(seq(&b), 0);
    assert!(b.db.get_blob(&hash).unwrap().is_none());
    assert_eq!(fs::read(b.store.blob_path(&hash)).unwrap(), b"saved");
    // Published content can be verified and registered even after staging was cleaned.
    fs::remove_dir_all(b.root().join("incoming")).unwrap();
    assert_success(&apply(&b), "retry after write limit");
    assert_eq!(fs::read(b.view_path("main", "wal")).unwrap(), b"saved");
}

#[test]
fn routine_edits_clear_and_unlink_allow_gc() {
    let (a, b) = (Env::new(), Env::new());
    let (id, _, _) = a.file_entity("main", "x", b"body", 0o644);
    let (parent, _, _) = a.file_entity("main", "p", b"parent", 0o644);
    a.db.add_relation(&parent, &id, "first").unwrap();
    annotate(&a, &id, "old", &[1., 0.]);
    let n = full(&a, &b);
    for name in ["intermediate", "new"] {
        annotate(&a, &id, name, &[0., 1.]);
        a.db.add_relation(&parent, &id, name).unwrap();
    }
    a.db.update_entity_meta(&id, &file_meta(0o600)).unwrap();
    pull(&a, &b, &export(&a, Some(n)));
    full(&b, &a);
    // The peer now edits the values it actually received.
    annotate(&b, &id, "final", &[1., 1.]);
    b.db.add_relation(&parent, &id, "final").unwrap();
    b.db.update_entity_meta(&id, &file_meta(0o640)).unwrap();
    stable(&b, &a);
    for e in [&a, &b] {
        assert!(supplements(e, &id).is_empty(), "{}", supplements(e, &id));
        assert!(supplements(e, &parent).is_empty());
        assert_eq!(e.db.list_relations(&id).unwrap()[0].rel_name, "final");
    }
    a.db.clear_ai_semantics(&id).unwrap();
    a.db.remove_relation(&parent, &id).unwrap();
    a.db.delete_tree("main").unwrap();
    stable(&a, &b);
    for e in [&a, &b] {
        e.ok(&["gc", "--prune-orphans", "--orphan-grace-secs", "0"]);
        assert!(e.db.get_entity(&id).unwrap().is_none());
        assert!(e.db.get_entity(&parent).unwrap().is_none());
    }
}

#[test]
fn routine_edit_after_synced_unmount_does_not_pin_shared_entity() {
    let (a, b) = (Env::new(), Env::new());
    let (id, _, _) = a.file_entity("main", "x", b"body", 0o644);
    a.db.create_tree("album").unwrap();
    a.db.mount_tree_entry("album", "shared", Some(&id)).unwrap();
    full(&a, &b);
    let old = export(&b, None);
    a.db.remove_tree_entry("album", "shared").unwrap();
    stable(&a, &b);
    replace(&a, &id, b"later", 2027);
    stable(&a, &b);
    pull(&b, &a, &old);
    assert!(supplements(&a, &id).is_empty());
    a.db.remove_tree_entry("main", "x").unwrap();
    stable(&a, &b);
    for e in [&a, &b] {
        assert!(supplements(e, &id).is_empty());
        e.ok(&["gc", "--prune-orphans", "--orphan-grace-secs", "0"]);
        assert!(e.db.get_entity(&id).unwrap().is_none());
    }
}

#[test]
fn routine_changes_cleared_before_next_pull_leave_no_conflict() {
    for reverse in [false, true] {
        let (a, b) = (Env::new(), Env::new());
        let (id, _, _) = a.file_entity("main", "a", b"a", 0o644);
        let (parent, _, _) = a.file_entity("main", "b", b"b", 0o644);
        annotate(&a, &id, "old", &[1., 0.]);
        a.db.add_relation(&parent, &id, "first").unwrap();
        full(&a, &b);
        let (writer, peer) = if reverse { (&b, &a) } else { (&a, &b) };
        let n = seq(writer);
        annotate(writer, &id, "edited", &[0., 1.]);
        writer.db.add_relation(&parent, &id, "changed").unwrap();
        writer.db.remove_relation(&parent, &id).unwrap();
        writer.db.clear_ai_semantics(&id).unwrap();
        pull(writer, peer, &export(writer, Some(n)));
        stable(&a, &b);
        for e in [&a, &b] {
            assert!(e.db.get_ai_semantics(&id).unwrap().is_none());
            assert!(e.db.get_ai_embedding(&id).unwrap().is_none());
            assert!(e.db.list_relations(&id).unwrap().is_empty());
            assert!(supplements(e, &id).is_empty());
            assert!(supplements(e, &parent).is_empty());
        }
    }
}

#[test]
fn edits_to_shared_ai_meta_and_edge_preserve_both_when_concurrent() {
    let (a, b) = (Env::new(), Env::new());
    let (id, _, _) = a.file_entity("main", "a", b"a", 0o644);
    let (parent, _, _) = a.file_entity("main", "b", b"b", 0o644);
    annotate(&a, &id, "common", &[1., 0.]);
    a.db.add_relation(&parent, &id, "common").unwrap();
    stable(&a, &b);
    for (e, name, mode) in [(&a, "first", 0o600), (&b, "second", 0o640)] {
        annotate(e, &id, name, &[1., 1.]);
        e.db.update_entity_meta(&id, &file_meta(mode)).unwrap();
        e.db.add_relation(&parent, &id, name).unwrap();
    }
    stable(&a, &b);
    for e in [&a, &b] {
        let kept = supplements(e, &id);
        assert!(
            kept.contains("vec-first")
                && kept.contains("model-first")
                && kept.contains("\"mode\":384"),
            "{kept}"
        );
        assert!(supplements(e, &parent).contains("first"));
        assert_eq!(e.db.list_relations(&id).unwrap()[0].rel_name, "second");
        assert_eq!(e.db.get_entity(&id).unwrap().unwrap().meta.mode, 0o640);
    }
}
