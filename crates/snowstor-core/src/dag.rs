//! Pure DAG helpers: cycle detection, transitive closure, and referrers.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use serde::{Deserialize, Serialize};

use crate::error::{CoreError, CoreResult};
use crate::manifest::Manifest;
use crate::path::{BlobKey, SnowPath};

/// Maximum manifest traversal depth (number of nodes on the active DFS path).
pub const MAX_DAG_DEPTH: usize = 256;

/// Maximum number of unique manifest nodes visited in a single traversal.
pub const MAX_DAG_NODES: usize = 100_000;

/// The transitive closure of one or more manifest roots.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClosureResult {
    /// All reachable manifest `SnowPath`s, including the roots.
    pub objects: BTreeSet<SnowPath>,
    /// All blobs referenced by reachable manifests.
    pub blobs: BTreeSet<BlobKey>,
}

/// One explicit frame of the iterative DFS traversal.
struct DfsFrame {
    node: SnowPath,
    children: Vec<SnowPath>,
    next_child: usize,
}

impl DfsFrame {
    fn new(node: SnowPath, manifest: &Manifest) -> Self {
        Self {
            node,
            children: manifest.referenced_objects().into_iter().collect(),
            next_child: 0,
        }
    }
}

/// Next traversal step for the explicit DFS stack.
enum DfsAction {
    Enter(SnowPath),
    Exit,
}

fn next_action(stack: &mut [DfsFrame]) -> Option<DfsAction> {
    let frame = stack.last_mut()?;
    if frame.next_child < frame.children.len() {
        let child = frame.children[frame.next_child].clone();
        frame.next_child += 1;
        Some(DfsAction::Enter(child))
    } else {
        Some(DfsAction::Exit)
    }
}

/// Check that the reference graph reachable from `root` is acyclic.
///
/// `manifest` is the already-loaded manifest for `root`; `load` is used to
/// fetch manifests referenced by it. Any back-edge to a node currently on the
/// DFS path returns [`CoreError::CycleDetected`]. Traversals exceeding
/// [`MAX_DAG_DEPTH`] or [`MAX_DAG_NODES`] return [`CoreError::Validation`].
pub fn check_acyclic<F>(root: &SnowPath, manifest: &Manifest, mut load: F) -> CoreResult<()>
where
    F: FnMut(&SnowPath) -> CoreResult<Manifest>,
{
    let mut stack = Vec::new();
    let mut visiting: HashSet<SnowPath> = HashSet::new();
    let mut visited: BTreeSet<SnowPath> = BTreeSet::new();
    let mut node_count = 0usize;

    node_count += 1;
    if node_count > MAX_DAG_NODES {
        return Err(CoreError::Validation);
    }
    visiting.insert(root.clone());
    stack.push(DfsFrame::new(root.clone(), manifest));

    while let Some(action) = next_action(&mut stack) {
        match action {
            DfsAction::Enter(child) => {
                if visiting.contains(&child) {
                    return Err(CoreError::CycleDetected);
                }
                if visited.contains(&child) {
                    continue;
                }
                if stack.len() + 1 > MAX_DAG_DEPTH {
                    return Err(CoreError::Validation);
                }
                let child_manifest = load(&child)?;
                node_count += 1;
                if node_count > MAX_DAG_NODES {
                    return Err(CoreError::Validation);
                }
                visiting.insert(child.clone());
                stack.push(DfsFrame::new(child, &child_manifest));
            }
            DfsAction::Exit => {
                let finished = stack.pop().expect("non-empty DFS stack");
                visiting.remove(&finished.node);
                visited.insert(finished.node);
            }
        }
    }
    Ok(())
}

/// Compute the transitive closure of `roots` using `load` to fetch manifests.
///
/// Returns all reachable objects and blobs. Cycles are detected safely and
/// reported as [`CoreError::CycleDetected`]. Traversals exceeding
/// [`MAX_DAG_DEPTH`] or [`MAX_DAG_NODES`] return [`CoreError::Validation`].
pub fn compute_closure<F>(roots: &[SnowPath], mut load: F) -> CoreResult<ClosureResult>
where
    F: FnMut(&SnowPath) -> CoreResult<Manifest>,
{
    let mut result = ClosureResult::default();
    let mut stack = Vec::new();
    let mut visiting: HashSet<SnowPath> = HashSet::new();
    let mut visited: BTreeSet<SnowPath> = BTreeSet::new();
    let mut node_count = 0usize;

    for root in roots {
        if visited.contains(root) {
            continue;
        }
        if visiting.contains(root) {
            return Err(CoreError::CycleDetected);
        }
        if stack.len() + 1 > MAX_DAG_DEPTH {
            return Err(CoreError::Validation);
        }
        let root_manifest = load(root)?;
        node_count += 1;
        if node_count > MAX_DAG_NODES {
            return Err(CoreError::Validation);
        }
        visiting.insert(root.clone());
        result.objects.insert(root.clone());
        result.blobs.extend(root_manifest.referenced_blobs());
        stack.push(DfsFrame::new(root.clone(), &root_manifest));

        while let Some(action) = next_action(&mut stack) {
            match action {
                DfsAction::Enter(child) => {
                    if visiting.contains(&child) {
                        return Err(CoreError::CycleDetected);
                    }
                    if visited.contains(&child) {
                        continue;
                    }
                    if stack.len() + 1 > MAX_DAG_DEPTH {
                        return Err(CoreError::Validation);
                    }
                    let child_manifest = load(&child)?;
                    node_count += 1;
                    if node_count > MAX_DAG_NODES {
                        return Err(CoreError::Validation);
                    }
                    visiting.insert(child.clone());
                    result.objects.insert(child.clone());
                    result.blobs.extend(child_manifest.referenced_blobs());
                    stack.push(DfsFrame::new(child, &child_manifest));
                }
                DfsAction::Exit => {
                    let finished = stack.pop().expect("non-empty DFS stack");
                    visiting.remove(&finished.node);
                    visited.insert(finished.node);
                }
            }
        }
    }
    Ok(result)
}

/// Compute all manifests in `all_manifests` that directly reference `target`.
pub fn compute_referrers(
    target: &SnowPath,
    all_manifests: &BTreeMap<SnowPath, Manifest>,
) -> BTreeSet<SnowPath> {
    let mut referrers = BTreeSet::new();
    for (snow_path, manifest) in all_manifests {
        if manifest
            .references
            .values()
            .any(|referenced| referenced == target)
        {
            referrers.insert(snow_path.clone());
        }
    }
    referrers
}

/// Compute the deterministic bottom-up cascade order for every manifest that
/// directly or transitively references `target`.
///
/// `manifests` must form an acyclic graph; any cycle anywhere in the supplied
/// map is rejected with [`CoreError::CycleDetected`]. The returned vector
/// excludes `target` itself and is ordered so that whenever an ancestor `P`
/// references another ancestor `C`, `C` appears strictly before `P`. Ties are
/// broken lexicographically by [`SnowPath`].
pub fn compute_ancestor_cascade_order(
    target: &SnowPath,
    manifests: &BTreeMap<SnowPath, Manifest>,
) -> CoreResult<Vec<SnowPath>> {
    // 1. Detect any cycle in the supplied manifest graph and build reverse edges.
    let mut indegree: BTreeMap<SnowPath, usize> = manifests
        .keys()
        .map(|path| (path.clone(), 0usize))
        .collect();
    let mut parents_of: BTreeMap<SnowPath, Vec<SnowPath>> = BTreeMap::new();

    for (snow_path, manifest) in manifests {
        let children: BTreeSet<SnowPath> = manifest.references.values().cloned().collect();
        for child in children {
            if manifests.contains_key(&child) {
                *indegree.entry(snow_path.clone()).or_insert(0) += 1;
            }
            parents_of.entry(child).or_default().push(snow_path.clone());
        }
    }

    let mut ready: BTreeSet<SnowPath> = indegree
        .iter()
        .filter_map(|(path, degree)| (*degree == 0).then_some(path.clone()))
        .collect();
    let mut processed = 0usize;
    while let Some(path) = ready.iter().next().cloned() {
        ready.remove(&path);
        processed += 1;
        if let Some(parents) = parents_of.get(&path) {
            for parent in parents {
                let degree = indegree
                    .get_mut(parent)
                    .expect("parent is a known manifest");
                *degree -= 1;
                if *degree == 0 {
                    ready.insert(parent.clone());
                }
            }
        }
    }
    if processed != manifests.len() {
        return Err(CoreError::CycleDetected);
    }

    // 2. Find all ancestors of `target` via reverse reachability.
    let mut ancestors: BTreeSet<SnowPath> = BTreeSet::new();
    let mut stack: Vec<SnowPath> = vec![target.clone()];
    while let Some(node) = stack.pop() {
        if let Some(parents) = parents_of.get(&node) {
            for parent in parents {
                if parent != target && ancestors.insert(parent.clone()) {
                    stack.push(parent.clone());
                }
            }
        }
    }

    // 3. Topologically sort the induced ancestor subgraph bottom-up with
    //    lexicographic tie-breaking.
    let mut ancestor_indegree: BTreeMap<SnowPath, usize> = ancestors
        .iter()
        .map(|path| (path.clone(), 0usize))
        .collect();
    let mut ancestor_parents: BTreeMap<SnowPath, Vec<SnowPath>> = BTreeMap::new();
    for ancestor in &ancestors {
        let manifest = manifests.get(ancestor).ok_or(CoreError::Validation)?;
        let mut children: BTreeSet<SnowPath> = BTreeSet::new();
        for child in manifest.references.values() {
            if ancestors.contains(child) {
                children.insert(child.clone());
            }
        }
        for child in children {
            ancestor_parents
                .entry(child)
                .or_default()
                .push(ancestor.clone());
            *ancestor_indegree
                .get_mut(ancestor)
                .expect("ancestor degree exists") += 1;
        }
    }

    let mut ready: BTreeSet<SnowPath> = ancestor_indegree
        .iter()
        .filter_map(|(path, degree)| (*degree == 0).then_some(path.clone()))
        .collect();
    let mut ordered = Vec::with_capacity(ancestors.len());
    while let Some(path) = ready.iter().next().cloned() {
        ready.remove(&path);
        ordered.push(path.clone());
        if let Some(parents) = ancestor_parents.get(&path) {
            for parent in parents {
                let degree = ancestor_indegree
                    .get_mut(parent)
                    .expect("ancestor parent degree exists");
                *degree -= 1;
                if *degree == 0 {
                    ready.insert(parent.clone());
                }
            }
        }
    }
    if ordered.len() != ancestors.len() {
        return Err(CoreError::CycleDetected);
    }
    Ok(ordered)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::{ContentEntry, NodeMetadata};
    use crate::path::Sha256Hex;

    fn path(ch: char, name: &str) -> SnowPath {
        let digest = Sha256Hex::from_hex(&ch.to_string().repeat(64)).unwrap();
        SnowPath::new(digest, name).unwrap()
    }

    fn manifest_with_refs(refs: &[(&str, &SnowPath)]) -> Manifest {
        let mut references = BTreeMap::new();
        for (key, value) in refs {
            references.insert((*key).to_string(), (*value).clone());
        }
        Manifest {
            schema_version: 1,
            name: "node".to_string(),
            contents: BTreeMap::new(),
            references,
            metadata: NodeMetadata::default(),
        }
    }

    fn manifest_with_blob(blob: &[u8], refs: &[(&str, &SnowPath)]) -> Manifest {
        let mut manifest = manifest_with_refs(refs);
        manifest.contents.insert(
            "file.bin".to_string(),
            ContentEntry::File {
                blob: BlobKey::from_bytes(blob),
                size: blob.len() as u64,
                metadata: NodeMetadata::default(),
            },
        );
        manifest
    }

    fn indexed_path(index: usize) -> SnowPath {
        let digest = Sha256Hex::from_hex(&format!("{index:064x}")).unwrap();
        SnowPath::new(digest, &format!("node-{index}")).unwrap()
    }

    fn chain_manifests(node_count: usize) -> BTreeMap<SnowPath, Manifest> {
        let mut manifests = BTreeMap::new();
        for index in 0..node_count {
            let mut manifest = manifest_with_refs(&[]);
            if index + 1 < node_count {
                manifest
                    .references
                    .insert("next".to_string(), indexed_path(index + 1));
            }
            manifests.insert(indexed_path(index), manifest);
        }
        manifests
    }

    fn loader<'a>(
        manifests: &'a BTreeMap<SnowPath, Manifest>,
    ) -> impl FnMut(&SnowPath) -> CoreResult<Manifest> + 'a {
        move |snow_path| {
            manifests
                .get(snow_path)
                .cloned()
                .ok_or(CoreError::Validation)
        }
    }

    #[test]
    fn detects_direct_self_cycle() {
        let root = path('a', "root");
        let manifest = manifest_with_refs(&[("self", &root)]);
        assert_eq!(
            check_acyclic(&root, &manifest, |_| Err(CoreError::Validation)),
            Err(CoreError::CycleDetected)
        );
        assert_eq!(
            compute_closure(std::slice::from_ref(&root), |_| Ok(manifest.clone())),
            Err(CoreError::CycleDetected)
        );
    }

    #[test]
    fn detects_two_node_cycle() {
        let root = path('a', "root");
        let other = path('b', "other");
        let mut manifests = BTreeMap::new();
        manifests.insert(root.clone(), manifest_with_refs(&[("next", &other)]));
        manifests.insert(other.clone(), manifest_with_refs(&[("back", &root)]));

        let root_manifest = manifests.get(&root).unwrap();
        assert_eq!(
            check_acyclic(&root, root_manifest, loader(&manifests)),
            Err(CoreError::CycleDetected)
        );
        assert_eq!(
            compute_closure(&[root], loader(&manifests)),
            Err(CoreError::CycleDetected)
        );
    }

    #[test]
    fn detects_three_node_cycle() {
        let root = path('a', "root");
        let b = path('b', "b");
        let c = path('c', "c");
        let mut manifests = BTreeMap::new();
        manifests.insert(root.clone(), manifest_with_refs(&[("b", &b)]));
        manifests.insert(b.clone(), manifest_with_refs(&[("c", &c)]));
        manifests.insert(c.clone(), manifest_with_refs(&[("a", &root)]));

        let root_manifest = manifests.get(&root).unwrap();
        assert_eq!(
            check_acyclic(&root, root_manifest, loader(&manifests)),
            Err(CoreError::CycleDetected)
        );
        assert_eq!(
            compute_closure(&[root], loader(&manifests)),
            Err(CoreError::CycleDetected)
        );
    }

    #[test]
    fn acyclic_diamond_is_accepted() {
        let root = path('a', "root");
        let left = path('b', "left");
        let right = path('c', "right");
        let leaf = path('d', "leaf");
        let mut manifests = BTreeMap::new();
        manifests.insert(
            root.clone(),
            manifest_with_refs(&[("left", &left), ("right", &right)]),
        );
        manifests.insert(left.clone(), manifest_with_refs(&[("leaf", &leaf)]));
        manifests.insert(right.clone(), manifest_with_refs(&[("leaf", &leaf)]));
        manifests.insert(leaf.clone(), manifest_with_refs(&[]));

        let root_manifest = manifests.get(&root).unwrap();
        assert!(check_acyclic(&root, root_manifest, loader(&manifests)).is_ok());

        let closure = compute_closure(&[root], loader(&manifests)).unwrap();
        assert_eq!(closure.objects.len(), 4);
        assert!(closure.objects.contains(&left));
        assert!(closure.objects.contains(&right));
        assert!(closure.objects.contains(&leaf));
    }

    #[test]
    fn closure_collects_objects_and_blobs_transitively() {
        let root = path('a', "root");
        let child = path('b', "child");
        let grandchild = path('c', "grandchild");

        let mut manifests = BTreeMap::new();
        manifests.insert(
            root.clone(),
            manifest_with_blob(b"root-bytes", &[("child", &child)]),
        );
        manifests.insert(
            child.clone(),
            manifest_with_blob(b"child-bytes", &[("grandchild", &grandchild)]),
        );
        manifests.insert(
            grandchild.clone(),
            manifest_with_blob(b"grandchild-bytes", &[]),
        );

        let closure = compute_closure(std::slice::from_ref(&root), loader(&manifests)).unwrap();
        let expected_objects: BTreeSet<_> = [root, child, grandchild].into_iter().collect();
        assert_eq!(closure.objects, expected_objects);

        let expected_blobs: BTreeSet<_> = [
            BlobKey::from_bytes(b"root-bytes"),
            BlobKey::from_bytes(b"child-bytes"),
            BlobKey::from_bytes(b"grandchild-bytes"),
        ]
        .into_iter()
        .collect();
        assert_eq!(closure.blobs, expected_blobs);
    }

    #[test]
    fn closure_from_multiple_roots_deduplicates() {
        let a = path('a', "a");
        let b = path('b', "b");
        let shared = path('c', "shared");
        let mut manifests = BTreeMap::new();
        manifests.insert(a.clone(), manifest_with_refs(&[("s", &shared)]));
        manifests.insert(b.clone(), manifest_with_refs(&[("s", &shared)]));
        manifests.insert(shared.clone(), manifest_with_refs(&[]));

        let closure = compute_closure(&[a, b], loader(&manifests)).unwrap();
        assert_eq!(closure.objects.len(), 3);
        assert!(closure.objects.contains(&shared));
    }

    #[test]
    fn compute_referrers_returns_direct_referrers() {
        let target = path('a', "target");
        let referrer_one = path('b', "one");
        let referrer_two = path('c', "two");
        let unrelated = path('d', "unrelated");

        let mut manifests = BTreeMap::new();
        manifests.insert(referrer_one.clone(), manifest_with_refs(&[("t", &target)]));
        manifests.insert(
            referrer_two.clone(),
            manifest_with_refs(&[("x", &target), ("y", &unrelated)]),
        );
        manifests.insert(unrelated.clone(), manifest_with_refs(&[]));

        let referrers = compute_referrers(&target, &manifests);
        assert_eq!(
            referrers,
            [referrer_one, referrer_two]
                .into_iter()
                .collect::<BTreeSet<_>>()
        );
        assert!(compute_referrers(&path('e', "none"), &manifests).is_empty());
    }

    #[test]
    fn deep_chain_within_limit_is_traversed_iteratively() {
        let node_count = 200;
        assert!(node_count <= MAX_DAG_DEPTH);
        let manifests = chain_manifests(node_count);
        let root = indexed_path(0);
        let root_manifest = manifests.get(&root).unwrap();

        assert_eq!(
            check_acyclic(&root, root_manifest, loader(&manifests)),
            Ok(())
        );
        let closure = compute_closure(&[root], loader(&manifests)).unwrap();
        assert_eq!(closure.objects.len(), node_count);
    }

    #[test]
    fn chain_exceeding_max_depth_is_rejected() {
        let node_count = MAX_DAG_DEPTH + 1;
        let manifests = chain_manifests(node_count);
        let root = indexed_path(0);
        let root_manifest = manifests.get(&root).unwrap();

        assert_eq!(
            check_acyclic(&root, root_manifest, loader(&manifests)),
            Err(CoreError::Validation)
        );
        assert_eq!(
            compute_closure(&[root], loader(&manifests)),
            Err(CoreError::Validation)
        );
    }

    #[test]
    fn traversal_exceeding_max_nodes_is_rejected() {
        let root = indexed_path(0);
        let mut references = BTreeMap::new();
        for index in 1..=MAX_DAG_NODES {
            references.insert(format!("child-{index}"), indexed_path(index));
        }
        let root_manifest = Manifest {
            schema_version: 1,
            name: "root".to_string(),
            contents: BTreeMap::new(),
            references,
            metadata: NodeMetadata::default(),
        };
        let empty_manifest = manifest_with_refs(&[]);
        assert_eq!(
            check_acyclic(&root, &root_manifest, |_| Ok(empty_manifest.clone())),
            Err(CoreError::Validation)
        );
    }

    #[test]
    fn ancestor_cascade_order_returns_bottom_up_deterministic_order() {
        let target = indexed_path(0);
        let mid_a = indexed_path(1);
        let mid_b = indexed_path(2);
        let root = indexed_path(3);
        let direct = indexed_path(4);
        let unrelated = indexed_path(5);

        let mut manifests = BTreeMap::new();
        manifests.insert(mid_a.clone(), manifest_with_refs(&[("target", &target)]));
        manifests.insert(mid_b.clone(), manifest_with_refs(&[("target", &target)]));
        manifests.insert(
            root.clone(),
            manifest_with_refs(&[("a", &mid_a), ("b", &mid_b)]),
        );
        manifests.insert(direct.clone(), manifest_with_refs(&[("target", &target)]));
        manifests.insert(unrelated.clone(), manifest_with_refs(&[]));

        let first = compute_ancestor_cascade_order(&target, &manifests).unwrap();
        let second = compute_ancestor_cascade_order(&target, &manifests).unwrap();
        assert_eq!(first, second);
        assert_eq!(first, vec![mid_a, mid_b, root, direct]);
        assert!(!first.contains(&target));
        assert!(!first.contains(&unrelated));

        // A lexicographically smaller parent must still follow its child.
        let child = indexed_path(2);
        let parent = indexed_path(1);
        let mut reversed = BTreeMap::new();
        reversed.insert(child.clone(), manifest_with_refs(&[("target", &target)]));
        reversed.insert(parent.clone(), manifest_with_refs(&[("child", &child)]));
        assert_eq!(
            compute_ancestor_cascade_order(&target, &reversed).unwrap(),
            vec![child, parent]
        );
    }

    #[test]
    fn ancestor_cascade_order_rejects_cycles() {
        let target = indexed_path(0);
        let a = indexed_path(1);
        let b = indexed_path(2);
        let mut manifests = BTreeMap::new();
        manifests.insert(target.clone(), manifest_with_refs(&[]));
        manifests.insert(a.clone(), manifest_with_refs(&[("b", &b)]));
        manifests.insert(b.clone(), manifest_with_refs(&[("a", &a)]));
        assert_eq!(
            compute_ancestor_cascade_order(&target, &manifests),
            Err(CoreError::CycleDetected)
        );
    }

    #[test]
    fn compute_referrers_is_deterministic_and_cycle_safe() {
        let a = indexed_path(1);
        let b = indexed_path(2);
        let target = indexed_path(3);
        let mut manifests = BTreeMap::new();
        manifests.insert(
            a.clone(),
            manifest_with_refs(&[("b", &b), ("target", &target)]),
        );
        manifests.insert(
            b.clone(),
            manifest_with_refs(&[("a", &a), ("target", &target)]),
        );

        let first = compute_referrers(&target, &manifests);
        let second = compute_referrers(&target, &manifests);
        assert_eq!(first, second);
        assert_eq!(first, [a, b].into_iter().collect::<BTreeSet<_>>());
    }
}
