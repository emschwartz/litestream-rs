//! The chains the planner has no choice among, enumerated from the contract for the
//! path-independence check (`docs/decisions/D332.md`).
//!
//! A chain follows the contract's rule (the module doc of [`super`]): the first file begins at
//! transaction 1, each later one is from levels 0 to 8, starts at most one past the previous end
//! and ends beyond it. A chain is *minimal* when no file could be left out: each file starts
//! after the end of the file two before it, plus one. Alone in a store, a minimal chain is the
//! only one the planner can pick, so restoring it tests exactly the files it holds.
//!
//! There can be exponentially many minimal chains. [`minimal`] returns one through every file
//! some minimal chain holds, and up to [`SAMPLE`] more built the other way, never all of them.

use lsr_core::{FileInfo, FileKey};
use lsr_ltx::Txid;

use super::{begins_at_one, usable};

/// Chains returned beyond the ones that cover every file.
pub const SAMPLE: usize = 8;

/// A file as the chain rules see it.
#[derive(Clone, Copy)]
struct Span {
    key: FileKey,
    min: u64,
    max: u64,
    snapshot: bool,
    base: bool,
}

/// A file taken as the end of a minimal prefix that began at transaction 1.
#[derive(Default)]
struct Node {
    file: usize,
    /// The end of the file before it in the prefix: 0 for the first.
    before: u64,
    first_parent: Option<usize>,
    last_parent: Option<usize>,
    children: Vec<usize>,
    /// Some minimal chain continues from here to the target.
    good: bool,
    first_next: Option<usize>,
    last_next: Option<usize>,
}

/// What [`minimal`] found.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Chains {
    /// The chains, each ascending, each ending at the target.
    pub chains: Vec<Vec<FileKey>>,
    /// Usable files that end at or before the target.
    pub files: usize,
    /// Of those, the files some chain returned holds.
    pub covered: usize,
}

/// Which pointers a walk follows.
#[derive(Clone, Copy)]
enum Walk {
    First,
    Last,
}

fn spans(files: &[FileInfo], target: Txid) -> Vec<Span> {
    let mut spans: Vec<Span> = files
        .iter()
        .filter(|f| usable(f) && f.key.range().max() <= target)
        .map(|f| Span {
            key: f.key,
            min: f.key.range().min().get(),
            max: f.key.range().max().get(),
            snapshot: f.key.level().is_snapshot(),
            base: begins_at_one(f),
        })
        .collect();
    spans.sort_by_key(|s| (s.max, s.min, s.key));
    spans
}

/// Every minimal prefix that ends in a file, one node per file before it, found from the
/// first file on.
fn prefixes(spans: &[Span]) -> (Vec<Node>, Vec<Vec<usize>>) {
    let mut nodes: Vec<Node> = Vec::new();
    let mut by_file: Vec<Vec<usize>> = vec![Vec::new(); spans.len()];
    for (j, file) in spans.iter().enumerate() {
        if file.base {
            by_file
                .get_mut(j)
                .into_iter()
                .for_each(|ids| ids.push(nodes.len()));
            nodes.push(Node {
                file: j,
                ..Node::default()
            });
        }
        if file.snapshot {
            continue;
        }
        for (p, prev) in spans.iter().enumerate().take(j) {
            if file.max <= prev.max || file.min > prev.max.saturating_add(1) {
                continue;
            }
            let parents: Vec<usize> = by_file
                .get(p)
                .into_iter()
                .flatten()
                .copied()
                .filter(|id| {
                    nodes
                        .get(*id)
                        .is_some_and(|n| file.min > n.before.saturating_add(1))
                })
                .collect();
            let id = nodes.len();
            let (Some(first), Some(last)) = (parents.first().copied(), parents.last().copied())
            else {
                continue;
            };
            for parent in parents {
                nodes
                    .get_mut(parent)
                    .into_iter()
                    .for_each(|n| n.children.push(id));
            }
            nodes.push(Node {
                file: j,
                before: prev.max,
                first_parent: Some(first),
                last_parent: Some(last),
                ..Node::default()
            });
            by_file.get_mut(j).into_iter().for_each(|ids| ids.push(id));
        }
    }
    (nodes, by_file)
}

/// Marks the nodes a minimal chain continues from to `target`, and names the first and last
/// good node after each. A child always has a higher id than its parent.
fn mark_good(nodes: &mut [Node], spans: &[Span], target: u64) {
    for id in (0..nodes.len()).rev() {
        let Some(node) = nodes.get(id) else { continue };
        let ends = spans.get(node.file).is_some_and(|s| s.max == target);
        let good_children: Vec<usize> = node
            .children
            .iter()
            .copied()
            .filter(|c| nodes.get(*c).is_some_and(|n| n.good))
            .collect();
        if let Some(node) = nodes.get_mut(id) {
            node.good = ends || !good_children.is_empty();
            node.first_next = good_children.first().copied();
            node.last_next = good_children.last().copied();
        }
    }
}

/// The files of the chain through node `at`, ascending.
fn walk(nodes: &[Node], at: usize, way: Walk) -> Vec<usize> {
    let pick = |n: &Node, parent: bool| match (way, parent) {
        (Walk::First, true) => n.first_parent,
        (Walk::Last, true) => n.last_parent,
        (Walk::First, false) => n.first_next,
        (Walk::Last, false) => n.last_next,
    };
    let mut files = Vec::new();
    let mut back = Some(at);
    while let Some(node) = back.and_then(|id| nodes.get(id)) {
        files.push(node.file);
        back = pick(node, true);
    }
    files.reverse();
    let mut forward = nodes.get(at).and_then(|n| pick(n, false));
    while let Some(node) = forward.and_then(|id| nodes.get(id)) {
        files.push(node.file);
        forward = pick(node, false);
    }
    files
}

/// Minimal chains over `files` that end at `target`: one through every file that some minimal
/// chain holds, then up to [`SAMPLE`] more built from the other end of each choice, spread
/// across the nodes. Deterministic.
#[must_use]
pub fn minimal(files: &[FileInfo], target: Txid) -> Chains {
    let spans = spans(files, target);
    let (mut nodes, by_file) = prefixes(&spans);
    mark_good(&mut nodes, &spans, target.get());
    let keys = |chain: &[usize]| -> Vec<FileKey> {
        chain
            .iter()
            .filter_map(|f| spans.get(*f).map(|s| s.key))
            .collect()
    };
    let mut out = Chains {
        files: spans.len(),
        ..Chains::default()
    };
    let mut covered = vec![false; spans.len()];
    for ids in &by_file {
        let Some(at) = ids
            .iter()
            .copied()
            .find(|id| nodes.get(*id).is_some_and(|n| n.good))
        else {
            continue;
        };
        if nodes
            .get(at)
            .is_some_and(|n| covered.get(n.file) == Some(&true))
        {
            continue;
        }
        let chain = walk(&nodes, at, Walk::First);
        for file in &chain {
            covered.get_mut(*file).into_iter().for_each(|c| *c = true);
        }
        out.chains.push(keys(&chain));
    }
    out.covered = covered.iter().filter(|c| **c).count();
    let good: Vec<usize> = (0..nodes.len())
        .filter(|id| nodes.get(*id).is_some_and(|n| n.good))
        .collect();
    for k in 0..SAMPLE.min(good.len()) {
        let at = k
            .saturating_mul(good.len())
            .checked_div(SAMPLE.min(good.len()))
            .and_then(|i| good.get(i).copied());
        let chain = keys(
            &at.map(|at| walk(&nodes, at, Walk::Last))
                .unwrap_or_default(),
        );
        if !chain.is_empty() && !out.chains.contains(&chain) {
            out.chains.push(chain);
        }
    }
    out
}
