//! Model-based test of patching keyed store fields while a view is mounted.
//!
//! A random page is patched with a random sequence of new values. A
//! simulated view keeps one owner per mounted row, as `<For>` does: each
//! keyed list has an effect that drops the owner of a row whose key left
//! and mounts a row for a new key, and each enum variant has an arm owner
//! that is dropped when the variant changes. Every mounted row has two
//! readers under its owner: one reads the WHOLE store (as a page-wide memo
//! would) and its own row; the other reads only its own row.
//!
//! The store types exist in two declaration orders (each keyed list
//! declared first, or after a sibling field), and every case picks one.
//!
//! Correctness, checked after every patch:
//! 1. nothing panics (patch, effects, reads);
//! 2. no row reader runs while its row's key is absent;
//! 3. the mounted rows are exactly the value's rows, and each mounted row's
//!    handle, taken when it was mounted, reads the new value for its key;
//! 4. a fresh `at_key(k)` reads the new value for `k`, or `None` once `k`
//!    has left.
//!
//! Quietness (a performance property, a separate test): a row's narrow
//! reader does not run when its row's value did not change.
//!
//! Build with `RUSTFLAGS="--cfg pt_no_variant_keys"` for a reactive_stores
//! whose derive does not key fields held directly by an enum variant; the
//! variant-held list is then patched but not mounted.
#![allow(unexpected_cfgs)]

use any_spawner::Executor;
use proptest::prelude::*;
use reactive_graph::{
    computed::Memo,
    effect::Effect,
    graph::untrack,
    owner::Owner,
    traits::{Get, GetUntracked, With},
};
use reactive_stores::{Patch, Store, StoreField};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{Arc, Mutex, Once},
    time::Duration,
};

/// A page, as the generator writes it, independent of declaration order.
#[derive(Debug, Clone, PartialEq)]
struct GenPage {
    banner: u32,
    view: GenView,
}

#[derive(Debug, Clone, PartialEq)]
enum GenView {
    Flat { note: u32, rows: Vec<(u32, u32)> },
    Nested { label: u32, groups: Vec<(u32, u32, Vec<(u32, u32)>)> },
    Empty,
}

#[derive(Debug, Clone)]
struct Case {
    list_first: bool,
    first: GenPage,
    patches: Vec<GenPage>,
}

/// What the simulated view saw.
#[derive(Default)]
struct Seen {
    bad: Vec<String>,
    variant_gone: u32,
    /// mounted rows: (list, key) -> the value the narrow reader last read
    mounted: HashMap<(&'static str, u32), Option<u32>>,
    /// narrow reader runs since the last patch
    runs: HashMap<(&'static str, u32), u32>,
}

#[derive(Clone, Default)]
struct Rec(Arc<Mutex<Seen>>);

impl Rec {
    fn bad(&self, what: String) {
        let mut seen = self.0.lock().unwrap();
        // a handle taken through an enum variant, read after the variant
        // changed: the documented panic, counted apart
        if what.contains("accessed an enum field that is no longer matched") {
            seen.variant_gone += 1;
        } else {
            seen.bad.push(what);
        }
    }
}

fn message(payload: &Box<dyn std::any::Any + Send>) -> String {
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_default()
}

async fn settle() {
    for _ in 0..4 {
        tokio::time::sleep(Duration::from_micros(10)).await;
    }
}

thread_local! {
    static QUIET: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Silences panic messages on this thread while a case runs (the panics
/// are caught and recorded); test failures still print.
fn quiet_panics() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let default = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            if !QUIET.with(|quiet| quiet.get()) {
                default(info);
            }
        }));
    });
}

/// The rows a page holds, by list and key, with their values.
fn expected(page: &GenPage) -> BTreeMap<(&'static str, u32), u32> {
    let mut out = BTreeMap::new();
    match &page.view {
        GenView::Flat { rows, .. } => {
            if cfg!(not(pt_no_variant_keys)) {
                for &(id, text) in rows {
                    out.insert(("flat", id), text);
                }
            }
        }
        GenView::Nested { groups, .. } => {
            for (gid, tag, rows) in groups {
                out.insert(("group", *gid), *tag);
                for &(id, text) in rows {
                    out.insert(("row", gid * 100 + id), text);
                }
            }
        }
        GenView::Empty => {}
    }
    out
}

/// Mounts a row: a whole-store reader and a narrow reader under `owner`.
macro_rules! mount_row {
    ($store:expr, $owner:expr, $handle:expr, $list:expr, $key:expr, $field:ident, $rec:expr) => {{
        let store = $store;
        let rec: Rec = $rec.clone();
        let key: u32 = $key;
        let list: &'static str = $list;
        rec.0.lock().unwrap().mounted.insert((list, key), None);
        $owner.with(|| {
            let wide = $handle.clone();
            let rec_wide = rec.clone();
            Effect::new_sync(move |_| {
                let read = catch_unwind(AssertUnwindSafe(|| {
                    store.with(|_| ());
                    wide.$field().try_get()
                }));
                match read {
                    Err(payload) => rec_wide.bad(format!(
                        "{list} {key}: whole-store reader panicked: {}",
                        message(&payload)
                    )),
                    Ok(None) => rec_wide.bad(format!(
                        "{list} {key}: whole-store reader ran with its key absent"
                    )),
                    Ok(Some(_)) => {}
                }
            });
            let narrow = $handle.clone();
            let rec_narrow = rec.clone();
            Effect::new_sync(move |_| {
                let read = catch_unwind(AssertUnwindSafe(|| narrow.$field().try_get()));
                let mut seen = rec_narrow.0.lock().unwrap();
                *seen.runs.entry((list, key)).or_default() += 1;
                match read {
                    Err(payload) => {
                        let text = message(&payload);
                        if text.contains("accessed an enum field that is no longer matched") {
                            seen.variant_gone += 1;
                        } else {
                            seen.bad.push(format!("{list} {key}: row reader panicked: {text}"));
                        }
                    }
                    Ok(None) => seen.bad.push(format!(
                        "{list} {key}: row reader ran with its key absent"
                    )),
                    Ok(Some(value)) => {
                        if let Some(slot) = seen.mounted.get_mut(&(list, key)) {
                            *slot = Some(value);
                        }
                    }
                }
            });
        });
    }};
}

/// Mounts a keyed list as `<For>` does: an effect under `parent` that drops
/// the owner of a row whose key left and mounts a row for each new key.
/// `$unmount` runs for each dropped row, after its owner is cleaned up.
macro_rules! mount_list {
    ($parent:expr, $get:expr, $rec:ident, |$handle:ident, $key:ident, $owner:ident| $mount:block, |$gone:ident| $unmount:block) => {{
        let parent: Owner = $parent;
        let $rec: Rec = $rec.clone();
        let rec: Rec = $rec.clone();
        let get = $get;
        let owners: Arc<Mutex<HashMap<u32, Owner>>> = Default::default();
        let rows_parent = parent.clone();
        parent.with(move || {
            let parent = rows_parent;
            Effect::new_sync(move |_| {
                let read = catch_unwind(AssertUnwindSafe(|| {
                    let list = get()?;
                    list.track_field();
                    let keys: Vec<u32> = list.reader()?.iter().map(|row| row.id).collect();
                    Some((list, keys))
                }));
                let (list, keys) = match read {
                    Err(payload) => {
                        rec.bad(format!("a list effect panicked: {}", message(&payload)));
                        return;
                    }
                    // the variant is gone: its arm owner drops this effect
                    Ok(None) => return,
                    Ok(Some(found)) => found,
                };
                untrack(|| {
                    let mut owners = owners.lock().unwrap();
                    let mut dropped = Vec::new();
                    owners.retain(|id, row_owner| {
                        let kept = keys.contains(id);
                        if !kept {
                            row_owner.cleanup();
                            dropped.push(*id);
                        }
                        kept
                    });
                    for $gone in dropped {
                        $unmount
                    }
                    for $key in keys {
                        if owners.contains_key(&$key) {
                            continue;
                        }
                        let $owner = parent.child();
                        let $handle = list.at_key($key);
                        $mount
                        owners.insert($key, $owner);
                    }
                });
            });
        });
    }};
}

/// The store types, the conversion from a generated page, the view
/// simulation and the checks, for one declaration order.
macro_rules! model {
    ($module:ident, $($types:item)*) => {
        mod $module {
            use super::*;

            $($types)*

            fn page(page: &GenPage) -> Page {
                Page {
                    banner: page.banner,
                    view: match &page.view {
                        GenView::Flat { note, rows } => View::Flat {
                            note: *note,
                            rows: rows.iter().map(|&(id, text)| Row { id, text }).collect(),
                        },
                        GenView::Nested { label, groups } => View::Nested(Payload {
                            label: *label,
                            groups: groups
                                .iter()
                                .map(|(id, tag, rows)| Group {
                                    id: *id,
                                    tag: *tag,
                                    rows: rows.iter().map(|&(id, text)| Row { id, text }).collect(),
                                })
                                .collect(),
                        }),
                        GenView::Empty => View::Empty,
                    },
                }
            }

            fn mount_arm(store: Store<Page>, arm: Owner, rec: &Rec) {
                let rec: Rec = rec.clone();
                #[cfg(not(pt_no_variant_keys))]
                mount_list!(
                    arm.clone(),
                    move || store.view().flat_rows(),
                    rec,
                    |handle, key, owner| { mount_row!(store, owner, handle, "flat", key, text, rec) },
                    |gone| { rec.0.lock().unwrap().mounted.remove(&("flat", gone)); }
                );
                mount_list!(
                    arm,
                    move || store.view().nested_0().map(|payload| payload.groups()),
                    rec,
                    |group, gid, group_owner| {
                        mount_row!(store, group_owner, group, "group", gid, tag, rec);
                        let rows_of = group.clone();
                        mount_list!(
                            group_owner.clone(),
                            move || Some(rows_of.rows()),
                            rec,
                            |row, id, row_owner| {
                                mount_row!(store, row_owner, row, "row", gid * 100 + id, text, rec)
                            },
                            |gone| { rec.0.lock().unwrap().mounted.remove(&("row", gid * 100 + gone)); }
                        );
                    },
                    |gone| {
                        let mut seen = rec.0.lock().unwrap();
                        seen.mounted.remove(&("group", gone));
                        seen.mounted.retain(|(list, key), _| !(*list == "row" && key / 100 == gone));
                    }
                );
            }

            /// Fresh handles by key, for every key the pool can hold.
            fn fresh(store: Store<Page>) -> BTreeMap<(&'static str, u32), u32> {
                let mut out = BTreeMap::new();
                #[cfg(not(pt_no_variant_keys))]
                if let Some(rows) = store.view().flat_rows() {
                    for id in 0..KEYS {
                        if let Some(text) = rows.at_key(id).text().try_get_untracked() {
                            out.insert(("flat", id), text);
                        }
                    }
                }
                if let Some(payload) = store.view().nested_0() {
                    let groups = payload.groups();
                    for gid in 0..KEYS {
                        let group = groups.at_key(gid);
                        if let Some(tag) = group.tag().try_get_untracked() {
                            out.insert(("group", gid), tag);
                            let rows = group.rows();
                            for id in 0..KEYS {
                                if let Some(text) = rows.at_key(id).text().try_get_untracked() {
                                    out.insert(("row", gid * 100 + id), text);
                                }
                            }
                        }
                    }
                }
                out
            }

            /// Runs a case; returns (correctness failures, quietness failures).
            pub fn run(case: &Case) -> (Vec<String>, Vec<String>) {
                quiet_panics();
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .build()
                    .unwrap();
                QUIET.with(|quiet| quiet.set(true));
                let result = runtime.block_on(async {
                    _ = Executor::init_tokio();
                    let root = Owner::new();
                    root.set();
                    let rec = Rec::default();
                    let store = Store::new(page(&case.first));
                    {
                        let rec = rec.clone();
                        let arm_root = root.clone();
                        let variant = Memo::new(move |_| {
                            store.with(|page| std::mem::discriminant(&page.view))
                        });
                        Effect::new_sync(move |previous: Option<Owner>| {
                            let _ = variant.get();
                            if let Some(arm) = previous {
                                arm.cleanup();
                                rec.0.lock().unwrap().mounted.clear();
                            }
                            let arm = arm_root.child();
                            untrack(|| mount_arm(store, arm.clone(), &rec));
                            arm
                        });
                    }
                    settle().await;
                    let mut quiet = Vec::new();
                    let mut before = case.first.clone();
                    for (step, next) in case.patches.iter().enumerate() {
                        let was = expected(&before);
                        let mounted_before: HashSet<_> =
                            rec.0.lock().unwrap().mounted.keys().copied().collect();
                        rec.0.lock().unwrap().runs.clear();
                        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| store.patch(page(next)))) {
                            rec.bad(format!("patch {step} panicked: {}", message(&payload)));
                            break;
                        }
                        settle().await;
                        let want = expected(next);
                        let seen = rec.0.lock().unwrap();
                        let mounted: BTreeMap<_, _> =
                            seen.mounted.iter().map(|(k, v)| (*k, *v)).collect();
                        let want_mounted: BTreeMap<_, _> =
                            want.iter().map(|(k, v)| (*k, Some(*v))).collect();
                        if mounted != want_mounted {
                            let bad = format!(
                                "patch {step}: mounted rows read {mounted:?}, the value holds {want_mounted:?}"
                            );
                            drop(seen);
                            rec.bad(bad);
                        } else {
                            for (key, runs) in &seen.runs {
                                if mounted_before.contains(key)
                                    && was.get(key).is_some()
                                    && was.get(key) == want.get(key)
                                {
                                    quiet.push(format!(
                                        "patch {step}: {} {} reran {runs}x with its value unchanged",
                                        key.0, key.1
                                    ));
                                }
                            }
                            drop(seen);
                        }
                        match catch_unwind(AssertUnwindSafe(|| fresh(store))) {
                            Err(payload) => rec.bad(format!(
                                "patch {step}: a fresh at_key read panicked: {}",
                                message(&payload)
                            )),
                            Ok(found) if found != want => rec.bad(format!(
                                "patch {step}: fresh at_key reads {found:?}, the value holds {want:?}"
                            )),
                            Ok(_) => {}
                        }
                        if !rec.0.lock().unwrap().bad.is_empty() {
                            break;
                        }
                        before = next.clone();
                    }
                    let bad = std::mem::take(&mut rec.0.lock().unwrap().bad);
                    drop(root);
                    (bad, quiet)
                });
                QUIET.with(|quiet| quiet.set(false));
                result
            }
        }
    };
}

/// Keys drawn from this pool, so rows leave and come back.
const KEYS: u32 = 4;

model!(
    list_first,
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Page {
        pub view: View,
        pub banner: u32,
    }
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub enum View {
        Flat {
            #[cfg_attr(not(pt_no_variant_keys), store(key: u32 = |row| row.id))]
            rows: Vec<Row>,
            note: u32,
        },
        Nested(Payload),
        Empty,
    }
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Payload {
        #[store(key: u32 = |group| group.id)]
        pub groups: Vec<Group>,
        pub label: u32,
    }
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Group {
        pub id: u32,
        #[store(key: u32 = |row| row.id)]
        pub rows: Vec<Row>,
        pub tag: u32,
    }
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Row {
        pub id: u32,
        pub text: u32,
    }
);

model!(
    sibling_first,
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Page {
        pub banner: u32,
        pub view: View,
    }
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub enum View {
        Flat {
            note: u32,
            #[cfg_attr(not(pt_no_variant_keys), store(key: u32 = |row| row.id))]
            rows: Vec<Row>,
        },
        Nested(Payload),
        Empty,
    }
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Payload {
        pub label: u32,
        #[store(key: u32 = |group| group.id)]
        pub groups: Vec<Group>,
    }
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Group {
        pub id: u32,
        pub tag: u32,
        #[store(key: u32 = |row| row.id)]
        pub rows: Vec<Row>,
    }
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Row {
        pub id: u32,
        pub text: u32,
    }
);

fn run(case: &Case) -> (Vec<String>, Vec<String>) {
    if case.list_first {
        list_first::run(case)
    } else {
        sibling_first::run(case)
    }
}

/// Rows with distinct keys from the pool, in a random order.
fn rows() -> impl Strategy<Value = Vec<(u32, u32)>> {
    prop::collection::btree_map(0..KEYS, 0u32..3, 0..=KEYS as usize)
        .prop_map(|rows| rows.into_iter().collect::<Vec<_>>())
        .prop_shuffle()
}

fn view() -> impl Strategy<Value = GenView> {
    prop_oneof![
        3 => (0u32..2, rows()).prop_map(|(note, rows)| GenView::Flat { note, rows }),
        3 => (
            0u32..2,
            prop::collection::btree_map(0..KEYS, (0u32..2, rows()), 0..=3usize)
                .prop_map(|groups| groups
                    .into_iter()
                    .map(|(id, (tag, rows))| (id, tag, rows))
                    .collect::<Vec<_>>())
                .prop_shuffle(),
        )
            .prop_map(|(label, groups)| GenView::Nested { label, groups }),
        1 => Just(GenView::Empty),
    ]
}

fn gen_page() -> impl Strategy<Value = GenPage> {
    (0u32..2, view()).prop_map(|(banner, view)| GenPage { banner, view })
}

fn case() -> impl Strategy<Value = Case> {
    // PT_ORDER=list or PT_ORDER=sibling pins the declaration order
    let order = match std::env::var("PT_ORDER").as_deref() {
        Ok("list") => Just(true).boxed(),
        Ok("sibling") => Just(false).boxed(),
        _ => any::<bool>().boxed(),
    };
    (order, gen_page(), prop::collection::vec(gen_page(), 1..6)).prop_map(
        |(list_first, first, patches)| Case {
            list_first,
            first,
            patches,
        },
    )
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: std::env::var("PT_CASES").ok().and_then(|n| n.parse().ok()).unwrap_or(512),
        failure_persistence: None,
        .. ProptestConfig::default()
    })]

    #[test]
    fn patching_keeps_mounted_rows_correct(case in case()) {
        let (bad, _) = run(&case);
        prop_assert!(bad.is_empty(), "{bad:#?}");
    }

    #[test]
    fn patching_leaves_unchanged_rows_quiet(case in case()) {
        let (bad, quiet) = run(&case);
        prop_assume!(bad.is_empty());
        prop_assert!(quiet.is_empty(), "{quiet:#?}");
    }
}

/// The field-order case, written by hand: a sibling declared before the
/// keyed list, a whole-store reader in each row, and a patch that removes
/// a row and changes the sibling.
fn removal_with_sibling_change(list_first: bool) -> Case {
    let page = |label, rows: Vec<(u32, u32)>| GenPage {
        banner: 0,
        view: GenView::Nested {
            label,
            groups: vec![(1, 0, rows)],
        },
    };
    Case {
        list_first,
        first: page(0, vec![(1, 0), (2, 0)]),
        patches: vec![page(1, vec![(2, 0)])],
    }
}

#[test]
fn removal_with_a_sibling_change_list_first() {
    let (bad, _) = run(&removal_with_sibling_change(true));
    assert!(bad.is_empty(), "{bad:#?}");
}

#[test]
fn removal_with_a_sibling_change_sibling_first() {
    let (bad, _) = run(&removal_with_sibling_change(false));
    assert!(bad.is_empty(), "{bad:#?}");
}

/// Shrunk by the proptest above: a variant left for another and patched
/// again, with every list empty.
fn variant_flip_with_empty_lists() -> Case {
    let flat = GenPage {
        banner: 0,
        view: GenView::Flat {
            note: 0,
            rows: vec![],
        },
    };
    let nested = GenPage {
        banner: 0,
        view: GenView::Nested {
            label: 0,
            groups: vec![],
        },
    };
    Case {
        list_first: true,
        first: flat.clone(),
        patches: vec![flat, nested.clone(), nested],
    }
}

#[test]
fn a_variant_flip_with_empty_lists_patches_again() {
    let (bad, _) = run(&variant_flip_with_empty_lists());
    assert!(bad.is_empty(), "{bad:#?}");
}

/// Shrunk by the proptest above: one patch removes a row and changes a
/// kept row of the same list, the list declared first.
fn removal_with_an_edit_in_the_same_list() -> Case {
    let flat = |rows: Vec<(u32, u32)>| GenPage {
        banner: 0,
        view: GenView::Flat { note: 0, rows },
    };
    Case {
        list_first: true,
        first: flat(vec![(0, 1), (2, 0)]),
        patches: vec![flat(vec![(0, 0)])],
    }
}

#[test]
fn a_removal_with_an_edit_in_the_same_list() {
    let (bad, _) = run(&removal_with_an_edit_in_the_same_list());
    assert!(bad.is_empty(), "{bad:#?}");
}
