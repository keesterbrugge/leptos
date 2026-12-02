//! A wider model-based test of keyed store fields under a mounted view.
//!
//! A fixed family of store shapes, each in two declaration orders (keyed
//! lists first, or after their sibling fields):
//! - `page`: a struct holding an enum; one variant holds a keyed list in a
//!   named field, another a payload struct with a keyed list of groups,
//!   each group holding a keyed list of rows (depth 3);
//! - `shop`: a struct with an unkeyed `Vec`, an `Option` and a keyed list
//!   of carts; each cart holds an enum whose variants hold a keyed list in
//!   a named field and in an unnamed field (an enum-held list inside a
//!   keyed row).
//!
//! Each case runs random operations against the store and, in parallel,
//! against a plain model value: whole `patch` and `set`, `update`, a write
//! through a field or through a keyed row (`at_key`), `patch` on a nested
//! keyed list, a batch of several operations with no settling between,
//! and dropping a mounted row's extra readers, as a view drops handles.
//!
//! The simulated view mounts rows as `<For>` does, an arm per enum
//! variant, and per row: a narrow reader of its own value (with the handle
//! taken when the row was mounted), and some of: a whole-store reader, a
//! sibling-field reader, a parent-row reader. Each list also has a keyed
//! iterating reader and an unkeyed (`iter_unkeyed`) iterating reader.
//!
//! Invariants checked after every step, for any shape:
//! 1. no panic; the documented "accessed an enum field that is no longer
//!    matched" panic is counted apart;
//! 2. no reader runs while its row's key is absent;
//! 3. every live read (mounted rows, iterating readers, fresh `at_key`
//!    reads) equals the same path in the model;
//! 4. a handle taken before the step resolves to its own key's row, which
//!    is what a correct key map gives (the key map itself is not public);
//! 5. performance, a separate test: a narrow, sibling or parent reader
//!    does not run when nothing it read changed.
//!
//! `PROPTEST_CASES` sets the number of cases per test (default 1024).
//! `RUSTFLAGS="--cfg pt_no_variant_keys"` builds it for a reactive_stores
//! that does not key lists held directly by an enum variant (lists held so
//! are then patched but not mounted).
#![allow(unexpected_cfgs)]

use any_spawner::Executor;
use proptest::prelude::*;
use reactive_graph::{
    computed::Memo,
    effect::Effect,
    graph::untrack,
    owner::Owner,
    traits::{Get, GetUntracked, Set, Update, With},
};
#[allow(unused_imports)]
use reactive_stores::{Patch, Store, StoreField, StoreFieldIterator};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    panic::{catch_unwind, AssertUnwindSafe},
    sync::{Arc, Mutex, Once},
    time::Duration,
};

const KEYS: u32 = 4;
const VARIANT_GONE: &str = "accessed an enum field that is no longer matched";

/// A row's place in a shape: which list, and its key (with the parent's
/// key folded in for a nested list).
type Slot = (&'static str, u32);

#[derive(Default)]
struct Seen {
    bad: Vec<String>,
    variant_gone: u32,
    cross_write: u32,
    /// mounted rows and what their narrow reader last read
    mounted: HashMap<Slot, Option<u32>>,
    /// mounted rows' extra readers, by row
    extras: HashMap<Slot, Owner>,
    /// reader runs since the last step: (row, reader kind)
    runs: HashMap<(Slot, &'static str), u32>,
    /// what each iterating reader last read: (list, parent key, kind)
    iterated: HashMap<(&'static str, u32, &'static str), Vec<u32>>,
    /// readers that ran with their row's key absent, since the last step
    absent: Vec<(Slot, &'static str)>,
    /// row readers that panicked other than with `VARIANT_GONE`, since the
    /// last step: classified like `absent`, by what the step did
    row_panics: Vec<(Slot, &'static str, String)>,
}

#[derive(Clone, Default)]
struct Rec(Arc<Mutex<Seen>>);

impl Rec {
    fn bad(&self, what: String) {
        self.0.lock().unwrap().bad.push(what);
    }
    fn panicked(&self, what: &str, payload: Box<dyn std::any::Any + Send>) {
        let text = message(&payload);
        let mut seen = self.0.lock().unwrap();
        if text.contains(VARIANT_GONE) {
            seen.variant_gone += 1;
        } else {
            seen.bad.push(format!("{what} panicked: {text}"));
        }
    }
    /// A row reader's panic. A read through a payload handle of a variant
    /// that no longer matches reports the field as absent, and `get` on an
    /// absent field panics with the generic disposed-value message: that
    /// case is told apart by the step, as an absent read is.
    fn row_panicked(&self, slot: Slot, kind: &'static str, payload: Box<dyn std::any::Any + Send>) {
        let text = message(&payload);
        let mut seen = self.0.lock().unwrap();
        if text.contains(VARIANT_GONE) {
            seen.variant_gone += 1;
        } else {
            seen.row_panics.push((slot, kind, text));
        }
    }
    fn absent(&self, slot: Slot, kind: &'static str) {
        self.0.lock().unwrap().absent.push((slot, kind));
    }
    fn ran(&self, slot: Slot, kind: &'static str) {
        *self.0.lock().unwrap().runs.entry((slot, kind)).or_default() += 1;
    }
}

fn message(payload: &Box<dyn std::any::Any + Send>) -> String {
    payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
        .unwrap_or_default()
}

thread_local! {
    static QUIET: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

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

async fn settle() {
    for _ in 0..8 {
        tokio::time::sleep(Duration::from_micros(10)).await;
    }
}

/// Which extra readers a row gets, from the case's seed and the row.
fn extras_for(seed: u64, slot: Slot) -> u8 {
    let mut h = seed ^ 0x9e37_79b9_7f4a_7c15;
    for b in slot.0.bytes() {
        h = h.wrapping_mul(31).wrapping_add(b as u64);
    }
    h = h.wrapping_mul(31).wrapping_add(slot.1 as u64);
    (h >> 7) as u8 & 0b111
}

/// Mounts a row: its narrow reader under `$owner`, and its extra readers
/// (whole store, sibling, parent) under a child owner that a `Drop` step
/// can clean up.
macro_rules! mount_row {
    ($store:expr, $seed:expr, $owner:expr, $handle:expr, $slot:expr, $field:ident, $rec:ident,
     sibling: $sibling:expr, parent: $parent:expr) => {{
        let store = $store;
        let slot: Slot = $slot;
        let rec: Rec = $rec.clone();
        rec.0.lock().unwrap().mounted.insert(slot, None);
        let narrow = $handle.clone();
        $owner.with(|| {
            let rec = rec.clone();
            Effect::new_sync(move |_| {
                rec.ran(slot, "narrow");
                match catch_unwind(AssertUnwindSafe(|| narrow.$field().try_get())) {
                    Err(p) => rec.row_panicked(slot, "narrow", p),
                    Ok(None) => rec.absent(slot, "narrow"),
                    Ok(Some(value)) => {
                        if let Some(last) = rec.0.lock().unwrap().mounted.get_mut(&slot) {
                            *last = Some(value);
                        }
                    }
                }
            });
        });
        let mask = extras_for($seed, slot);
        let extras = $owner.child();
        extras.with(|| {
            if mask & 1 != 0 {
                let rec = rec.clone();
                let own = $handle.clone();
                Effect::new_sync(move |_| {
                    match catch_unwind(AssertUnwindSafe(|| {
                        store.with(|_| ());
                        own.$field().try_get()
                    })) {
                        Err(p) => rec.row_panicked(slot, "whole-store", p),
                        Ok(None) => rec.absent(slot, "whole-store"),
                        Ok(Some(_)) => {}
                    }
                });
            }
            if mask & 2 != 0 {
                let rec = rec.clone();
                let own = $handle.clone();
                let sibling = $sibling;
                Effect::new_sync(move |_| {
                    rec.ran(slot, "sibling");
                    match catch_unwind(AssertUnwindSafe(|| {
                        sibling();
                        own.$field().try_get_untracked()
                    })) {
                        Err(p) => rec.row_panicked(slot, "sibling", p),
                        Ok(None) => rec.absent(slot, "sibling"),
                        Ok(Some(_)) => {}
                    }
                });
            }
            if mask & 4 != 0 {
                let rec = rec.clone();
                let own = $handle.clone();
                let parent = $parent;
                Effect::new_sync(move |_| {
                    rec.ran(slot, "parent");
                    match catch_unwind(AssertUnwindSafe(|| {
                        parent();
                        own.$field().try_get_untracked()
                    })) {
                        Err(p) => rec.row_panicked(slot, "parent", p),
                        Ok(None) => rec.absent(slot, "parent"),
                        Ok(Some(_)) => {}
                    }
                });
            }
        });
        rec.0.lock().unwrap().extras.insert(slot, extras);
    }};
}

/// Mounts a keyed list as `<For>` does, plus a keyed iterating reader and
/// an unkeyed iterating reader of `$field` over the whole list.
macro_rules! mount_list {
    ($parent:expr, $name:expr, $pkey:expr, $get:expr, $field:ident, $rec:ident,
     |$handle:ident, $key:ident, $owner:ident| $mount:block, |$gone:ident| $unmount:block) => {{
        let parent: Owner = $parent;
        let $rec: Rec = $rec.clone();
        let rec: Rec = $rec.clone();
        let name: &'static str = $name;
        let pkey: u32 = $pkey;
        let get = $get;
        let owners: Arc<Mutex<HashMap<u32, Owner>>> = Default::default();
        let rows_parent = parent.clone();
        parent.with(move || {
            {
                let rec = rec.clone();
                let get = get.clone();
                Effect::new_sync(move |_| {
                    match catch_unwind(AssertUnwindSafe(|| {
                        let list = get()?;
                        Some(list.into_iter().map(|row| row.$field().try_get()).collect::<Vec<_>>())
                    })) {
                        Err(p) => rec.panicked(&format!("{name} {pkey} keyed iterator"), p),
                        Ok(None) => {}
                        Ok(Some(values)) => {
                            if values.iter().any(Option::is_none) {
                                rec.bad(format!("{name} {pkey}: keyed iterator read a row with its key absent"));
                            }
                            rec.0.lock().unwrap().iterated.insert(
                                (name, pkey, "keyed"),
                                values.into_iter().flatten().collect(),
                            );
                        }
                    }
                });
            }
            {
                let rec = rec.clone();
                let get = get.clone();
                Effect::new_sync(move |_| {
                    match catch_unwind(AssertUnwindSafe(|| {
                        let list = get()?;
                        Some(list.iter_unkeyed().map(|row| row.$field().try_get()).collect::<Vec<_>>())
                    })) {
                        Err(p) => rec.panicked(&format!("{name} {pkey} unkeyed iterator"), p),
                        Ok(None) => {}
                        Ok(Some(values)) => {
                            if values.iter().any(Option::is_none) {
                                rec.bad(format!("{name} {pkey}: unkeyed iterator read a missing row"));
                            }
                            rec.0.lock().unwrap().iterated.insert(
                                (name, pkey, "unkeyed"),
                                values.into_iter().flatten().collect(),
                            );
                        }
                    }
                });
            }
            let parent = rows_parent;
            Effect::new_sync(move |_| {
                let read = catch_unwind(AssertUnwindSafe(|| {
                    let list = get()?;
                    list.track_field();
                    let keys: Vec<u32> = list.reader()?.iter().map(|row| row.id).collect();
                    Some((list, keys))
                }));
                let (list, keys) = match read {
                    Err(p) => {
                        rec.panicked(&format!("{name} {pkey} list"), p);
                        return;
                    }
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

/// Forgets every mounted row whose slot matches.
fn forget(rec: &Rec, matches: impl Fn(&Slot) -> bool) {
    let mut seen = rec.0.lock().unwrap();
    seen.mounted.retain(|slot, _| !matches(slot));
    seen.extras.retain(|slot, _| !matches(slot));
}

// ---------------------------------------------------------------- page

#[derive(Debug, Clone, PartialEq)]
struct GPage {
    banner: u32,
    view: GView,
}

#[derive(Debug, Clone, PartialEq)]
enum GView {
    Flat { note: u32, rows: Vec<(u32, u32)> },
    Nested { label: u32, groups: Vec<(u32, u32, Vec<(u32, u32)>)> },
    Empty,
}

/// One step on the page shape.
#[derive(Debug, Clone)]
enum PageOp {
    Patch(GPage),
    Set(GPage),
    /// `update` the whole value to change the banner
    UpdateBanner(u32),
    /// `set` through the banner field
    SetBanner(u32),
    /// `set` a flat row's text through `at_key`
    SetFlat(u32, u32),
    /// `set` a group's tag through `at_key`
    SetTag(u32, u32),
    /// `patch` one group's keyed rows
    PatchGroupRows(u32, Vec<(u32, u32)>),
    /// `patch` the flat keyed list
    PatchFlat(Vec<(u32, u32)>),
    /// drop a mounted row's extra readers
    Drop(&'static str, u32),
    Batch(Vec<PageOp>),
}

fn page_expected(page: &GPage) -> BTreeMap<Slot, u32> {
    let mut out = BTreeMap::new();
    match &page.view {
        GView::Flat { rows, .. } => {
            if cfg!(not(pt_no_variant_keys)) {
                for &(id, text) in rows {
                    out.insert(("flat", id), text);
                }
            }
        }
        GView::Nested { groups, .. } => {
            for (gid, tag, rows) in groups {
                out.insert(("group", *gid), *tag);
                for &(id, text) in rows {
                    out.insert(("row", gid * 100 + id), text);
                }
            }
        }
        GView::Empty => {}
    }
    out
}

fn page_lists(page: &GPage) -> BTreeMap<(&'static str, u32), Vec<u32>> {
    let mut out = BTreeMap::new();
    match &page.view {
        GView::Flat { rows, .. } => {
            if cfg!(not(pt_no_variant_keys)) {
                out.insert(("flat", 0), rows.iter().map(|r| r.1).collect());
            }
        }
        GView::Nested { groups, .. } => {
            out.insert(("groups", 0), groups.iter().map(|g| g.1).collect());
            for (gid, _, rows) in groups {
                out.insert(("rows", *gid), rows.iter().map(|r| r.1).collect());
            }
        }
        GView::Empty => {}
    }
    out
}

/// Applies a step to the model; `None` when it does not apply.
fn page_apply(model: &mut GPage, op: &PageOp) -> Option<()> {
    match op {
        PageOp::Patch(next) | PageOp::Set(next) => *model = next.clone(),
        PageOp::UpdateBanner(b) | PageOp::SetBanner(b) => model.banner = *b,
        PageOp::SetFlat(id, text) => match &mut model.view {
            GView::Flat { rows, .. } => rows.iter_mut().find(|r| r.0 == *id)?.1 = *text,
            _ => return None,
        },
        PageOp::SetTag(gid, tag) => match &mut model.view {
            GView::Nested { groups, .. } => groups.iter_mut().find(|g| g.0 == *gid)?.1 = *tag,
            _ => return None,
        },
        PageOp::PatchGroupRows(gid, new) => match &mut model.view {
            GView::Nested { groups, .. } => groups.iter_mut().find(|g| g.0 == *gid)?.2 = new.clone(),
            _ => return None,
        },
        PageOp::PatchFlat(new) => match &mut model.view {
            GView::Flat { rows, .. } => *rows = new.clone(),
            _ => return None,
        },
        PageOp::Drop(..) => {}
        PageOp::Batch(ops) => {
            for op in ops {
                page_apply(model, op);
            }
        }
    }
    Some(())
}

/// The reads a step changes, for the quietness check: (slot, kind).
fn page_readers_changed(before: &GPage, after: &GPage, slot: Slot, kind: &str) -> bool {
    match kind {
        "narrow" => page_expected(before).get(&slot) != page_expected(after).get(&slot),
        "sibling" => match slot.0 {
            // flat rows read the note, groups and rows read the label
            "flat" => sibling_flat(before) != sibling_flat(after),
            _ => sibling_nested(before) != sibling_nested(after),
        },
        // flat rows and groups read the banner; rows read their group's tag
        "parent" => match slot.0 {
            "row" => {
                page_expected(before).get(&("group", slot.1 / 100))
                    != page_expected(after).get(&("group", slot.1 / 100))
            }
            _ => before.banner != after.banner,
        },
        _ => true,
    }
}

fn sibling_flat(page: &GPage) -> Option<u32> {
    match page.view {
        GView::Flat { note, .. } => Some(note),
        _ => None,
    }
}

fn sibling_nested(page: &GPage) -> Option<u32> {
    match page.view {
        GView::Nested { label, .. } => Some(label),
        _ => None,
    }
}

macro_rules! page_model {
    ($module:ident, $($types:item)*) => {
        mod $module {
            use super::*;

            $($types)*

            fn value(page: &GPage) -> Page {
                Page {
                    banner: page.banner,
                    view: match &page.view {
                        GView::Flat { note, rows } => View::Flat {
                            note: *note,
                            rows: rows.iter().map(|&(id, text)| Row { id, text }).collect(),
                        },
                        GView::Nested { label, groups } => View::Nested(Payload {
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
                        GView::Empty => View::Empty,
                    },
                }
            }

            fn rows(rows: &[(u32, u32)]) -> Vec<Row> {
                rows.iter().map(|&(id, text)| Row { id, text }).collect()
            }

            fn mount_arm(store: Store<Page>, seed: u64, arm: Owner, rec: &Rec) {
                let rec: Rec = rec.clone();
                #[cfg(not(pt_no_variant_keys))]
                mount_list!(
                    arm.clone(), "flat", 0, move || store.view().flat_rows(), text, rec,
                    |handle, key, owner| {
                        let note = untrack(|| store.view().flat_note());
                        mount_row!(store, seed, owner, handle, ("flat", key), text, rec,
                            sibling: move || { note.as_ref().map(|n| n.get()); },
                            parent: move || { store.banner().get(); })
                    },
                    |gone| { forget(&rec, |s| *s == ("flat", gone)); }
                );
                mount_list!(
                    arm, "groups", 0, move || store.view().nested_0().map(|p| p.groups()), tag, rec,
                    |group, gid, group_owner| {
                        let label = untrack(|| store.view().nested_0()).map(|p| p.label());
                        let label_of_rows = label.clone();
                        mount_row!(store, seed, group_owner, group, ("group", gid), tag, rec,
                            sibling: move || { label.as_ref().map(|l| l.get()); },
                            parent: move || { store.banner().get(); });
                        let rows_of = group.clone();
                        let tag_of = group.clone();
                        mount_list!(
                            group_owner.clone(), "rows", gid, move || Some(rows_of.clone().rows()), text, rec,
                            |row, id, row_owner| {
                                let tag_of = tag_of.clone();
                                let label = label_of_rows.clone();
                                mount_row!(store, seed, row_owner, row, ("row", gid * 100 + id), text, rec,
                                    sibling: move || { label.as_ref().map(|l| l.get()); },
                                    parent: move || { tag_of.tag().try_get(); })
                            },
                            |gone| { forget(&rec, |s| *s == ("row", gid * 100 + gone)); }
                        );
                    },
                    |gone| {
                        forget(&rec, |s| *s == ("group", gone) || (s.0 == "row" && s.1 / 100 == gone));
                    }
                );
            }

            fn fresh(store: Store<Page>) -> BTreeMap<Slot, u32> {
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

            fn apply(store: Store<Page>, rec: &Rec, op: &PageOp) {
                match op {
                    PageOp::Patch(next) => store.patch(value(next)),
                    PageOp::Set(next) => store.set(value(next)),
                    PageOp::UpdateBanner(b) => store.update(|page| page.banner = *b),
                    PageOp::SetBanner(b) => store.banner().set(*b),
                    #[cfg(not(pt_no_variant_keys))]
                    PageOp::SetFlat(id, text) => {
                        if let Some(rows) = store.view().flat_rows() {
                            rows.at_key(*id).text().set(*text);
                        }
                    }
                    #[cfg(pt_no_variant_keys)]
                    PageOp::SetFlat(..) => {}
                    PageOp::SetTag(gid, tag) => {
                        if let Some(p) = store.view().nested_0() {
                            p.groups().at_key(*gid).tag().set(*tag);
                        }
                    }
                    PageOp::PatchGroupRows(gid, new) => {
                        if let Some(p) = store.view().nested_0() {
                            p.groups().at_key(*gid).rows().patch(rows(new));
                        }
                    }
                    #[cfg(not(pt_no_variant_keys))]
                    PageOp::PatchFlat(new) => {
                        if let Some(list) = store.view().flat_rows() {
                            list.patch(rows(new));
                        }
                    }
                    #[cfg(pt_no_variant_keys)]
                    PageOp::PatchFlat(..) => {}
                    PageOp::Drop(list, key) => {
                        if let Some(extras) = rec.0.lock().unwrap().extras.remove(&(*list, *key)) {
                            extras.cleanup();
                        }
                    }
                    PageOp::Batch(ops) => {
                        for op in ops {
                            apply(store, rec, op);
                        }
                    }
                }
            }

            pub fn run(seed: u64, first: &GPage, ops: &[PageOp]) -> Outcome {
                run_case(seed, first, ops, value, mount_arm, fresh, apply,
                    |page: &Page| std::mem::discriminant(&page.view))
            }
        }
    };
}

/// What a case found.
#[derive(Debug, Default)]
struct Outcome {
    bad: Vec<String>,
    variant_gone: u32,
    /// readers woken by one write of a batch that ran after a later write
    /// of the same batch removed their row
    cross_write: u32,
    loud: Vec<String>,
}

/// Runs one case against one store type: mounts the view, applies each
/// step to the store and to the model, and checks the invariants.
#[allow(clippy::too_many_arguments)]
fn run_case<G, S, Op, D>(
    seed: u64,
    first: &G,
    ops: &[Op],
    value: fn(&G) -> S,
    mount_arm: fn(Store<S>, u64, Owner, &Rec),
    fresh: fn(Store<S>) -> BTreeMap<Slot, u32>,
    apply: fn(Store<S>, &Rec, &Op),
    variant: fn(&S) -> D,
) -> Outcome
where
    G: Shape<Op = Op> + Clone,
    Op: Clone,
    S: Send + Sync + 'static,
    D: Clone + PartialEq + Send + Sync + 'static,
    Op: std::fmt::Debug,
{
    quiet_panics();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    QUIET.with(|quiet| quiet.set(true));
    let outcome = runtime.block_on(async {
        _ = Executor::init_tokio();
        let root = Owner::new();
        root.set();
        let rec = Rec::default();
        let store = Store::new(value(first));
        {
            let rec = rec.clone();
            let arm_root = root.clone();
            let which = Memo::new(move |_| store.with(variant));
            Effect::new_sync(move |previous: Option<Owner>| {
                let _ = which.get();
                if let Some(arm) = previous {
                    arm.cleanup();
                    let mut seen = rec.0.lock().unwrap();
                    seen.mounted.retain(|slot, _| G::outside_arm(slot));
                    seen.extras.retain(|slot, _| G::outside_arm(slot));
                }
                let arm = arm_root.child();
                untrack(|| mount_arm(store, seed, arm.clone(), &rec));
                arm
            });
        }
        settle().await;
        {
            let mut seen = rec.0.lock().unwrap();
            for (slot, kind) in std::mem::take(&mut seen.absent) {
                seen.bad.push(format!("mount: {slot:?} {kind} reader ran with its key absent"));
            }
            for (slot, kind, text) in std::mem::take(&mut seen.row_panics) {
                seen.bad.push(format!("mount: {slot:?} {kind} reader panicked: {text}"));
            }
        }
        let mut model = first.clone();
        let mut loud = Vec::new();
        for (step, op) in ops.iter().enumerate() {
            let before = model.clone();
            if model.apply(op).is_none() {
                continue;
            }
            let returned = left_and_came_back(&before, op);
            let mounted_before: HashSet<Slot> =
                rec.0.lock().unwrap().mounted.keys().copied().collect();
            rec.0.lock().unwrap().runs.clear();
            if let Err(p) = catch_unwind(AssertUnwindSafe(|| apply(store, &rec, op))) {
                rec.panicked(&format!("step {step} {op:?}"), p);
                break;
            }
            settle().await;
            let want = model.expected();
            {
                let mut seen = rec.0.lock().unwrap();
                for (slot, kind, text) in std::mem::take(&mut seen.row_panics) {
                    let (was, now) = (before.variant_of(&slot), model.variant_of(&slot));
                    if was.is_some() && now.is_some() && was != now
                        && text.contains("has already been disposed")
                    {
                        // a read of a payload handle of an arm whose variant
                        // changed, before its arm was dropped: the documented
                        // case, now reported as absent rather than by the
                        // projection's panic
                        seen.variant_gone += 1;
                    } else {
                        seen.bad.push(format!("step {step} {op:?}: {slot:?} {kind} reader panicked: {text}"));
                    }
                }
                for (slot, kind) in std::mem::take(&mut seen.absent) {
                    let (was, now) = (before.variant_of(&slot), model.variant_of(&slot));
                    if was.is_some() && now.is_some() && was != now {
                        // a row of an arm whose variant changed, read before
                        // its arm was dropped: the documented case
                        seen.variant_gone += 1;
                    } else if G::writes(op) > 1 {
                        // woken by an earlier write of the batch, run after a
                        // later one removed its row: effects run in the order
                        // they were woken, across writes
                        seen.cross_write += 1;
                    } else {
                        seen.bad.push(format!(
                            "step {step} {op:?}: {slot:?} {kind} reader ran with its key absent"
                        ));
                    }
                }
                let seen = seen;
                let mounted: BTreeMap<Slot, Option<u32>> =
                    seen.mounted.iter().map(|(k, v)| (*k, *v)).collect();
                let want_mounted: BTreeMap<Slot, Option<u32>> =
                    want.iter().map(|(k, v)| (*k, Some(*v))).collect();
                let mut bad = Vec::new();
                if mounted != want_mounted {
                    bad.push(format!(
                        "step {step}: mounted rows read {mounted:?}, the model holds {want_mounted:?}"
                    ));
                }
                for (list, values) in model.lists() {
                    for kind in ["keyed", "unkeyed"] {
                        let got = seen.iterated.get(&(list.0, list.1, kind));
                        if got != Some(&values) {
                            bad.push(format!(
                                "step {step}: {kind} iterator of {list:?} read {got:?}, the model holds {values:?}"
                            ));
                        }
                    }
                }
                for ((slot, kind), runs) in &seen.runs {
                    // one notification per write: a value changed and
                    // changed back inside a batch wakes its readers anyway
                    if !G::whole_write(op)
                        && G::writes(op) == 1
                        && !returned.contains(slot)
                        && before.variant_of(slot) == model.variant_of(slot)
                        && mounted_before.contains(slot)
                        && before.expected().contains_key(slot)
                        && model.expected().contains_key(slot)
                        && !G::changed(&before, &model, *slot, kind)
                    {
                        loud.push(format!(
                            "step {step} {op:?}: {slot:?} {kind} reader ran {runs}x with nothing it read changed"
                        ));
                    }
                }
                drop(seen);
                for b in bad {
                    rec.bad(b);
                }
            }
            match catch_unwind(AssertUnwindSafe(|| fresh(store))) {
                Err(p) => rec.panicked(&format!("step {step} fresh at_key read"), p),
                Ok(found) if found != want => rec.bad(format!(
                    "step {step}: fresh at_key reads {found:?}, the model holds {want:?}"
                )),
                Ok(_) => {}
            }
            if !rec.0.lock().unwrap().bad.is_empty() {
                break;
            }
        }
        let mut seen = rec.0.lock().unwrap();
        let outcome = Outcome {
            bad: std::mem::take(&mut seen.bad),
            variant_gone: seen.variant_gone,
            cross_write: seen.cross_write,
            loud,
        };
        drop(seen);
        drop(root);
        outcome
    });
    QUIET.with(|quiet| quiet.set(false));
    outcome
}

/// A shape's model value.
trait Shape {
    type Op;
    fn apply(&mut self, op: &Self::Op) -> Option<()>;
    fn expected(&self) -> BTreeMap<Slot, u32>;
    fn lists(&self) -> BTreeMap<(&'static str, u32), Vec<u32>>;
    fn changed(before: &Self, after: &Self, slot: Slot, kind: &str) -> bool;
    /// Rows mounted outside the enum arm the root effect redraws.
    fn outside_arm(slot: &Slot) -> bool;
    /// The variant holding a row's list, while its parent row exists.
    fn variant_of(&self, slot: &Slot) -> Option<u8>;
    /// Whether a step writes through `set` or `update`, which notify by
    /// design whether or not the value changed, and wake every reader
    /// below the written field.
    fn whole_write(op: &Self::Op) -> bool;
    /// How many store writes a step makes.
    fn writes(op: &Self::Op) -> usize;
    /// The writes of a step, in order.
    fn parts(op: &Self::Op) -> Vec<Self::Op>;
}

/// Rows present before and after a step but absent between two of its
/// writes: a row that left and came back is notified once by design.
fn left_and_came_back<G: Shape + Clone>(before: &G, op: &G::Op) -> HashSet<Slot> {
    let start = before.expected();
    let mut state = before.clone();
    let mut gone = HashSet::new();
    for part in G::parts(op) {
        state.apply(&part);
        let now = state.expected();
        gone.extend(start.keys().filter(|slot| !now.contains_key(slot)).copied());
    }
    let end = state.expected();
    gone.retain(|slot| end.contains_key(slot));
    gone
}

impl Shape for GPage {
    type Op = PageOp;
    fn variant_of(&self, _: &Slot) -> Option<u8> {
        Some(match self.view {
            GView::Flat { .. } => 0,
            GView::Nested { .. } => 1,
            GView::Empty => 2,
        })
    }
    fn parts(op: &PageOp) -> Vec<PageOp> {
        match op {
            PageOp::Batch(ops) => ops.iter().flat_map(Self::parts).collect(),
            other => vec![other.clone()],
        }
    }
    fn writes(op: &PageOp) -> usize {
        match op {
            PageOp::Batch(ops) => ops.iter().map(Self::writes).sum(),
            PageOp::Drop(..) => 0,
            _ => 1,
        }
    }
    fn whole_write(op: &PageOp) -> bool {
        match op {
            PageOp::Set(_)
            | PageOp::UpdateBanner(_)
            | PageOp::SetBanner(_)
            | PageOp::SetFlat(..)
            | PageOp::SetTag(..) => true,
            PageOp::Batch(ops) => ops.iter().any(Self::whole_write),
            _ => false,
        }
    }
    fn apply(&mut self, op: &PageOp) -> Option<()> {
        page_apply(self, op)
    }
    fn expected(&self) -> BTreeMap<Slot, u32> {
        page_expected(self)
    }
    fn lists(&self) -> BTreeMap<(&'static str, u32), Vec<u32>> {
        page_lists(self)
    }
    fn changed(before: &Self, after: &Self, slot: Slot, kind: &str) -> bool {
        page_readers_changed(before, after, slot, kind)
    }
    fn outside_arm(_: &Slot) -> bool {
        false
    }
}

page_model!(
    page_list_first,
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Page { pub view: View, pub banner: u32 }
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
    pub struct Payload { #[store(key: u32 = |g| g.id)] pub groups: Vec<Group>, pub label: u32 }
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Group { pub id: u32, #[store(key: u32 = |r| r.id)] pub rows: Vec<Row>, pub tag: u32 }
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Row { pub id: u32, pub text: u32 }
);

page_model!(
    page_sibling_first,
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Page { pub banner: u32, pub view: View }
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
    pub struct Payload { pub label: u32, #[store(key: u32 = |g| g.id)] pub groups: Vec<Group> }
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Group { pub id: u32, pub tag: u32, #[store(key: u32 = |r| r.id)] pub rows: Vec<Row> }
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Row { pub id: u32, pub text: u32 }
);

// ---------------------------------------------------------------- shop

#[derive(Debug, Clone, PartialEq)]
struct GShop {
    tags: Vec<u32>,
    promo: Option<u32>,
    carts: Vec<(u32, u32, GState)>,
}

#[derive(Debug, Clone, PartialEq)]
enum GState {
    Open { sum: u32, lines: Vec<(u32, u32)> },
    Saved(Vec<(u32, u32)>, u32),
    Closed,
}

#[derive(Debug, Clone)]
enum ShopOp {
    Patch(GShop),
    Set(GShop),
    /// `update` the whole value to push to the unkeyed `Vec`
    UpdateTags(u32),
    /// `set` through the `Option` field
    SetPromo(Option<u32>),
    /// `set` a cart's note through `at_key`
    SetNote(u32, u32),
    /// `set` a line's text through two levels of `at_key`
    SetLine(u32, u32, u32),
    /// `patch` a cart's enum-held keyed lines
    PatchLines(u32, Vec<(u32, u32)>),
    /// `patch` one cart, through `at_key`
    PatchCart(u32, GState),
    Drop(&'static str, u32),
    Batch(Vec<ShopOp>),
}

fn state_lines(state: &GState) -> Option<&Vec<(u32, u32)>> {
    match state {
        GState::Open { lines, .. } | GState::Saved(lines, _) => Some(lines),
        GState::Closed => None,
    }
}

impl Shape for GShop {
    type Op = ShopOp;
    fn variant_of(&self, slot: &Slot) -> Option<u8> {
        if slot.0 != "line" {
            return Some(0);
        }
        let cart = self.carts.iter().find(|c| c.0 == slot.1 / 100)?;
        Some(match cart.2 {
            GState::Open { .. } => 0,
            GState::Saved(..) => 1,
            GState::Closed => 2,
        })
    }
    fn parts(op: &ShopOp) -> Vec<ShopOp> {
        match op {
            ShopOp::Batch(ops) => ops.iter().flat_map(Self::parts).collect(),
            other => vec![other.clone()],
        }
    }
    fn writes(op: &ShopOp) -> usize {
        match op {
            ShopOp::Batch(ops) => ops.iter().map(Self::writes).sum(),
            ShopOp::Drop(..) => 0,
            _ => 1,
        }
    }
    fn whole_write(op: &ShopOp) -> bool {
        match op {
            ShopOp::Set(_)
            | ShopOp::UpdateTags(_)
            | ShopOp::SetPromo(_)
            | ShopOp::SetNote(..)
            | ShopOp::SetLine(..) => true,
            ShopOp::Batch(ops) => ops.iter().any(Self::whole_write),
            _ => false,
        }
    }
    fn apply(&mut self, op: &ShopOp) -> Option<()> {
        match op {
            ShopOp::Patch(next) | ShopOp::Set(next) => *self = next.clone(),
            ShopOp::UpdateTags(tag) => self.tags.push(*tag),
            ShopOp::SetPromo(promo) => self.promo = *promo,
            ShopOp::SetNote(cid, note) => self.carts.iter_mut().find(|c| c.0 == *cid)?.1 = *note,
            ShopOp::SetLine(cid, lid, text) => {
                let cart = self.carts.iter_mut().find(|c| c.0 == *cid)?;
                let lines = match &mut cart.2 {
                    GState::Open { lines, .. } | GState::Saved(lines, _) => lines,
                    GState::Closed => return None,
                };
                lines.iter_mut().find(|l| l.0 == *lid)?.1 = *text;
            }
            ShopOp::PatchLines(cid, new) => {
                let cart = self.carts.iter_mut().find(|c| c.0 == *cid)?;
                match &mut cart.2 {
                    GState::Open { lines, .. } | GState::Saved(lines, _) => *lines = new.clone(),
                    GState::Closed => return None,
                }
            }
            ShopOp::PatchCart(cid, state) => self.carts.iter_mut().find(|c| c.0 == *cid)?.2 = state.clone(),
            ShopOp::Drop(..) => {}
            ShopOp::Batch(ops) => {
                for op in ops {
                    self.apply(op);
                }
            }
        }
        Some(())
    }
    fn expected(&self) -> BTreeMap<Slot, u32> {
        let mut out = BTreeMap::new();
        for (cid, note, state) in &self.carts {
            out.insert(("cart", *cid), *note);
            if cfg!(not(pt_no_variant_keys)) {
                if let Some(lines) = state_lines(state) {
                    for &(lid, text) in lines {
                        out.insert(("line", cid * 100 + lid), text);
                    }
                }
            }
        }
        out
    }
    fn lists(&self) -> BTreeMap<(&'static str, u32), Vec<u32>> {
        let mut out = BTreeMap::new();
        out.insert(("carts", 0), self.carts.iter().map(|c| c.1).collect());
        if cfg!(not(pt_no_variant_keys)) {
            for (cid, _, state) in &self.carts {
                if let Some(lines) = state_lines(state) {
                    out.insert(("lines", *cid), lines.iter().map(|l| l.1).collect());
                }
            }
        }
        out
    }
    fn changed(before: &Self, after: &Self, slot: Slot, kind: &str) -> bool {
        match kind {
            "narrow" => before.expected().get(&slot) != after.expected().get(&slot),
            // every row's sibling reader reads the promo
            "sibling" => before.promo != after.promo,
            // carts read the tags; lines read their cart's note
            "parent" => match slot.0 {
                "line" => {
                    before.expected().get(&("cart", slot.1 / 100))
                        != after.expected().get(&("cart", slot.1 / 100))
                }
                _ => before.tags != after.tags,
            },
            _ => true,
        }
    }
    fn outside_arm(_: &Slot) -> bool {
        false
    }
}

macro_rules! shop_model {
    ($module:ident, saved: $saved:ident, make_saved: |$sl:ident, $sn:ident| $make_saved:expr, $($types:item)*) => {
        mod $module {
            use super::*;

            $($types)*

            fn lines(lines: &[(u32, u32)]) -> Vec<Line> {
                lines.iter().map(|&(id, text)| Line { id, text }).collect()
            }

            fn state(state: &GState) -> CartState {
                match state {
                    GState::Open { sum, lines: l } => CartState::Open { sum: *sum, lines: lines(l) },
                    GState::Saved(l, count) => {
                        let $sl = lines(l);
                        let $sn = *count;
                        $make_saved
                    }
                    GState::Closed => CartState::Closed,
                }
            }

            fn value(shop: &GShop) -> Shop {
                Shop {
                    tags: shop.tags.clone(),
                    promo: shop.promo,
                    carts: shop
                        .carts
                        .iter()
                        .map(|(id, note, s)| Cart { id: *id, note: *note, state: state(s) })
                        .collect(),
                }
            }

            /// Every cart's arm is redrawn by its own variant memo, inside
            /// the cart's row; the root arm holds the carts list.
            fn mount_arm(store: Store<Shop>, seed: u64, arm: Owner, rec: &Rec) {
                let rec: Rec = rec.clone();
                mount_list!(
                    arm, "carts", 0, move || Some(store.carts()), note, rec,
                    |cart, cid, cart_owner| {
                        mount_row!(store, seed, cart_owner, cart, ("cart", cid), note, rec,
                            sibling: move || { store.promo().get(); },
                            parent: move || { store.tags().get(); });
                        #[cfg(not(pt_no_variant_keys))]
                        {
                            let rec = rec.clone();
                            let cart = cart.clone();
                            let arm_root = cart_owner.clone();
                            // under the cart's owner: the list effect running
                            // here cleans up its own owner on every rerun
                            let which = {
                                let cart = cart.clone();
                                cart_owner.with(|| {
                                    Memo::new(move |_| {
                                        cart.state().try_get().map(|s| std::mem::discriminant(&s))
                                    })
                                })
                            };
                            cart_owner.with(|| {
                                Effect::new_sync(move |previous: Option<Owner>| {
                                    if let Err(p) = catch_unwind(AssertUnwindSafe(|| which.get())) {
                                        rec.panicked(&format!("cart {cid} arm"), p);
                                    }
                                    if let Some(arm) = previous {
                                        arm.cleanup();
                                        forget(&rec, |s| s.0 == "line" && s.1 / 100 == cid);
                                    }
                                    let arm = arm_root.child();
                                    let note_of = cart.clone();
                                    let open = cart.clone();
                                    let saved = cart.clone();
                                    untrack(|| {
                                        let note_of2 = note_of.clone();
                                        mount_list!(
                                            arm.clone(), "lines", cid, move || open.clone().state().open_lines(), text, rec,
                                            |line, lid, line_owner| {
                                                let note_of = note_of.clone();
                                                mount_row!(store, seed, line_owner, line, ("line", cid * 100 + lid), text, rec,
                                                    sibling: move || { store.promo().get(); },
                                                    parent: move || { note_of.note().try_get(); })
                                            },
                                            |gone| { forget(&rec, |s| *s == ("line", cid * 100 + gone)); }
                                        );
                                        mount_list!(
                                            arm.clone(), "lines", cid, move || saved.clone().state().$saved(), text, rec,
                                            |line, lid, line_owner| {
                                                let note_of = note_of2.clone();
                                                mount_row!(store, seed, line_owner, line, ("line", cid * 100 + lid), text, rec,
                                                    sibling: move || { store.promo().get(); },
                                                    parent: move || { note_of.note().try_get(); })
                                            },
                                            |gone| { forget(&rec, |s| *s == ("line", cid * 100 + gone)); }
                                        );
                                    });
                                    arm
                                })
                            });
                        }
                    },
                    |gone| {
                        forget(&rec, |s| *s == ("cart", gone) || (s.0 == "line" && s.1 / 100 == gone));
                    }
                );
            }

            fn fresh(store: Store<Shop>) -> BTreeMap<Slot, u32> {
                let mut out = BTreeMap::new();
                let carts = store.carts();
                for cid in 0..KEYS {
                    let cart = carts.at_key(cid);
                    if let Some(note) = cart.note().try_get_untracked() {
                        out.insert(("cart", cid), note);
                        #[cfg(not(pt_no_variant_keys))]
                        {
                            if let Some(lines) = cart.clone().state().open_lines() {
                                for lid in 0..KEYS {
                                    if let Some(text) = lines.at_key(lid).text().try_get_untracked() {
                                        out.insert(("line", cid * 100 + lid), text);
                                    }
                                }
                            }
                            if let Some(lines) = cart.clone().state().$saved() {
                                for lid in 0..KEYS {
                                    if let Some(text) = lines.at_key(lid).text().try_get_untracked() {
                                        out.insert(("line", cid * 100 + lid), text);
                                    }
                                }
                            }
                        }
                    }
                }
                out
            }

            fn apply(store: Store<Shop>, rec: &Rec, op: &ShopOp) {
                match op {
                    ShopOp::Patch(next) => store.patch(value(next)),
                    ShopOp::Set(next) => store.set(value(next)),
                    ShopOp::UpdateTags(tag) => store.update(|shop| shop.tags.push(*tag)),
                    ShopOp::SetPromo(promo) => store.promo().set(*promo),
                    ShopOp::SetNote(cid, note) => store.carts().at_key(*cid).note().set(*note),
                    #[cfg(not(pt_no_variant_keys))]
                    ShopOp::SetLine(cid, lid, text) => {
                        let cart = store.carts().at_key(*cid);
                        if let Some(l) = cart.clone().state().open_lines() {
                            l.at_key(*lid).text().set(*text);
                        } else if let Some(l) = cart.state().$saved() {
                            l.at_key(*lid).text().set(*text);
                        }
                    }
                    #[cfg(not(pt_no_variant_keys))]
                    ShopOp::PatchLines(cid, new) => {
                        let cart = store.carts().at_key(*cid);
                        if let Some(l) = cart.clone().state().open_lines() {
                            l.patch(lines(new));
                        } else if let Some(l) = cart.state().$saved() {
                            l.patch(lines(new));
                        }
                    }
                    #[cfg(pt_no_variant_keys)]
                    ShopOp::SetLine(..) | ShopOp::PatchLines(..) => {}
                    ShopOp::PatchCart(cid, s) => store.carts().at_key(*cid).state().patch(state(s)),
                    ShopOp::Drop(list, key) => {
                        if let Some(extras) = rec.0.lock().unwrap().extras.remove(&(*list, *key)) {
                            extras.cleanup();
                        }
                    }
                    ShopOp::Batch(ops) => {
                        for op in ops {
                            apply(store, rec, op);
                        }
                    }
                }
            }

            pub fn run(seed: u64, first: &GShop, ops: &[ShopOp]) -> Outcome {
                run_case(seed, first, ops, value, mount_arm, fresh, apply, |_: &Shop| ())
            }
        }
    };
}

shop_model!(
    shop_list_first,
    saved: saved_0,
    make_saved: |lines, count| CartState::Saved(lines, count),
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Shop {
        #[store(key: u32 = |c| c.id)]
        pub carts: Vec<Cart>,
        pub tags: Vec<u32>,
        pub promo: Option<u32>,
    }
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Cart { pub id: u32, pub state: CartState, pub note: u32 }
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub enum CartState {
        Open {
            #[cfg_attr(not(pt_no_variant_keys), store(key: u32 = |l| l.id))]
            lines: Vec<Line>,
            sum: u32,
        },
        Saved(
            #[cfg_attr(not(pt_no_variant_keys), store(key: u32 = |l| l.id))]
            Vec<Line>,
            u32,
        ),
        Closed,
    }
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Line { pub id: u32, pub text: u32 }
);

shop_model!(
    shop_sibling_first,
    saved: saved_1,
    make_saved: |lines, count| CartState::Saved(count, lines),
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Shop {
        pub tags: Vec<u32>,
        pub promo: Option<u32>,
        #[store(key: u32 = |c| c.id)]
        pub carts: Vec<Cart>,
    }
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Cart { pub id: u32, pub note: u32, pub state: CartState }
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub enum CartState {
        Open {
            sum: u32,
            #[cfg_attr(not(pt_no_variant_keys), store(key: u32 = |l| l.id))]
            lines: Vec<Line>,
        },
        Saved(
            u32,
            #[cfg_attr(not(pt_no_variant_keys), store(key: u32 = |l| l.id))]
            Vec<Line>,
        ),
        Closed,
    }
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    pub struct Line { pub id: u32, pub text: u32 }
);

// ---------------------------------------------------------------- strategies

fn keyed_rows() -> impl Strategy<Value = Vec<(u32, u32)>> {
    prop::collection::btree_map(0..KEYS, 0u32..3, 0..=KEYS as usize)
        .prop_map(|rows| rows.into_iter().collect::<Vec<_>>())
        .prop_shuffle()
}

fn g_view() -> impl Strategy<Value = GView> {
    prop_oneof![
        3 => (0u32..2, keyed_rows()).prop_map(|(note, rows)| GView::Flat { note, rows }),
        3 => (
            0u32..2,
            prop::collection::btree_map(0..KEYS, (0u32..2, keyed_rows()), 0..=3usize)
                .prop_map(|g| g.into_iter().map(|(id, (tag, rows))| (id, tag, rows)).collect::<Vec<_>>())
                .prop_shuffle(),
        )
            .prop_map(|(label, groups)| GView::Nested { label, groups }),
        1 => Just(GView::Empty),
    ]
}

fn g_page() -> impl Strategy<Value = GPage> {
    (0u32..2, g_view()).prop_map(|(banner, view)| GPage { banner, view })
}

fn page_op() -> BoxedStrategy<PageOp> {
    let leaf = prop_oneof![
        4 => g_page().prop_map(PageOp::Patch),
        1 => g_page().prop_map(PageOp::Set),
        1 => (0u32..2).prop_map(PageOp::UpdateBanner),
        1 => (0u32..2).prop_map(PageOp::SetBanner),
        2 => (0..KEYS, 0u32..3).prop_map(|(k, v)| PageOp::SetFlat(k, v)),
        1 => (0..KEYS, 0u32..2).prop_map(|(k, v)| PageOp::SetTag(k, v)),
        2 => (0..KEYS, keyed_rows()).prop_map(|(k, r)| PageOp::PatchGroupRows(k, r)),
        2 => keyed_rows().prop_map(PageOp::PatchFlat),
        1 => (prop_oneof![Just("flat"), Just("group"), Just("row")], 0..(KEYS * 100))
            .prop_map(|(l, k)| PageOp::Drop(l, if l == "row" { k } else { k % KEYS })),
    ];
    if std::env::var("PT_NO_BATCH").is_ok() {
        return leaf.boxed();
    }
    leaf.prop_recursive(1, 6, 3, |inner| prop::collection::vec(inner, 2..4).prop_map(PageOp::Batch))
        .boxed()
}

fn g_state() -> impl Strategy<Value = GState> {
    prop_oneof![
        3 => (0u32..2, keyed_rows()).prop_map(|(sum, lines)| GState::Open { sum, lines }),
        2 => (keyed_rows(), 0u32..2).prop_map(|(lines, n)| GState::Saved(lines, n)),
        1 => Just(GState::Closed),
    ]
}

fn g_shop() -> impl Strategy<Value = GShop> {
    (
        prop::collection::vec(0u32..3, 0..3),
        prop::option::of(0u32..2),
        prop::collection::btree_map(0..KEYS, (0u32..2, g_state()), 0..=3usize)
            .prop_map(|c| c.into_iter().map(|(id, (note, s))| (id, note, s)).collect::<Vec<_>>())
            .prop_shuffle(),
    )
        .prop_map(|(tags, promo, carts)| GShop { tags, promo, carts })
}

fn shop_op() -> BoxedStrategy<ShopOp> {
    let leaf = prop_oneof![
        4 => g_shop().prop_map(ShopOp::Patch),
        1 => g_shop().prop_map(ShopOp::Set),
        1 => (0u32..3).prop_map(ShopOp::UpdateTags),
        1 => prop::option::of(0u32..2).prop_map(ShopOp::SetPromo),
        1 => (0..KEYS, 0u32..2).prop_map(|(k, v)| ShopOp::SetNote(k, v)),
        2 => (0..KEYS, 0..KEYS, 0u32..3).prop_map(|(c, l, v)| ShopOp::SetLine(c, l, v)),
        2 => (0..KEYS, keyed_rows()).prop_map(|(c, r)| ShopOp::PatchLines(c, r)),
        2 => (0..KEYS, g_state()).prop_map(|(c, s)| ShopOp::PatchCart(c, s)),
        1 => (prop_oneof![Just("cart"), Just("line")], 0..(KEYS * 100))
            .prop_map(|(l, k)| ShopOp::Drop(l, if l == "line" { k } else { k % KEYS })),
    ];
    if std::env::var("PT_NO_BATCH").is_ok() {
        return leaf.boxed();
    }
    leaf.prop_recursive(1, 6, 3, |inner| prop::collection::vec(inner, 2..4).prop_map(ShopOp::Batch))
        .boxed()
}

fn cases() -> u32 {
    std::env::var("PROPTEST_CASES").ok().and_then(|n| n.parse().ok()).unwrap_or(1024)
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: cases(),
        failure_persistence: None,
        .. ProptestConfig::default()
    })]

    #[test]
    fn page_list_first_correct(seed: u64, first in g_page(), ops in prop::collection::vec(page_op(), 1..6)) {
        let out = page_list_first::run(seed, &first, &ops);
        prop_assert!(out.bad.is_empty(), "{:#?} (variant-gone: {}, cross-write: {})", out.bad, out.variant_gone, out.cross_write);
    }

    #[test]
    fn page_sibling_first_correct(seed: u64, first in g_page(), ops in prop::collection::vec(page_op(), 1..6)) {
        let out = page_sibling_first::run(seed, &first, &ops);
        prop_assert!(out.bad.is_empty(), "{:#?} (variant-gone: {}, cross-write: {})", out.bad, out.variant_gone, out.cross_write);
    }

    #[test]
    fn shop_list_first_correct(seed: u64, first in g_shop(), ops in prop::collection::vec(shop_op(), 1..6)) {
        let out = shop_list_first::run(seed, &first, &ops);
        prop_assert!(out.bad.is_empty(), "{:#?} (variant-gone: {}, cross-write: {})", out.bad, out.variant_gone, out.cross_write);
    }

    #[test]
    fn shop_sibling_first_correct(seed: u64, first in g_shop(), ops in prop::collection::vec(shop_op(), 1..6)) {
        let out = shop_sibling_first::run(seed, &first, &ops);
        prop_assert!(out.bad.is_empty(), "{:#?} (variant-gone: {}, cross-write: {})", out.bad, out.variant_gone, out.cross_write);
    }

    #[test]
    fn page_readers_quiet(list_first: bool, seed: u64, first in g_page(), ops in prop::collection::vec(page_op(), 1..6)) {
        let out = if list_first {
            page_list_first::run(seed, &first, &ops)
        } else {
            page_sibling_first::run(seed, &first, &ops)
        };
        prop_assume!(out.bad.is_empty());
        prop_assert!(out.loud.is_empty(), "{:#?}", out.loud);
    }

    #[test]
    fn shop_readers_quiet(list_first: bool, seed: u64, first in g_shop(), ops in prop::collection::vec(shop_op(), 1..6)) {
        let out = if list_first {
            shop_list_first::run(seed, &first, &ops)
        } else {
            shop_sibling_first::run(seed, &first, &ops)
        };
        prop_assume!(out.bad.is_empty());
        prop_assert!(out.loud.is_empty(), "{:#?}", out.loud);
    }
}

/// Shrunk by `shop_sibling_first_correct`: a line added to a saved cart,
/// then the cart opened by a patch of the whole shop.
#[test]
fn a_cart_opened_after_its_saved_lines_changed_drops_them() {
    let first = GShop {
        tags: vec![],
        promo: None,
        carts: vec![(3, 0, GState::Saved(vec![], 0))],
    };
    let ops = vec![
        ShopOp::PatchLines(3, vec![(0, 0)]),
        ShopOp::Patch(GShop {
            tags: vec![],
            promo: None,
            carts: vec![(3, 0, GState::Open { sum: 0, lines: vec![] })],
        }),
    ];
    let out = shop_sibling_first::run(0, &first, &ops);
    assert!(out.bad.is_empty(), "{:#?} (variant-gone: {})", out.bad, out.variant_gone);
}
