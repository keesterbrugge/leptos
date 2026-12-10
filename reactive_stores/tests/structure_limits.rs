//! Limits of the structure triggers. Tests marked `#[ignore]` fail; the reason
//! says whether they also fail on #5063. Each test mounts a list effect
//! that disposes a row's owner when its key leaves, and a reader inside that
//! owner. A reader that runs after its row left records `Some(None)`.
use any_spawner::Executor;
use reactive_graph::{
    effect::Effect,
    owner::Owner,
    signal::RwSignal,
    traits::{Get, Set, With},
};
use reactive_stores::{Patch, Store};
use std::{cell::Cell, rc::Rc};

#[derive(Store, Patch, Clone)]
struct Page {
    #[store(key: u32 = |id| *id)]
    other: Vec<u32>,
    group: Group,
}

#[derive(Store, Patch, Clone)]
struct Group {
    #[store(key: u32 = |id| *id)]
    rows: Vec<u32>,
}

fn page(rows: Vec<u32>) -> Page {
    Page {
        other: vec![9],
        group: Group { rows },
    }
}

#[derive(Clone, Copy)]
enum Disposer {
    /// iterates by key, as <For> does
    Iterates,
    /// a plain read of the whole list
    PlainGet,
}

/// The list also reads a filter signal; bumping it reruns the list alone.
/// Then `write` removes row 1.
fn after_filter_then(
    disposer: Disposer,
    reader_reads_store: bool,
    write: impl FnOnce(Store<Page>),
) -> Option<Option<u32>> {
    _ = Executor::init_futures_executor();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(page(vec![1, 2]));
    let filter = RwSignal::new(0u32);

    let row = owner.child();
    Effect::new({
        let row = row.clone();
        move |_| {
            filter.get();
            let has_1 = match disposer {
                Disposer::Iterates => {
                    store.group().rows().into_iter().any(|r| r.key() == 1)
                }
                Disposer::PlainGet => store.group().rows().get().contains(&1),
            };
            if !has_1 {
                row.cleanup()
            }
        }
    });
    let last = Rc::new(Cell::new(None));
    row.with(|| {
        let last = last.clone();
        Effect::new(move |_| {
            if reader_reads_store {
                store.with(|_| ());
            }
            last.set(Some(store.group().rows().at_key(1).try_get()));
        })
    });
    Executor::poll_local();
    filter.set(1);
    Executor::poll_local();
    assert_eq!(last.get(), Some(Some(1)), "before the write");

    write(store);
    Executor::poll_local();
    last.get()
}

// A disposer that reads the list with get() instead of iterating.
#[test]
#[ignore = "fails here and on #5063: only keyed iteration tracks the structure \
            trigger"]
fn plain_get_disposer_after_filter_then_root_set() {
    let last =
        after_filter_then(Disposer::PlainGet, false, |s| s.set(page(vec![2])));
    assert_eq!(last, Some(Some(1)));
}

// patch, after the list reran alone.
#[test]
fn store_patch_after_filter() {
    let last = after_filter_then(Disposer::Iterates, false, |s| {
        s.patch(page(vec![2]))
    });
    assert_eq!(last, Some(Some(1)));
}
#[test]
fn store_patch_after_filter_reader_reads_store() {
    let last =
        after_filter_then(Disposer::Iterates, true, |s| s.patch(page(vec![2])));
    assert_eq!(last, Some(Some(1)));
}
#[test]
fn keyed_patch_after_filter() {
    let last = after_filter_then(Disposer::Iterates, false, |s| {
        s.group().rows().patch(vec![2])
    });
    assert_eq!(last, Some(Some(1)));
}

// Nesting. A row of `group.rows` holds an effect that iterates
// `other` (a shallower list) and reads its own row. The view nests `other`
// inside `group.rows`; the data does not.
#[test]
fn view_nests_a_shallower_list_inside_a_row() {
    remove_row_with_nested_list(false, |store| {
        assert_eq!(store.other().into_iter().count(), 1);
    });
}

#[test]
fn view_nests_a_list_over_the_same_path_inside_a_row() {
    remove_row_with_nested_list(true, |store| {
        assert!(store.group().rows().into_iter().count() > 0);
    });
}

fn remove_row_with_nested_list(
    rerun: bool,
    iterate_inner: impl Fn(Store<Page>) + 'static,
) {
    _ = Executor::init_futures_executor();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(page(vec![1, 2]));

    let rerun_outer = RwSignal::new(false);
    let row = owner.child();
    Effect::new({
        let row = row.clone();
        move |_| {
            rerun_outer.get();
            if !store.group().rows().into_iter().any(|r| r.key() == 1) {
                row.cleanup()
            }
        }
    });
    let last = Rc::new(Cell::new(None));
    row.with(|| {
        let last = last.clone();
        Effect::new(move |_| {
            iterate_inner(store);
            last.set(Some(store.group().rows().at_key(1).try_get()));
        })
    });
    Executor::poll_local();
    assert_eq!(last.get(), Some(Some(1)), "mounted");

    // Reinsert the outer subscriber behind the inner one if they share a trigger.
    if rerun {
        rerun_outer.set(true);
        Executor::poll_local();
    }
    store.set(page(vec![2]));
    Executor::poll_local();
    assert_eq!(last.get(), Some(Some(1)));
}

#[derive(Store, Clone)]
struct Groups {
    #[store(key: u32 = |g| g.id)]
    groups: Vec<G>,
}

#[derive(Store, Clone)]
struct G {
    id: u32,
    #[store(key: u32 = |id| *id)]
    items: Vec<u32>,
}

// Nesting where the view follows the data: an inner list inside each group
// row, over that group's items. Removing group 1 must not run group 1's
// inner list or its item reader.
#[test]
fn view_nests_like_the_data() {
    _ = Executor::init_futures_executor();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(Groups {
        groups: vec![
            G {
                id: 1,
                items: vec![10, 11],
            },
            G {
                id: 2,
                items: vec![20],
            },
        ],
    });

    let group_row = owner.child();
    Effect::new({
        let group_row = group_row.clone();
        move |_| {
            if !store.groups().into_iter().any(|g| g.key() == 1) {
                group_row.cleanup()
            }
        }
    });
    let inner_ran_gone = Rc::new(Cell::new(false));
    let item_read = Rc::new(Cell::new(None));
    group_row.with(|| {
        let g1 = store.groups().at_key(1);
        let item_row = Owner::current().unwrap().child();
        Effect::new({
            let inner_ran_gone = inner_ran_gone.clone();
            let item_row = item_row.clone();
            move |_| {
                // inner list over group 1's items
                match g1.items().try_get() {
                    None => inner_ran_gone.set(true),
                    Some(items) => {
                        let _ = g1.items().into_iter().count();
                        if !items.contains(&10) {
                            item_row.cleanup()
                        }
                    }
                }
            }
        });
        item_row.with(|| {
            let item_read = item_read.clone();
            Effect::new(move |_| {
                item_read.set(Some(g1.items().at_key(10).try_get()));
            })
        });
    });
    Executor::poll_local();
    assert_eq!(item_read.get(), Some(Some(10)), "mounted");

    store.set(Groups {
        groups: vec![G {
            id: 2,
            items: vec![20],
        }],
    });
    Executor::poll_local();
    assert!(
        !inner_ran_gone.get(),
        "group 1's inner list ran after removal"
    );
    assert_eq!(item_read.get(), Some(Some(10)));
}

// A row reader that also reads a plain signal (which row is selected). One
// click handler writes that signal and removes the row from the store.
#[derive(Store)]
struct Plain {
    #[store(key: u32 = |id| *id)]
    rows: Vec<u32>,
}

fn row_1_after(signal_first: bool) -> Option<Option<u32>> {
    _ = Executor::init_futures_executor();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(Plain { rows: vec![1, 2] });
    let selected = RwSignal::new(Some(1u32));

    let row = owner.child();
    Effect::new({
        let row = row.clone();
        move |_| {
            // the list, iterating by key as <For> does
            if !store.rows().into_iter().any(|r| r.key() == 1) {
                row.cleanup()
            }
        }
    });
    let last = Rc::new(Cell::new(None));
    row.with(|| {
        let last = last.clone();
        Effect::new(move |_| {
            selected.get();
            last.set(Some(store.rows().at_key(1).try_get()));
        })
    });
    Executor::poll_local();

    // one click handler
    if signal_first {
        selected.set(None);
        store.set(Plain { rows: vec![2] });
    } else {
        store.set(Plain { rows: vec![2] });
        selected.set(None);
    }
    Executor::poll_local();
    last.get()
}

#[test]
fn store_write_then_signal() {
    assert_eq!(row_1_after(false), Some(Some(1)));
}

#[test]
#[ignore = "fails here and on #5063: the signal queues the reader before the \
            store write starts, so no store notification order can reach it"]
fn signal_then_store_write() {
    assert_eq!(row_1_after(true), Some(Some(1)));
}
