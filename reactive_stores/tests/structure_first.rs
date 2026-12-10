//! A write that removes row 1 must not run row 1's reader. Each test mounts a
//! list effect that iterates the keyed list (as `<For>` does) and disposes row
//! 1's owner when key 1 leaves, and a reader of row 1 under that owner. A
//! reader that runs after row 1 left records `Some(None)`.
//!
//! The tests marked "fails on #5063" pass only with the structure triggers.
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

enum Reader {
    /// reads the whole store, then its row (#5045)
    WholeStore,
    /// reads the other keyed list, then its row (#5061)
    OtherList,
    /// reads only its own row
    OwnRow,
}

/// Mounts the list and row 1's reader, runs `before` (with the extra signal
/// the list reads), then `write`, and returns row 1's last read.
fn last_read(
    reader: Reader,
    before: impl FnOnce(Store<Page>, RwSignal<u32>),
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
            if !store.group().rows().into_iter().any(|r| r.key() == 1) {
                row.cleanup()
            }
        }
    });
    let last = Rc::new(Cell::new(None));
    row.with(|| {
        let last = last.clone();
        Effect::new(move |_| {
            match reader {
                Reader::WholeStore => store.with(|_| ()),
                Reader::OtherList => store.other().with(|_| ()),
                Reader::OwnRow => {}
            }
            last.set(Some(store.group().rows().at_key(1).try_get()));
        })
    });
    Executor::poll_local();
    assert_eq!(last.get(), Some(Some(1)), "mounted");

    before(store, filter);
    Executor::poll_local();
    assert_eq!(last.get(), Some(Some(1)), "after `before`");

    write(store);
    Executor::poll_local();
    last.get()
}

fn nothing(_: Store<Page>, _: RwSignal<u32>) {}
fn root_set(store: Store<Page>) {
    store.set(page(vec![2]))
}
fn subfield_set(store: Store<Page>) {
    store.group().set(Group { rows: vec![2] })
}
fn list_reruns_alone(_: Store<Page>, filter: RwSignal<u32>) {
    filter.set(1)
}
fn keyed_patch_adds_a_row(store: Store<Page>, _: RwSignal<u32>) {
    store.group().rows().patch(vec![1, 2, 3])
}

// The cases #5063 was written for.
#[test]
fn root_set_whole_store_reader() {
    assert_eq!(
        last_read(Reader::WholeStore, nothing, root_set),
        Some(Some(1))
    );
}
#[test]
fn root_set_other_list_reader() {
    assert_eq!(
        last_read(Reader::OtherList, nothing, root_set),
        Some(Some(1))
    );
}
#[test]
fn root_set_own_row_reader() {
    assert_eq!(last_read(Reader::OwnRow, nothing, root_set), Some(Some(1)));
}

// A set on a subfield that holds the list.
// fails on #5063
#[test]
fn subfield_set_whole_store_reader() {
    assert_eq!(
        last_read(Reader::WholeStore, nothing, subfield_set),
        Some(Some(1))
    );
}
#[test]
fn subfield_set_own_row_reader() {
    assert_eq!(
        last_read(Reader::OwnRow, nothing, subfield_set),
        Some(Some(1))
    );
}

// The list reruns once without its rows, then a root set.
// fails on #5063
#[test]
fn list_reran_alone_then_root_set() {
    assert_eq!(
        last_read(Reader::OwnRow, list_reruns_alone, root_set),
        Some(Some(1))
    );
}
// fails on #5063
#[test]
fn keyed_patch_then_root_set() {
    assert_eq!(
        last_read(Reader::OtherList, keyed_patch_adds_a_row, root_set),
        Some(Some(1))
    );
}
