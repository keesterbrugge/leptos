//! Cases the model-based tests found, written out by hand.

use any_spawner::Executor;
use reactive_graph::{
    effect::Effect,
    graph::untrack,
    owner::Owner,
    traits::{Get, GetUntracked, Set, With},
};
use reactive_stores::{Patch, Store, StoreField, StoreFieldIterator};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

async fn settle() {
    for _ in 0..8 {
        tokio::time::sleep(Duration::from_micros(10)).await;
    }
}

#[derive(Debug, Clone, PartialEq, Store, Patch)]
struct List {
    #[store(key: u32 = |row| row.id)]
    rows: Vec<Row>,
    note: u32,
}

#[derive(Debug, Clone, PartialEq, Store, Patch)]
struct Row {
    id: u32,
    text: u32,
}

fn list(rows: &[(u32, u32)]) -> List {
    List {
        rows: rows.iter().map(|&(id, text)| Row { id, text }).collect(),
        note: 0,
    }
}

/// Mounts rows as `<For>` does; each row's reader records what it read,
/// and whether it ran with its key absent.
fn mount(store: Store<List>, whole: bool) -> (Arc<Mutex<HashMap<u32, u32>>>, Arc<Mutex<Vec<u32>>>) {
    let read: Arc<Mutex<HashMap<u32, u32>>> = Default::default();
    let absent: Arc<Mutex<Vec<u32>>> = Default::default();
    let owners: Arc<Mutex<HashMap<u32, Owner>>> = Default::default();
    let parent = Owner::current().unwrap();
    let (read2, absent2) = (read.clone(), absent.clone());
    Effect::new_sync(move |_| {
        let rows = store.rows();
        rows.track_field();
        let keys: Vec<u32> = rows.reader().unwrap().iter().map(|r| r.id).collect();
        let mut owners = owners.lock().unwrap();
        owners.retain(|id, o| {
            let kept = keys.contains(id);
            if !kept {
                o.cleanup();
            }
            kept
        });
        for id in keys {
            if owners.contains_key(&id) {
                continue;
            }
            let owner = parent.child();
            let row = rows.at_key(id);
            let (read, absent) = (read2.clone(), absent2.clone());
            owner.with(|| {
                Effect::new_sync(move |_| {
                    if whole {
                        store.with(|_| ());
                    }
                    match row.text().try_get() {
                        Some(text) => {
                            read.lock().unwrap().insert(id, text);
                        }
                        None => absent.lock().unwrap().push(id),
                    }
                });
            });
            owners.insert(id, owner);
        }
    });
    (read, absent)
}

/// A key that leaves and comes back with a new value before the view
/// runs: its mounted row must read the new value.
#[tokio::test]
async fn a_key_that_leaves_and_returns_before_the_view_runs_reads_its_new_value() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(list(&[(1, 2)]));
    let (read, absent) = mount(store, false);
    settle().await;
    assert_eq!(read.lock().unwrap().get(&1), Some(&2));

    store.patch(list(&[]));
    store.patch(list(&[(1, 0)]));
    settle().await;

    assert!(absent.lock().unwrap().is_empty());
    assert_eq!(
        read.lock().unwrap().get(&1),
        Some(&0),
        "the mounted row of a key that left and came back kept its old value"
    );
}

/// The same, with the key's value changed by `patch` on the keyed list
/// itself.
#[tokio::test]
async fn a_key_that_leaves_and_returns_through_the_lists_patch_reads_its_new_value() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(list(&[(1, 2)]));
    let (read, _) = mount(store, false);
    settle().await;

    store.rows().patch(vec![]);
    store.rows().patch(vec![Row { id: 1, text: 0 }]);
    settle().await;

    assert_eq!(read.lock().unwrap().get(&1), Some(&0));
}

/// `set` on the whole store removes a row while a reader in that row also
/// reads the whole store.
#[tokio::test]
async fn a_whole_set_that_removes_a_row_runs_no_reader_with_its_key_absent() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(list(&[(1, 0), (2, 0)]));
    let (_, absent) = mount(store, true);
    settle().await;

    store.set(list(&[(2, 0)]));
    settle().await;

    assert!(
        absent.lock().unwrap().is_empty(),
        "a reader ran with its key absent: {:?}",
        absent.lock().unwrap()
    );
}

/// The same with a reader that reads only its own row.
#[tokio::test]
async fn a_whole_set_that_removes_a_row_runs_no_row_reader_with_its_key_absent() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(list(&[(1, 0), (2, 0)]));
    let (_, absent) = mount(store, false);
    settle().await;

    store.set(list(&[(2, 0)]));
    settle().await;

    assert!(
        absent.lock().unwrap().is_empty(),
        "a reader ran with its key absent: {:?}",
        absent.lock().unwrap()
    );
}

/// An effect iterating a keyed field with `iter_unkeyed` reruns when the
/// whole store is `set`.
#[tokio::test]
async fn iter_unkeyed_follows_a_whole_set() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(list(&[]));
    let seen: Arc<Mutex<Vec<usize>>> = Default::default();
    {
        let seen = seen.clone();
        Effect::new_sync(move |_| {
            let n = store.rows().iter_unkeyed().count();
            seen.lock().unwrap().push(n);
        });
    }
    settle().await;
    store.set(list(&[(1, 0)]));
    settle().await;
    assert_eq!(*seen.lock().unwrap(), [0, 1]);
}

/// The same for a plain (unkeyed) `Vec` field.
#[tokio::test]
async fn iter_unkeyed_of_a_plain_vec_follows_a_whole_set() {
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    struct Plain {
        items: Vec<u32>,
    }
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(Plain { items: vec![] });
    let seen: Arc<Mutex<Vec<usize>>> = Default::default();
    {
        let seen = seen.clone();
        Effect::new_sync(move |_| {
            let n = store.items().iter_unkeyed().count();
            seen.lock().unwrap().push(n);
        });
    }
    settle().await;
    store.set(Plain { items: vec![1] });
    settle().await;
    assert_eq!(*seen.lock().unwrap(), [0, 1]);
}

/// Control: `.get()` on the field follows a whole `set`.
#[tokio::test]
async fn a_field_read_follows_a_whole_set() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(list(&[]));
    let seen: Arc<Mutex<Vec<usize>>> = Default::default();
    {
        let seen = seen.clone();
        Effect::new_sync(move |_| {
            let n = store.rows().get().len();
            seen.lock().unwrap().push(n);
        });
    }
    settle().await;
    store.set(list(&[(1, 0)]));
    settle().await;
    assert_eq!(*seen.lock().unwrap(), [0, 1]);
}

/// After a whole `set` adds a row, a patch of that row reached through
/// `at_key` finds it.
#[test]
fn a_patch_through_at_key_after_a_whole_set_finds_its_row() {
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    struct Shelf {
        note: u32,
        #[store(key: u32 = |item| item.id)]
        items: Vec<Item>,
    }
    #[derive(Debug, Clone, PartialEq, Store, Patch)]
    struct Item {
        id: u32,
        #[store(key: u32 = |row| row.id)]
        rows: Vec<Row>,
    }
    let owner = Owner::new();
    owner.set();
    let store = Store::new(Shelf { note: 0, items: vec![] });
    // what a view iterating the list does: the key map exists, empty
    assert_eq!(store.items().into_iter().count(), 0);
    store.set(Shelf {
        note: 0,
        items: vec![Item { id: 1, rows: vec![] }],
    });
    store.items().at_key(1).rows().patch(vec![Row { id: 7, text: 1 }]);
    let texts: Vec<u32> = store
        .items()
        .at_key(1)
        .rows()
        .into_iter()
        .map(|row| row.text().get())
        .collect();
    assert_eq!(texts, [1]);
}

#[derive(Debug, Clone, PartialEq, Store, Patch)]
struct Shop2 {
    #[store(key: u32 = |c| c.id)]
    carts: Vec<Cart2>,
}
#[derive(Debug, Clone, PartialEq, Store, Patch)]
struct Cart2 {
    id: u32,
    state: State2,
}
#[derive(Debug, Clone, PartialEq, Store, Patch)]
enum State2 {
    Open { sum: u32 },
    Saved(u32),
}

/// A reader of a keyed row's enum field, reached through `at_key`, follows
/// a change of variant made by patching the whole store.
#[tokio::test]
async fn a_keyed_rows_enum_reader_follows_a_variant_change() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(Shop2 {
        carts: vec![Cart2 { id: 3, state: State2::Saved(0) }],
    });
    let cart = store.carts().at_key(3);
    let seen: Arc<Mutex<Vec<bool>>> = Default::default();
    {
        let seen = seen.clone();
        Effect::new_sync(move |_| {
            let open = cart.state().try_get().map(|s| matches!(s, State2::Open { .. }));
            seen.lock().unwrap().push(open.unwrap_or(false));
        });
    }
    settle().await;
    store.patch(Shop2 {
        carts: vec![Cart2 { id: 3, state: State2::Open { sum: 0 } }],
    });
    settle().await;
    assert_eq!(*seen.lock().unwrap(), [false, true]);
}

#[derive(Debug, Clone, PartialEq, Store, Patch)]
struct Board {
    #[store(key: u32 = |g| g.id)]
    groups: Vec<Group3>,
}
#[derive(Debug, Clone, PartialEq, Store, Patch)]
struct Group3 {
    id: u32,
    #[store(key: u32 = |r| r.id)]
    rows: Vec<Row>,
}

fn board(groups: &[(u32, &[(u32, u32)])]) -> Board {
    Board {
        groups: groups
            .iter()
            .map(|(id, rows)| Group3 {
                id: *id,
                rows: rows.iter().map(|&(id, text)| Row { id, text }).collect(),
            })
            .collect(),
    }
}

/// Shrunk by the model test: a whole `set` adds back a group that left
/// earlier; a patch of that group's rows through `at_key` then finds it.
#[test]
fn a_patch_of_a_nested_list_after_a_whole_set_finds_its_group() {
    let owner = Owner::new();
    owner.set();
    let store = Store::new(board(&[(2, &[(0, 0)])]));
    // a view iterating both levels: their key maps exist
    for group in store.groups() {
        assert_eq!(group.rows().into_iter().count(), 1);
    }
    store.patch(board(&[(0, &[])]));
    store.set(board(&[(0, &[]), (2, &[])]));
    store.groups().at_key(2).rows().patch(vec![]);
    assert_eq!(store.groups().at_key(2).rows().into_iter().count(), 0);
}

/// A list read below a row whose key is absent (a reader that runs before
/// its row is dropped) must not take a path a sibling row's list has.
#[test]
fn a_list_read_through_an_absent_key_leaves_sibling_rows_alone() {
    let owner = Owner::new();
    owner.set();
    let store = Store::new(board(&[(0, &[]), (2, &[])]));
    assert_eq!(store.groups().into_iter().count(), 2);
    // a reader of a group that is gone
    assert_eq!(store.groups().at_key(9).rows().into_iter().count(), 0);
    store.groups().at_key(2).rows().patch(vec![Row { id: 1, text: 1 }]);
    assert_eq!(store.groups().at_key(2).rows().into_iter().count(), 1);
}

#[tokio::test]
async fn an_initially_absent_key_wakes_its_reader_on_insertion() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(list(&[]));
    let field = store.rows().at_key(7).text();
    let seen = Arc::new(Mutex::new(Vec::new()));
    Effect::new_sync({
        let seen = seen.clone();
        move |_| seen.lock().unwrap().push(field.try_get())
    });
    settle().await;
    assert_eq!(*seen.lock().unwrap(), [None]);

    store.patch(list(&[(7, 42)]));
    settle().await;
    assert_eq!(*seen.lock().unwrap(), [None, Some(42)]);

    store.patch(list(&[(7, 42), (8, 100)]));
    settle().await;
    assert_eq!(*seen.lock().unwrap(), [None, Some(42)]);

    store.patch(list(&[(7, 43), (8, 100)]));
    settle().await;
    assert_eq!(*seen.lock().unwrap(), [None, Some(42), Some(43)]);
}

#[derive(Store, Patch)]
enum ListScreen {
    Active(List),
    Inactive,
}

#[tokio::test]
async fn a_variant_switch_disposes_an_old_payload_list_before_it_reads() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(ListScreen::Active(list(&[(1, 10)])));
    let arm = owner.child();
    Effect::new_sync({
        let arm = arm.clone();
        move |_| {
            if !store.active() {
                arm.cleanup();
            }
        }
    });
    settle().await;

    let rows = store.active_0().unwrap().rows();
    let seen = Arc::new(Mutex::new(Vec::new()));
    arm.with(|| {
        let seen = seen.clone();
        Effect::new_sync(move |_| {
            // Report a panic via the assertion, even if the executor catches it.
            let count =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    rows.into_iter().count()
                }));
            seen.lock().unwrap().push(count.ok());
        });
    });
    settle().await;
    assert_eq!(*seen.lock().unwrap(), [Some(1)]);

    store.patch(ListScreen::Inactive);
    settle().await;
    assert_eq!(*seen.lock().unwrap(), [Some(1)]);
}

#[derive(Debug, Clone, PartialEq, Store, Patch)]
enum TwoScreens {
    First(List),
    Second(List),
}

/// A screen that watches the whole value (not a variant accessor) owns the
/// arm of the variant it drew. When a patch replaces the variant, the old
/// arm's list may run before the screen drops the arm: it reads the old
/// variant's payload as gone (no rows), rather than panicking in the
/// payload's projection, and no row reader of the old arm runs.
#[tokio::test]
async fn a_variant_switch_reads_an_old_payload_list_as_gone() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(TwoScreens::First(list(&[(1, 10), (2, 20)])));
    let ran_in_old_arm: Arc<Mutex<Vec<String>>> = Default::default();
    let screens: Arc<Mutex<Vec<bool>>> = Default::default();
    let arm: Arc<Mutex<Option<Owner>>> = Default::default();
    {
        let (ran, screens, arm) = (ran_in_old_arm.clone(), screens.clone(), arm.clone());
        let parent = owner.clone();
        Effect::new_sync(move |_| {
            let first = store.with(|v| matches!(v, TwoScreens::First(_)));
            screens.lock().unwrap().push(first);
            if let Some(old) = arm.lock().unwrap().take() {
                old.cleanup();
            }
            if !first {
                return;
            }
            let new_arm = parent.child();
            let ran = ran.clone();
            new_arm.with(|| {
                let lines = untrack(|| store.first_0()).unwrap().rows();
                let rows_owners: Arc<Mutex<HashMap<u32, Owner>>> = Default::default();
                let row_parent = Owner::current().unwrap();
                Effect::new_sync(move |prev: Option<()>| {
                    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        lines.into_iter().map(|row| row.id().get_untracked()).collect::<Vec<_>>()
                    }));
                    if prev.is_some() {
                        match &outcome {
                            Ok(ids) if ids.is_empty() => {}
                            _ => ran.lock().unwrap().push(format!("list {:?}", outcome.as_ref().ok())),
                        }
                    }
                    let Ok(ids) = outcome else { return };
                    let mut owners = rows_owners.lock().unwrap();
                    for id in ids {
                        if owners.contains_key(&id) {
                            continue;
                        }
                        let row_owner = row_parent.child();
                        let row = lines.at_key(id);
                        let ran = ran.clone();
                        row_owner.with(|| {
                            Effect::new_sync(move |prev: Option<()>| {
                                store.with(|_| ());
                                let text = row.text().try_get();
                                if prev.is_some() {
                                    ran.lock().unwrap().push(format!("row {id} {text:?}"));
                                }
                            });
                        });
                        owners.insert(id, row_owner);
                    }
                });
            });
            *arm.lock().unwrap() = Some(new_arm);
        });
    }
    settle().await;
    assert_eq!(*screens.lock().unwrap(), [true]);

    store.patch(TwoScreens::Second(list(&[(3, 30)])));
    settle().await;

    assert_eq!(*screens.lock().unwrap(), [true, false]);
    assert!(
        ran_in_old_arm.lock().unwrap().is_empty(),
        "ran inside the old arm after the variant changed: {:?}",
        ran_in_old_arm.lock().unwrap()
    );
}

/// A handle to a variant's payload, taken while the variant matched, reads
/// as absent once the variant changed, and so do the fields below it.
#[test]
fn an_old_variant_payload_handle_reads_as_absent() {
    let owner = Owner::new();
    owner.set();
    let store = Store::new(TwoScreens::First(list(&[(1, 10)])));
    let payload = store.first_0().unwrap();
    let rows = payload.rows();
    store.patch(TwoScreens::Second(list(&[(2, 20)])));
    assert!(payload.reader().is_none());
    assert!(payload.note().try_get().is_none());
    assert_eq!(rows.into_iter().count(), 0);
    assert!(rows.at_key(1).text().try_get().is_none());
}

/// A write through a handle to a variant that no longer matches is refused,
/// and wakes no reader.
#[tokio::test]
async fn a_refused_write_through_an_old_variant_handle_wakes_no_reader() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(TwoScreens::First(list(&[(1, 10)])));
    let payload = store.first_0().unwrap();
    store.patch(TwoScreens::Second(list(&[(2, 20)])));
    let runs = Arc::new(Mutex::new(0));
    {
        let runs = runs.clone();
        Effect::new_sync(move |_| {
            store.with(|_| ());
            *runs.lock().unwrap() += 1;
        });
    }
    settle().await;
    assert_eq!(*runs.lock().unwrap(), 1);

    payload.note().set(5);
    settle().await;

    assert_eq!(*runs.lock().unwrap(), 1, "a refused write woke a reader");
}
