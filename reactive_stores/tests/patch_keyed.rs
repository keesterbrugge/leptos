//! Regression tests for `Patch` on a struct with a `#[store(key)]` field.
//!
//! The derive looked the keys up under the struct's path instead of the
//! field's, so patching panicked with "could not find key for index" once a
//! row changed. Rows that nothing had read through their keys kept their old
//! values, and the lookup left an empty key set behind for later reads.

use reactive_graph::{
    effect::Effect,
    owner::Owner,
    traits::{Get, GetUntracked, Read},
};
use reactive_stores::{Patch, Store, StoreField, StorePath};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

async fn tick() {
    tokio::time::sleep(Duration::from_micros(10)).await;
}

#[derive(Debug, Clone, PartialEq, Store, Patch)]
struct Page {
    title: String,
    #[store(key: u32 = |row| row.id)]
    rows: Vec<Line>,
}

#[derive(Debug, Clone, PartialEq, Store, Patch)]
struct Line {
    id: u32,
    text: String,
}

fn page(first: &str) -> Page {
    Page {
        title: "t".into(),
        rows: vec![
            Line {
                id: 1,
                text: first.into(),
            },
            Line {
                id: 2,
                text: "same".into(),
            },
        ],
    }
}

fn texts(store: Store<Page>) -> Vec<String> {
    store
        .rows()
        .into_iter()
        .map(|row| row.text().get_untracked())
        .collect()
}

#[test]
fn patch_updates_keyed_rows_that_were_read() {
    let owner = Owner::new();
    owner.set();
    let store = Store::new(page("old"));
    assert_eq!(texts(store), ["old", "same"]);

    // previously: "could not find key for index (StorePath([]), 1)"
    store.patch(page("new"));
    assert_eq!(texts(store), ["new", "same"]);
}

#[test]
fn patch_updates_keyed_rows_never_read() {
    let owner = Owner::new();
    owner.set();
    let store = Store::new(page("old"));

    store.patch(page("new"));
    assert_eq!(store.get_untracked(), page("new"));

    // rows read only now follow the next patch
    assert_eq!(texts(store), ["new", "same"]);
    store.patch(page("newer"));
    assert_eq!(texts(store), ["newer", "same"]);
}

#[tokio::test]
async fn patch_runs_only_the_readers_of_the_row_that_changed() {
    _ = any_spawner::Executor::init_tokio();
    let store = Store::new(page("old"));
    let seen = Arc::new(Mutex::new(Vec::new()));
    for row in store.rows().into_iter() {
        let seen = seen.clone();
        Effect::new_sync(move |_| {
            seen.lock().unwrap().push(row.text().get());
        });
    }
    tick().await;
    tick().await;
    assert_eq!(*seen.lock().unwrap(), ["old", "same"]);

    store.patch(page("new"));
    tick().await;
    tick().await;
    assert_eq!(*seen.lock().unwrap(), ["old", "same", "new"]);
}

#[derive(Clone, Store, Patch)]
enum Screen {
    A(Page),
}

#[tokio::test]
async fn parent_patch_removes_keyed_row_from_struct() {
    let store = Store::new(page("removed"));
    assert_parent_patch_removes_keyed_row(store, |page| store.patch(page))
        .await;
}

#[tokio::test]
async fn parent_patch_removes_keyed_row_from_enum_payload() {
    let store = Store::new(Screen::A(page("removed")));
    assert_parent_patch_removes_keyed_row(store.a_0().unwrap(), |page| {
        store.patch(Screen::A(page));
    })
    .await;
}

async fn assert_parent_patch_removes_keyed_row<Inner>(
    parent: Inner,
    patch: impl FnOnce(Page),
) where
    Inner: StoreField<Value = Page> + Clone + Send + Sync + 'static,
{
    _ = any_spawner::Executor::init_tokio();
    let owner = Owner::new();
    let rows = parent.rows();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let row_owners = [owner.child(), owner.child()];
    for (row, row_owner) in rows.clone().into_iter().zip(&row_owners) {
        let id = row.clone().id().get_untracked();
        let seen = seen.clone();
        row_owner.with(|| {
            Effect::new_sync(move |_| {
                // Record a failed read instead of panicking in the executor.
                let text =
                    row.clone().text().try_read().map(|text| text.clone());
                seen.lock().unwrap().push((id, text));
            });
        });
    }
    let lengths = Arc::new(Mutex::new(Vec::new()));
    owner.with(|| {
        let rows = rows.clone();
        let lengths = lengths.clone();
        Effect::new_sync(move |_| {
            rows.track_field();
            lengths.lock().unwrap().push(rows.reader().unwrap().len());
        });
    });
    tick().await;
    assert_eq!(
        *seen.lock().unwrap(),
        [(1, Some("removed".into())), (2, Some("same".into()))]
    );

    let mut new = page("removed");
    new.rows.remove(0);
    patch(new);

    // Inspect the key map before row reads can repair stale indices.
    let path: StorePath = rows.path().into_iter().collect();
    let keys = rows.keys().unwrap();
    let indices = keys.with_existing_field_keys(&path, |keys| {
        (
            keys.get(&1_u32).map(|(_, idx)| idx),
            keys.get(&2_u32).map(|(_, idx)| idx),
        )
    });
    tick().await;

    assert_eq!(*lengths.lock().unwrap(), [2, 1]);
    assert_eq!(
        (seen.lock().unwrap().clone(), indices),
        (
            vec![(1, Some("removed".into())), (2, Some("same".into()))],
            Some((None, Some(0))),
        ),
        "structure-only removal should leave row effects idle and refresh keys"
    );
    assert!(rows.clone().at_key(1).text().try_read().is_none());
    assert_eq!(rows.at_key(2).text().get(), "same");
}

#[derive(Store, Patch)]
struct Pages {
    #[store(key: String = |page| page.title.clone())]
    pages: Vec<Page>,
}

#[test]
fn parent_patch_refreshes_keys_inside_a_moved_keyed_row() {
    let owner = Owner::new();
    owner.set();

    let mut kept = page("removed");
    kept.title = "kept".into();
    let store = Store::new(Pages {
        pages: vec![page("discarded"), kept.clone()],
    });
    let rows = store.pages().at_key("kept".into()).rows();
    let survivor = rows.at_key(2).text();
    assert_eq!(survivor.get_untracked(), "same");

    let path: StorePath = rows.path().into_iter().collect();
    let keys = rows.keys().unwrap();
    let survivor_key = keys
        .with_existing_field_keys(&path, |keys| keys.get(&2_u32))
        .flatten()
        .unwrap();
    assert_eq!(survivor_key.1, 1);

    kept.rows.remove(0);
    store.patch(Pages { pages: vec![kept] });

    let indices = keys.with_existing_field_keys(&path, |keys| {
        (keys.get(&1_u32), keys.get(&2_u32))
    });
    assert_eq!(indices, Some((None, Some((survivor_key.0, 0)))));
    assert_eq!(survivor.get_untracked(), "same");
}
