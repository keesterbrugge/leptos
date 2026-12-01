//! Regression tests: removing a row from a keyed field by patching the
//! *parent* store.
//!
//! `KeyedSubfield::patch` notifies only `children` when the structure of the
//! collection changes, because every keyed row tracks `this` on all of its
//! ancestor paths. The derived `Patch` for a struct holding a keyed field
//! notified the field's path in full, `this` included, so every row's reader
//! ran again, the removed row's among them. That reader finds no row for its
//! key: `try_get` answers `None`, and `get` panics ("you tried to access a
//! reactive value ... but it has already been disposed") before a keyed list
//! view has taken the row away.

use any_spawner::Executor;
use reactive_graph::{
    effect::Effect,
    owner::Owner,
    traits::{Get, GetUntracked},
};
use reactive_stores::{Patch, Store};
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

#[derive(Debug, Clone, PartialEq, Store, Patch)]
enum Screen {
    // the variant the patch does not leave: only `Shown` is drawn here
    #[allow(dead_code)]
    Empty,
    Shown(Page),
}

fn page(rows: &[(u32, &str)]) -> Page {
    Page {
        title: "t".into(),
        rows: rows
            .iter()
            .map(|(id, text)| Line {
                id: *id,
                text: (*text).into(),
            })
            .collect(),
    }
}

type Runs = Arc<Mutex<Vec<(u32, Option<String>)>>>;

/// One reader per row, each under an owner of its own, as a keyed list
/// view draws its rows. Each run records what the row's text read as.
fn read_each_row<R>(
    rows: impl IntoIterator<Item = R>,
    id: impl Fn(&R) -> u32,
    text: impl Fn(&R) -> Option<String> + Clone + Send + Sync + 'static,
) -> (Runs, Vec<Owner>)
where
    R: Send + Sync + 'static,
{
    let runs: Runs = Default::default();
    let owners = rows
        .into_iter()
        .map(|row| {
            let owner = Owner::new();
            let id = id(&row);
            owner.with(|| {
                let runs = Arc::clone(&runs);
                let text = text.clone();
                Effect::new_sync(move |_: Option<()>| {
                    runs.lock().unwrap().push((id, text(&row)));
                });
            });
            owner
        })
        .collect();
    (runs, owners)
}

fn after_first_runs(runs: &Runs) -> Vec<(u32, Option<String>)> {
    runs.lock().unwrap()[3..].to_vec()
}

#[tokio::test]
async fn removing_a_row_through_the_parent_runs_no_reader_of_its_rows() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(page(&[(1, "a"), (2, "b"), (3, "c")]));
    let (runs, _owners) = read_each_row(
        store.rows(),
        |row| row.id().get_untracked(),
        |row| row.text().try_get(),
    );
    tick().await;
    tick().await;
    assert_eq!(runs.lock().unwrap().len(), 3);

    store.patch(page(&[(2, "b"), (3, "c")]));
    tick().await;
    tick().await;

    // neither the removed row's reader nor the readers of the rows that
    // stayed, unchanged, run again
    assert_eq!(after_first_runs(&runs), []);
    let ids: Vec<u32> = store
        .rows()
        .into_iter()
        .map(|row| row.id().get_untracked())
        .collect();
    assert_eq!(ids, [2, 3]);
}

#[tokio::test]
async fn removing_a_row_through_the_parent_still_runs_the_reader_of_a_changed_row()
 {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(page(&[(1, "a"), (2, "b"), (3, "c")]));
    let (runs, _owners) = read_each_row(
        store.rows(),
        |row| row.id().get_untracked(),
        |row| row.text().try_get(),
    );
    tick().await;
    tick().await;

    store.patch(page(&[(2, "b"), (3, "C")]));
    tick().await;
    tick().await;

    assert_eq!(after_first_runs(&runs), [(3, Some("C".to_string()))]);
}

#[tokio::test]
async fn removing_a_row_through_the_parent_notifies_what_iterates_the_rows() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(page(&[(1, "a"), (2, "b"), (3, "c")]));
    let seen = Arc::new(Mutex::new(Vec::new()));
    Effect::new_sync({
        let seen = Arc::clone(&seen);
        move |_: Option<()>| {
            let ids: Vec<u32> = store
                .rows()
                .into_iter()
                .map(|row| row.id().get_untracked())
                .collect();
            seen.lock().unwrap().push(ids);
        }
    });
    tick().await;
    tick().await;

    store.patch(page(&[(2, "b"), (3, "c")]));
    tick().await;
    tick().await;

    assert_eq!(*seen.lock().unwrap(), [vec![1, 2, 3], vec![2, 3]]);
}

#[tokio::test]
async fn removing_a_row_through_the_parent_reaches_rows_held_before_it() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(page(&[(1, "a"), (2, "b"), (3, "c")]));
    let third = store.rows().into_iter().nth(2).unwrap();
    assert_eq!(third.text().get(), "c");

    store.patch(page(&[(2, "b"), (3, "c")]));
    assert_eq!(third.text().get(), "c");
    assert_eq!(third.id().get(), 3);
}

#[tokio::test]
async fn removing_a_row_from_a_variant_payload_runs_no_reader_of_its_rows() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store =
        Store::new(Screen::Shown(page(&[(1, "a"), (2, "b"), (3, "c")])));
    let shown = store.shown_0().unwrap();
    let (runs, _owners) = read_each_row(
        shown.rows(),
        |row| row.id().get_untracked(),
        |row| row.text().try_get(),
    );
    tick().await;
    tick().await;
    assert_eq!(runs.lock().unwrap().len(), 3);

    store.patch(Screen::Shown(page(&[(2, "b"), (3, "c")])));
    tick().await;
    tick().await;

    assert_eq!(after_first_runs(&runs), []);
}

#[tokio::test]
async fn removing_a_row_through_the_keyed_field_runs_no_reader_of_its_rows() {
    // the keyed field's own `patch`, for comparison: this already held
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(page(&[(1, "a"), (2, "b"), (3, "c")]));
    let (runs, _owners) = read_each_row(
        store.rows(),
        |row| row.id().get_untracked(),
        |row| row.text().try_get(),
    );
    tick().await;
    tick().await;

    store.rows().patch(page(&[(2, "b"), (3, "c")]).rows);
    tick().await;
    tick().await;

    assert_eq!(after_first_runs(&runs), []);
}

#[derive(Debug, Clone, PartialEq, Store, Patch)]
struct Walk {
    #[store(key: u32 = |spot| spot.id)]
    spots: Vec<Spot>,
}

#[derive(Debug, Clone, PartialEq, Store, Patch)]
struct Spot {
    id: u32,
    #[store(key: u32 = |line| line.id)]
    lines: Vec<Line>,
}

fn walk(spots: &[(u32, &[(u32, &str)])]) -> Walk {
    Walk {
        spots: spots
            .iter()
            .map(|(id, lines)| Spot {
                id: *id,
                lines: page(lines).rows,
            })
            .collect(),
    }
}

#[tokio::test]
async fn removing_rows_at_two_levels_through_the_parent_runs_no_reader_of_the_inner_rows()
 {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(walk(&[
        (1, &[(11, "a")]),
        (2, &[(21, "b"), (22, "c"), (23, "d")]),
    ]));
    let second = store.spots().into_iter().nth(1).unwrap();
    let (runs, _owners) = read_each_row(
        second.lines(),
        |line| line.id().get_untracked(),
        |line| line.text().try_get(),
    );
    tick().await;
    tick().await;
    assert_eq!(runs.lock().unwrap().len(), 3);

    // the first spot goes, and so does the second spot's first line
    store.patch(walk(&[(2, &[(22, "c"), (23, "d")])]));
    tick().await;
    tick().await;

    assert_eq!(after_first_runs(&runs), []);
    let ids: Vec<u32> = second
        .lines()
        .into_iter()
        .map(|line| line.id().get_untracked())
        .collect();
    assert_eq!(ids, [22, 23]);
}
