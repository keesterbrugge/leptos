//! A keyed list held directly by an enum variant's field
//! (`Variant { #[store(key: …)] rows: Vec<_> }`) is accessed and patched by
//! key, as a keyed struct field is: a patch runs only the readers of the
//! rows that changed, and a row's handle follows its key.

use any_spawner::Executor;
use reactive_graph::{
    effect::Effect,
    owner::Owner,
    traits::{GetUntracked, Read},
};
use reactive_stores::{Patch, Store, StoreField};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

async fn tick() {
    tokio::time::sleep(Duration::from_micros(10)).await;
}

#[derive(Debug, Clone, PartialEq, Store, Patch)]
struct Line {
    id: u32,
    text: String,
}

#[derive(Debug, Clone, PartialEq, Store, Patch)]
enum Screen {
    Empty,
    Listed {
        #[store(key: u32 = |line| line.id)]
        lines: Vec<Line>,
        total: u32,
    },
    Pair(u32, #[store(key: u32 = |line| line.id)] Vec<Line>),
}

fn lines(rows: &[(u32, &str)]) -> Vec<Line> {
    rows.iter()
        .map(|(id, text)| Line {
            id: *id,
            text: (*text).into(),
        })
        .collect()
}

fn listed(rows: &[(u32, &str)]) -> Screen {
    Screen::Listed {
        lines: lines(rows),
        total: rows.len() as u32,
    }
}

type Runs = Arc<Mutex<Vec<(u32, Option<String>)>>>;

/// Reads each row's text by key under an owner of its own, as `<For>`
/// draws a row, recording every run of each reader.
fn read_each_row<S>(rows: S, owner: &Owner) -> (Runs, HashMap<u32, Owner>)
where
    S: IntoIterator + Clone,
    S::Item: StoreField<Value = Line>
        + reactive_graph::traits::Track
        + Clone
        + Send
        + Sync
        + 'static,
{
    let runs: Runs = Default::default();
    let mut owners = HashMap::new();
    for row in rows {
        let id = row.clone().id().get_untracked();
        let row_owner = owner.child();
        let runs = runs.clone();
        row_owner.with(|| {
            Effect::new_sync(move |_| {
                let text =
                    row.clone().text().try_read().map(|text| text.clone());
                runs.lock().unwrap().push((id, text));
            });
        });
        owners.insert(id, row_owner);
    }
    (runs, owners)
}

fn after_first_runs(runs: &Runs, rows: usize) -> Vec<(u32, Option<String>)> {
    runs.lock().unwrap()[rows..].to_vec()
}

#[tokio::test]
async fn removing_a_row_runs_no_reader_and_follows_the_keys() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(listed(&[(1, "a"), (2, "b"), (3, "c")]));
    let rows = store.listed_lines().expect("listed");
    let (runs, _owners) = read_each_row(rows, &owner);
    tick().await;

    store.patch(listed(&[(2, "b"), (3, "c")]));
    tick().await;

    assert_eq!(after_first_runs(&runs, 3), vec![]);
    assert!(rows.at_key(1).text().try_read().is_none());
    assert_eq!(rows.at_key(2).text().get_untracked(), "b");
    assert_eq!(rows.at_key(3).text().get_untracked(), "c");
    let order: Vec<u32> = rows
        .into_iter()
        .map(|row| row.id().get_untracked())
        .collect();
    assert_eq!(order, [2, 3]);
}

#[tokio::test]
async fn changing_a_row_runs_only_its_reader() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(listed(&[(1, "a"), (2, "b")]));
    let rows = store.listed_lines().expect("listed");
    let (runs, _owners) = read_each_row(rows, &owner);
    tick().await;

    store.patch(listed(&[(1, "a"), (2, "B")]));
    tick().await;

    assert_eq!(after_first_runs(&runs, 2), vec![(2, Some("B".into()))]);
}

#[tokio::test]
async fn reordering_rows_runs_no_reader_and_keeps_each_row_on_its_key() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(listed(&[(1, "a"), (2, "b"), (3, "c")]));
    let rows = store.listed_lines().expect("listed");
    let (runs, _owners) = read_each_row(rows, &owner);
    tick().await;

    store.patch(listed(&[(3, "c"), (1, "a"), (2, "b")]));
    tick().await;

    assert_eq!(after_first_runs(&runs, 3), vec![]);
    let order: Vec<(u32, String)> = rows
        .into_iter()
        .map(|row| (row.id().get_untracked(), row.text().get_untracked()))
        .collect();
    assert_eq!(order, [(3, "c".into()), (1, "a".into()), (2, "b".into())]);
}

#[tokio::test]
async fn an_unnamed_variant_field_is_keyed_too() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(Screen::Pair(7, lines(&[(1, "a"), (2, "b")])));
    let rows = store.pair_1().expect("pair");
    let (runs, _owners) = read_each_row(rows, &owner);
    tick().await;

    store.patch(Screen::Pair(7, lines(&[(2, "B")])));
    tick().await;

    assert_eq!(after_first_runs(&runs, 2), vec![(2, Some("B".into()))]);
    assert!(rows.at_key(1).text().try_read().is_none());
}

/// A view that matches the variant draws its rows under the arm's owner,
/// and drops that owner when the variant changes. The rows' readers track
/// the enum's path too, but the arm, subscribed before them, runs first.
#[tokio::test]
async fn a_change_of_variant_drops_the_rows_before_their_readers_run() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(listed(&[(1, "a"), (2, "b")]));
    let arm = Arc::new(Mutex::new(Some(owner.child())));
    {
        let arm = arm.clone();
        Effect::new_sync(move |_| {
            if !store.listed()
                && let Some(arm) = arm.lock().unwrap().take()
            {
                arm.cleanup();
            }
        });
    }
    let rows = store.listed_lines().expect("listed");
    let arm_owner = arm.lock().unwrap().clone().expect("arm");
    let (runs, _owners) = read_each_row(rows, &arm_owner);
    tick().await;

    store.patch(Screen::Empty);
    tick().await;

    assert_eq!(after_first_runs(&runs, 2), vec![]);
}

/// The accessors of a variant's fields read through infallible projections
/// (`fn(&Prev) -> &T`), so a handle taken while the variant matched panics
/// if it is read after the variant changed. A view must drop such handles
/// with the arm that took them, as the test above does.
#[test]
#[should_panic(expected = "accessed an enum field that is no longer matched")]
fn a_handle_read_after_its_variant_changed_panics() {
    let owner = Owner::new();
    owner.set();
    let store = Store::new(listed(&[(1, "a")]));
    let row = store.listed_lines().expect("listed").at_key(1).text();
    store.patch(Screen::Empty);
    let _ = row.try_read();
}

#[tokio::test]
async fn a_variant_left_and_entered_again_reads_its_new_rows_by_key() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(listed(&[(1, "a"), (2, "b")]));
    let first: Vec<u32> = store
        .listed_lines()
        .expect("listed")
        .into_iter()
        .map(|row| row.id().get_untracked())
        .collect();
    assert_eq!(first, [1, 2]);

    store.patch(Screen::Empty);
    store.patch(listed(&[(2, "B"), (3, "c")]));

    let rows = store.listed_lines().expect("listed again");
    let shown: Vec<(u32, String)> = rows
        .into_iter()
        .map(|row| (row.id().get_untracked(), row.text().get_untracked()))
        .collect();
    assert_eq!(shown, [(2, "B".into()), (3, "c".into())]);
    assert_eq!(rows.at_key(3).text().get_untracked(), "c");
    assert!(rows.at_key(1).text().try_read().is_none());
}

#[derive(Debug, Clone, PartialEq, Store, Patch)]
struct Board {
    #[store(key: u32 = |section| section.id)]
    sections: Vec<Section>,
}

#[derive(Debug, Clone, PartialEq, Store, Patch)]
struct Section {
    id: u32,
    screen: Screen,
}

fn board(sections: &[(u32, &[(u32, &str)])]) -> Board {
    Board {
        sections: sections
            .iter()
            .map(|(id, rows)| Section {
                id: *id,
                screen: listed(rows),
            })
            .collect(),
    }
}

#[tokio::test]
async fn a_variants_keyed_rows_inside_a_moved_keyed_row() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(board(&[
        (1, &[(10, "x")]),
        (2, &[(21, "a"), (22, "b"), (23, "c")]),
    ]));
    let rows = store
        .sections()
        .at_key(2)
        .screen()
        .listed_lines()
        .expect("listed");
    let (runs, _owners) = read_each_row(rows, &owner);
    tick().await;

    // the outer row moves to index 0 and an inner row goes, while another
    // inner row changes
    store.patch(board(&[(2, &[(22, "B"), (23, "c")])]));
    tick().await;

    assert_eq!(after_first_runs(&runs, 3), vec![(22, Some("B".into()))]);
    assert!(rows.at_key(21).text().try_read().is_none());
    assert_eq!(rows.at_key(23).text().get_untracked(), "c");

    // a later change still reaches the row at its new place
    store.patch(board(&[(2, &[(22, "B"), (23, "C")])]));
    tick().await;
    assert_eq!(
        after_first_runs(&runs, 3),
        vec![(22, Some("B".into())), (23, Some("C".into()))]
    );
}
