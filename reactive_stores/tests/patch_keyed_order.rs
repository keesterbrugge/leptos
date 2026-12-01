//! A removed row's reader that also reads a field patched after the keyed
//! list must not run before what iterates the list has dropped the row.

use any_spawner::Executor;
use reactive_graph::{
    effect::Effect,
    owner::Owner,
    traits::{Get, Read},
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
struct Page {
    #[store(key: u32 = |row| row.id)]
    rows: Vec<Line>,
    total: u32,
}

#[derive(Debug, Clone, PartialEq, Store, Patch)]
struct Line {
    id: u32,
    text: String,
}

fn line(id: u32, text: &str) -> Line {
    Line { id, text: text.into() }
}

#[tokio::test]
async fn a_removed_rows_reader_of_a_later_field_runs_after_the_list_drops_it() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(Page {
        rows: vec![line(1, "a"), line(2, "b")],
        total: 2,
    });
    let rows = store.rows();
    let row_owners: Arc<Mutex<HashMap<u32, Owner>>> = Default::default();
    // what `<For>` does: drop the owner of a row whose key left the list
    {
        let rows = rows.clone();
        let row_owners = row_owners.clone();
        Effect::new_sync(move |_| {
            rows.track_field();
            let keys: Vec<u32> =
                rows.reader().unwrap().iter().map(|row| row.id).collect();
            row_owners.lock().unwrap().retain(|id, row_owner| {
                let kept = keys.contains(id);
                if !kept {
                    row_owner.cleanup();
                }
                kept
            });
        });
    }
    let failed = Arc::new(Mutex::new(Vec::new()));
    for id in [1, 2] {
        let row_owner = owner.child();
        let row = rows.clone().at_key(id);
        let failed = failed.clone();
        row_owner.with(|| {
            Effect::new_sync(move |_| {
                // a value shared by the page, patched after the list
                let _ = store.total().get();
                if row.clone().text().try_read().is_none() {
                    failed.lock().unwrap().push(id);
                }
            });
        });
        row_owners.lock().unwrap().insert(id, row_owner);
    }
    tick().await;

    store.patch(Page {
        rows: vec![line(2, "b")],
        total: 1,
    });
    tick().await;

    assert_eq!(
        *failed.lock().unwrap(),
        Vec::<u32>::new(),
        "a removed row's reader ran before the list dropped it"
    );
}
