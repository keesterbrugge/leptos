//! The structure triggers move wakes earlier; they add no effect runs. Counts
//! runs of the list (iterating by key) and of surviving row 2's reader per
//! write. The expected counts are what #5063 gives.
use any_spawner::Executor;
use reactive_graph::{
    effect::Effect,
    owner::Owner,
    traits::{Get, Set, Update},
};
use reactive_stores::Store;
use std::{cell::Cell, rc::Rc};

#[derive(Store, Clone)]
struct Page {
    #[store(key: u32 = |r| r.id)]
    other: Vec<Row>,
    group: Group,
}

#[derive(Store, Clone)]
struct Group {
    #[store(key: u32 = |r| r.id)]
    rows: Vec<Row>,
}

#[derive(Store, Clone)]
struct Row {
    id: u32,
    label: String,
}

fn row(id: u32, label: &str) -> Row {
    Row {
        id,
        label: label.into(),
    }
}

fn page(rows: Vec<Row>) -> Page {
    Page {
        other: vec![row(9, "nine")],
        group: Group { rows },
    }
}

fn runs(write: impl FnOnce(Store<Page>)) -> (usize, usize) {
    _ = Executor::init_futures_executor();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(page(vec![row(1, "one"), row(2, "two")]));
    let list_runs = Rc::new(Cell::new(0));
    let row2_runs = Rc::new(Cell::new(0));
    Effect::new({
        let list_runs = list_runs.clone();
        move |_| {
            list_runs.set(list_runs.get() + 1);
            let _ = store.group().rows().into_iter().count();
        }
    });
    Effect::new({
        let row2_runs = row2_runs.clone();
        move |_| {
            row2_runs.set(row2_runs.get() + 1);
            let _ = store.group().rows().at_key(2).label().try_get();
        }
    });
    Executor::poll_local();
    list_runs.set(0);
    row2_runs.set(0);
    write(store);
    Executor::poll_local();
    (list_runs.get(), row2_runs.get())
}

#[test]
fn effect_runs_per_write() {
    assert_eq!(
        runs(|s| s.set(page(vec![row(1, "one"), row(2, "TWO")]))),
        (1, 1)
    );
    assert_eq!(runs(|s| s.set(page(vec![row(2, "two")]))), (1, 1));
    assert_eq!(
        runs(|s| s.group().set(Group {
            rows: vec![row(1, "one"), row(2, "TWO")],
        })),
        (1, 1)
    );
    assert_eq!(
        runs(|s| s.group().rows().at_key(2).label().set("TWO".into())),
        (1, 1)
    );
    assert_eq!(
        runs(|s| s.group().rows().at_key(1).label().set("ONE".into())),
        (1, 0)
    );
    assert_eq!(runs(|s| s.other().set(vec![row(8, "eight")])), (0, 0));
    assert_eq!(
        runs(|s| s.group().rows().update(|r| r.push(row(3, "three")))),
        (1, 1)
    );
}
