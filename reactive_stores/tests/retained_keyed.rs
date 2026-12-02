use any_spawner::Executor;
use reactive_graph::{
    effect::Effect,
    owner::Owner,
    traits::{Get, GetUntracked, Set, Write},
};
use reactive_stores::{Field, Patch, Store};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Clone, Store, Patch)]
struct Row {
    id: u32,
    value: u32,
}

#[derive(Store, Patch)]
struct Page {
    signal: u32,
    #[store(key: u32 = |row| row.id)]
    rows: Vec<Row>,
}

#[derive(Store, Patch)]
enum Screen {
    Active(Page),
    Inactive,
}

fn page(value: Option<u32>) -> Page {
    Page {
        signal: 0,
        rows: value
            .into_iter()
            .map(|value| Row { id: 1, value })
            .collect(),
    }
}

#[tokio::test]
async fn a_queued_row_reader_can_read_after_a_later_write_removes_its_key() {
    _ = Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(page(Some(42)));
    let live = store.rows().at_key(1);
    let arm = owner.child();
    let seen = Arc::new(Mutex::new(Vec::new()));
    arm.with(|| {
        let retained = Field::<Row>::from(live).retaining_last_value();
        let seen = seen.clone();
        Effect::new_sync(move |_| {
            let trigger = store.signal().get();
            seen.lock()
                .unwrap()
                .push((trigger, retained.value().try_get()));
        });
    });
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(*seen.lock().unwrap(), [(0, Some(42))]);

    // The first write wakes the row before the second write removes it.
    store.signal().set(1);
    store.patch(Page {
        signal: 1,
        ..page(None)
    });
    tokio::time::sleep(Duration::from_millis(1)).await;

    assert_eq!(*seen.lock().unwrap(), [(0, Some(42)), (1, Some(42))]);
    assert!(live.value().try_get_untracked().is_none());
}

#[test]
fn a_retained_row_can_read_its_last_value_after_its_variant_disappears() {
    let owner = Owner::new();
    owner.set();
    let store = Store::new(Screen::Active(page(Some(10))));
    let live = store.active_0().unwrap().rows().at_key(1);
    let arm = owner.child();
    let retained = arm.with(|| Field::<Row>::from(live).retaining_last_value());
    assert_eq!(retained.value().get_untracked(), 10);
    store.patch(Screen::Active(page(Some(20))));
    assert_eq!(retained.value().get_untracked(), 20);

    store.patch(Screen::Inactive);
    assert_eq!(retained.value().get_untracked(), 20);
    assert!(live.value().try_get_untracked().is_none());
    assert!(retained.value().try_write().is_none());

    arm.cleanup();
    assert!(retained.try_get_untracked().is_none());
}
