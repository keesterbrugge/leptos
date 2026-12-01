use reactive_graph::{
    effect::Effect,
    owner::Owner,
    traits::{Get, GetUntracked, Write},
};
use reactive_stores::{Patch, Store};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Clone, Store, Patch)]
enum Cart {
    Open {
        #[store(key: u32 = |line| line.id)]
        lines: Vec<Line>,
        sum: u32,
    },
    Closed,
    Saved(#[store(key: String = |line| line.text.clone())] Vec<Line>),
}

#[derive(Clone, Store, Patch)]
struct Line {
    id: u32,
    text: String,
}

fn cart(lines: &[(u32, &str)]) -> Cart {
    Cart::Open {
        lines: lines
            .iter()
            .map(|&(id, text)| Line {
                id,
                text: text.into(),
            })
            .collect(),
        sum: 0,
    }
}

async fn tick() {
    tokio::time::sleep(Duration::from_micros(10)).await;
}

#[tokio::test]
async fn named_variant_patches_rows_by_key() {
    _ = any_spawner::Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(cart(&[(1, "a"), (2, "b"), (3, "c")]));
    let runs = Arc::new(Mutex::new(Vec::new()));
    let row_owners = [owner.child(), owner.child(), owner.child()];
    for (row, row_owner) in
        store.open_lines().unwrap().into_iter().zip(&row_owners)
    {
        let id = row.id().get_untracked();
        let runs = runs.clone();
        row_owner.with(|| {
            Effect::new_sync(move |_| {
                runs.lock().unwrap().push((id, row.text().try_get()))
            });
        });
    }
    tick().await;
    assert_eq!(runs.lock().unwrap().len(), 3);
    runs.lock().unwrap().clear();

    store.patch(cart(&[(2, "b"), (3, "c")]));
    tick().await;
    assert!(
        runs.lock().unwrap().is_empty(),
        "removal reran a row effect"
    );

    store.patch(cart(&[(2, "B"), (3, "c")]));
    tick().await;
    assert_eq!(*runs.lock().unwrap(), [(2, Some("B".into()))]);
    runs.lock().unwrap().clear();

    store.patch(cart(&[(3, "c"), (2, "B")]));
    tick().await;
    assert!(
        runs.lock().unwrap().is_empty(),
        "reordering reran a row effect"
    );
    assert_eq!(
        store
            .open_lines()
            .unwrap()
            .into_iter()
            .map(|row| row.id().get_untracked())
            .collect::<Vec<_>>(),
        [3, 2]
    );
}

#[tokio::test]
async fn old_row_handles_fail_cleanly_on_variant_change() {
    _ = any_spawner::Executor::init_tokio();
    let owner = Owner::new();
    owner.set();
    let store = Store::new(cart(&[(1, "a")]));
    let row = store.open_lines().unwrap().into_iter().next().unwrap();
    let row_owner = owner.child();
    let runs = Arc::new(Mutex::new(Vec::new()));
    row_owner.with(|| {
        let runs = runs.clone();
        Effect::new_sync(move |_| {
            runs.lock().unwrap().push(row.text().try_get())
        });
    });
    tick().await;
    assert_eq!(*runs.lock().unwrap(), [Some("a".into())]);

    store.patch(Cart::Closed);
    assert!(store.open_lines().is_none());
    assert!(row.text().try_get().is_none());
    assert!(row.text().try_write().is_none());
    tick().await;
    assert_eq!(*runs.lock().unwrap(), [Some("a".into()), None]);
}

#[derive(Store, Patch)]
struct Shop {
    #[store(key: u32 = |entry| entry.id)]
    carts: Vec<Entry>,
}

#[derive(Store, Patch)]
struct Entry {
    id: u32,
    cart: Cart,
}

#[test]
fn keyed_variant_field_under_a_moved_keyed_row() {
    let owner = Owner::new();
    owner.set();
    let entries = |lines: &[(u32, &str)]| Entry {
        id: 2,
        cart: cart(lines),
    };
    let store = Store::new(Shop {
        carts: vec![
            Entry {
                id: 1,
                cart: Cart::Closed,
            },
            entries(&[(10, "a"), (20, "b")]),
        ],
    });
    let kept = store.carts().into_iter().nth(1).unwrap();
    let line = kept
        .cart()
        .open_lines()
        .unwrap()
        .into_iter()
        .nth(1)
        .unwrap();
    assert_eq!(line.text().get_untracked(), "b");

    store.patch(Shop {
        carts: vec![entries(&[(20, "B")])],
    });
    assert_eq!(line.text().try_get(), Some("B".into()));

    store.patch(Shop {
        carts: vec![entries(&[(30, "c"), (20, "BB")])],
    });
    assert_eq!(line.text().try_get(), Some("BB".into()));
}

#[test]
fn tuple_variant_keeps_its_own_key_map() {
    let owner = Owner::new();
    owner.set();
    let store = Store::new(cart(&[(1, "a")]));
    let old = store.open_lines().unwrap().into_iter().next().unwrap();

    let saved = |id| {
        Cart::Saved(vec![Line {
            id,
            text: "a".into(),
        }])
    };
    store.patch(saved(10));
    let row = store.saved_0().unwrap().at_key("a".into()).id();
    assert_eq!(row.get_untracked(), 10);
    store.patch(saved(20));
    assert_eq!(row.get_untracked(), 20);
    assert!(old.id().try_get().is_none());
}

#[test]
fn variant_list_is_notified_before_root_readers_on_remove_and_edit() {
    use reactive_graph::graph::{
        AnySource, AnySubscriber, ReactiveNode, Subscriber, WithObserver,
    };
    use reactive_stores::StoreField;

    struct Probe(&'static str, Arc<Mutex<Vec<&'static str>>>);
    impl ReactiveNode for Probe {
        fn mark_dirty(&self) {
            self.1.lock().unwrap().push(self.0);
        }

        fn mark_check(&self) {
            self.mark_dirty();
        }

        fn mark_subscribers_check(&self) {}

        fn update_if_necessary(&self) -> bool {
            false
        }
    }
    impl Subscriber for Probe {
        fn add_source(&self, _: AnySource) {}
        fn clear_sources(&self, _: &AnySubscriber) {}
    }

    let owner = Owner::new();
    owner.set();
    let store = Store::new(cart(&[(1, "a"), (2, "b")]));
    let rows = store.open_lines().unwrap();
    assert_eq!(rows.into_iter().count(), 2);

    let order = Arc::new(Mutex::new(Vec::new()));
    let root: Arc<dyn Subscriber + Send + Sync> =
        Arc::new(Probe("root", order.clone()));
    let list: Arc<dyn Subscriber + Send + Sync> =
        Arc::new(Probe("list", order.clone()));
    AnySubscriber(1, Arc::downgrade(&root))
        .with_observer(|| store.track_field());
    AnySubscriber(2, Arc::downgrade(&list))
        .with_observer(|| rows.track_field());

    store.patch(cart(&[(2, "B")]));

    assert_eq!(order.lock().unwrap().first(), Some(&"list"));
}
