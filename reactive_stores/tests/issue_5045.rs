use any_spawner::Executor;
use reactive_graph::{
    effect::{Effect, ImmediateEffect},
    owner::Owner,
    signal::RwSignal,
    traits::{Get, Set, With},
};
use reactive_stores::Store;
use std::{cell::Cell, rc::Rc};

#[derive(Clone, Store)]
struct Page {
    #[store(key: u32 = |id| *id)]
    other: Vec<u32>,
    group: Group,
}

#[derive(Clone, Store)]
struct Group {
    #[store(key: u32 = |id| *id)]
    rows: Vec<u32>,
}

#[test]
fn replace_root_with_whole_store_reader() {
    check(|store| store.with(|_| ()), |_, _| {}, remove_at_root);
}

#[test]
fn row_reads_another_keyed_list() {
    check(
        |store| store.other().with(|_| ()),
        |_, _| {},
        remove_at_root,
    );
}

#[test]
fn nested_list_reads_a_shallower_path() {
    check(
        |store| {
            let _ = store.other().into_iter().count();
        },
        |_, _| {},
        remove_at_root,
    );
}

#[test]
fn nested_list_reads_the_same_path_after_outer_rerun() {
    check(
        |store| {
            let _ = store.group().rows().into_iter().count();
        },
        |_, rerun| rerun.set(true),
        remove_at_root,
    );
}

#[test]
fn replace_parent_field() {
    check(
        |store| store.with(|_| ()),
        |_, _| {},
        |store| {
            store.group().set(Group { rows: vec![2] });
        },
    );
}

#[test]
fn rerun_list_then_replace_root() {
    check(|_| {}, |_, rerun| rerun.set(true), remove_at_root);
}

#[test]
fn patch_list_then_replace_root() {
    check(
        |_| {},
        |store, _| {
            store.group().rows().patch(vec![1, 2, 3]);
        },
        remove_at_root,
    );
}

fn remove_at_root(store: Store<Page>) {
    store.set(Page {
        other: vec![9],
        group: Group { rows: vec![2] },
    });
}

// As in <For>, the list cleans up the row owner when key 1 disappears.
// A reader inside that owner must never observe the missing key.
fn check(
    read_extra: impl Fn(Store<Page>) + 'static,
    before: impl FnOnce(Store<Page>, RwSignal<bool>),
    remove: impl FnOnce(Store<Page>),
) {
    _ = Executor::init_futures_executor();
    let owner = Owner::new();
    let store = owner.with(|| {
        Store::new(Page {
            other: vec![9],
            group: Group { rows: vec![1, 2] },
        })
    });
    let rerun = owner.with(|| RwSignal::new(false));
    let row = owner.child();

    owner.with(|| {
        let row = row.clone();
        Effect::new(move |_| {
            rerun.get();
            if !store.group().rows().into_iter().any(|item| item.key() == 1) {
                row.cleanup();
            }
        });
    });

    let seen = Rc::new(Cell::new(None));
    row.with(|| {
        let seen = seen.clone();
        Effect::new(move |_| {
            read_extra(store);
            seen.set(Some(store.group().rows().at_key(1).try_get()));
        });
    });

    Executor::poll_local();
    before(store, rerun);
    Executor::poll_local();
    assert_eq!(seen.get(), Some(Some(1)));

    remove(store);
    Executor::poll_local();
    assert_eq!(seen.get(), Some(Some(1)), "removed row reader ran");
}

#[test]
fn immediate_collection_reader_runs_once_per_root_write() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let owner = Owner::new();
    owner.with(|| {
        let store = Store::new(Page {
            other: vec![9],
            group: Group { rows: vec![1, 2] },
        });
        let runs = Arc::new(AtomicUsize::new(0));
        let _effect = ImmediateEffect::new({
            let runs = runs.clone();
            move || {
                store.group().rows().with(|_| ());
                runs.fetch_add(1, Ordering::Relaxed);
            }
        });
        assert_eq!(runs.load(Ordering::Relaxed), 1);
        remove_at_root(store);
        assert_eq!(runs.load(Ordering::Relaxed), 2);
    });
}
