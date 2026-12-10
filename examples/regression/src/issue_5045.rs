use leptos::prelude::*;
use leptos_router::{
    components::{Outlet, ParentRoute, Route},
    path, MatchNestedRoutes,
};
use reactive_stores::{Field, Store};

// https://github.com/leptos-rs/leptos/issues/5045
// https://github.com/leptos-rs/leptos/issues/5061

#[derive(Store, Clone)]
struct Page5045 {
    #[store(key: u32 = |row| row.id)]
    rows: Vec<Row5045>,
}

#[derive(Store, Clone)]
struct Row5045 {
    id: u32,
    label: String,
}

fn row(id: u32) -> Row5045 {
    Row5045 {
        id,
        label: ["zero", "one", "two", "three"][id as usize].to_string(),
    }
}

#[component]
pub fn Routes5045() -> impl MatchNestedRoutes + Clone {
    view! {
        <ParentRoute path=path!("5045") view=Links5045>
            <Route path=path!("") view=|| view! { <List5045 whole_store=true/> }/>
            <Route path=path!("own-row") view=|| view! { <List5045 whole_store=false/> }/>
            <Route path=path!("two-lists") view=TwoLists5045/>
            <Route path=path!("filtered") view=Filtered5045/>
            <Route path=path!("nested") view=Nested5045/>
        </ParentRoute>
    }
    .into_inner()
}

#[component]
fn Links5045() -> impl IntoView {
    view! {
        <a href="/5045">"whole store"</a>
        <a href="/5045/own-row">"own row"</a>
        <a href="/5045/two-lists">"two lists"</a>
        <a href="/5045/filtered">"filtered"</a>
        <a href="/5045/nested">"nested"</a>
        <Outlet/>
    }
}

#[component]
fn List5045(whole_store: bool) -> impl IntoView {
    let store = Store::new(Page5045 {
        rows: vec![row(1), row(2)],
    });
    let stale_reads = RwSignal::new(0);

    view! {
        <button id="add-3" on:click=move |_| store.update(|page| page.rows.push(row(3)))>
            "add row 3"
        </button>
        <button
            id="remove-1"
            on:click=move |_| store.update(|page| page.rows.retain(|row| row.id != 1))
        >
            "remove row 1"
        </button>
        <p id="stale-reads">{stale_reads}</p>
        <ul>
            <For each=move || store.rows() key=|row| row.id().get() let:row>
                <RowView5045 store row whole_store stale_reads/>
            </For>
        </ul>
    }
}

#[component]
fn RowView5045(
    store: Store<Page5045>,
    #[prop(into)] row: Field<Row5045>,
    whole_store: bool,
    stale_reads: RwSignal<usize>,
) -> impl IntoView {
    let id = row.id().get_untracked();

    let text = move || {
        let total = whole_store.then(|| store.with(|page| page.rows.len()));
        match (row.label().try_get(), total) {
            (Some(label), Some(total)) => format!("{label} of {total}"),
            (Some(label), None) => label,
            (None, _) => {
                *stale_reads.write() += 1;
                "missing".to_string()
            }
        }
    };

    view! { <li id=format!("row-{id}")>{text}</li> }
}

// Request a rerun through a signal read only by the list.
#[component]
fn Filtered5045() -> impl IntoView {
    let store = Store::new(Page5045 {
        rows: vec![row(1), row(2)],
    });
    let stale_reads = RwSignal::new(0);
    let rerun_requested = RwSignal::new(0);
    let rerun_seen = RwSignal::new(0);

    view! {
        <button id="rerun-list" on:click=move |_| *rerun_requested.write() += 1>
            "rerun list"
        </button>
        <button
            id="remove-1"
            on:click=move |_| store.update(|page| page.rows.retain(|row| row.id != 1))
        >
            "remove row 1"
        </button>
        {move || {
            let rerun = rerun_seen.get();
            (rerun > 0).then(|| view! { <p id="list-reruns">{rerun}</p> })
        }}
        <p id="stale-reads">{stale_reads}</p>
        <ul>
            <For
                each=move || {
                    let request = rerun_requested.get();
                    if request != rerun_seen.get_untracked() {
                        rerun_seen.set(request);
                    }
                    store.rows()
                }
                key=|row| row.id().get()
                let:row
            >
                <RowView5045 store row whole_store=false stale_reads/>
            </For>
        </ul>
    }
}

#[derive(Store, Clone)]
struct TwoLists5045 {
    #[store(key: u32 = |row| row.id)]
    other: Vec<Row5045>,
    group: Group5045,
}

#[derive(Store, Clone)]
struct Group5045 {
    #[store(key: u32 = |row| row.id)]
    rows: Vec<Row5045>,
}

fn two_lists(other: &[u32], group: &[u32]) -> TwoLists5045 {
    TwoLists5045 {
        other: other.iter().copied().map(row).collect(),
        group: Group5045 {
            rows: group.iter().copied().map(row).collect(),
        },
    }
}

#[component]
fn TwoLists5045() -> impl IntoView {
    let store = Store::new(two_lists(&[1, 2], &[1, 2]));
    let stale_reads = RwSignal::new(0);

    view! {
        <button id="remove-group-1" on:click=move |_| store.set(two_lists(&[1, 2], &[2]))>
            "remove row 1 from group"
        </button>
        <button id="remove-both-1" on:click=move |_| store.set(two_lists(&[2], &[2]))>
            "remove row 1 from both"
        </button>
        <p id="stale-reads">{stale_reads}</p>
        <ul>
            <For each=move || store.other() key=|row| row.id().get() let:row>
                <OtherRow5045 store row stale_reads/>
            </For>
        </ul>
        <ul>
            <For each=move || store.group().rows() key=|row| row.id().get() let:row>
                <GroupRow5045 store row stale_reads/>
            </For>
        </ul>
    }
}

#[component]
fn OtherRow5045(
    store: Store<TwoLists5045>,
    #[prop(into)] row: Field<Row5045>,
    stale_reads: RwSignal<usize>,
) -> impl IntoView {
    let id = row.id().get_untracked();

    let text = move || {
        let group_len = store.group().rows().with(|rows| rows.len());
        match row.label().try_get() {
            Some(label) => format!("{label} / {group_len}"),
            None => {
                *stale_reads.write() += 1;
                "missing".to_string()
            }
        }
    };

    view! { <li id=format!("other-{id}")>{text}</li> }
}

#[component]
fn GroupRow5045(
    store: Store<TwoLists5045>,
    #[prop(into)] row: Field<Row5045>,
    stale_reads: RwSignal<usize>,
) -> impl IntoView {
    let id = row.id().get_untracked();

    let text = move || {
        let other_len = store.other().with(|rows| rows.len());
        match row.label().try_get() {
            Some(label) => format!("{label} / {other_len}"),
            None => {
                *stale_reads.write() += 1;
                "missing".to_string()
            }
        }
    };

    view! { <li id=format!("group-{id}")>{text}</li> }
}

// An outer <For> over `group.rows`; inside each row, an inner <For> over the
// shallower `other` whose `each` reads the outer row.
#[component]
fn Nested5045() -> impl IntoView {
    let store = Store::new(two_lists(&[1, 2], &[1, 2]));
    let stale_reads = RwSignal::new(0);

    view! {
        <button id="remove-group-1" on:click=move |_| store.set(two_lists(&[1, 2], &[2]))>
            "remove row 1 from group"
        </button>
        <p id="stale-reads">{stale_reads}</p>
        <ul>
            <For each=move || store.group().rows() key=|row| row.id().get() let:row>
                {
                    let row: Field<Row5045> = row.into();
                    let id = row.id().get_untracked();
                    view! {
                        <li id=format!("group-{id}")>
                            <For
                                each=move || {
                                    if row.label().try_get().is_none() {
                                        *stale_reads.write() += 1;
                                    }
                                    store.other()
                                }
                                key=|other| other.id().get()
                                let:other
                            >
                                <span>{move || other.label().get()}</span>
                            </For>
                        </li>
                    }
                }
            </For>
        </ul>
    }
}
