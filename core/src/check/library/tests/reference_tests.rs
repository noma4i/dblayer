use std::collections::BTreeMap;
use std::sync::Arc;

use crate::check::explore::{all_traces, minimize, seeded};
use crate::check::library::alphabet::{alphabet, is_stream, prelude, reopened, streams};
use crate::check::library::reference::{first_hole, modeled};
use crate::check::library::LibraryOwner;
use crate::check::model::{run, Divergence};
use crate::check::value::{Input, Observation};

/// Exhaustive depth, number of long programs and their length of the comparison with the reference. Measured against the 20 s limit of a test.
const DEPTH: usize = 1;
const SEEDS: u64 = 8;
const LENGTH: usize = 20;
const PARALLEL: usize = 16;
/// Distinct divergences that are minimized and printed.
const GROUPS: usize = 6;

fn depth() -> usize {
    std::env::var("DBL_REFERENCE_DEPTH").ok().and_then(|text| text.parse().ok()).unwrap_or(DEPTH)
}

fn seeds() -> u64 {
    std::env::var("DBL_REFERENCE_SEEDS").ok().and_then(|text| text.parse().ok()).unwrap_or(SEEDS)
}

fn first_seed() -> u64 {
    std::env::var("DBL_REFERENCE_FIRST_SEED").ok().and_then(|text| text.parse().ok()).unwrap_or(1)
}

/// A load refused again and again, each refusal followed by a tick past the retry pause: the number of retries of docs/server-sync.md "Retries" is reached by no short random program.
fn retry_programs() -> Vec<Vec<Input>> {
    let named = |kind: &str, name: &str| Input::new(kind).with("as", name).with("named", true).with("relation", "feed");
    let node = Input::new("node").with("as", "nf").with("named", true).with("relation", "transcode_status").with("row", "m1").with("force", true);
    let starts = [named("begin_load", "l1"), named("refresh", "rf"), named("begin_load_all", "la"), node];
    let mut out = Vec::new();
    for start in starts {
        for kind in ["temporary", "server"] {
            let mut body = vec![start.clone()];
            for _ in 0..5 {
                body.push(Input::new("answer_error").with("kind", kind));
                body.push(Input::new("tick").with("ms", 60_000u64));
            }
            out.push([prelude(false), body].concat());
        }
    }
    out
}

/// The letters of the family with streams: the environment, the streams, the loads of the feed, the answers, without the streams named in `left_out`.
fn stream_letters(left_out: &[&str]) -> Vec<Input> {
    let skipped = ["node", "nodes", "clock_back"];
    let named = |input: &Input| input.text("as").or(input.text("stream")).is_some_and(|name| left_out.contains(&name));
    alphabet().into_iter().chain(streams()).filter(modeled).filter(|input| !skipped.contains(&input.name.as_str()) && !(input.name == "cancel" && input.text("target") == Some("l1")) && !named(input)).collect()
}

/// Coordinator answer H23: a stream name is a handle of the stand, a program that opens the name of a live stream again is not in the family.
const REOPENED: &str = "H23_stream_opened_again_under_the_name_of_a_live_one";

/// Coordinator answer H16: the library does not promise the order of requests that start in one step (they go out as parallel tasks), so a program that starts several loads in one step is not in the family.
const UNORDERED: &str = "H16_order_of_loads_that_start_together";

fn without_unpromised(mut programs: Vec<Vec<Input>>) -> Vec<Vec<Input>> {
    programs.retain(|program| !matches!(first_hole(program), Some(REOPENED | UNORDERED)));
    programs
}

fn stream_family(anonymous: bool, left_out: &[&str], deep: usize) -> Vec<Vec<Input>> {
    let letters = stream_letters(left_out);
    let head = prelude(anonymous);
    let mut out: Vec<Vec<Input>> = all_traces(&letters, deep).into_iter().map(|trace| [head.clone(), trace].concat()).collect();
    out.extend((first_seed()..first_seed() + seeds()).map(|seed| [head.clone(), seeded(&letters, seed, LENGTH)].concat()));
    without_unpromised(out)
}

/// One family of programs: its prelude (with or without a session), its body inputs, its exhaustive depth and its extra programs.
fn family(anonymous: bool, keep: fn(&Input) -> bool, deep: usize, extra: Vec<Vec<Input>>) -> Vec<Vec<Input>> {
    let letters: Vec<Input> = alphabet().into_iter().filter(modeled).filter(keep).collect();
    let head = prelude(anonymous);
    let mut out: Vec<Vec<Input>> = all_traces(&letters, deep).into_iter().map(|trace| [head.clone(), trace].concat()).collect();
    out.extend((first_seed()..first_seed() + seeds()).map(|seed| [head.clone(), seeded(&letters, seed, LENGTH)].concat()));
    out.extend(extra);
    without_unpromised(out)
}

fn kinds(items: &[Observation]) -> String {
    items.iter().map(|item| item.value["kind"].as_str().map_or_else(|| item.kind.clone(), |kind| format!("{}:{kind}", item.kind))).collect::<Vec<_>>().join(",")
}

fn signature(divergence: &Divergence) -> String {
    format!("{} | expected [{}] | got [{}]", divergence.input.name, kinds(&divergence.expected), kinds(&divergence.got))
}

fn describe(divergence: &Divergence) -> String {
    format!("{divergence}\nprogram: {}", divergence.inputs.iter().map(ToString::to_string).collect::<Vec<_>>().join(" ; "))
}

/// Runs the programs against the reference, groups the divergences by shape, minimizes the shortest of each group.
async fn compare(owner: &Arc<LibraryOwner>, programs: Vec<Vec<Input>>) -> (usize, BTreeMap<&'static str, usize>, Vec<String>) {
    let (mut compared, mut holes) = (0usize, BTreeMap::<&'static str, usize>::new());
    let permits = Arc::new(tokio::sync::Semaphore::new(PARALLEL));
    let mut tasks = Vec::new();
    for program in programs {
        if let Some(hole) = first_hole(&program) {
            *holes.entry(hole).or_default() += 1;
            continue;
        }
        compared += 1;
        let (permits, owner) = (permits.clone(), owner.clone());
        tasks.push(tokio::spawn(async move {
            let _permit = permits.acquire_owned().await.unwrap();
            run(owner.as_ref(), "library", &program).await.err()
        }));
    }
    let mut groups: BTreeMap<String, (usize, Divergence)> = BTreeMap::new();
    for task in tasks {
        let Some(divergence) = task.await.expect("a program must not panic") else { continue };
        let entry = groups.entry(signature(&divergence)).or_insert_with(|| (0, (*divergence).clone()));
        entry.0 += 1;
        if divergence.step < entry.1.step {
            entry.1 = *divergence;
        }
    }
    let mut ranked: Vec<(String, usize, Divergence)> = groups.into_iter().map(|(signature, (count, divergence))| (signature, count, divergence)).collect();
    ranked.sort_by_key(|(_, _, divergence)| divergence.step);
    let mut messages = Vec::new();
    for (signature, count, divergence) in ranked.into_iter().take(GROUPS) {
        let shrunk = minimize(owner.as_ref(), divergence.clone()).await;
        let smallest = if self::signature(&shrunk) == signature { shrunk } else { divergence };
        messages.push(format!("{count} program(s): {signature}\n{}", describe(&smallest)));
    }
    (compared, holes, messages)
}

async fn assert_matches(programs: Vec<Vec<Input>>) {
    let owner = Arc::new(LibraryOwner { properties: Vec::new(), reference: true });
    let (compared, holes, found) = compare(&owner, programs).await;
    assert!(found.is_empty() && holes.is_empty(), "compared {compared} programs to depth {}, {} seeds from {} of length {LENGTH}, not compared because of spec holes (must be empty) {holes:?}\n\n{}", depth(), seeds(), first_seed(), found.join("\n\n"));
}

/// Requirement: library.md sections 3 to 7 for the slice O1 (environment and loads): after every input the stand shows what the reference shows.
/// Observable: the requests (`sent`), the answers, the outcomes of the loads by name, the errors. Assert: no program of the modeled inputs (with a second login, without it, without a session) diverges and none meets a spec hole.
#[tokio::test(flavor = "multi_thread")]
async fn library_matches_reference_loads() {
    let mut programs = family(false, |input| !is_stream(input), depth(), retry_programs());
    programs.extend(family(false, |input| input.name != "login" && !is_stream(input), depth(), Vec::new()));
    programs.extend(family(true, |input| !is_stream(input), depth().min(1), Vec::new()));
    assert_matches(programs).await;
}

/// Requirement: library.md sections 3, 4, 5 and 7 for the slice O2 (streams `List`, `Count`, `Entity`): the value of a stream after `pull`, its end and its `cancel`, the loads that a stream opens or joins.
/// Observable: the values of the streams (rows, phase, kind of the error, `loaded` present), `ended`, `empty`, the requests. Assert: no program, with a session or without, diverges and none meets a spec hole.
#[tokio::test(flavor = "multi_thread")]
async fn library_matches_reference_streams() {
    let mut programs = stream_family(false, &[], depth());
    programs.extend(stream_family(true, &[], depth().min(1)));
    assert_matches(programs).await;
}

/// Requirement: library.md section 3 `phase(window)`: `load = Waiting` (no network) gives the phase by `outcome`, not Loading; the last cancel takes the request back.
/// Observable: the phase of the value of a `Count` stream after the network goes away, and after its cancel. Assert: no program diverges.
#[tokio::test(flavor = "multi_thread")]
async fn library_matches_reference_window() {
    let count = Input::new("open_count").with("as", "c1").with("relation", "feed");
    let offline = Input::new("set_online").with("online", false);
    let pull = Input::new("pull").with("stream", "c1");
    let cancel = Input::new("cancel").with("target", "c1");
    let waiting = vec![count.clone(), offline.clone(), pull.clone()];
    let cancelled = vec![count, offline, cancel, pull];
    assert_matches([waiting, cancelled].into_iter().map(|body| [prelude(false), body].concat()).collect()).await;
}

/// Requirement: library.md sections 7 and 11.4: `close` + `open` (the windows take `saved`, the network is unknown until the first message of the platform, the identity stays), the network return rereads the watched window of a subscribed model whatever the size of its page, and the stored pair of a login that met `close` goes out after `open`.
/// Observable: the requests, the answers, the outcomes after the first input that follows the reopening and after `set_online`. Assert: no program `prelude ; close ; open ; <letter>` and none of the saved programs of the rules I12 and I13 and the join of a load to a running one diverges.
#[tokio::test(flavor = "multi_thread")]
async fn library_matches_reference_env() {
    let letters: Vec<Input> = alphabet().into_iter().filter(modeled).collect();
    let mut programs: Vec<Vec<Input>> = all_traces(&letters, 1).into_iter().map(reopened).collect();
    let traces = crate::check::corpus::read_dir(&crate::check::corpus::shared_dir().join("library")).unwrap();
    let saved: Vec<_> = traces.iter().filter(|trace| trace.name.starts_with("i12_") || trace.name.starts_with("i13_") || trace.name.starts_with("begin_load_joins")).map(|trace| trace.inputs()).collect();
    assert_eq!(saved.len(), 7, "the corpus programs of the rules I12, I13 and the join of a load");
    programs = without_unpromised(programs);
    programs.extend(saved);
    assert_matches(programs).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn offline_refresh_reconnects_a_fresh_observed_window() {
    let mut inputs = prelude(false);
    inputs.extend([
        Input::new("begin_load").with("as", "l1").with("named", true).with("relation", "feed"),
        Input::new("answer_page").with("rows", 1u64).with("more", false),
        Input::new("tick").with("ms", 60_000u64),
        Input::new("set_online").with("online", false),
        Input::new("open_list").with("as", "s1").with("relation", "feed"),
        Input::new("refresh").with("as", "rf").with("named", true).with("relation", "feed"),
        Input::new("set_online").with("online", true),
    ]);
    assert_matches(vec![inputs]).await;
}
