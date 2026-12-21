//! The answer of the server to the request of an operation, read into the rows Outbox lands.
//! A pure function of the base (the declaration of the model) and the text of the answer.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::store::Store;
use crate::identity::ModelKey;
use crate::owners::read::codec::{extract, normalize_nodes, root_value, CodecError, Normalized};
use crate::owners::store::RowValue;
use crate::schema::{ActionLanding, Coverage, RemoteShape};
use crate::value::read_id;

/// What the executor needs to read the answer of one operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodeJob {
    pub op_id: u64,
    pub model: String,
    pub action: String,
    /// The temporary id of a `create`: the answer must name the real row.
    pub temp: Option<String>,
    /// The group of a batch mutation: the answer lists its elements, each one replaces the temporary row with the same correlation key.
    pub batch: Option<u64>,
    pub body: DecodeBody,
}

/// What the call of an operation left to read: the text of its answer, or a write receipt of a run without a result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DecodeBody {
    Answer(String),
    NoData,
}

impl From<String> for DecodeBody {
    fn from(text: String) -> Self { DecodeBody::Answer(text) }
}

impl From<&str> for DecodeBody {
    fn from(text: &str) -> Self { DecodeBody::Answer(text.into()) }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decoded {
    MissingDestroy { stale: Vec<(String, String)> },
    /// The rows of the answer by model and the pair of a swap.
    Land { rows: Vec<(String, Vec<RowValue>)>, swaps: Vec<(String, String)>, stale: Vec<(String, String)>, result: Option<String>, missing: Vec<String> },
    /// The server accepted the mutation, the rows of its answer do not decode: Outbox lands the answer without rows.
    Unreadable { stale: Vec<(String, String)> },
    /// The write ran and there is no result: the refetch scopes of the action and the `node` scopes that read the visible ids of the receipt.
    NoData { stale: Vec<(String, String)>, owe: Vec<(String, String)> },
    /// The server refused or the answer cannot be read. A temporary refusal is sent again. `stale` and `owe` (a GraphQL refusal only): the refetch scopes of the action and its `node` scopes; a rolled back refusal owes a reread to the receiver alone (M87).
    Refused { temporary: bool, detail: String, stale: Vec<(String, String)>, owe: Vec<(String, String)> },
}

/// The (model, scope) pairs an action refetches.
fn refetch_pairs(owner: &str, declared: &crate::schema::ActionDeclaration) -> Vec<(String, String)> {
    declared.refetch.iter().map(|name| name.split_once('.').map_or_else(|| (owner.to_string(), name.clone()), |(model, relation)| (model.to_string(), relation.to_string()))).collect()
}

/// The refetch scopes of the action, and the (model, `node` relation) of its model and of each model its `lands` declare.
fn reread_scopes(db: &Store, job: &DecodeJob) -> (Vec<(String, String)>, Vec<(String, String)>) {
    let spec = db.spec(&job.model).ok();
    let declared = spec.iter().flat_map(|spec| spec.actions.iter().find(|declared| declared.name == job.action)).next();
    let stale = declared.into_iter().flat_map(|declared| refetch_pairs(&job.model, declared)).collect();
    let mut targets: Vec<(String, String)> = Vec::new();
    for model in std::iter::once(&job.model).chain(declared.into_iter().flat_map(|declared| declared.lands.iter().map(|landing| &landing.model))) {
        let Some(relation) = db.spec(model).ok().and_then(|spec| spec.node_scope().map(|relation| relation.name.clone())) else { continue };
        let target = (model.clone(), relation);
        if !targets.contains(&target) { targets.push(target); }
    }
    (stale, targets)
}

fn refused(detail: impl Into<String>) -> Decoded { Decoded::Refused { temporary: false, detail: super::failure::of_graphql(detail.into(), None), stale: Vec::new(), owe: Vec::new() } }

/// `root_of` gives the root field of a registered mutation.
pub fn decode_answer(db: &Store, root_of: &dyn Fn(&str) -> Option<String>, job: &DecodeJob) -> Decoded {
    let DecodeBody::Answer(body) = &job.body else {
        let (stale, owe) = reread_scopes(db, job);
        return Decoded::NoData { stale, owe };
    };
    let parsed = serde_json::from_str::<Value>(body).ok();
    let temporary = false;
    if let Some(body) = parsed.as_ref().filter(|body| body.get("error").is_some()) {
        if let Some(refusal) = crate::transport::refusal(body) {
            let code = match refusal { crate::transport::Refusal::Session(code) => code.name().to_string(), crate::transport::Refusal::Graphql(code) => code };
            return Decoded::Refused { temporary, detail: super::failure::of_graphql(code, None), stale: Vec::new(), owe: Vec::new() };
        }
    }
    let Ok(answer) = serde_json::from_str::<crate::transport::Response>(body) else { return refused("the answer is not a GraphQL response") };
    if !answer.errors.is_empty() && job.action == "destroy" && answer.errors.iter().all(|error| error.code() == Some("NOT_FOUND")) {
        let stale = db.spec(&job.model).map(|spec| spec.relations.iter().filter(|relation| relation.remote.is_some()).map(|relation| (job.model.clone(), relation.name.clone())).collect()).unwrap_or_default();
        return Decoded::MissingDestroy { stale };
    }
    if !answer.errors.is_empty() {
        let messages: Vec<&str> = answer.errors.iter().map(|error| error.message.as_str()).collect();
        let detail = super::failure::of_graphql(messages.join("; "), answer.extensions());
        if answer.errors.iter().any(|error| error.code() == Some("UNAUTHENTICATED")) { return Decoded::Refused { temporary, detail, stale: Vec::new(), owe: Vec::new() }; }
        let (stale, owe) = reread_scopes(db, job);
        return Decoded::Refused { temporary, detail, stale, owe };
    }
    let data = answer.data.unwrap_or(Value::Null);
    let Ok(spec) = db.spec(&job.model) else { return refused(format!("unknown model {}", job.model)) };
    let declared = spec.actions.iter().find(|declared| declared.name == job.action);
    let stale: Vec<(String, String)> = declared.iter().flat_map(|declared| refetch_pairs(&job.model, declared)).collect();
    let unreadable = || {
        let mut families = stale.clone();
        for model in std::iter::once(&job.model).chain(declared.iter().flat_map(|declared| declared.lands.iter().map(|landing| &landing.model))) {
            let family = (model.clone(), String::new());
            if !families.contains(&family) { families.push(family); }
        }
        Decoded::Unreadable { stale: families }
    };
    if job.action == "destroy" || declared.is_some_and(|declared| declared.ignore_response) {
        return Decoded::Land { rows: Vec::new(), swaps: Vec::new(), stale, result: None, missing: Vec::new() };
    }
    let default_root = declared.and_then(|declared| declared.mutation.as_deref()).and_then(root_of);
    let Some(root) = declared.and_then(|declared| declared.root.clone()).or(default_root) else { return refused(format!("{}.{} has no answer root", job.model, job.action)) };
    let root = root.as_str();
    if let Some((declared, returns)) = declared.and_then(|declared| declared.returns.as_ref().map(|returns| (declared, returns))) {
        if root_value(&data, root).is_none_or(Value::is_null) {
            let result = match returns_of(&data, default_root_of(declared.mutation.as_deref().and_then(root_of), root), returns) {
                Ok(result) => result,
                Err(_) => return unreadable(),
            };
            return Decoded::Land { rows: Vec::new(), swaps: Vec::new(), stale, result: Some(result), missing: Vec::new() };
        }
    }
    if !root_value(&data, root).is_some_and(|value| value.is_object() || value.is_array()) {
        return refused(format!("{root}: the answer has no row"));
    }
    let read = |model: &str, root: &str, shape: &RemoteShape| {
        let extracted = extract(&data, root, shape, None)?;
        normalize_nodes(db, model, &extracted.nodes)
    };
    let batch = declared.is_some_and(|declared| declared.batch.is_some());
    let shape = if batch { RemoteShape::List { coverage: Coverage::Complete } } else { RemoteShape::Single };
    let mut normalized = match read(&job.model, root, &shape) {
        Ok(normalized) => normalized,
        Err(CodecError::Malformed(_)) => return unreadable(),
        Err(error) => return refused(format!("{error:?}")),
    };
    match read_landings(db, &data, declared.iter().flat_map(|declared| &declared.lands), &mut normalized) {
        Ok(()) => {}
        Err(CodecError::Malformed(_)) => return unreadable(),
        Err(error) => return refused(format!("{error:?}")),
    }
    normalized.coalesce(&job.model);
    let mut missing = Vec::new();
    let swaps = if batch {
        match batch_swaps(db, &job.model, declared, job, &normalized.roots) {
            Ok((swaps, absent)) => { missing = absent; swaps }
            Err(_) => return unreadable(),
        }
    } else {
        let real = normalized.roots.first().and_then(|row| row.get("id")).and_then(read_id);
        match (&job.temp, real) {
            (Some(temp), Some(real)) if normalized.roots.len() == 1 && real.as_str() != temp => vec![(temp.clone(), real.to_string())],
            (Some(_), _) => return unreadable(),
            (None, _) => Vec::new(),
        }
    };
    let rows = group_rows(&job.model, &normalized);
    let result = match declared.and_then(|declared| declared.returns.as_ref().map(|returns| returns_of(&data, default_root_of(declared.mutation.as_deref().and_then(root_of), root), returns))).transpose() {
        Ok(result) => result,
        Err(_) => return unreadable(),
    };
    Decoded::Land { rows, swaps, stale, result, missing }
}

/// Reads the rows the declared landings name into `normalized`: the one reading of `lands` for the actions of a model and for a standalone operation.
fn read_landings<'a>(db: &Store, data: &Value, lands: impl IntoIterator<Item = &'a ActionLanding>, normalized: &mut Normalized) -> Result<(), CodecError> {
    for landing in lands {
        let shape = if root_value(data, &landing.root).is_some_and(Value::is_array) { RemoteShape::List { coverage: Coverage::Complete } } else { RemoteShape::Single };
        let extracted = extract(data, &landing.root, &shape, None)?;
        let landed = normalize_nodes(db, &landing.model, &extracted.nodes)?;
        let model = ModelKey::new(&landing.model);
        normalized.related.extend(landed.roots.into_iter().map(|row| (model.clone(), row)));
        normalized.related.extend(landed.related);
    }
    Ok(())
}

/// The rows of a normalized answer by model: the related rows and the roots of `root_model`.
fn group_rows(root_model: &str, normalized: &Normalized) -> Vec<(String, Vec<RowValue>)> {
    let mut by_model: BTreeMap<String, Vec<RowValue>> = BTreeMap::new();
    let related = normalized.related.iter().map(|(model, row)| (model.to_string(), row));
    let roots = normalized.roots.iter().map(|row| (root_model.to_string(), row));
    for (model, row) in related.chain(roots) {
        let Some(id) = row.get("id").and_then(read_id) else { continue };
        by_model.entry(model).or_default().push(RowValue { row_id: id.to_string(), values: Value::Object(row.clone()).to_string() });
    }
    by_model.into_iter().collect()
}

/// The rows a standalone operation lands: `root` is the root value of its answer, the paths of `lands` start with the name of the root field.
pub fn landed_rows(db: &Store, root: &str, lands: &[ActionLanding]) -> Result<Vec<(String, Vec<RowValue>)>, String> {
    let value: Value = serde_json::from_str(root).map_err(|error| format!("the answer is not JSON: {error}"))?;
    let mut data = serde_json::Map::new();
    for landing in lands {
        let field = landing.root.split('.').next().unwrap_or_default();
        data.entry(field.to_string()).or_insert_with(|| value.clone());
    }
    let mut normalized = Normalized::default();
    read_landings(db, &Value::Object(data), lands, &mut normalized).map_err(|error| format!("the answer does not land: {error:?}"))?;
    normalized.coalesce("");
    Ok(group_rows("", &normalized))
}

/// The object that carries the `returns` fields: the root field of the mutation, else the parent of the row root.
fn default_root_of(mutation_root: Option<String>, row_root: &str) -> String {
    mutation_root.unwrap_or_else(|| row_root.rsplit_once('.').map_or_else(|| row_root.to_string(), |(parent, _)| parent.to_string()))
}

/// The `returns` block read from the root of the answer by the normalizer of standalone operations: a field the answer lacks is null.
fn returns_of(data: &Value, container: String, declared: &crate::schema::FieldSpec) -> Result<String, String> {
    let source = match root_value(data, &container) {
        None | Some(Value::Null) => Value::Object(Default::default()),
        Some(object @ Value::Object(_)) => object.clone(),
        Some(_) => return Err(format!("{container}: the root of the returns is not an object")),
    };
    crate::value::call_result::normalize(&source.to_string(), declared)
}

fn at<'a>(row: &'a serde_json::Map<String, Value>, path: &str) -> Option<&'a Value> {
    let mut segments = path.split('.');
    let mut value = row.get(segments.next()?)?;
    for segment in segments {
        value = value.as_object()?.get(segment)?;
    }
    let empty = match value {
        Value::Null => true,
        Value::String(text) => text.is_empty(),
        Value::Array(items) => items.is_empty(),
        Value::Object(fields) => fields.is_empty(),
        _ => false,
    };
    (!empty).then_some(value)
}

fn correlation_key(paths: &[String], row: &serde_json::Map<String, Value>) -> Option<String> {
    let values: Option<Vec<Value>> = paths.iter().map(|path| at(row, path).cloned()).collect();
    values.map(|values| Value::Array(values).to_string())
}

type BatchSwaps = (Vec<(String, String)>, Vec<String>);

/// The pairs (temporary id, real id) of a batch answer: the waiting elements of the group against the rows of the answer.
fn batch_swaps(db: &Store, model: &str, declared: Option<&crate::schema::ActionDeclaration>, job: &DecodeJob, roots: &[serde_json::Map<String, Value>]) -> Result<BatchSwaps, String> {
    let Some(group) = job.batch else { return Err("the answer of a batch has no group".into()) };
    let (Some(declared), [path]) = (declared, declared.map_or(&[][..], |declared| &declared.correlate[..])) else { return Err("the batch has no single correlation field".into()) };
    let target = declared.batch.as_ref().and_then(|batch| batch.input.iter().find(|(_, source)| *source == path).map(|(target, _)| target.clone())).unwrap_or_else(|| path.clone());
    let waiting = db.batch_rows(model, &job.action, group).map_err(|error| format!("{error:?}"))?;
    let keyed: Vec<(String, serde_json::Map<String, Value>)> = waiting.into_iter().map(|(id, fields)| (id.to_string(), fields.get(&target).map(|value| serde_json::Map::from_iter([(path.clone(), value.clone())])).unwrap_or_default())).collect();
    let answered: Vec<String> = roots.iter().filter_map(|root| correlation_key(&declared.correlate, root)).collect();
    let absent = keyed.iter().filter(|(_, data)| correlation_key(&declared.correlate, data).is_none_or(|key| !answered.contains(&key))).map(|(id, _)| id.clone()).collect();
    Ok((pair_by_key(&declared.correlate, &keyed, roots), absent))
}

/// Each row of the answer replaces the single waiting temporary row with its correlation key (P-DATA-23), in the order of the answer. An element without a row of the answer keeps its temporary row.
pub(super) fn pair_by_key(correlate: &[String], waiting: &[(String, serde_json::Map<String, Value>)], roots: &[serde_json::Map<String, Value>]) -> Vec<(String, String)> {
    let keyed: Vec<(&str, Option<String>)> = waiting.iter().map(|(id, data)| (id.as_str(), correlation_key(correlate, data))).collect();
    let mut taken: Vec<&str> = Vec::new();
    let mut swaps = Vec::new();
    for root in roots {
        let (Some(real), Some(incoming)) = (root.get("id").and_then(read_id), correlation_key(correlate, root)) else { continue };
        let mut found = keyed.iter().filter(|(temp, key)| key.as_deref() == Some(incoming.as_str()) && !taken.contains(temp));
        if let (Some((temp, _)), None) = (found.next(), found.next()) {
            if *temp != real.as_str() {
                taken.push(temp);
                swaps.push(((*temp).to_string(), real.to_string()));
            }
        }
    }
    swaps
}
