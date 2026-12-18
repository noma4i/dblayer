use serde_json::{Map, Value};
use super::{FieldKind, FieldLink, FieldSpec};

const MARK: &str = "$keyed";

pub fn is_blank(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::String(text) => text.is_empty(),
        Value::Array(items) => items.is_empty(),
        Value::Object(fields) => fields.is_empty(),
        _ => false,
    }
}

pub fn take(patch: &mut Map<String, Value>) -> Vec<(String, Map<String, Value>)> {
    let keyed: Vec<String> = patch.iter().filter(|(_, value)| value.get(MARK).is_some()).map(|(field, _)| field.clone()).collect();
    keyed
        .into_iter()
        .filter_map(|field| match patch.remove(&field)?.get(MARK)? {
            Value::Object(op) => Some((field, op.clone())),
            _ => None,
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq)]
pub enum Flagged {
    Include(super::EffectSource),
    AtLeast(i64),
}

pub fn take_flags(patch: &mut Map<String, Value>) -> Vec<(String, String, Flagged)> {
    let flagged: Vec<String> = patch.iter().filter(|(_, value)| value.get("$flag").is_some()).map(|(field, _)| field.clone()).collect();
    flagged
        .into_iter()
        .filter_map(|field| {
            let value = patch.remove(&field)?;
            let spec = value.get("$flag")?;
            let when = spec.get("when")?.as_str()?.to_string();
            let kind = match (spec.get("include"), spec.get("at_least")) {
                (Some(source), _) => Flagged::Include(super::EffectSource::Row {
                    model: source.get("of")?.as_str()?.to_string(),
                    row: source.get("row").and_then(Value::as_str).map(str::to_string),
                    field: source.get("field")?.as_str()?.to_string(),
                }),
                (None, Some(min)) => Flagged::AtLeast(min.as_i64()?),
                _ => return None,
            };
            Some((field, when, kind))
        })
        .collect()
}

pub fn include_flagged(current: Option<&Value>, value: Value, present: bool) -> Value {
    let mut items: Vec<Value> = current.and_then(Value::as_array).cloned().unwrap_or_default();
    items.retain(|item| item != &value);
    if present {
        items.insert(0, value);
    }
    Value::Array(items)
}

pub fn raise_to(current: Option<&Value>, min: i64) -> Value {
    match current.and_then(Value::as_i64) {
        Some(count) if count >= min => Value::from(count),
        _ => Value::from(min),
    }
}

pub fn resolve_maps(patch: &mut Map<String, Value>, args: &Map<String, Value>) {
    let mapped: Vec<String> = patch.iter().filter(|(_, value)| value.get("$map").is_some()).map(|(field, _)| field.clone()).collect();
    for field in mapped {
        let Some(Value::Object(spec)) = patch.remove(&field).and_then(|value| value.get("$map").cloned()) else { continue };
        let chosen = spec.get("from").and_then(Value::as_str).and_then(|name| args.get(name)).and_then(Value::as_str).and_then(|key| spec.get("map")?.get(key));
        if let Some(value) = chosen {
            patch.insert(field, value.clone());
        }
    }
}

fn stored_at<'a>(object: &'a Map<String, Value>, path: &str) -> Option<&'a Value> { object.get(path).or_else(|| super::read_path(object, path)) }

fn resolved(value: &Value, args: &Map<String, Value>) -> Option<Value> {
    match value.get("$arg").and_then(Value::as_str) {
        Some(name) => args.get(name).cloned(),
        None => Some(value.clone()),
    }
}

pub fn apply<E>(
    field: &FieldSpec,
    current: Option<&Value>,
    op: &Map<String, Value>,
    args: &Map<String, Value>,
    target_row: impl Fn(&str, &str) -> Result<Option<Map<String, Value>>, E>,
) -> Result<Option<Value>, E> {
    let declared = || field.shared.iter().chain(&field.fields);
    let stored_name = |name: &str| declared().find(|field| field.name == name).and_then(|field| field.from.clone()).unwrap_or_else(|| name.to_string());
    let Some(by) = op.get("by").and_then(Value::as_str).map(stored_name) else { return Ok(None) };
    let Some(spec) = op.get("element").and_then(Value::as_object) else { return Ok(None) };
    let Some(mut element) = spec.iter().map(|(name, value)| Some((stored_name(name), resolved(value, args)?))).collect::<Option<Map<String, Value>>>() else { return Ok(None) };
    let Some(key) = stored_at(&element, &by).cloned() else { return Ok(None) };
    let key_field = if element.contains_key(&by) { by.as_str() } else { by.split('.').next().unwrap_or(&by) };
    let mut items: Vec<Value> = current.and_then(Value::as_array).cloned().unwrap_or_default();
    let at = items.iter().position(|item| item.as_object().and_then(|stored| stored_at(stored, &by)) == Some(&key));
    let removes = element.iter().filter(|(name, _)| name.as_str() != key_field).all(|(_, value)| is_blank(value));
    if !removes {
        let missing: Vec<(&FieldSpec, &FieldLink)> = declared().filter(|nested| nested.kind == FieldKind::Object && !element.contains_key(&stored_name(&nested.name))).filter_map(|nested| nested.link.as_ref().map(|link| (nested, link))).collect();
        for (nested, link) in missing {
            let Some(id) = element.get(&stored_name(&link.id)).and_then(Value::as_str).filter(|id| !id.is_empty()).map(str::to_string) else { continue };
            if let Some(row) = target_row(&link.model, &id)? {
                element.insert(stored_name(&nested.name), Value::Object(snapshot(nested, &id, &row)));
            }
        }
    }
    match (at, removes) {
        (Some(index), true) => {
            items.remove(index);
        }
        (Some(index), false) => items[index] = Value::Object(element),
        (None, false) => items.push(Value::Object(element)),
        (None, true) => {}
    }
    Ok(Some(Value::Array(items)))
}

pub(crate) fn snapshot(nested: &FieldSpec, id: &str, row: &Map<String, Value>) -> Map<String, Value> {
    nested
        .fields
        .iter()
        .filter_map(|child| {
            let column = child.from.clone().unwrap_or_else(|| child.name.clone());
            let value = if column == "id" { Value::String(id.to_string()) } else { row.get(&column).filter(|value| !value.is_null())?.clone() };
            Some((column, value))
        })
        .collect()
}
