//! The decoding of a value that comes from the server: one function for every path that lands a row, at any depth (data.md P-DATA-63).

use serde_json::{Map, Value};

use super::{read_path, DecodeIssue, FieldKind, FieldSpec, ModelSpec, TYPENAME};
use crate::value::{read_array, read_enum, read_json_text, read_raw, read_scalar, ScalarKind};

/// Where the decoder stands: the enclosing typed arrays, the schema names from the row field down and the elements left out so far.
struct Walk<'a, 'i> {
    model: &'a str,
    enclosing: Vec<&'a FieldSpec>,
    path: Vec<&'a str>,
    issues: &'i mut Vec<DecodeIssue>,
}

/// Why a value does not decode: the message and the schema names of the failing member, innermost first.
struct Refusal<'a> {
    message: String,
    members: Vec<&'a str>,
}

impl ModelSpec {
    /// The stored values of a node the server sent: a field the node lacks stays out of the row, a value that does not decode refuses the row. A node whose `id` is absent or null has no identity: the row has no `id`.
    /// The elements a `drop_invalid` list left out are appended to `issues`; a refused row appends nothing.
    pub fn decode_server(&self, input: &Map<String, Value>, issues: &mut Vec<DecodeIssue>) -> Result<Map<String, Value>, String> {
        let before = issues.len();
        let mut walk = Walk { model: self.key.as_str(), enclosing: Vec::new(), path: Vec::new(), issues };
        let mut row = Map::new();
        for field in self.fields.iter().filter(|field| !field.is_local()) {
            let Some(value) = field.read(input) else { continue };
            if field.name == "id" && value.is_null() { continue; }
            match field.decode_member(Some(&value), true, &mut walk) {
                Ok(decoded) => row.insert(field.name.clone(), decoded),
                Err(refusal) => {
                    walk.issues.truncate(before);
                    return Err(refusal.message);
                }
            };
        }
        Ok(row)
    }
}

impl ModelSpec {
    /// The first field a full payload lacks: a field of the server that is neither optional, nullable nor defaulted must be in the decoded row.
    pub fn missing_field(&self, row: &Map<String, Value>) -> Option<&str> {
        self.fields.iter().filter(|field| !field.is_local() && !field.optional && !field.nullable && field.default.is_none()).find(|field| !row.contains_key(&field.name)).map(|field| field.name.as_str())
    }
}

impl FieldSpec {
    fn refusal<'a>(&self, message: &str) -> Refusal<'a> {
        Refusal { message: format!("{} {message}", self.name), members: Vec::new() }
    }

    fn wrong_type<'a>(&self) -> Refusal<'a> {
        self.refusal("has a value of another type")
    }

    /// `decode_value` with the name of this field on the path.
    fn decode_member<'a>(&'a self, value: Option<&Value>, top: bool, walk: &mut Walk<'a, '_>) -> Result<Value, Refusal<'a>> {
        walk.path.push(&self.name);
        let decoded = self.decode_value(value, top, walk);
        walk.path.pop();
        decoded
    }

    /// The stored value of a field for what the server sent, or why the row is refused. `top` is a field of the row: a scalar there takes a text that reads as its type and a date reads ISO text or milliseconds. Deeper a scalar keeps its JSON type and a date is text.
    fn decode_value<'a>(&'a self, value: Option<&Value>, top: bool, walk: &mut Walk<'a, '_>) -> Result<Value, Refusal<'a>> {
        let Some(value) = value.filter(|value| !value.is_null()) else {
            return if value.is_some() && self.nullable { Ok(Value::Null) }
            else if let Some(default) = &self.default { Ok(default.clone()) }
            else if self.nullable || self.optional { Ok(Value::Null) }
            else { Err(self.refusal("is required")) };
        };
        let wrong = || self.wrong_type();
        match &self.kind {
            FieldKind::Scalar { kind } if top => read_scalar(value, *kind).ok_or_else(wrong),
            FieldKind::Scalar { kind } if !has_type(*kind, value) => Err(wrong()),
            FieldKind::Scalar { kind: ScalarKind::Date } => read_scalar(value, ScalarKind::Str).ok_or_else(wrong),
            FieldKind::Scalar { kind } => read_scalar(value, *kind).ok_or_else(wrong),
            FieldKind::Enum { .. } => read_enum(value).map(Value::String).ok_or_else(wrong),
            FieldKind::Raw if self.parse_json => read_json_text(value).ok_or_else(wrong),
            FieldKind::Raw => read_raw(value).ok_or_else(wrong),
            FieldKind::Object if self.app_type.is_none() => value.is_object().then(|| value.clone()).ok_or_else(wrong),
            FieldKind::Array if self.app_type.is_none() => value.is_array().then(|| value.clone()).ok_or_else(wrong),
            FieldKind::Object => Ok(Value::Object(self.decode_members(value.as_object().ok_or_else(wrong)?, walk)?)),
            FieldKind::Array => {
                let items = value.as_array().ok_or_else(wrong)?;
                let declares = !self.fields.is_empty();
                if declares { walk.enclosing.push(self); }
                let decoded = self.decode_elements(items, walk);
                if declares { walk.enclosing.pop(); }
                decoded.map(Value::Array)
            }
            FieldKind::Union => self.decode_variant(value, walk),
            FieldKind::UnionArray => value.as_array().ok_or_else(wrong)?.iter().map(|item| self.decode_variant(item, walk)).collect::<Result<Vec<_>, _>>().map(Value::Array),
            FieldKind::List { element } => read_array(value, |item| match (top, element) {
                (true, kind) => read_scalar(item, *kind),
                (false, kind) if !has_type(*kind, item) => None,
                (false, ScalarKind::Date) => read_scalar(item, ScalarKind::Str),
                (false, kind) => read_scalar(item, *kind),
            }).map(Value::Array).ok_or_else(wrong),
            FieldKind::File => super::field::is_file_descriptor(value).then(|| value.clone()).ok_or_else(wrong),
        }
    }

    /// The elements of a typed object array. With `drop_invalid` an element that does not decode is left out and reported once, at the position the server sent it at.
    fn decode_elements<'a>(&'a self, items: &[Value], walk: &mut Walk<'a, '_>) -> Result<Vec<Value>, Refusal<'a>> {
        let mut kept = Vec::with_capacity(items.len());
        for (index, item) in items.iter().enumerate() {
            let reported = walk.issues.len();
            let element = item.as_object().ok_or_else(|| self.wrong_type()).and_then(|source| self.decode_members(source, walk));
            match element {
                Ok(members) => kept.push(Value::Object(members)),
                Err(refusal) if self.drop_invalid => {
                    // What was reported inside this element goes with it.
                    walk.issues.truncate(reported);
                    let field = refusal.members.iter().rev().copied().collect::<Vec<_>>().join(".");
                    walk.issues.push(DecodeIssue { model: walk.model.to_string(), list: walk.path.join("."), index: index as u64, field });
                }
                Err(refusal) => return Err(refusal),
            }
        }
        Ok(kept)
    }

    /// The members of an object or of an array element. A recursive array names the enclosing array of its type and takes its members.
    fn decode_members<'a>(&'a self, source: &Map<String, Value>, walk: &mut Walk<'a, '_>) -> Result<Map<String, Value>, Refusal<'a>> {
        let recursive = if self.fields.is_empty() && self.kind == FieldKind::Array { walk.enclosing.iter().rev().copied().find(|owner| owner.app_type == self.app_type) } else { None };
        decode_each(recursive.unwrap_or(self).fields.iter(), source, walk)
    }

    /// A union value: the variant its `__typename` names decodes the shared and its own members, a name outside the declaration keeps only itself.
    fn decode_variant<'a>(&'a self, value: &Value, walk: &mut Walk<'a, '_>) -> Result<Value, Refusal<'a>> {
        let source = value.as_object().ok_or_else(|| self.wrong_type())?;
        let name = source.get(TYPENAME).and_then(Value::as_str).ok_or_else(|| self.wrong_type())?;
        let mut kept = Map::from_iter([(TYPENAME.to_string(), Value::String(name.to_string()))]);
        if let Some(variant) = self.fields.iter().find(|variant| variant.from.as_deref() == Some(name)) {
            kept.extend(decode_each(self.shared.iter().chain(&variant.fields), source, walk)?);
        }
        Ok(Value::Object(kept))
    }
}

fn decode_each<'a>(members: impl Iterator<Item = &'a FieldSpec>, source: &Map<String, Value>, walk: &mut Walk<'a, '_>) -> Result<Map<String, Value>, Refusal<'a>> {
    members.map(|member| {
        let key = member.from.as_deref().unwrap_or(&member.name);
        let found = read_path(source, key).or_else(|| source.get(&member.name));
        let decoded = member.decode_member(found, false, walk).map_err(|mut refusal| {
            refusal.members.push(&member.name);
            refusal
        })?;
        Ok((key.to_string(), decoded))
    }).collect()
}

/// The JSON type a scalar takes from the server below the row: a text is no number and no bool, an id is a text or an integer of 64 bits.
fn has_type(kind: ScalarKind, value: &Value) -> bool {
    match kind {
        ScalarKind::Str | ScalarKind::Date => value.is_string(),
        ScalarKind::Num => value.is_number(),
        ScalarKind::Int => value.as_i64().is_some(),
        ScalarKind::Bool => value.is_boolean(),
        ScalarKind::Id => value.is_string() || value.as_i64().is_some(),
    }
}
