use dblayer::schema::{generated_member_names, FieldSpec, ModelSpec, RelationSpec};

use super::inputs::case_name;
use super::{create_fields, declared_types, enum_decls, singleton_relation, standard_args, writable_fields, ACCOUNT, ROW_ID};
use crate::operation::OperationCall;
use crate::schema_check::SchemaTypes;

/// Kotlin `read`, `put` and `act` are not listed: the templates call them as `Model.read`, `this.put`, `this.act`.
const BARE_CALLS: &[&str] = &["self", "this", "jsonValue", "mapOf", "mutableMapOf", "buildJsonObject", "parseJsonObject", "requireNotNull", "onAccountOf", "listOf", "emptyMap"];

const IMPORTED_TYPES: &[&str] = &[
    "Query", "Condition", "Order", "SortDirection", "Column", "Association", "FileField", "FileInfo", "JSONValue", "JsonElement", "JsonObject", "JsonArray", "JsonPrimitive", "JsonNull", "JsonEncoder", "DB", "DBlayer", "DBModel", "DBSingleton",
    "ModelDecoder", "AccountScope", "MutationReceipt", "AnsweredReceipt", "Answered", "UploadRequest", "UploadInfo", "SyncInfo", "WireRow", "Cell", "CellReader", "Blob", "GraphQLNullable", "ListSerializer", "UnionSerializer",
    "UnionTypenameKey", "RawEnumSerializer", "RawEnum", "KSerializer", "SerialDescriptor", "SerializationException", "SerialName", "Serializable", "Immutable", "EncodeDefault", "ExperimentalSerializationApi", "OptIn",
    "Operations", "Self", "Pair", "Date", "String", "Int", "Long", "Bool", "Boolean", "Double", "List", "Map", "Dictionary", "Array", "Codable", "Encodable", "Equatable", "Hashable", "Sendable", "Encoder", "Decoder",
    "CodingKey", "CodingKeys", "DecodingError",
];

const RENAME: &str = "Rename it; the server name stays in `from:` or `variables`";
const RENAME_IN_SCHEMA: &str = "Rename it in the schema";

struct Site {
    subject: String,
    site: String,
    kind: &'static str,
    names: Vec<String>,
    fixed: Vec<&'static str>,
    rename: &'static str,
}

fn is_hidden_action(name: &str) -> bool {
    ["create", "update", "destroy"].contains(&name)
}

fn edge_accessor(relation: &RelationSpec) -> bool {
    !relation.edge_fields.is_empty() && relation.node.is_none()
}

fn field_names(fields: &[FieldSpec]) -> Vec<String> {
    fields.iter().map(|field| field.name.clone()).collect()
}

fn typed_fields<'a>(root: &'a FieldSpec, out: &mut Vec<&'a FieldSpec>) {
    if !root.fields.is_empty() { out.push(root); }
    root.fields.iter().for_each(|inner| typed_fields(inner, out));
}

fn declared_in_results<'a>(models: &'a [ModelSpec], operations: &'a [OperationCall]) -> Vec<&'a FieldSpec> {
    let mut out = Vec::new();
    operations.iter().flat_map(|operation| operation.result.as_ref()).chain(super::action_returns(models)).for_each(|root| typed_fields(root, &mut out));
    out
}

fn sites(models: &[ModelSpec], operations: &[OperationCall], inputs: &SchemaTypes) -> Vec<Site> {
    let mut found = Vec::new();
    for model in models {
        let subject = model.key.as_str().to_string();
        let owner = format!("model `{subject}`");
        let mut push = |site: String, kind: &'static str, names: Vec<String>, fixed: Vec<&'static str>| found.push(Site { subject: subject.clone(), site, kind, names, fixed, rename: RENAME });
        let fields = writable_fields(model);
        let create: Vec<String> = create_fields(model, &fields).iter().map(|field| field.name.clone()).chain(standard_args(model, "create").iter().map(|(name, _)| name.to_string())).collect();
        push(format!("{owner} create"), "parameter", create, vec![ACCOUNT]);
        let update: Vec<String> = fields.iter().map(|field| field.name.clone()).chain(standard_args(model, "update").iter().map(|(name, _)| name.to_string())).collect();
        push(format!("{owner} update"), "parameter", update, vec![ACCOUNT]);
        if !model.ephemeral.is_empty() {
            push(format!("{owner} set"), "parameter", model.ephemeral.iter().map(|field| field.field.name.clone()).collect(), vec![ACCOUNT]);
        }
        let constructor = model.fields.iter().chain(model.ephemeral.iter().map(|field| &field.field)).map(|field| field.name.clone()).collect();
        push(format!("{owner} constructor"), "field", constructor, generated_member_names());
        for action in model.actions.iter().filter(|action| !is_hidden_action(&action.name)) {
            let fixed = if !action.upload { vec![ACCOUNT] } else if action.batch.is_some() { Vec::new() } else if singleton_relation(model).is_some() { vec!["source", "prepare", "maxBytes", ACCOUNT] } else { vec!["source", "prepare", "maxBytes", ACCOUNT, ROW_ID] };
            push(format!("{owner} action `{}`", action.name), "parameter", action.args.keys().cloned().collect(), fixed);
            push(format!("{owner} action `{}` result", action.name), "field", action.returns.iter().flat_map(|root| root.fields.iter().map(|field| field.name.clone())).collect(), Vec::new());
        }
        for relation in model.relations.iter().filter(|relation| edge_accessor(relation)) {
            let parameters = relation.by_columns.iter().chain(&relation.text_params).cloned().collect();
            push(format!("{owner} scope `{}` edge accessor", relation.name), "parameter", parameters, vec![ROW_ID, ACCOUNT]);
            push(format!("{owner} scope `{}` edge", relation.name), "field", field_names(&relation.edge_fields), Vec::new());
        }
    }
    for declaration in declared_types(models).into_iter().chain(declared_in_results(models, operations)) {
        let type_name = declaration.app_type.clone().expect("a declared type has a name");
        found.push(Site { site: format!("type `{type_name}`"), subject: type_name, kind: "field", names: field_names(&declaration.fields), fixed: Vec::new(), rename: RENAME });
    }
    for operation in operations {
        found.push(Site { subject: operation.name.clone(), site: format!("operation `{}` call", operation.name), kind: "parameter", names: operation.args.iter().map(|(name, _)| name.clone()).collect(), fixed: vec![ACCOUNT], rename: RENAME });
    }
    for input in &inputs.inputs {
        found.push(Site { subject: input.name.clone(), site: format!("input `{}`", input.name), kind: "field", names: input.fields.iter().map(|field| field.name.clone()).collect(), fixed: Vec::new(), rename: RENAME_IN_SCHEMA });
    }
    found
}

fn refusal(name: &str, fixed: &[&str]) -> Option<String> {
    if let Some(fixed) = fixed.iter().find(|fixed| **fixed == name) { return Some(format!("has the name of the generated parameter `{fixed}`")); }
    if BARE_CALLS.contains(&name) { return Some("has the name of a call or receiver that generated code writes bare".to_string()); }
    IMPORTED_TYPES.contains(&name).then(|| "has the name of a type that generated code imports".to_string())
}

fn type_names(models: &[ModelSpec], operations: &[OperationCall], inputs: &SchemaTypes) -> Vec<(String, String)> {
    let declared = declared_types(models).into_iter().chain(declared_in_results(models, operations)).flat_map(|declaration| declaration.app_type.clone());
    let enums = enum_decls(models, operations, inputs).expect("enum declarations were checked before the name check").into_iter().map(|declaration| declaration.name);
    models.iter().map(|model| model.key.as_str().to_string()).chain(declared).chain(enums).chain(inputs.inputs.iter().map(|input| input.name.clone())).map(|name| (name.clone(), name)).collect()
}

pub(crate) fn name_clashes(models: &[ModelSpec], operations: &[OperationCall], inputs: &SchemaTypes) -> Vec<(String, String)> {
    let mut found = Vec::new();
    for site in sites(models, operations, inputs) {
        for name in &site.names {
            let Some(why) = refusal(name, &site.fixed) else { continue };
            found.push((site.subject.clone(), format!("{}: {} `{name}` {why}. {}", site.site, site.kind, site.rename)));
        }
    }
    for (subject, name) in type_names(models, operations, inputs) {
        if IMPORTED_TYPES.contains(&name.as_str()) {
            found.push((subject, format!("type `{name}` has the name of a type that generated code imports. Rename it")));
        }
    }
    for input in inputs.inputs.iter().filter(|input| input.one_of) {
        for (at, field) in input.fields.iter().enumerate() {
            if let Some(other) = input.fields[..at].iter().find(|other| case_name(other) == case_name(field)) {
                found.push((input.name.clone(), format!("input `{}`: fields `{}` and `{}` print the same case `{}`. Rename one in the schema", input.name, other.name, field.name, case_name(field))));
            }
        }
    }
    found
}
