use dblayer::schema::ModelSpec;
use std::fmt::Write;

use super::{answered, arg_type, field_type, identifier, name, receipt_type, singleton_relation, upper_first, writable_fields, ACCOUNT};

pub(super) fn stage_name(action: &str, swift: bool) -> String {
    identifier(&format!("stage{}", upper_first(&name(action))), swift)
}

pub(super) fn swift_upload_params(args: &[(&str, &str)]) -> String {
    args.iter().map(|(arg, kind)| format!("{}: {}{}", identifier(arg, true), arg_type(kind, true), if kind.ends_with('?') { "? = nil" } else { "" })).collect::<Vec<_>>().join(", ")
}

pub(super) fn kotlin_upload_params(args: &[(&str, &str)]) -> String {
    args.iter().map(|(arg, kind)| format!("{}: {}{}", identifier(arg, false), arg_type(kind, false), if kind.ends_with('?') { "? = null" } else { "" })).collect::<Vec<_>>().join(", ")
}

pub(super) fn swift_upload_variables(out: &mut String, args: &[(&str, &str)]) {
    for (arg, kind) in args {
        if kind.ends_with('?') { writeln!(out, "        if let value = {printed} {{ variables_[\"{arg}\"] = try JSONValue.encode(value) }}", printed = identifier(arg, true)).unwrap(); }
        else { writeln!(out, "        variables_[\"{arg}\"] = try JSONValue.encode({printed})", printed = identifier(arg, true)).unwrap(); }
    }
}

pub(super) fn kotlin_upload_puts(args: &[(&str, &str)]) -> Vec<String> {
    args.iter().map(|(arg, kind)| {
        let printed = identifier(arg, false);
        if kind.ends_with('?') { format!("if ({printed} != null) this.put(\"{arg}\", jsonValue({printed}))") } else { format!("this.put(\"{arg}\", jsonValue({printed}))") }
    }).collect()
}

fn optional_type(field: &dblayer::schema::FieldSpec, swift: bool) -> String {
    let kind = field_type(field, swift);
    if kind.ends_with('?') { kind } else { format!("{kind}?") }
}

fn has_upload(model: &ModelSpec) -> bool {
    model.actions.iter().any(|action| action.upload)
}

pub(super) fn swift_upload_values(out: &mut String, model: &ModelSpec) {
    if !has_upload(model) { return; }
    let fields = writable_fields(model);
    let params = fields.iter().map(|field| format!("{}: {} = nil", identifier(&field.name, true), optional_type(field, true))).collect::<Vec<_>>().join(", ");
    writeln!(out, "    public static func uploadValues({params}) throws -> [String: JSONValue] {{\n        {} values_: [String: JSONValue] = [:]", if fields.is_empty() { "let" } else { "var" }).unwrap();
    for field in &fields { writeln!(out, "        if let value = {} {{ values_[\"{}\"] = try JSONValue.encode(value) }}", identifier(&field.name, true), field.name).unwrap(); }
    out.push_str("        return values_\n    }\n");
    if singleton_relation(model).is_some() { return; }
    for action in model.actions.iter().filter(|action| action.upload && action.batch.is_none()) {
        writeln!(out, "    nonisolated(nonsending) public static func {}(values: [String: JSONValue], request: UploadRequest, in scope_: AccountScope) async throws -> {} {{\n        try await scope_.send(Self.self, values: values, upload: UploadCommand(action: \"{}\", request: request)){}\n    }}", identifier(&name(&action.name), true), receipt_type(action, "Self"), action.name, answered(action, true)).unwrap();
    }
}

pub(super) fn kotlin_upload_values(out: &mut String, model: &ModelSpec) {
    if !has_upload(model) { return; }
    let class = model.key.as_str();
    let fields = writable_fields(model);
    let params = fields.iter().map(|field| format!("{}: {} = null", identifier(&field.name, false), optional_type(field, false))).collect::<Vec<_>>().join(", ");
    writeln!(out, "        fun uploadValues({params}): JsonObject = buildJsonObject {{").unwrap();
    for field in &fields { writeln!(out, "            {}?.let {{ this.put(\"{}\", jsonValue(it)) }}", identifier(&field.name, false), field.name).unwrap(); }
    out.push_str("        }\n");
    if singleton_relation(model).is_some() { return; }
    for action in model.actions.iter().filter(|action| action.upload && action.batch.is_none()) {
        writeln!(out, "        suspend fun {}({ACCOUNT}: AccountScope, values: JsonObject, request: UploadRequest): {} =\n            {ACCOUNT}.send({class}, values, upload = UploadCommand(\"{}\", request)){}", identifier(&name(&action.name), false), receipt_type(action, class), action.name, answered(action, false)).unwrap();
    }
}
