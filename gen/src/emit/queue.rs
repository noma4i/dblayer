use dblayer::schema::{ActionDeclaration, ModelSpec};
use std::fmt::Write;

use super::{arg_type, identifier, name, upper_first};

fn typed_actions(model: &ModelSpec) -> impl Iterator<Item = &ActionDeclaration> {
    model.actions.iter().filter(|action| {
        !action.upload
            && !["create", "update", "destroy"].contains(&action.name.as_str())
            && !action.args.is_empty()
            && action.args.values().all(|kind| matches!(kind.trim_end_matches('?'), "string" | "id"))
    })
}

fn type_name(action: &ActionDeclaration) -> String {
    format!("{}Arguments", upper_first(&name(&action.name)))
}

fn method_name(action: &ActionDeclaration, swift: bool) -> String {
    identifier(&format!("{}Arguments", name(&action.name)), swift)
}

fn value_type(kind: &str, swift: bool) -> String {
    format!("{}{}", arg_type(kind, swift), if kind.ends_with('?') { "?" } else { "" })
}

fn accessor(kind: &str) -> &'static str {
    if kind.trim_end_matches('?') == "id" { "asId" } else { "asText" }
}

pub(super) fn swift_queue_arguments(out: &mut String, model: &ModelSpec) {
    let class = model.key.as_str();
    for action in typed_actions(model) {
        let result = type_name(action);
        writeln!(out, "    public struct {result}: Sendable {{").unwrap();
        for (arg, kind) in &action.args { writeln!(out, "        public let {}: {}", identifier(arg, true), value_type(kind, true)).unwrap(); }
        writeln!(out, "    }}\n    public static func {}(_ operation: OperationInfo) -> {result}? {{", method_name(action, true)).unwrap();
        writeln!(out, "        guard operation.model == \"{class}\", operation.action == \"{}\", operation.status == .unconfirmed, operation.upload == nil else {{ return nil }}", action.name).unwrap();
        for (at, (arg, kind)) in action.args.iter().enumerate() {
            let cell = format!("operation.arguments.first(where: {{ $0.key == \"{arg}\" }})?.value");
            let read = accessor(kind);
            if kind.ends_with('?') {
                writeln!(out, "        let cell{at}_ = {cell}\n        let arg{at}_ = cell{at}_?.{read}\n        if let cell{at}_, cell{at}_ != .null, arg{at}_ == nil {{ return nil }}").unwrap();
            } else {
                writeln!(out, "        guard let arg{at}_ = {cell}.{read} else {{ return nil }}").unwrap();
            }
        }
        let values = action.args.keys().enumerate().map(|(at, arg)| format!("{}: arg{at}_", identifier(arg, true))).collect::<Vec<_>>().join(", ");
        writeln!(out, "        return {result}({values})\n    }}").unwrap();
    }
}

pub(super) fn kotlin_queue_accessors(out: &mut String, model: &ModelSpec) {
    let class = model.key.as_str();
    for action in typed_actions(model) {
        let result = type_name(action);
        writeln!(out, "        fun {}(operation: OperationInfo): {result}? {{", method_name(action, false)).unwrap();
        writeln!(out, "            if (operation.model != \"{class}\" || operation.action != \"{}\" || operation.status != OperationQueueStatus.UNCONFIRMED || operation.upload != null) return null", action.name).unwrap();
        for (at, (arg, kind)) in action.args.iter().enumerate() {
            let cell = format!("operation.arguments.firstOrNull {{ it.key == \"{arg}\" }}?.value");
            let read = accessor(kind);
            if kind.ends_with('?') {
                writeln!(out, "            val cell{at}_ = {cell}\n            val arg{at}_ = cell{at}_?.{read}()\n            if (cell{at}_ != null && cell{at}_ != Cell.Null && arg{at}_ == null) return null").unwrap();
            } else {
                writeln!(out, "            val arg{at}_ = {cell}?.{read}() ?: return null").unwrap();
            }
        }
        let values = (0..action.args.len()).map(|at| format!("arg{at}_")).collect::<Vec<_>>().join(", ");
        writeln!(out, "            return {result}({values})\n        }}").unwrap();
    }
}

pub(super) fn kotlin_queue_types(out: &mut String, model: &ModelSpec) {
    for action in typed_actions(model) {
        let fields = action.args.iter().map(|(arg, kind)| format!("val {}: {}", identifier(arg, false), value_type(kind, false))).collect::<Vec<_>>().join(", ");
        writeln!(out, "    @Immutable\n    data class {}({fields})", type_name(action)).unwrap();
    }
}
