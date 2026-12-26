//! Validation of the `adapter:` and `auth:` values of a source declaration that nothing refers to.
//! The unit holds one local model, no query and no schema.

use dblayer_gen::{compile_files, specs_text, FileError};
use serde_json::Value;
use std::path::Path;

const LOCAL: &str = "model Note, storage: :local do\n  attribute :text, :string\nend\n";

/// The source sits on line 2, so a diagnostic at the start of a file never matches an option.
fn source(adapter: &str, auth: &str) -> String {
    format!("\nsource :catalog, {adapter}, {auth}\n")
}

/// The public descriptor of one source file and one local model file, or the reported errors.
fn compiled(directory: &Path, source: &str) -> Result<Value, Vec<FileError>> {
    let declarations = [directory.join("sources.dbl"), directory.join("models.dbl")];
    for (path, text) in declarations.iter().zip([source, LOCAL]) {
        std::fs::write(path, text).expect("input file");
    }
    let output = compile_files(&declarations, None, &[])?;
    let text = specs_text(&output.models, &output.operations);
    Ok(serde_json::from_str(&text).expect("the descriptor is JSON"))
}

/// The descriptor holds the local model `Note` and no other model.
fn local_note(descriptor: &Value) -> bool {
    let models = &descriptor["models"];
    models.as_array().map(Vec::len) == Some(1)
        && models[0]["key"] == "Note"
        && models[0]["storage"] == "local"
}

#[test]
fn unused_source_with_an_unknown_adapter_or_auth_is_refused_at_the_option() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let mut failures = Vec::new();

    for (adapter, auth) in [
        ("adapter: :graphql", "auth: :none"),
        ("adapter: :graphql", "auth: :bearer"),
        ("adapter: :rest", "auth: :none"),
    ] {
        match compiled(directory.path(), &source(adapter, auth)) {
            Ok(descriptor) if local_note(&descriptor) => {}
            outcome => failures.push(format!("control `{adapter}, {auth}`: {outcome:?}")),
        }
    }
    // A refused valid declaration earns no credit for any refusal.
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));

    for (unknown, input) in [
        ("adapter: :grpc", source("adapter: :grpc", "auth: :none")),
        ("auth: :basic", source("adapter: :graphql", "auth: :basic")),
    ] {
        assert!(input.is_ascii(), "byte offsets are columns only for ASCII");
        let line = input.lines().nth(1).expect("the source line");
        let start = line.find(unknown).expect("the changed option") + 1;
        let columns = start..start + unknown.len();

        match compiled(directory.path(), &input) {
            Ok(descriptor) => failures.push(format!("`{unknown}`: accepted: {descriptor}")),
            Err(errors) => {
                let located = errors.iter().any(|found| {
                    Path::new(&found.file).ends_with("sources.dbl")
                        && found.error.line == 2
                        && columns.contains(&found.error.column)
                });
                if !located {
                    failures.push(format!("`{unknown}`: not at the option: {errors:?}"));
                }
            }
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}
