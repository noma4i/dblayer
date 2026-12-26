//! Validation of source declarations that nothing refers to: `adapter:`, `auth:` and unique names.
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
    compiled_files(directory, &[("sources.dbl", source), ("models.dbl", LOCAL)])
}

/// Compiles the named declaration files as one generation unit, in the given order.
fn compiled_files(directory: &Path, files: &[(&str, &str)]) -> Result<Value, Vec<FileError>> {
    let declarations: Vec<_> = files
        .iter()
        .map(|(name, text)| {
            let path = directory.join(name);
            std::fs::write(&path, text).expect("input file");
            path
        })
        .collect();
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

#[test]
fn duplicate_source_name_across_files_is_refused_at_the_later_declaration() {
    let directory = tempfile::tempdir().expect("temporary directory");
    // Equal adapter and auth, so only the name can make the two declarations conflict.
    let declared =
        |lead: &str, name: &str| format!("{lead}source :{name}, adapter: :graphql, auth: :none\n");
    let [first, second, colliding] = [
        declared("\n", "catalog"),
        declared("\n\n\n", "catalogs"),
        declared("\n\n\n", "catalog"),
    ];
    let first = ("first.dbl", first.as_str());
    let models = ("models.dbl", LOCAL);
    let mut failures = Vec::new();

    let distinct = ("second.dbl", second.as_str());
    for sources in [[first, distinct], [distinct, first]] {
        match compiled_files(directory.path(), &[sources[0], sources[1], models]) {
            Ok(descriptor) if local_note(&descriptor) => {}
            outcome => failures.push(format!("control {sources:?}: {outcome:?}")),
        }
    }
    // A refused pair of distinct names earns no credit for any refusal.
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));

    let duplicate = ("second.dbl", colliding.as_str());
    for sources in [[first, duplicate], [duplicate, first]] {
        let (file, text) = sources[1];
        assert!(text.is_ascii(), "byte offsets are columns only for ASCII");
        let (index, start) = text
            .lines()
            .enumerate()
            .find_map(|(index, line)| line.find(":catalog").map(|offset| (index, offset + 1)))
            .expect("the source name");
        let columns = start..start + ":catalog".len();

        match compiled_files(directory.path(), &[sources[0], sources[1], models]) {
            Ok(descriptor) => failures.push(format!("{sources:?}: accepted: {descriptor}")),
            Err(errors) => {
                // The unit holds one fault, so every diagnostic belongs to the later name.
                let located = !errors.is_empty()
                    && errors.iter().all(|found| {
                        Path::new(&found.file).ends_with(file)
                            && found.error.line == index + 1
                            && columns.contains(&found.error.column)
                    });
                if !located {
                    failures.push(format!("{sources:?}: not at the later name: {errors:?}"));
                }
            }
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}
