//! Partition syntax of source-free memory models, and invariance of their published models and
//! operations under an unused source declaration, observed on the public compiler output.
//! It proves compiler output only: not runtime ownership and not a serialized partition member.

use dblayer_gen::{compile_files, specs_text, FileError};
use serde_json::{json, Value};
use std::path::Path;

/// One memory model of three lines. `option` is the only part that declares a partition.
fn model(name: &str, option: &str) -> String {
    format!("model {name}, storage: :memory, expires_in: 1.minute{option} do\n  attribute :text, :string\nend\n")
}

/// `Notice` on lines 1 to 3 never declares a partition. `Signal` starts on line 4.
fn declarations(signal: &str) -> String {
    model("Notice", "") + &model("Signal", signal)
}

/// The whole descriptor that the compiler publishes for the declarations at `path`.
fn compiled(path: &Path, source: &str) -> Result<Value, Vec<FileError>> {
    std::fs::write(path, source).expect("declaration file");
    let output = compile_files(&[path.to_path_buf()], None, &[])?;
    let text = specs_text(&output.models, &output.operations);
    Ok(serde_json::from_str(&text).expect("the descriptor is JSON"))
}

/// Requires both named memory models. A partition member is optional, but never another scope.
/// Returns the checked descriptor itself, so that a caller never compiles the same input again.
fn checked(
    failures: &mut Vec<String>,
    label: &str,
    outcome: Result<Value, Vec<FileError>>,
) -> Option<Value> {
    let before = failures.len();
    let descriptor = match outcome {
        Ok(descriptor) => descriptor,
        Err(errors) => {
            failures.push(format!("{label}: refused: {errors:?}"));
            return None;
        }
    };
    let models = descriptor["models"].as_array().cloned().unwrap_or_default();
    if models.len() != 2 {
        failures.push(format!("{label}: published {} models", models.len()));
    }
    for name in ["Notice", "Signal"] {
        let Some(found) = models.iter().find(|model| model["key"] == json!(name)) else {
            failures.push(format!("{label}: {name} is not published"));
            continue;
        };
        if found["storage"] != json!("memory") {
            failures.push(format!("{label}: {name} storage is {}", found["storage"]));
        }
        let partition = found.get("partition");
        if partition.is_some_and(|value| value != &json!("device")) {
            failures.push(format!("{label}: {name} partition is {partition:?}"));
        }
    }
    (failures.len() == before).then_some(descriptor)
}

fn accepted(failures: &mut Vec<String>, path: &Path, label: &str, signal: &str) -> bool {
    checked(failures, label, compiled(path, &declarations(signal))).is_some()
}

#[test]
fn memory_models_notice_and_signal_accept_omitted_or_device_partition_syntax_and_refuse_an_unknown_symbol(
) {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("draft.dbl");
    let mut failures = Vec::new();

    let omitted = accepted(&mut failures, &path, "omitted", "");
    let explicit = accepted(
        &mut failures,
        &path,
        "explicit device",
        ", partition: :device",
    );

    // Differs from the explicit control by the symbol only.
    let outcome = compiled(&path, &declarations(", partition: :tenant"));
    let located = outcome.as_ref().is_err_and(|errors| {
        errors.iter().any(|found| {
            found.file.ends_with("draft.dbl")
                && found.error.line == 4
                && found.error.message.contains("partition")
        })
    });
    if !(omitted && explicit) {
        // A compiler that refuses the key itself also names `partition` on line 4.
        failures.push(format!(
            "negative evidence unproven, a positive control failed: {outcome:?}"
        ));
    } else if !located {
        failures.push(format!("`:tenant` not refused on line 4: {outcome:?}"));
    }

    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

/// Nothing refers to this source. It is the only difference between the two compiled inputs.
const UNUSED_BEARER: &str = "source :catalog, adapter: :graphql, auth: :bearer\n";

#[test]
fn unused_bearer_graphql_source_leaves_source_free_memory_models_and_operations_unchanged() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("draft.dbl");
    let mut failures = Vec::new();

    let outcome = compiled(&path, &declarations(""));
    let source_free = checked(&mut failures, "source-free", outcome)
        .unwrap_or_else(|| panic!("source-free control failed:\n{}", failures.join("\n")));
    assert_eq!(
        source_free["operations"],
        json!([]),
        "source-free control must publish an empty operations array"
    );

    let input = UNUSED_BEARER.to_string() + &declarations("");
    let with_source = compiled(&path, &input).unwrap_or_else(|errors| {
        panic!("the unused bearer source made the memory unit fail: {errors:?}\n{input}")
    });

    // Only the two public members are compared. Other envelope members are out of scope.
    for member in ["models", "operations"] {
        assert_eq!(
            with_source[member], source_free[member],
            "the unused bearer source changed `{member}` (left: with it, right: source-free)"
        );
    }
}
