//! Declared partition of local models, observed on the public compiler output.

use dblayer_gen::{compile_files, specs_text, FileError};
use serde_json::{json, Value};
use std::path::Path;

/// One local model of three lines. `option` is the only part that declares a partition.
fn model(name: &str, option: &str) -> String {
    format!("model {name}, storage: :local{option} do\n  attribute :text, :string\nend\n")
}

/// The whole descriptor that the compiler publishes for the declarations at `path`.
fn compiled(path: &Path, source: &str) -> Result<Value, Vec<FileError>> {
    std::fs::write(path, source).expect("declaration file");
    let output = compile_files(&[path.to_path_buf()], None, &[])?;
    let text = specs_text(&output.models, &output.operations);
    Ok(serde_json::from_str(&text).expect("the descriptor is JSON"))
}

/// Compiles valid declarations and records each model that lacks its expected partition.
fn published(
    failures: &mut Vec<String>,
    path: &Path,
    (label, source): (&str, String),
    expected: &[(&str, &str)],
) -> Option<Value> {
    let descriptor = compiled(path, &source)
        .map_err(|errors| failures.push(format!("{label}: refused: {errors:?}")))
        .ok()?;
    let models = descriptor["models"].as_array().cloned().unwrap_or_default();
    if models.len() != expected.len() {
        failures.push(format!("{label}: published {} models", models.len()));
    }
    for (name, partition) in expected {
        let found = models.iter().find(|model| model["key"] == json!(name));
        let actual = found.and_then(|model| model.get("partition"));
        if actual != Some(&json!(partition)) {
            failures.push(format!("{label}: {name} is {actual:?}, not {partition}"));
        }
    }
    Some(descriptor)
}

#[test]
fn local_models_publish_their_own_partition_and_refuse_an_invalid_one() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("draft.dbl");
    let mut failures = Vec::new();

    let alone = ("omitted only", model("Note", ""));
    published(&mut failures, &path, alone, &[("Note", "device")]);

    // Mixed declarations, so one partition for the whole file cannot pass.
    let expected = [
        ("Draft", "account"),
        ("Note", "device"),
        ("Journal", "subject"),
        ("Setting", "device"),
    ];
    let mut mixed = |label, note| {
        let source = model("Draft", ", partition: :account")
            + &model("Note", note)
            + &model("Journal", ", partition: :subject")
            + &model("Setting", ", partition: :device");
        published(&mut failures, &path, (label, source), &expected)
    };
    let omitted = mixed("mixed", "");
    let explicit = mixed("mixed device", ", partition: :device");
    if omitted != explicit {
        failures.push("omitted and explicit device publish different descriptors".into());
    }

    // The refused declaration is the second model of the file and starts on line 4.
    let following = |option: &str| model("Note", "") + &model("Draft", option);
    if let Err(errors) = compiled(&path, &following(", partition: :account")) {
        failures.push(format!("control refused, negatives unproven: {errors:?}"));
    }
    let refused = [
        ":tenant",
        "\"account\"",
        "false",
        ":account, partition: :account",
        ":account, partition: :device",
    ];
    for value in refused {
        let option = format!(", partition: {value}");
        let outcome = compiled(&path, &following(&option));
        let located = outcome.as_ref().is_err_and(|errors| {
            errors.iter().any(|found| {
                found.file.ends_with("draft.dbl")
                    && found.error.line == 4
                    && found.error.message.contains("partition")
            })
        });
        if !located {
            failures.push(format!("`{option}` not refused on line 4: {outcome:?}"));
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}
