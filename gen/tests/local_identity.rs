//! Compiled identity of a keyed local declaration, observed on the public compiler output.

use dblayer_gen::{compile_files, specs_text, FileError};
use serde_json::{json, Value};

const INDEX: &str = "  index :collection_id, :item_id";
/// Line of a declaration that follows `INDEX`.
const DECLARATION_LINE: usize = 9;

/// One item sits in many collections and one collection holds many items.
fn source(body: &str) -> String {
    [
        "model Entry, storage: :local do",
        "  attribute :collection_id, :id",
        "  attribute :item_id, :id",
        "  attribute :parent_id, :id, null: true",
        "  attribute :ratio, :num",
        "  attribute :position, :int",
        "  attribute :label, :string",
        body,
        "end",
    ]
    .join("\n")
}

/// The model descriptor that the compiler publishes, or the errors it reports instead.
fn compiled(body: &str) -> Result<Value, Vec<FileError>> {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("entry.dbl");
    std::fs::write(&path, source(body)).expect("declaration file");
    let output = compile_files(&[path], None, &[])?;
    let text = specs_text(&output.models, &output.operations);
    let descriptor: Value = serde_json::from_str(&text).expect("the descriptor is JSON");
    assert_eq!(descriptor["models"].as_array().map(Vec::len), Some(1));
    Ok(descriptor["models"][0].clone())
}

fn published(body: &str) -> Value {
    compiled(body).unwrap_or_else(|errors| panic!("`{body}` must compile: {errors:?}"))
}

#[test]
fn compound_unique_key_keeps_declared_order_and_rejects_malformed_components() {
    let indexed = published(INDEX);
    assert_eq!(indexed["indexes"], json!([["collection_id", "item_id"]]));
    assert_eq!(indexed.get("unique_key"), None, "an ordinary index grants no uniqueness");

    for (declaration, key) in [
        ("  unique :item_id, :collection_id", json!(["item_id", "collection_id"])),
        ("  unique :collection_id, :item_id", json!(["collection_id", "item_id"])),
        ("  unique :item_id", json!(["item_id"])),
        ("  unique :position, :label", json!(["position", "label"])),
    ] {
        let keyed = published(&format!("{INDEX}\n{declaration}"));
        assert_eq!(keyed.get("unique_key"), Some(&key), "`{declaration}`");
        assert_eq!(keyed["indexes"], indexed["indexes"], "`{declaration}` adds no index");
    }

    let unindexed = published("  unique :item_id, :collection_id");
    assert_eq!(unindexed.get("unique_key"), Some(&json!(["item_id", "collection_id"])));
    assert_eq!(unindexed["indexes"], json!([]), "a key is not an ordinary index");

    for (declaration, line) in [
        ("  unique", DECLARATION_LINE),
        ("  unique :item_id, :item_id", DECLARATION_LINE),
        ("  unique :item_id, :parent_id", DECLARATION_LINE),
        ("  unique :missing_id, :item_id", DECLARATION_LINE),
        ("  unique :item_id, :missing_id", DECLARATION_LINE),
        ("  unique :item_id, :id", DECLARATION_LINE),
        ("  unique :item_id, :ratio", DECLARATION_LINE),
        ("  unique :item_id, :missing_id\n  index :position", DECLARATION_LINE),
        ("  unique :item_id\n  unique :collection_id", DECLARATION_LINE + 1),
    ] {
        let Err(errors) = compiled(&format!("{INDEX}\n{declaration}")) else {
            panic!("`{declaration}` must not produce a descriptor");
        };
        assert!(
            errors.iter().any(|found| found.file.ends_with("entry.dbl") && found.error.line == line),
            "`{declaration}` must be reported on line {line}: {errors:?}"
        );
    }
}
