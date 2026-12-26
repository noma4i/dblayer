//! Name validation of a model's `source:` against a single declared source, and the operation
//! name its scope publishes. Both are observed on the public compiler output.

use dblayer_gen::{compile_files, specs_text, FileError};
use serde_json::Value;
use std::path::Path;

const SCHEMA: &str = "type Query { ownedShelves: Shelf }\ntype Shelf { id: ID! name: String! }\n";
const QUERY: &str = "query OwnedShelves { ownedShelves { id name } }\n";

/// The declaration of docs/data-sources.md, "Use GraphQL alongside REST".
const DOCUMENTED: &str = r#"source :library, adapter: :graphql, auth: :bearer

model Shelf, storage: :replica, source: :library, partition: :account do
  attribute :name, :string
  scope :owned do
    query "OwnedShelves"
  end
end
"#;

/// The documented example with the name the file declares and the name the model refers to.
fn declaration(declared: &str, referenced: &str) -> String {
    DOCUMENTED
        .replacen("source :library", &format!("source :{declared}"), 1)
        .replacen("source: :library", &format!("source: :{referenced}"), 1)
}

/// The line and the 1-based columns of the model's `source:` argument, key through symbol inclusive.
fn source_argument(input: &str, referenced: &str) -> (usize, std::ops::RangeInclusive<usize>) {
    assert!(input.is_ascii(), "byte offsets are columns only for ASCII");
    let argument = format!("source: :{referenced}");
    let (index, offset) = input
        .lines()
        .enumerate()
        .find_map(|(index, line)| line.find(&argument).map(|offset| (index, offset)))
        .expect("the model source argument");
    (index + 1, offset + 1..=offset + argument.len())
}

/// The public descriptor, or the errors the compiler reports instead.
fn compiled(directory: &Path, source: &str) -> Result<Value, Vec<FileError>> {
    let [model, schema, query] =
        ["shelf.dbl", "schema.graphql", "owned.graphql"].map(|name| directory.join(name));
    std::fs::write(&model, source).expect("declaration file");
    std::fs::write(&schema, SCHEMA).expect("schema file");
    std::fs::write(&query, QUERY).expect("operation document");
    let output = compile_files(&[model], Some(&schema), &[query])?;
    let text = specs_text(&output.models, &output.operations);
    Ok(serde_json::from_str(&text).expect("the descriptor is JSON"))
}

/// The named model has the named scope, and that scope loads through the selected query.
fn assert_linked(descriptor: &Value) {
    let models = descriptor["models"].as_array().expect("models");
    assert_eq!(models.len(), 1, "{descriptor}");
    assert_eq!(models[0]["key"], "Shelf", "{descriptor}");
    let scopes = models[0]["relations"].as_array().expect("scopes");
    assert_eq!(scopes.len(), 1, "{descriptor}");
    assert_eq!(scopes[0]["name"], "owned", "{descriptor}");
    assert_eq!(
        scopes[0]["remote"]["operation"], "OwnedShelves",
        "{descriptor}"
    );
}

#[test]
fn model_source_name_must_match_the_single_declared_source() {
    let directory = tempfile::tempdir().expect("temporary directory");

    // Both matched pairs come first: a refusal below proves nothing unless each name can link.
    let mut refused = Vec::new();
    for name in ["library", "archive"] {
        match compiled(directory.path(), &declaration(name, name)) {
            Ok(descriptor) => assert_linked(&descriptor),
            Err(errors) => refused.push(format!("matched `:{name}` is refused: {errors:?}")),
        }
    }
    assert!(refused.is_empty(), "\n{}", refused.join("\n"));

    // Each name is valid somewhere, so only the lookup among declared sources can tell these apart.
    for (declared, referenced) in [("library", "archive"), ("archive", "library")] {
        let case = format!("declared `:{declared}`, referenced `:{referenced}`");
        let input = declaration(declared, referenced);
        let (line, columns) = source_argument(&input, referenced);
        let errors = compiled(directory.path(), &input).expect_err(&case);
        let located = errors.iter().any(|found| {
            Path::new(&found.file).ends_with("shelf.dbl")
                && found.error.line == line
                && columns.contains(&found.error.column)
        });
        assert!(
            located,
            "{case}: no diagnostic at the model source argument: {errors:?}"
        );
    }
}
