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
    compiled_files(directory, &[("models.dbl", LOCAL), ("sources.dbl", source)])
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

/// The source files of one pair in both file orders, then both declarations in a single file.
fn layouts(first: &str, second: &str) -> [Vec<(&'static str, String)>; 3] {
    let one = ("first.dbl", first.to_string());
    let two = ("second.dbl", second.to_string());
    [
        vec![one.clone(), two.clone()],
        vec![two, one],
        vec![("both.dbl", format!("{first}{second}"))],
    ]
}

#[test]
fn duplicate_source_name_is_refused_at_the_later_declaration() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let declared =
        |lead: &str, name: &str, options: &str| format!("{lead}source :{name}, {options}\n");
    let compiled_unit = |sources: &[(&str, String)]| {
        let mut files: Vec<_> = sources
            .iter()
            .map(|(file, text)| (*file, text.as_str()))
            .collect();
        files.push(("models.dbl", LOCAL));
        compiled_files(directory.path(), &files)
    };
    let graphql = "adapter: :graphql, auth: :none";
    // With equal options only the name can conflict. Different options must not separate equal names.
    let pairs = [graphql, "adapter: :rest, auth: :bearer"].map(|options| {
        let first = declared("\n", "catalog", graphql);
        ["catalogs", "catalog"].map(|name| layouts(&first, &declared("\n\n\n", name, options)))
    });
    let mut failures = Vec::new();

    for [distinct, _] in &pairs {
        for sources in distinct {
            match compiled_unit(sources) {
                Ok(descriptor) if local_note(&descriptor) => {}
                outcome => failures.push(format!("control {sources:?}: {outcome:?}")),
            }
        }
    }
    // A refused pair of distinct names earns no credit for any refusal.
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));

    for [_, duplicate] in &pairs {
        for sources in duplicate {
            let (file, text) = sources.last().expect("a source file");
            assert!(text.is_ascii(), "byte offsets are columns only for ASCII");
            let (index, start) = text
                .lines()
                .enumerate()
                .filter_map(|(index, line)| line.find(":catalog").map(|at| (index, at + 1)))
                .last()
                .expect("the later source name");
            let columns = start..start + ":catalog".len();

            match compiled_unit(sources) {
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
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

#[test]
fn source_name_out_of_place_or_followed_by_a_second_symbol_is_refused_at_that_symbol() {
    let directory = tempfile::tempdir().expect("temporary directory");

    for control in [
        "\nsource :catalog, adapter: :rest, auth: :bearer\n",
        // The options start left of the name, so only the line puts the name first.
        "\nsource :catalog,\n  adapter: :rest, auth: :bearer\n",
    ] {
        match compiled(directory.path(), control) {
            Ok(descriptor) if local_note(&descriptor) => {}
            // A refused valid declaration earns no credit for any refusal.
            outcome => panic!("control `{}`: {outcome:?}", control.trim()),
        }
    }

    let mut failures = Vec::new();
    for (declaration, offending) in [
        ("source adapter: :rest, :catalog, auth: :bearer", ":catalog"),
        ("source adapter: :rest, auth: :bearer, :catalog", ":catalog"),
        (
            "source :catalog, :extra, adapter: :rest, auth: :bearer",
            ":extra",
        ),
        // The name stands left of the option, so only the line puts it after.
        (
            "source adapter: :rest,\n  :catalog, auth: :bearer",
            ":catalog",
        ),
    ] {
        assert!(
            declaration.is_ascii(),
            "byte offsets are columns only for ASCII"
        );
        let (index, start) = declaration
            .lines()
            .enumerate()
            .find_map(|(index, line)| line.find(offending).map(|at| (index, at + 1)))
            .expect("the offending symbol");
        let columns = start..start + offending.len();

        // The declaration starts on line 2, so a diagnostic at the start of a file never matches.
        match compiled(directory.path(), &format!("\n{declaration}\n")) {
            Ok(descriptor) => failures.push(format!("`{declaration}`: accepted: {descriptor}")),
            Err(errors) => {
                let located = errors.iter().any(|found| {
                    Path::new(&found.file).ends_with("sources.dbl")
                        && found.error.line == index + 2
                        && columns.contains(&found.error.column)
                });
                if !located {
                    failures.push(format!(
                        "`{declaration}`: not at `{offending}`, columns {columns:?}: {errors:?}"
                    ));
                }
            }
        }
    }
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));
}

#[test]
fn unknown_adapter_and_a_syntax_error_in_another_file_are_both_reported() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let [valid, unknown] = [":rest", ":grpc"]
        .map(|adapter| format!("\nsource :catalog, adapter: {adapter}, auth: :none\n{LOCAL}"));
    let [valid, unknown] = [("unit.dbl", valid.as_str()), ("unit.dbl", unknown.as_str())];
    let extra = ("extra.dbl", "\n\n\nbogus :catalog\n");
    let refused = |files: &[(&str, &str)]| {
        compiled_files(directory.path(), files).expect_err(&format!("accepted: {files:?}"))
    };
    let all_at = |errors: &[FileError], file: &str, line: usize, start: usize, length: usize| {
        let inside = |found: &FileError| {
            Path::new(&found.file).ends_with(file)
                && found.error.line == line
                && (start..start + length).contains(&found.error.column)
        };
        let exact = !errors.is_empty() && errors.iter().all(inside);
        assert!(exact, "{errors:?}");
    };

    let control = compiled_files(directory.path(), &[valid]).expect("the valid control");
    assert!(local_note(&control), "{control}");
    let adapter = refused(&[unknown]);
    let value = "source :catalog, adapter: ".len() + 1;
    all_at(&adapter, "unit.dbl", 2, value, ":grpc".len());

    for [with_valid, with_unknown] in [
        [[valid, extra], [unknown, extra]],
        [[extra, valid], [extra, unknown]],
    ] {
        let syntax = refused(&with_valid);
        all_at(&syntax, "extra.dbl", 4, 1, "bogus".len());
        let both = refused(&with_unknown);
        let place = |one: &FileError| (one.file.clone(), one.error.line, one.error.column);
        let places: Vec<_> = both.iter().map(place).collect();
        let mut alone = adapter.iter().chain(&syntax).map(place);
        assert!(
            alone.all(|one| places.contains(&one)),
            "{with_unknown:?}: {both:?}"
        );
    }
}
