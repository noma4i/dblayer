use crate::parse_models;

#[test]
fn json_parsing_is_declared_only_for_raw_fields_with_canonical_defaults() {
    for body in [
        "attribute :value, :json, parse: :json, null: true",
        "attribute :meta, Meta do\nattribute :value, :json, parse: :json, default: {enabled: true}\nend",
        "attribute :items, [Item] do\nattribute :value, :json, parse: :json, null: true, default: nil\nend",
        "ephemeral do\nattribute :value, :json, parse: :json, default: {enabled: true}\nend",
    ] {
        let source = format!("model Sample do\n{body}\nend\n");
        let models = parse_models(&source).unwrap();
        assert!(serde_json::to_string(&models).unwrap().contains("\"parse_json\":true"), "{source}");
    }
    for body in [
        "attribute :value, :string, parse: :json",
        "attribute :value, :json, parse: :text",
        "attribute :value, :json, parse: true",
        "attribute :value, :json, parse: \"json\"",
        "attribute :value, :json, parse: :json, default: \"{}\"",
        "attribute :meta, Meta do\nattribute :value, :json, parse: :json, default: []\nend",
        "ephemeral do\nattribute :value, :json, parse: :json, default: \"{}\"\nend",
        "attribute :value, :json, parse: :json, default: 12",
    ] {
        let source = format!("model Sample do\n{body}\nend\n");
        let errors = parse_models(&source).unwrap_err();
        assert!(errors.iter().any(|error| error.message.contains("parse")), "{source}: {errors:?}");
    }
}

#[test]
fn invalid_element_drop_is_declared_only_for_server_object_lists() {
    let list = "attribute :items, [Item], on_invalid: :drop do\nattribute :label, :string\nend";
    for body in [
        list.to_string(),
        format!("attribute :meta, Meta do\n{list}\nend"),
        format!("attribute :rows, [Row] do\n{list}\nend"),
        "attribute :seed, [Item] do\nattribute :label, :string\nend\nattribute :entry, Entry do\non Note do\nattribute :items, [Item], on_invalid: :drop\nend\nend".to_string(),
    ] {
        for header in ["model Sample", "model Sample, storage: :memory, expires_in: 1.minute"] {
            let source = format!("{header} do\n{body}\nend\n");
            let models = parse_models(&source).unwrap();
            assert!(serde_json::to_string(&models).unwrap().contains("\"drop_invalid\":true"), "{source}");
        }
    }
    let ordinary = parse_models("model Sample do\nattribute :items, [Item] do\nattribute :label, :string\nend\nend\n").unwrap();
    assert!(!serde_json::to_string(&ordinary).unwrap().contains("drop_invalid"));

    let block = "do\nattribute :label, :string\nend";
    let union = "do\non Note do\nattribute :body, :string\nend\nend";
    for body in [
        format!("attribute :items, [Item], on_invalid: :keep {block}"),
        format!("attribute :items, [Item], on_invalid: true {block}"),
        format!("attribute :items, [Item], on_invalid: \"drop\" {block}"),
        format!("attribute :items, [Item], on_invalid: nil {block}"),
        format!("attribute :item, Item, on_invalid: :drop {block}"),
        "attribute :value, :string, on_invalid: :drop".to_string(),
        "attribute :values, [:string], on_invalid: :drop".to_string(),
        "attribute :value, :json, on_invalid: :drop".to_string(),
        format!("attribute :items, [Entry], on_invalid: :drop {union}"),
        format!("attribute :entries, [Entry] {union}\nattribute :more, [Entry], on_invalid: :drop"),
        format!("ephemeral do\nattribute :items, [Item], null: true, on_invalid: :drop {block}\nend"),
        format!("ephemeral do\nattribute :meta, Meta, null: true do\n{list}\nend\nend"),
        format!("attribute :items, [Item], local: true, on_invalid: :drop {block}"),
        format!("attribute :meta, Meta, local: true do\n{list}\nend"),
    ] {
        let source = format!("model Sample do\n{body}\nend\n");
        let errors = parse_models(&source).unwrap_err();
        assert!(errors.iter().any(|error| error.message.contains("on_invalid") && error.line > 1), "{source}: {errors:?}");
    }
    for source in [
        format!("model Sample, storage: :local do\n{list}\nend\n"),
        format!("model Sample, storage: :local do\nattribute :meta, Meta do\n{list}\nend\nend\n"),
        "model Sample do\n  attribute :name, :string\n  scope :all do\n    query \"SampleFeed\"\n    paginate size: 20, direction: :forward\n    edge do\n      attribute :items, [Item], null: true, on_invalid: :drop do\n        attribute :label, :string\n      end\n    end\n  end\nend\n".to_string(),
        format!("model Sample do\n  attribute :name, :string\n  scope :all do\n    query \"SampleFeed\"\n    paginate size: 20, direction: :forward\n    edge do\n      attribute :meta, Meta, null: true do\n{list}\n      end\n    end\n  end\nend\n"),
    ] {
        let errors = parse_models(&source).unwrap_err();
        assert!(errors.iter().any(|error| error.message.contains("on_invalid") && error.line > 1), "{source}: {errors:?}");
    }
}

#[test]
fn edge_fields_reject_json_parsing_with_an_explicit_error() {
    let source = "model Sample do\n  attribute :name, :string\n  scope :all do\n    query \"SampleFeed\"\n    paginate size: 20, direction: :forward\n    edge do\n      attribute :data, :json, parse: :json, null: true\n    end\n  end\nend\n";
    let errors = parse_models(source).unwrap_err();
    assert!(errors.iter().any(|error| error.message == "edge `data` cannot set `parse`"), "{errors:?}");
}
