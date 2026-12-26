use serde::de::{value::MapAccessDeserializer, MapAccess, Visitor};
use serde::Deserializer;

use super::*;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OperationSpec {
    pub name: String,
    pub returns: FieldSpec,
    /// The rows of the answer that land before the call answers (`upsert Model, from:` of a standalone operation).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lands: Vec<ActionLanding>,
    /// The `Model.scope` windows that turn stale after a successful answer (`refetch :scope, model: Model` of a standalone operation).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub refetch: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Specs {
    pub models: Vec<ModelSpec>,
    #[serde(default)]
    pub operations: Vec<OperationSpec>,
}

impl Specs {
    /// Reads the text once into typed facts: a parsed JSON map would drop a repeated member before the schema refuses it.
    pub fn parse(text: &str) -> Result<Self, serde_json::Error> {
        let mut reader = serde_json::Deserializer::from_str(text);
        let specs = reader.deserialize_map(SpecsObject)?;
        reader.end()?;
        Ok(specs)
    }
}

/// A derived struct also reads a positional array. The envelope is an object only.
struct SpecsObject;

impl<'de> Visitor<'de> for SpecsObject {
    type Value = Specs;

    fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        formatter.write_str("an object with models and operations")
    }

    fn visit_map<A: MapAccess<'de>>(self, members: A) -> Result<Specs, A::Error> {
        Specs::deserialize(MapAccessDeserializer::new(members))
    }
}
