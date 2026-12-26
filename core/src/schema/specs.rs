use std::marker::PhantomData;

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
    #[serde(deserialize_with = "object_models")]
    pub models: Vec<ModelSpec>,
    #[serde(default)]
    pub operations: Vec<OperationSpec>,
}

impl Specs {
    /// Reads the text once into typed facts: a parsed JSON map would drop a repeated member before the schema refuses it.
    pub fn parse(text: &str) -> Result<Self, serde_json::Error> {
        let mut reader = serde_json::Deserializer::from_str(text);
        let specs = reader.deserialize_map(SpecsObject::new("an object with models and operations"))?;
        reader.end()?;
        Ok(specs)
    }
}

/// A derived struct also reads a positional array. The envelope and each model are objects only.
struct SpecsObject<T> {
    expected: &'static str,
    value: PhantomData<T>,
}

impl<T> SpecsObject<T> {
    fn new(expected: &'static str) -> Self {
        Self { expected, value: PhantomData }
    }
}

impl<'de, T: Deserialize<'de>> Visitor<'de> for SpecsObject<T> {
    type Value = T;

    fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        formatter.write_str(self.expected)
    }

    fn visit_map<A: MapAccess<'de>>(self, members: A) -> Result<T, A::Error> {
        T::deserialize(MapAccessDeserializer::new(members))
    }
}

struct ObjectModel(ModelSpec);

impl<'de> Deserialize<'de> for ObjectModel {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(SpecsObject::new("a model object")).map(Self)
    }
}

fn object_models<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<ModelSpec>, D::Error> {
    let models = Vec::<ObjectModel>::deserialize(deserializer)?;
    Ok(models.into_iter().map(|model| model.0).collect())
}
