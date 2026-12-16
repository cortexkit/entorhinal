use super::{invalid, AbilityRefusal, Reason, COMMAND_KEYS, ROOT_KEYS};
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value};
use std::fmt;

pub(super) fn parse(bytes: &[u8]) -> Result<Value, AbilityRefusal> {
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    let mut duplicate = None;
    let parsed = Node {
        shape: Shape::Root,
        field: &mut String::new(),
        duplicate: &mut duplicate,
    }
    .deserialize(&mut deserializer)
    .and_then(|value| deserializer.end().map(|()| value));
    parsed.map_err(|_| match duplicate {
        Some(parent) => invalid(parent, Reason::DuplicateMember),
        None => invalid("", Reason::ManifestNotJson),
    })
}

#[derive(Clone, Copy)]
enum Shape {
    Root,
    Operations,
    Operation,
    Reach,
    Apps,
    App,
    MacApp,
    WindowsApp,
    LinuxApp,
    Commands,
    Command,
    Schema,
    Schemas,
    List,
    Opaque,
}

impl Shape {
    // Track grammar positions for redaction only. The parser still visits all
    // descendants, even when their keys cannot appear in a diagnostic.
    fn member(self, key: &str) -> Option<(&'static str, Self)> {
        use Shape::*;
        let leaf = |keys: &[&'static str]| {
            keys.iter()
                .copied()
                .find(|known| *known == key)
                .map(|known| (known, Opaque))
        };
        match (self, key) {
            (Root, "operations") => Some(("operations", Operations)),
            (Root, "reach") => Some(("reach", Reach)),
            (Root, "platforms") => Some(("platforms", List)),
            (Root, _) => leaf(ROOT_KEYS),
            (Operation, "input") => Some(("input", Schema)),
            (Operation, "output") => Some(("output", Schema)),
            (Operation, _) => leaf(&["name", "title", "summary", "acts"]),
            (Reach, "app_commands") => Some(("app_commands", Commands)),
            (Reach, "apps") => Some(("apps", Apps)),
            (Reach, "sites") => Some(("sites", List)),
            (Reach, "stores") => Some(("stores", List)),
            (App, "macos") => Some(("macos", MacApp)),
            (App, "windows") => Some(("windows", WindowsApp)),
            (App, "linux") => Some(("linux", LinuxApp)),
            (App, _) => leaf(&["title"]),
            (MacApp, _) => leaf(&["bundle_id", "team_id"]),
            (WindowsApp, _) => leaf(&["publisher", "exe"]),
            (LinuxApp, _) => leaf(&["desktop_id"]),
            (Command, _) => leaf(COMMAND_KEYS),
            (Schema, "items") => Some(("items", Schema)),
            (Schema, "anyOf") => Some(("anyOf", Schemas)),
            (Schema, "required") => Some(("required", List)),
            (Schema, "enum") => Some(("enum", List)),
            (Schema, _) => leaf(&[
                "type",
                "title",
                "description",
                "properties",
                "additionalProperties",
                "default",
                "minItems",
                "maxItems",
                "uniqueItems",
                "minLength",
                "maxLength",
                "format",
                "x-maxUtf8Bytes",
                "x-maxSerializedBytes",
                "minimum",
                "maximum",
            ]),
            _ => None,
        }
    }

    fn item(self) -> Option<Self> {
        match self {
            Self::Operations => Some(Self::Operation),
            Self::Apps => Some(Self::App),
            Self::Commands => Some(Self::Command),
            Self::Schemas => Some(Self::Schema),
            Self::List => Some(Self::Opaque),
            _ => None,
        }
    }
}

struct Node<'a> {
    shape: Shape,
    field: &'a mut String,
    duplicate: &'a mut Option<String>,
}

impl<'de> DeserializeSeed<'de> for Node<'_> {
    type Value = Value;

    fn deserialize<D: de::Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Node<'_> {
    type Value = Value;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("JSON without duplicate keys")
    }

    fn visit_unit<E: de::Error>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_bool<E: de::Error>(self, value: bool) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_i64<E: de::Error>(self, value: i64) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_u64<E: de::Error>(self, value: u64) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_f64<E: de::Error>(self, value: f64) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_str<E: de::Error>(self, value: &str) -> Result<Value, E> {
        Ok(value.into())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut values = Vec::new();
        let len = self.field.len();
        let item = self.shape.item();
        loop {
            if item.is_some() {
                use std::fmt::Write;
                write!(self.field, "/{}", values.len()).expect("writing to String");
            }
            let result = seq.next_element_seed(Node {
                shape: item.unwrap_or(Shape::Opaque),
                field: self.field,
                duplicate: self.duplicate,
            })?;
            self.field.truncate(len);
            let Some(value) = result else { break };
            values.push(value);
        }
        Ok(Value::Array(values))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Value, A::Error> {
        let mut object = Map::new();
        let len = self.field.len();
        while let Some(key) = access.next_key::<String>()? {
            if object.contains_key(&key) {
                *self.duplicate = Some(self.field.clone());
                return Err(de::Error::custom("duplicate member"));
            }
            let shape = if let Some((segment, shape)) = self.shape.member(&key) {
                self.field.push('/');
                self.field.push_str(segment);
                shape
            } else {
                Shape::Opaque
            };
            let value = access.next_value_seed(Node {
                shape,
                field: self.field,
                duplicate: self.duplicate,
            })?;
            self.field.truncate(len);
            object.insert(key, value);
        }
        Ok(Value::Object(object))
    }
}
