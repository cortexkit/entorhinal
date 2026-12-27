use std::sync::atomic::{AtomicU8, Ordering};

use serde_json::{json, Value};
use subc_client_rs::config::{
    ApplyKind, ConfigReviewRefusal, ConfigReviewReply, ConfigReviewRequest, FieldChange, Layer,
    LayerValue, RecordedValue, Schema, ValidationContext,
};

pub(super) const VALUES: [&str; 3] = ["ask_with_check", "ask_allow_always", "no_question"];
pub(super) const DEFAULT_VALUE: &str = VALUES[1];
const POINTER: &str = "/agent_requests";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub(super) enum Mode {
    AskWithCheck,
    AskAllowAlways,
    NoQuestion,
}

pub(super) struct Setting(AtomicU8);

impl Default for Setting {
    fn default() -> Self {
        Self(AtomicU8::new(Mode::AskAllowAlways as u8))
    }
}

impl Setting {
    pub fn get(&self) -> Mode {
        match self.0.load(Ordering::Relaxed) {
            1 => Mode::AskAllowAlways,
            2 => Mode::NoQuestion,
            _ => Mode::AskWithCheck,
        }
    }

    pub fn apply(&self, effective: &Value) {
        let mode = match effective.pointer(POINTER) {
            None => Mode::AskAllowAlways,
            Some(value) => match value.as_str() {
                Some(value) if value == VALUES[1] => Mode::AskAllowAlways,
                Some(value) if value == VALUES[2] => Mode::NoQuestion,
                // Any unreadable or unrecognized explicit value fails closed to the tightest mode.
                _ => Mode::AskWithCheck,
            },
        };
        self.0.store(mode as u8, Ordering::Relaxed);
    }
}

pub(super) fn review(request: ConfigReviewRequest) -> ConfigReviewReply {
    fn field_change(request: ConfigReviewRequest) -> Option<Option<FieldChange>> {
        let schema = Schema::new(super::entorhinal_settings_schema()).ok()?;
        let layers = request
            .layers
            .iter()
            .filter_map(|layer| layer.bytes.as_ref().map(|bytes| (layer, bytes)))
            .map(|(layer, bytes)| {
                Some(LayerValue::new(
                    layer.layer.known_layer()?,
                    serde_json::from_slice(bytes).ok()?,
                ))
            })
            .collect::<Option<Vec<_>>>()?;
        let tuple = schema
            .review_tuple(&layers, &ValidationContext::new("entorhinal", None))
            .ok()?;
        let default = json!(DEFAULT_VALUE);
        let old = request
            .base
            .as_ref()
            .and_then(|view| view.effective.pointer(POINTER))
            .unwrap_or(&default);
        let old_source = request
            .base
            .as_ref()
            .and_then(|view| view.sources.get(POINTER))
            .copied()
            .unwrap_or(Layer::Default);
        let new = tuple.effective.pointer(POINTER)?;
        let new_source = *tuple.sources.get(POINTER)?;
        if old == new && old_source == new_source {
            return Some(None);
        }
        let mut field = FieldChange::new(
            "entorhinal",
            POINTER,
            RecordedValue::new(old.clone()),
            RecordedValue::new(new.clone()),
            ApplyKind::Live,
        );
        field.old_source = old_source;
        field.new_source = new_source;
        Some(Some(field))
    }

    match field_change(request) {
        Some(field) => ConfigReviewReply::new(field.into_iter().collect(), vec![]),
        None => ConfigReviewReply::new(
            vec![],
            vec![ConfigReviewRefusal::new(
                "value_invalid",
                vec![POINTER.into()],
                vec!["Invalid Fonso requests setting".into()],
            )],
        ),
    }
}

#[cfg(test)]
pub(super) async fn apply_for_test(handler: &super::ProjectsHandler, effective: Value) {
    use subc_client_rs::{config::ConfigView, ModuleHandler};

    ModuleHandler::config_apply(
        handler,
        ConfigView::new(
            1,
            effective,
            Default::default(),
            vec![],
            "active".to_owned().into(),
        ),
    )
    .await
    .unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;
    use subc_client_rs::config::{ConfigLayer, ConfigLayerSnapshot};

    #[test]
    fn agent_requests_review_returns_a_live_change_from_supplied_bytes() {
        let request = |bytes: &[u8]| {
            ConfigReviewRequest::new(
                0,
                vec![ConfigLayerSnapshot::file(
                    "entorhinal",
                    ConfigLayer::User,
                    "entorhinal.jsonc",
                    Some(bytes.to_vec()),
                )],
                None,
            )
        };
        let reply = review(request(br#"{"agent_requests":"no_question"}"#));
        assert!(reply.refusals.is_empty(), "{:?}", reply.refusals);
        let field = &reply.fields[0];
        assert_eq!(field.path, "/agent_requests");
        assert_eq!(field.old, RecordedValue::new(json!("ask_allow_always")));
        assert_eq!(field.new, RecordedValue::new(json!("no_question")));
        assert_eq!(field.old_source, Layer::Default);
        assert_eq!(field.new_source, Layer::User);
        assert_eq!(field.apply, ApplyKind::Live);
        let refused = review(request(br#"{"agent_requests":"unknown"}"#));
        assert!(refused.fields.is_empty());
        assert_eq!(refused.refusals[0].paths, ["/agent_requests"]);
    }

    #[test]
    fn declared_settings_defaults_match_balanced_safety_level() {
        let schema = crate::entorhinal_settings_schema();
        let properties = schema["properties"]
            .as_object()
            .expect("settings schema declares properties");
        let mut checked = 0usize;
        for (name, property) in properties {
            if let Some(safety) = property.get("x-ck-safety") {
                assert_eq!(
                    property.get("default"),
                    safety.pointer("/balanced/value"),
                    "setting {name} built-in default must equal its balanced x-ck-safety value",
                );
                checked += 1;
            }
        }
        assert!(checked > 0, "expected at least one x-ck-safety setting");

        // Fresh runtime state before config_apply and with an empty effective object
        // must also match the declared balanced default.
        let setting = Setting::default();
        assert_eq!(setting.get(), Mode::AskAllowAlways);
        setting.apply(&json!({}));
        assert_eq!(setting.get(), Mode::AskAllowAlways);
    }
}
