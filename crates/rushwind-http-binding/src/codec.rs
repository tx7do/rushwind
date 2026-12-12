//! The protojson response codec — the reference's `EmitUnpopulated: true`
//! response encoding.
//!
//! Response serialization runs through the caller's descriptor pool's
//! dynamic message: the static message converts into a dynamic message,
//! which serializes with `skip_default_fields(false)` — the exact pairing
//! of the reference's `EmitUnpopulated` (unset scalars emit defaults,
//! unset singular message fields emit null, unset repeated/map emit [] /
//! {}, 64-bit integers emit as strings, enums emit value names — all per
//! protojson).
//!
//! Marshal failures surface as plain internal errors through the
//! envelope; messages the pool does not know are refused the same way.
//!
//! When the caller threads a [`RedactPlan`], the `(redact.v1)` static
//! redaction applies to the dynamic message after the transcode and
//! before the serialization — the reference's redacted server wrappers
//! running `redact.Apply(res)` between the handler and the encoder.
//! Operations carrying `(redact.method_skip)` serialize untouched.

use prost::Message;
use prost_reflect::{DescriptorPool, DynamicMessage, SerializeOptions};

use crate::envelope::{internal_error, StatusError};
use rushwind_redact::RedactPlan;

/// Serializes a response message with EmitUnpopulated semantics. `pool`
/// must know `fq_name` — the caller's route table guarantees it for every
/// mounted route's output type. `redact` threads the deployment's plan
/// plus the matched operation id (`/pkg.Svc/Method`, as in the route
/// table); `None` disables static redaction for the call.
pub fn serialize_response<T>(
    pool: &DescriptorPool,
    fq_name: &str,
    msg: &T,
    redact: Option<(&RedactPlan, &str)>,
) -> Result<Vec<u8>, StatusError>
where
    T: Message,
{
    let desc = pool.get_message_by_name(fq_name).ok_or_else(|| {
        internal_error(format!(
            "message {fq_name} not present in the descriptor pool"
        ))
    })?;
    let mut dyn_msg = DynamicMessage::new(desc);
    dyn_msg
        .transcode_from(msg)
        .map_err(|e| internal_error(format!("marshal {}", e)))?;
    if let Some((plan, operation)) = redact {
        if !plan.operation_skipped(operation) {
            plan.apply_message(fq_name, &mut dyn_msg);
        }
    }
    let mut out = serde_json::Serializer::new(Vec::new());
    let opts = SerializeOptions::new().skip_default_fields(false);
    dyn_msg
        .serialize_with_options(&mut out, &opts)
        .map_err(|e| internal_error(format!("marshal {}", e)))?;
    Ok(out.into_inner())
}

#[cfg(test)]
mod tests {
    use prost_reflect::prost_types::field_descriptor_proto::{Label, Type};
    use prost_reflect::prost_types::{
        DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    };
    use prost_reflect::{DescriptorPool, Value};
    use rushwind_redact::RedactPlan;

    use super::*;

    const OUT_FQ: &str = "codec.test.v1.Out";

    /// One message: a string, an int32 and an int64 (which protojson emits
    /// as a string), plus an unset nested message.
    fn test_pool() -> &'static DescriptorPool {
        let field = |name: &str, number: i32, ty: Type| FieldDescriptorProto {
            name: Some(name.to_string()),
            number: Some(number),
            label: Some(Label::Optional as i32),
            r#type: Some(ty as i32),
            type_name: (ty == Type::Message).then(|| ".codec.test.v1.Inner".to_string()),
            ..Default::default()
        };
        let inner = DescriptorProto {
            name: Some("Inner".to_string()),
            ..Default::default()
        };
        let msg = DescriptorProto {
            name: Some("Out".to_string()),
            field: vec![
                field("name", 1, Type::String),
                field("count", 2, Type::Int32),
                field("big", 3, Type::Int64),
                field("inner", 4, Type::Message),
            ],
            ..Default::default()
        };
        let file = FileDescriptorProto {
            name: Some("codec_test.proto".to_string()),
            package: Some("codec.test.v1".to_string()),
            syntax: Some("proto3".to_string()),
            message_type: vec![msg, inner],
            ..Default::default()
        };
        Box::leak(Box::new(
            DescriptorPool::from_file_descriptor_set(FileDescriptorSet { file: vec![file] })
                .unwrap(),
        ))
    }

    fn out(name: &str, count: i32, big: i64) -> DynamicMessage {
        let desc = test_pool().get_message_by_name(OUT_FQ).unwrap();
        let mut msg = DynamicMessage::new(desc);
        msg.set_field_by_name("name", Value::String(name.to_string()));
        msg.set_field_by_name("count", Value::I32(count));
        msg.set_field_by_name("big", Value::I64(big));
        msg
    }

    fn json(msg: &DynamicMessage) -> serde_json::Value {
        serde_json::from_slice(&serialize_response(test_pool(), OUT_FQ, msg, None).unwrap())
            .expect("valid json")
    }

    #[test]
    fn set_fields_serialize_with_their_json_types() {
        let value = json(&out("bolt", 7, 12));
        assert_eq!(value["name"], "bolt");
        assert_eq!(value["count"], 7);
        // protojson renders 64-bit integers as strings.
        assert_eq!(value["big"], "12");
    }

    /// `EmitUnpopulated`: unset scalars emit their defaults and an unset
    /// singular message emits `null`.
    #[test]
    fn unset_fields_are_emitted() {
        let desc = test_pool().get_message_by_name(OUT_FQ).unwrap();
        let empty = DynamicMessage::new(desc);
        let value = json(&empty);
        assert_eq!(value["name"], "");
        assert_eq!(value["count"], 0);
        assert!(value["inner"].is_null(), "{value}");
    }

    #[test]
    fn an_unknown_message_is_an_internal_error_naming_it() {
        let msg = out("x", 1, 1);
        let err = serialize_response(test_pool(), "codec.test.v1.Nope", &msg, None).unwrap_err();
        assert_eq!(err.status, 500);
        assert!(err.reason.is_empty());
        assert!(
            err.message.contains("codec.test.v1.Nope"),
            "{}",
            err.message
        );
    }

    /// An empty plan leaves the payload untouched.
    #[test]
    fn an_empty_plan_changes_nothing() {
        let plan = RedactPlan::build(test_pool()).unwrap();
        let msg = out("bolt", 7, 12);
        let with_plan = serialize_response(test_pool(), OUT_FQ, &msg, Some((&plan, "/svc/M")))
            .expect("serialize");
        let without = serialize_response(test_pool(), OUT_FQ, &msg, None).expect("serialize");
        assert_eq!(with_plan, without);
    }
}
