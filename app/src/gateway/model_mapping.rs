//! Request-side model mapping and its Admin API. Each protocol rewrites the request model once,
//! before model resolution, through these helpers; the mappings themselves live in
//! [`StateStore`](crate::gateway::state::StateStore) (`state/model_mappings.rs`).

use axum::body::Body;
use axum::http::{HeaderMap, Method};
use axum::response::Response;
use serde_json::{Value, json};

use crate::gateway::api_auth::ApiGrant;
use crate::gateway::error::GatewayFault;
use crate::gateway::http::{GatewayApp, json_response, only_keys, read_json_object};
use crate::gateway::state::{MappedModel, ModelMapping, map_model};
use crate::openai::models::{ModelSpec, listed_model, resolve_native_model_alias};
use crate::openai::thinking::split_think_suffix;
use crate::wire::proxy::percent_decode;

const ADMIN_MAPPINGS_PATH: &str = "/admin/api/model-mappings";

/// What a mapped request body keeps of the target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MappedTarget {
    /// Chat routes: the target with its `@think=` suffix, or the request's suffix instead.
    WithThinking,
    /// Media routes, which take no thinking control: the target without any suffix.
    Base,
}

impl MappedTarget {
    fn model(self, mapped: MappedModel) -> String {
        match self {
            Self::WithThinking => mapped.model,
            Self::Base => mapped.target_base,
        }
    }
}

/// `body` with a string `model` replaced by `model`.
fn with_model(body: &Value, model: String) -> Value {
    let mut out = body.clone();
    if let Some(obj) = out.as_object_mut() {
        obj.insert("model".into(), Value::String(model));
    }
    out
}

/// The native catalog entry a mapping target resolves to.
fn target_spec(target: &str) -> Option<&'static ModelSpec> {
    let (base, _) = split_think_suffix(target).ok()?;
    resolve_native_model_alias(base).and_then(|alias| listed_model(alias.spec.id))
}

fn mapping_json(mapping: &ModelMapping) -> Value {
    json!({ "alias": mapping.alias, "target": mapping.target })
}

impl GatewayApp {
    /// The mapping for the request model `raw`, or `None` when `raw` is not an alias.
    pub(crate) fn mapped_model(&self, raw: &str) -> Result<Option<MappedModel>, GatewayFault> {
        Ok(map_model(self.store.lock()?.model_mappings(), raw))
    }

    /// When the body's `model` is an alias, returns the body rewritten to the target and the
    /// name responses echo.
    pub(crate) fn map_body_model(
        &self,
        body: &Value,
        keep: MappedTarget,
    ) -> Result<Option<(Value, String)>, GatewayFault> {
        let Some(raw) = body.get("model").and_then(Value::as_str) else {
            return Ok(None);
        };
        Ok(self.mapped_model(raw)?.map(|mapped| {
            let echo = mapped.echo.clone();
            (with_model(body, keep.model(mapped)), echo)
        }))
    }

    /// A media request body with an aliased `model` rewritten to the target without its
    /// suffix, and the alias to echo.
    pub(crate) fn map_media_body(
        &self,
        body: Value,
    ) -> Result<(Value, Option<String>), GatewayFault> {
        Ok(match self.map_body_model(&body, MappedTarget::Base)? {
            Some((mapped, echo)) => (mapped, Some(echo)),
            None => (body, None),
        })
    }

    /// MCP tool arguments with an aliased `model` rewritten; media tools drop the suffix.
    pub(crate) fn map_tool_args(&self, tool: &str, args: Value) -> Result<Value, GatewayFault> {
        let keep = if tool.starts_with("gemini_generate_") {
            MappedTarget::Base
        } else {
            MappedTarget::WithThinking
        };
        Ok(self
            .map_body_model(&args, keep)?
            .map_or(args, |(mapped, _)| mapped))
    }

    /// Aliases whose target `grant` may use, in mapping order, with the target's catalog entry.
    pub(crate) fn visible_aliases(
        &self,
        grant: &ApiGrant,
    ) -> Result<Vec<(String, &'static ModelSpec)>, GatewayFault> {
        let store = self.store.lock()?;
        Ok(store
            .model_mappings()
            .iter()
            .filter(|m| grant.allows_model(&m.target))
            .filter_map(|m| target_spec(&m.target).map(|spec| (m.alias.clone(), spec)))
            .collect())
    }

    /// Serves `GET /admin/api/model-mappings` and `PUT` / `DELETE
    /// /admin/api/model-mappings/{alias}` (percent-encoded alias). Other paths give `None`.
    /// The caller has already applied the admin session, CSRF and Origin checks.
    pub(crate) async fn handle_model_mapping_admin(
        &self,
        method: &Method,
        path: &str,
        headers: &HeaderMap,
        body: &mut Option<Body>,
    ) -> Result<Option<Response>, GatewayFault> {
        if path == ADMIN_MAPPINGS_PATH && method == Method::GET {
            let store = self.store.lock()?;
            let list: Vec<Value> = store.model_mappings().iter().map(mapping_json).collect();
            return Ok(Some(json_response(200, &json!({ "mappings": list }), &[])));
        }
        let Some(encoded) = path
            .strip_prefix(ADMIN_MAPPINGS_PATH)
            .and_then(|rest| rest.strip_prefix('/'))
            .filter(|rest| !rest.is_empty() && !rest.contains('/'))
        else {
            return Ok(None);
        };
        let alias = percent_decode(encoded);
        if method == Method::PUT {
            let parsed = read_json_object(headers, body, 4096, false).await?;
            only_keys(&parsed, &["target"])?;
            let target = parsed
                .get("target")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    GatewayFault::bad_request("INVALID_MODEL_TARGET").with_param("target")
                })?;
            let saved = self.store.lock()?.put_model_mapping(&alias, target)?;
            return Ok(Some(json_response(200, &mapping_json(&saved), &[])));
        }
        if method == Method::DELETE {
            self.store.lock()?.delete_model_mapping(&alias)?;
            return Ok(Some(json_response(200, &json!({ "ok": true }), &[])));
        }
        Ok(None)
    }
}
