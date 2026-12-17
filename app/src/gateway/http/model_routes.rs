//! Model catalog routes: `OpenAI` `GET /v1/models` and `GET /v1/models/{id}`, and the
//! Anthropic-format `GET /claude/v1/models` list and `GET /claude/v1/models/{id}` lookup.

use std::net::IpAddr;

use axum::http::{HeaderMap, Method};
use axum::response::Response;
use serde_json::{Value, json};

use super::{GatewayApp, json_response};
use crate::gateway::anthropic_codec::extract_anthropic_api_key;
use crate::gateway::api_auth::ApiGrant;
use crate::gateway::error::GatewayFault;
use crate::gateway::telemetry::format_unix_secs_iso;
use crate::openai::models::{
    MODEL_CREATED_UNIX, ModelSpec, listed_model, models_list_json, openai_model_json,
};

const MODELS_PATH: &str = "/v1/models";

/// A request on the model catalog: the whole list, or one model by its listed ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ModelRoute<'a> {
    List,
    Lookup(&'a str),
}

/// Classifies `/v1/models` and `/v1/models/{id}`; any other path is `None`.
pub(super) fn model_route(path: &str) -> Option<ModelRoute<'_>> {
    if path == MODELS_PATH {
        return Some(ModelRoute::List);
    }
    path.strip_prefix(MODELS_PATH)
        .and_then(|rest| rest.strip_prefix('/'))
        .map(ModelRoute::Lookup)
}

/// The listed model `id` when `grant` may use it; hidden models look unknown.
fn visible_model(grant: &ApiGrant, id: &str) -> Option<&'static ModelSpec> {
    listed_model(id).filter(|spec| grant.allows_model(spec.id))
}

/// Serves the `OpenAI` list or one listed model, limited to the models `grant` may use. An
/// unknown or hidden ID is a 404 `model_not_found`.
pub(super) fn openai_models_response(route: ModelRoute<'_>, grant: &ApiGrant) -> Response {
    match route {
        ModelRoute::List => json_response(200, &models_list_json(&grant.visible_models()), &[]),
        ModelRoute::Lookup(id) => match visible_model(grant, id) {
            Some(spec) => json_response(200, &openai_model_json(spec), &[]),
            None => json_response(
                404,
                &json!({
                    "error": {
                        "message": "model_not_found: the model is not listed by GET /v1/models",
                        "type": "invalid_request_error",
                        "param": "model",
                        "code": "model_not_found",
                    }
                }),
                &[],
            ),
        },
    }
}

fn anthropic_model_json(spec: &ModelSpec) -> Value {
    json!({
        "type": "model",
        "id": spec.id,
        "display_name": spec.id,
        "created_at": format_unix_secs_iso(MODEL_CREATED_UNIX),
    })
}

fn anthropic_models_list_json(specs: &[&ModelSpec]) -> Value {
    let data: Vec<Value> = specs.iter().copied().map(anthropic_model_json).collect();
    json!({
        "data": data,
        "has_more": false,
        "first_id": specs.first().map(|spec| spec.id),
        "last_id": specs.last().map(|spec| spec.id),
    })
}

impl GatewayApp {
    /// Serves `/claude/v1/models[/{id}]` with Anthropic credentials (`x-api-key` or Bearer) and
    /// Anthropic error envelopes.
    pub(super) fn handle_claude_models(
        &self,
        method: &Method,
        path: &str,
        route: ModelRoute<'_>,
        query: Option<&str>,
        headers: &HeaderMap,
        peer_ip: Option<IpAddr>,
    ) -> Response {
        self.claude_models_inner(method, path, route, query, headers, peer_ip)
            .unwrap_or_else(|fault| self.anthropic_fault_response(&fault, peer_ip))
    }

    fn claude_models_inner(
        &self,
        method: &Method,
        path: &str,
        route: ModelRoute<'_>,
        query: Option<&str>,
        headers: &HeaderMap,
        peer_ip: Option<IpAddr>,
    ) -> Result<Response, GatewayFault> {
        if method != Method::GET {
            return Err(GatewayFault::new("METHOD_NOT_ALLOWED", 405));
        }
        let api_key = extract_anthropic_api_key(headers)?;
        let grant = self.authenticate_raw_credential(&api_key, peer_ip, path)?;
        if query.is_some() {
            return Err(GatewayFault::bad_request("UNSUPPORTED_QUERY_PARAMETER"));
        }
        match route {
            ModelRoute::List => {
                let list = anthropic_models_list_json(&grant.visible_models());
                Ok(json_response(200, &list, &[]))
            }
            ModelRoute::Lookup(id) => visible_model(&grant, id)
                .map(|spec| json_response(200, &anthropic_model_json(spec), &[]))
                .ok_or_else(|| GatewayFault::new("MODEL_NOT_FOUND", 404)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn model_routes_split_list_and_lookup_paths() {
        assert_eq!(model_route("/v1/models"), Some(ModelRoute::List));
        assert_eq!(
            model_route("/v1/models/gemini-neon"),
            Some(ModelRoute::Lookup("gemini-neon"))
        );
        assert_eq!(model_route("/v1/models/"), Some(ModelRoute::Lookup("")));
        assert_eq!(model_route("/v1/modelsx"), None);
        assert_eq!(model_route("/v1/chat/completions"), None);
        let list = anthropic_models_list_json(&ApiGrant::unrestricted().visible_models());
        assert_eq!(list["first_id"], json!("gemini-neon"));
        assert_eq!(list["last_id"], json!("gemini-flash-lite"));
        assert_eq!(list["data"][0]["created_at"], json!("1970-01-01T00:00:00Z"));
    }
}
