//! Model catalog routes: `OpenAI` `GET /v1/models` and `GET /v1/models/{id}`, and the
//! Anthropic-format `GET /claude/v1/models` list and `GET /claude/v1/models/{id}` lookup.
//! Operator model aliases follow the native models, each shown with its target's details.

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
use crate::wire::proxy::percent_decode;

/// A visible alias and the catalog entry of its target.
pub(super) type AliasEntry = (String, &'static ModelSpec);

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

/// The listed model or visible alias named by the percent-encoded path segment `raw_id`, as
/// `(listed ID, catalog entry)`; hidden models look unknown.
fn visible_model<'a>(
    grant: &ApiGrant,
    aliases: &'a [AliasEntry],
    raw_id: &str,
) -> Option<(&'a str, &'static ModelSpec)> {
    let id = percent_decode(raw_id);
    if let Some(spec) = listed_model(&id).filter(|spec| grant.allows_model(spec.id)) {
        return Some((spec.id, spec));
    }
    aliases
        .iter()
        .find(|(alias, _)| alias.eq_ignore_ascii_case(&id))
        .map(|(alias, spec)| (alias.as_str(), *spec))
}

/// `entry` with its `id` (and Anthropic `display_name`) replaced by `id`.
fn renamed(mut entry: Value, id: &str, fields: &[&str]) -> Value {
    if let Some(obj) = entry.as_object_mut() {
        for field in fields {
            obj.insert((*field).into(), Value::String(id.into()));
        }
    }
    entry
}

fn openai_entry(id: &str, spec: &ModelSpec) -> Value {
    renamed(openai_model_json(spec), id, &["id"])
}

/// Serves the `OpenAI` list or one listed model, limited to the models `grant` may use and the
/// visible `aliases`. An unknown or hidden ID is a 404 `model_not_found`.
pub(super) fn openai_models_response(
    route: ModelRoute<'_>,
    grant: &ApiGrant,
    aliases: &[AliasEntry],
) -> Response {
    match route {
        ModelRoute::List => {
            let mut list = models_list_json(&grant.visible_models());
            if let Some(data) = list.get_mut("data").and_then(Value::as_array_mut) {
                data.extend(aliases.iter().map(|(id, spec)| openai_entry(id, spec)));
            }
            json_response(200, &list, &[])
        }
        ModelRoute::Lookup(raw_id) => match visible_model(grant, aliases, raw_id) {
            Some((id, spec)) => json_response(200, &openai_entry(id, spec), &[]),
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

fn anthropic_model_json(id: &str) -> Value {
    json!({
        "type": "model",
        "id": id,
        "display_name": id,
        "created_at": format_unix_secs_iso(MODEL_CREATED_UNIX),
    })
}

fn anthropic_models_list_json(specs: &[&ModelSpec], aliases: &[AliasEntry]) -> Value {
    let ids: Vec<&str> = specs
        .iter()
        .map(|spec| spec.id)
        .chain(aliases.iter().map(|(alias, _)| alias.as_str()))
        .collect();
    let data: Vec<Value> = ids.iter().copied().map(anthropic_model_json).collect();
    json!({
        "data": data,
        "has_more": false,
        "first_id": ids.first(),
        "last_id": ids.last(),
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
        let aliases = self.visible_aliases(&grant)?;
        match route {
            ModelRoute::List => {
                let list = anthropic_models_list_json(&grant.visible_models(), &aliases);
                Ok(json_response(200, &list, &[]))
            }
            ModelRoute::Lookup(raw_id) => visible_model(&grant, &aliases, raw_id)
                .map(|(id, _)| json_response(200, &anthropic_model_json(id), &[]))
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
        let list = anthropic_models_list_json(&ApiGrant::unrestricted().visible_models(), &[]);
        assert_eq!(list["first_id"], json!("gemini-neon"));
        assert_eq!(list["last_id"], json!("gemini-flash-lite"));
        assert_eq!(list["data"][0]["created_at"], json!("1970-01-01T00:00:00Z"));
    }
}
