//! Read-only introspection routes of the HTTP gateway.

use serde_json::Value;

use super::query::parse_query_string;
use crate::gateway_registry::JsonInvokerRegistry;
use crate::json::{JsonInvoker, JsonMethodInfo};

/// The read-only introspection route matched by [`introspection_route`].
#[derive(Clone, Copy)]
pub(super) enum IntrospectionRoute {
    /// `GET /_rpc/services`: service names and method names.
    Services,
    /// `GET /_rpc/schema`: the full declared surface.
    Schema,
}

/// Recognizes the introspection routes.
///
/// The paths are matched before `/{service}/{method}` so a service named `_rpc`
/// cannot shadow them. A trailing slash is accepted.
pub(super) fn introspection_route(path: &str) -> Option<IntrospectionRoute> {
    match path.trim_matches('/') {
        "_rpc/services" => Some(IntrospectionRoute::Services),
        "_rpc/schema" => Some(IntrospectionRoute::Schema),
        _ => None,
    }
}

/// Optional filters of an introspection request.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct IntrospectionFilter {
    /// Only this service, when present.
    pub(super) service: Option<String>,
    /// Only this method of `service`, when present.
    pub(super) method: Option<String>,
}

impl IntrospectionFilter {
    /// Returns whether the request asks for the full surface.
    pub(super) fn is_empty(&self) -> bool {
        self.service.is_none() && self.method.is_none()
    }
}

/// Parses and validates the `service` and `method` query parameters.
///
/// `method` without `service` is refused: a method name is only unique within
/// one service. An empty value is refused too, because it is a client bug rather
/// than a meaningful filter.
pub(super) fn introspection_filter(query: &str) -> Result<IntrospectionFilter, String> {
    let params = parse_query_string(query);
    let service = params.get("service").cloned();
    let method = params.get("method").cloned();

    if service.as_deref() == Some("") {
        return Err("the 'service' query parameter must not be empty".to_string());
    }
    if method.as_deref() == Some("") {
        return Err("the 'method' query parameter must not be empty".to_string());
    }
    if method.is_some() && service.is_none() {
        return Err("the 'method' query parameter requires 'service'".to_string());
    }

    Ok(IntrospectionFilter { service, method })
}

/// Why an introspection request could not be answered.
#[derive(Debug)]
pub(super) struct IntrospectionFailure {
    pub(super) status: u16,
    pub(super) code: &'static str,
    pub(super) message: String,
}

impl IntrospectionFailure {
    fn unknown_service(service: &str) -> Self {
        Self {
            status: 404,
            code: "E_UNKNOWN_SERVICE",
            message: format!("unknown service '{service}'"),
        }
    }

    fn unknown_method(service: &str, method: &str) -> Self {
        Self {
            status: 404,
            code: "E_UNKNOWN_METHOD",
            message: format!("'{service}' has no method '{method}'"),
        }
    }
}

/// Lists the exposed services and their method names.
///
/// A filtered request switches to the detailed schema shape: a list of names
/// cannot answer what the selected method expects.
pub(super) async fn introspection_services(
    registry: &JsonInvokerRegistry,
    filter: &IntrospectionFilter,
) -> Result<Value, IntrospectionFailure> {
    if !filter.is_empty() {
        return introspection_schema(registry, filter).await;
    }

    let mut services = Vec::new();
    for name in registry.service_names() {
        let methods = match registry.get_or_create(name).await {
            Some(invoker) => invoker
                .methods()
                .iter()
                .map(|method| Value::String(method.name.to_string()))
                .collect(),
            None => Vec::new(),
        };
        services.push(serde_json::json!({ "name": name, "methods": methods }));
    }
    Ok(serde_json::json!({
        "protocol": crate::codegen::PROTOCOL_VERSION,
        "services": services,
    }))
}

/// Describes the exposed services, their arguments and their return types.
pub(super) async fn introspection_schema(
    registry: &JsonInvokerRegistry,
    filter: &IntrospectionFilter,
) -> Result<Value, IntrospectionFailure> {
    let mut services = Vec::new();
    if let Some(service) = &filter.service {
        let invoker = registry
            .get_or_create(service)
            .await
            .ok_or_else(|| IntrospectionFailure::unknown_service(service))?;
        services.push(schema_for_service(service, invoker.as_ref(), filter)?);
    } else {
        for name in registry.service_names() {
            let invoker = registry
                .get_or_create(name)
                .await
                .ok_or_else(|| IntrospectionFailure::unknown_service(name))?;
            services.push(schema_for_service(name, invoker.as_ref(), filter)?);
        }
    }
    Ok(serde_json::json!({
        "protocol": crate::codegen::PROTOCOL_VERSION,
        "services": services,
    }))
}

/// Builds the schema of one service, optionally restricted to one method.
fn schema_for_service(
    service: &str,
    invoker: &dyn JsonInvoker,
    filter: &IntrospectionFilter,
) -> Result<Value, IntrospectionFailure> {
    let methods: Vec<Value> = match &filter.method {
        Some(method) => {
            let found = invoker
                .methods()
                .iter()
                .find(|candidate| candidate.name == method)
                .ok_or_else(|| IntrospectionFailure::unknown_method(service, method))?;
            vec![method_schema(found)]
        }
        None => invoker.methods().iter().map(method_schema).collect(),
    };
    Ok(serde_json::json!({ "name": service, "methods": methods }))
}

/// Builds the schema of one method.
fn method_schema(method: &JsonMethodInfo) -> Value {
    let args: Vec<Value> = method
        .args
        .iter()
        .map(|arg| serde_json::json!({ "name": arg.name, "type": arg.type_name }))
        .collect();
    serde_json::json!({
        "name": method.name,
        "args": args,
        "returns": { "ok": method.ok_type, "error": method.err_type },
        "oneway": method.oneway,
        // Every non-one-way method is served through the stream view; a unary
        // caller uses `first_json`, which takes the first event.
        "streaming": !method.oneway,
    })
}
