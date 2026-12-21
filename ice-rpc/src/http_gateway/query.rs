//! Query-string and JSON body parsing for the HTTP gateway.

use serde_json::Value;
use std::collections::HashMap;

/// Splits the request path into `(service, method)`.
///
/// Expects exactly two non-empty segments: `/{service}/{method}`.
pub(super) fn split_path(path: &str) -> Option<(String, String)> {
    let trimmed = path.trim_matches('/');
    if trimmed.is_empty() {
        return None;
    }
    let mut segments = trimmed.split('/');
    let service = segments.next()?.to_string();
    let method = segments.next()?.to_string();
    if segments.next().is_some() {
        // More than two segments.
        return None;
    }
    if service.is_empty() || method.is_empty() {
        return None;
    }
    Some((service, method))
}

/// Parses a raw query string (`a=b&c=d`) into a map of decoded strings.
///
/// Trillium does not ship a query-string parser; this minimal implementation
/// covers the subset used by the gateway: scalar values, `+` as space, and
/// percent-encoding.
pub(super) fn parse_query_string(querystring: &str) -> HashMap<String, String> {
    let mut params = HashMap::new();
    if querystring.is_empty() {
        return params;
    }
    for pair in querystring.split('&') {
        let (key, value) = match pair.split_once('=') {
            Some((k, v)) => (k, v),
            None => (pair, ""),
        };
        params.insert(percent_decode(key), percent_decode(value));
    }
    params
}

/// Minimal percent-decoder supporting `%XX` escapes and `+` as space.
pub(super) fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                match (hex_value(bytes[i + 1]), hex_value(bytes[i + 2])) {
                    (Some(hi), Some(lo)) => {
                        out.push((hi << 4) | lo);
                    }
                    _ => out.extend_from_slice(&bytes[i..i + 3]),
                }
                i += 3;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Returns the numeric value of a hexadecimal digit.
pub(super) fn hex_value(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Returns `true` when `value` is the JSON media type.
///
/// Only the media type before any `;` parameter is compared, case-insensitively
/// as RFC 9110 defines it: `application/json` and `Application/JSON; charset=utf-8`
/// are accepted, while `text/plain`, `application/x-www-form-urlencoded` and
/// `application/json-patch+json` are not. The gateway requires this media type on
/// a `POST` because a browser cannot send a cross-origin JSON request without a
/// CORS preflight, which closes the "simple request" CSRF path.
pub(super) fn is_json_content_type(value: &str) -> bool {
    value
        .split(';')
        .next()
        .is_some_and(|media_type| media_type.trim().eq_ignore_ascii_case("application/json"))
}

/// Parses the body of a `POST`.
///
/// Reached only once the request declared `Content-Type: application/json` (see
/// [`is_json_content_type`]) and its body was read within the configured limit.
/// An empty body keeps its historical meaning — "no argument" — so a
/// zero-argument method called with
/// `curl -X POST -H 'Content-Type: application/json'` still works. A non-empty
/// body that is not valid JSON is reported as `E_INVALID_JSON` instead of being
/// silently passed as `null`, which used to surface as a misleading
/// invalid-parameter error.
pub(super) fn parse_json_body(body: &str) -> Result<Value, String> {
    if body.trim().is_empty() {
        return Ok(Value::Null);
    }
    serde_json::from_str(body)
        .map_err(|error| format!("the request body is not valid JSON: {error}"))
}

/// Converts the HTTP query params into a JSON object.
///
/// Scalar values are interpreted as JSON:
/// - `"true"` / `"false"` → boolean
/// - integers → integer number
/// - otherwise → string
pub(super) fn params_to_json(params: &HashMap<String, String>) -> Value {
    match params.len() {
        0 => Value::Null,
        // Single parameter: pass the value directly, without the key.
        1 => match params.values().next() {
            Some(val) => parse_scalar(val),
            // Defensive: never abort the process here.
            None => Value::Null,
        },
        _ => Value::Object(
            params
                .iter()
                .map(|(k, v)| (k.clone(), parse_scalar(v)))
                .collect(),
        ),
    }
}

/// Tries to interpret a string as a JSON scalar.
pub(super) fn parse_scalar(s: &str) -> Value {
    if s.is_empty() {
        return Value::String(String::new());
    }
    if s.eq_ignore_ascii_case("true") {
        return Value::Bool(true);
    }
    if s.eq_ignore_ascii_case("false") {
        return Value::Bool(false);
    }
    if s.eq_ignore_ascii_case("null") || s.eq_ignore_ascii_case("none") {
        return Value::Null;
    }
    if let Ok(n) = s.parse::<i64>() {
        return Value::Number(n.into());
    }
    if let Ok(n) = s.parse::<f64>()
        && n.is_finite()
        && let Some(num) = serde_json::Number::from_f64(n)
    {
        return Value::Number(num);
    }
    Value::String(s.to_string())
}
