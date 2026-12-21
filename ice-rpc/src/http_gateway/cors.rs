//! CORS origin policy and origin matching for the HTTP gateway.

/// How the gateway answers the `Origin` header of a cross-origin request.
///
/// A browser sends an `Origin` header on a cross-origin request; a non-browser
/// client usually sends none and is never refused by an allowlist policy.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OriginPolicy {
    /// Refuse an origin that matches no listed domain, and echo an accepted
    /// origin in `Access-Control-Allow-Origin`.
    ///
    /// Each entry is a host domain: `example.com` accepts `https://example.com`
    /// and any subdomain (`https://app.example.com`), but not
    /// `https://evil-example.com`. An empty list refuses every `Origin`, which
    /// leaves the gateway usable by non-browser clients only.
    AllowDomains(Vec<String>),
    /// Echo any request origin: the gateway refuses none.
    ///
    /// Convenient for a page served from an unknown host, but it disables the
    /// origin check the default policy provides. A cross-origin `POST` still
    /// needs the JSON content type and therefore a CORS preflight, to which the
    /// gateway answers `Access-Control-Allow-Origin` — widening this policy is
    /// not authentication.
    AllowAny,
    /// Do not handle CORS at all: no preflight answer, no
    /// `Access-Control-Allow-Origin` header, and no origin refusal.
    ///
    /// For a gateway behind a reverse proxy that owns the CORS policy. A browser
    /// preflight is answered `405` here, so the JSON content-type requirement on
    /// `POST` keeps a foreign page from sending a simple non-JSON request.
    Disabled,
}

/// Default domain of the HTTP `Origin` allowlist.
///
/// The historical single-domain policy: an `Origin` must name `{domain}` or one
/// of its subdomains. Default: `"my-domain.com"`, overridable through the
/// `ICE_HTTP_ALLOWED_ORIGIN` environment variable. `HttpGatewayConfig::new()`
/// reads it; an explicit [`OriginPolicy`] never consults the environment.
pub(super) fn allowed_origin_domain() -> String {
    std::env::var("ICE_HTTP_ALLOWED_ORIGIN")
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "my-domain.com".to_string())
}

/// Checks whether an `Origin` header value matches one of the allowed domains.
///
/// The host of the origin is compared to each entry: an entry accepts its exact
/// host and any subdomain of it. A scheme-less origin is accepted as a bare host,
/// which is what a browser never sends but a test may.
pub(super) fn is_origin_allowed(origin: &str, domains: &[String]) -> bool {
    // Host of the origin URL ("https://sub.my-domain.com:8080" → "sub.my-domain.com").
    let host = origin
        .strip_prefix("https://")
        .or_else(|| origin.strip_prefix("http://"))
        .unwrap_or(origin)
        .split(':')
        .next()
        .unwrap_or("")
        .split('/')
        .next()
        .unwrap_or("");

    if host.is_empty() {
        return false;
    }

    domains.iter().any(|domain| {
        !domain.is_empty()
            && (host == domain
                || host
                    .strip_suffix(domain.as_str())
                    .is_some_and(|prefix| prefix.ends_with('.')))
    })
}
