//! Tests of the gateway configuration and of the join authorizer.

use super::*;
use serde_json::json;

#[test]
fn websocket_path_appends_the_phoenix_suffix() {
    let mut config = ChannelsGatewayConfig::new();
    assert_eq!(config.websocket_path(), "/socket/websocket");

    config.path = Cow::Borrowed("/rpc/");
    assert_eq!(config.websocket_path(), "/rpc/websocket");
}

#[test]
fn the_default_bind_address_is_loopback() {
    assert_eq!(
        ChannelsGatewayConfig::new().bind_address(),
        IpAddr::V4(Ipv4Addr::LOCALHOST)
    );
}

#[test]
fn with_bind_address_overrides_the_default() {
    let config = ChannelsGatewayConfig::new().with_bind_address(IpAddr::V4(Ipv4Addr::UNSPECIFIED));

    assert_eq!(config.bind_address(), IpAddr::V4(Ipv4Addr::UNSPECIFIED));
}

#[test]
fn the_config_defaults_disable_the_fallback() {
    let config = ChannelsGatewayConfig::new();
    assert!(config.fallback.is_none());
    assert_eq!(config.max_channels_per_connection, 32);
    assert_eq!(config.max_topic_len, 255);
}

#[test]
fn with_fallback_records_the_target() {
    let fallback = ChannelsFallback::new("UnmatchedService", "handle");
    let config = ChannelsGatewayConfig::new().with_fallback(fallback.clone());

    assert_eq!(config.fallback.as_ref(), Some(&fallback));
    assert_eq!(fallback.service(), "UnmatchedService");
    assert_eq!(fallback.method(), "handle");
}

struct DenyAuthorizer;

impl ChannelsAuthorizer for DenyAuthorizer {
    fn authorize_join(&self, _context: &JoinContext<'_>) -> Result<(), String> {
        Err("denied".to_string())
    }
}

#[test]
fn the_authorizer_receives_the_join_context() {
    let headers = Headers::new();
    let params = json!({ "token": "secret" });
    let context = JoinContext {
        headers: &headers,
        params: &params,
        peer_addr: None,
        service: "Database",
        known_service: true,
    };

    assert_eq!(context.param("token"), Some(&json!("secret")));
    assert_eq!(context.header("missing"), None);
    assert_eq!(context.service(), "Database");
    assert!(context.is_known_service());
    assert_eq!(
        DenyAuthorizer.authorize_join(&context),
        Err("denied".to_string())
    );
}
