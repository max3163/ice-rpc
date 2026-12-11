//! Tests of the deferred channel registry.

use super::*;
use crate::transport::ServiceDispatcher;
use crate::types::ServiceRef;

#[test]
fn a_duplicate_service_id_is_reported_with_the_previous_name() {
    let entries = vec![
        RegisteredChannelService {
            name: "GetPerson",
            dispatcher: ServiceDispatcher::new(ServiceRef::new(7, 1)),
        },
        RegisteredChannelService {
            name: "SetPerson",
            dispatcher: ServiceDispatcher::new(ServiceRef::new(9, 1)),
        },
    ];

    assert_eq!(conflicting_name(&entries, 9), Some("SetPerson"));
    assert_eq!(conflicting_name(&entries, 11), None);
}
