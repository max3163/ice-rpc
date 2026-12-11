//! Tests of the deferred channel registry.
//!
//! The state machine is exercised directly, on a fresh [`ChannelState`], so the
//! tests do not touch the process-wide registry or start a channel thread.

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

/// A registration accepted before the seal is drained exactly once, with every
/// service that joined the channel.
#[test]
fn a_registration_before_the_seal_is_drained_once() {
    let mut state = ChannelState::default();

    for (name, id) in [("GetPerson", 7), ("SetPerson", 9)] {
        let registration = register_into(
            &mut state,
            "people",
            name,
            ServiceDispatcher::new(ServiceRef::new(id, 1)),
        )
        .expect("a fresh channel accepts two distinct service ids");
        assert!(
            matches!(registration, Registration::Deferred),
            "{name} must wait for the seal"
        );
    }

    let channels = take_pending_channels(&mut state);
    assert_eq!(channels.len(), 1, "one channel was registered");
    let (channel, pending) = &channels[0];
    assert_eq!(channel, "people");
    assert_eq!(
        pending
            .services
            .iter()
            .map(|svc| svc.name)
            .collect::<Vec<_>>(),
        vec!["GetPerson", "SetPerson"],
        "both services must end up on the channel the seal starts"
    );

    assert!(
        take_pending_channels(&mut state).is_empty(),
        "the seal drains the map once: a second start must find nothing"
    );
}

/// A registration that arrives after the seal is reported to the caller, which
/// is what starts its channel: it must never be dropped on the floor.
#[test]
fn a_registration_after_the_seal_starts_its_own_channel() {
    let mut state = ChannelState::default();
    take_pending_channels(&mut state);

    let registration = register_into(
        &mut state,
        "people",
        "Latecomer",
        ServiceDispatcher::new(ServiceRef::new(11, 1)),
    )
    .expect("a sealed state accepts a new service");

    match registration {
        Registration::StartNow(dispatcher) => {
            assert_eq!(
                dispatcher.service().id,
                11,
                "the service that starts the channel is the one just registered"
            );
        }
        Registration::Deferred => panic!("a sealed state has no map to join"),
    }

    assert!(
        take_pending_channels(&mut state).is_empty(),
        "a service that started its own channel is not in the pending map"
    );
}
