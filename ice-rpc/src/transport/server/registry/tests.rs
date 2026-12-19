//! Tests of the deferred channel registry.
//!
//! The state machine is exercised directly, on a fresh [`ChannelState`], so the
//! tests do not touch the process-wide registry or start a channel thread.

use super::*;
use crate::transport::ServiceDispatcher;
use crate::types::ServiceRef;
use std::collections::HashMap;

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
        Registration::StartNow { name, dispatcher } => {
            assert_eq!(name, "Latecomer");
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

/// A second service with the same id on one channel is refused with both names
/// and the offending id, and the rejected service is not inserted.
#[test]
fn a_duplicate_service_id_on_one_channel_is_rejected() {
    let mut state = ChannelState::default();
    register_into(
        &mut state,
        "people",
        "GetPerson",
        ServiceDispatcher::new(ServiceRef::new(7, 1)),
    )
    .expect("the first service is accepted");

    let error = match register_into(
        &mut state,
        "people",
        "SetPerson",
        ServiceDispatcher::new(ServiceRef::new(7, 1)),
    ) {
        Ok(_) => panic!("the second service must be rejected"),
        Err(error) => error,
    };

    assert!(error.contains("people"), "the channel is named: {error}");
    assert!(
        error.contains("SetPerson"),
        "the rejected service is named: {error}"
    );
    assert!(
        error.contains("GetPerson"),
        "the previous service is named: {error}"
    );
    assert!(
        error.contains("0x00000007"),
        "the id is hexadecimal: {error}"
    );

    let channels = take_pending_channels(&mut state);
    assert_eq!(channels.len(), 1);
    assert_eq!(
        channels[0].1.services.len(),
        1,
        "the rejected service was not inserted"
    );
    assert_eq!(channels[0].1.services[0].name, "GetPerson");
}

/// A collision only rejects the duplicate: the channel keeps accepting distinct
/// ids afterwards.
#[test]
fn a_collision_does_not_poison_the_channel() {
    let mut state = ChannelState::default();
    register_into(
        &mut state,
        "people",
        "GetPerson",
        ServiceDispatcher::new(ServiceRef::new(7, 1)),
    )
    .expect("the first service is accepted");
    assert!(
        register_into(
            &mut state,
            "people",
            "SetPerson",
            ServiceDispatcher::new(ServiceRef::new(7, 1)),
        )
        .is_err(),
        "the duplicate id is rejected"
    );

    register_into(
        &mut state,
        "people",
        "DeletePerson",
        ServiceDispatcher::new(ServiceRef::new(9, 1)),
    )
    .expect("a distinct id is still accepted after a collision");

    let channels = take_pending_channels(&mut state);
    assert_eq!(channels.len(), 1);
    let names: Vec<_> = channels[0]
        .1
        .services
        .iter()
        .map(|service| service.name)
        .collect();
    assert_eq!(names, vec!["GetPerson", "DeletePerson"]);
}

/// The conflict is per channel: two services of different channels may share an
/// id, because each channel has its own dispatcher table.
#[test]
fn the_same_service_id_on_two_channels_is_allowed() {
    let mut state = ChannelState::default();
    assert!(matches!(
        register_into(
            &mut state,
            "a",
            "GetPerson",
            ServiceDispatcher::new(ServiceRef::new(7, 1)),
        ),
        Ok(Registration::Deferred)
    ));
    assert!(matches!(
        register_into(
            &mut state,
            "b",
            "SetPerson",
            ServiceDispatcher::new(ServiceRef::new(7, 1)),
        ),
        Ok(Registration::Deferred)
    ));

    let channels: HashMap<_, _> = take_pending_channels(&mut state).into_iter().collect();
    assert_eq!(channels.len(), 2, "each channel keeps its own service");
    for (channel, service_name) in [("a", "GetPerson"), ("b", "SetPerson")] {
        let pending = channels.get(channel).expect("the channel is pending");
        assert_eq!(pending.services.len(), 1);
        assert_eq!(pending.services[0].name, service_name);
        assert_eq!(pending.services[0].dispatcher.service().id, 7);
    }
}
