//! Tests of the per-connection join and call bookkeeping.

use super::*;

#[test]
fn connection_state_bounds_the_number_of_topics() {
    let state = ConnectionState::new(1, 1);
    state.join("Database").expect("the first topic is joined");
    assert!(matches!(state.join("Billing"), Err(JoinError::Limit)));

    // Re-joining a held topic resets it without consuming another slot.
    state
        .join("Database")
        .expect("a re-join does not consume a slot");
}

#[test]
fn connection_state_limits_then_frees_a_slot() {
    let state = ConnectionState::new(1, 32);
    state.join("Database").expect("the topic is joined");
    let first = state
        .admit("Database", "a")
        .expect("first call is admitted");
    assert!(matches!(
        state.admit("Database", "b"),
        Err(AdmissionError::Limit)
    ));

    state.finish("Database", "a");
    assert!(state.admit("Database", "b").is_ok());

    // The token of the finished call is not cancelled by `finish`.
    assert!(!first.is_cancelled());
}

#[test]
fn connection_state_refuses_a_duplicate_ref() {
    let state = ConnectionState::new(2, 32);
    state.join("Database").expect("the topic is joined");
    let _first = state
        .admit("Database", "a")
        .expect("first call is admitted");
    assert!(matches!(
        state.admit("Database", "a"),
        Err(AdmissionError::Duplicate)
    ));
}

#[test]
fn connection_state_refuses_a_topic_that_was_not_joined() {
    let state = ConnectionState::new(2, 32);
    assert!(matches!(
        state.admit("Database", "a"),
        Err(AdmissionError::NotJoined)
    ));
}

#[test]
fn cancelling_one_call_does_not_cancel_its_neighbours() {
    let state = ConnectionState::new(2, 32);
    state.join("Database").expect("the topic is joined");
    let first = state
        .admit("Database", "a")
        .expect("first call is admitted");
    let second = state
        .admit("Database", "b")
        .expect("second call is admitted");

    state.cancel("Database", "a");
    assert!(first.is_cancelled());
    assert!(!second.is_cancelled());
}

#[test]
fn leaving_a_topic_only_cancels_that_topic() {
    let state = ConnectionState::new(2, 32);
    state
        .join("Database")
        .expect("the database topic is joined");
    state.join("Billing").expect("the billing topic is joined");
    let database = state
        .admit("Database", "a")
        .expect("the database call is admitted");
    let billing = state
        .admit("Billing", "a")
        .expect("the billing call is admitted");

    state.leave("Database");
    assert!(database.is_cancelled());
    assert!(!billing.is_cancelled());
    assert!(!state.is_joined("Database"));
    assert!(state.is_joined("Billing"));
}

#[test]
fn rejoining_a_topic_cancels_its_previous_calls() {
    let state = ConnectionState::new(2, 32);
    state.join("Database").expect("the topic is joined");
    let previous = state
        .admit("Database", "a")
        .expect("the first call is admitted");

    state
        .join("Database")
        .expect("the re-join resets the topic");
    assert!(previous.is_cancelled());
    assert!(state.admit("Database", "a").is_ok(), "the table was reset");
}

#[test]
fn shutdown_cancels_every_call_of_every_topic() {
    let state = ConnectionState::new(2, 32);
    state
        .join("Database")
        .expect("the database topic is joined");
    state.join("Billing").expect("the billing topic is joined");
    let database = state
        .admit("Database", "a")
        .expect("the database call is admitted");
    let billing = state
        .admit("Billing", "a")
        .expect("the billing call is admitted");

    state.shutdown();
    assert!(database.is_cancelled());
    assert!(billing.is_cancelled());
    assert!(!state.is_joined("Database"));
    assert!(!state.is_joined("Billing"));
}
