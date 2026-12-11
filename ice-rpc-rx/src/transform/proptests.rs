//! Property-based tests: the algebraic laws every operator must obey, checked
//! over generated event sequences rather than hand-picked examples.
//!
//! The example tests next to each operator pin named contracts; these prove the
//! **laws** that must hold for every finite source. See `docs/adr-proptest.md`.

use crate::Event;
use crate::transform::test_support::{drain, local};
use proptest::prelude::*;

/// Order-insensitive comparison of the `Next` values of a drained stream.
fn next_values<T: Copy>(events: &[Event<T, String>]) -> Vec<T> {
    events
        .iter()
        .filter_map(|event| match event {
            Event::Next(v) => Some(*v),
            Event::Complete | Event::Error(_) => None,
        })
        .collect()
}

proptest! {
    /// `map` transforms every value, preserves order, and never touches the
    /// terminal: the output is the mapped values then a single `Complete`.
    #[test]
    fn map_transforms_each_value(values in proptest::collection::vec(any::<i32>(), 0..32)) {
        let events = pollster::block_on(drain(
            local(values.clone()).map(|v| v.wrapping_mul(3)),
        ));

        let mut expected: Vec<Event<i32, String>> =
            values.iter().map(|v| Event::Next(v.wrapping_mul(3))).collect();
        expected.push(Event::Complete);

        prop_assert_eq!(events, expected);
    }

    /// `map` fuses: `s.map(f).map(g)` and `s.map(|v| g(f(v)))` are the same
    /// stream, so a pipeline may be flattened without changing its output.
    #[test]
    fn map_fuses(values in proptest::collection::vec(any::<i32>(), 0..32)) {
        let chained = pollster::block_on(drain(
            local(values.clone())
                .map(|v| v.wrapping_add(1))
                .map(|v| v.wrapping_mul(2)),
        ));
        let fused = pollster::block_on(drain(
            local(values).map(|v| v.wrapping_add(1).wrapping_mul(2)),
        ));

        prop_assert_eq!(chained, fused);
    }

    /// `filter` keeps exactly the values its predicate accepts, in order, and
    /// passes the terminal through.
    #[test]
    fn filter_keeps_matching_values(values in proptest::collection::vec(any::<i32>(), 0..32)) {
        let events = pollster::block_on(drain(
            local(values.clone()).filter(|v| v % 2 == 0),
        ));

        let mut expected: Vec<Event<i32, String>> = values
            .iter()
            .filter(|v| *v % 2 == 0)
            .map(|v| Event::Next(*v))
            .collect();
        expected.push(Event::Complete);

        prop_assert_eq!(events, expected);
    }

    /// `filter` composes: two chained predicates are the conjunction of both.
    #[test]
    fn filter_composes(values in proptest::collection::vec(any::<i32>(), 0..32)) {
        let chained = pollster::block_on(drain(
            local(values.clone())
                .filter(|v| v % 2 == 0)
                .filter(|v| *v > 0),
        ));
        let combined = pollster::block_on(drain(
            local(values).filter(|v| *v % 2 == 0 && *v > 0),
        ));

        prop_assert_eq!(chained, combined);
    }

    /// `merge` yields the multiset union of both sources, and emits exactly one
    /// `Complete`, as the last event, once both are over.
    #[test]
    fn merge_is_a_multiset_union_with_one_terminal(
        left in proptest::collection::vec(any::<i32>(), 0..16),
        right in proptest::collection::vec(any::<i32>(), 0..16),
    ) {
        let events = pollster::block_on(drain(
            local(left.clone()).merge(local(right.clone())),
        ));

        let completes = events
            .iter()
            .filter(|event| matches!(event, Event::Complete))
            .count();
        prop_assert_eq!(completes, 1);
        prop_assert!(matches!(events.last(), Some(Event::Complete)));

        let mut got = next_values(&events);
        let mut expected: Vec<i32> = left.into_iter().chain(right).collect();
        got.sort_unstable();
        expected.sort_unstable();
        prop_assert_eq!(got, expected);
    }

    /// A finite local source ends with exactly one terminal, and that terminal
    /// is `Complete`: nothing synthesizes a second `Complete` or an error.
    #[test]
    fn a_finite_source_has_one_complete_terminal(
        values in proptest::collection::vec(any::<i32>(), 0..32)
    ) {
        let expected_count = values.len();
        let events = pollster::block_on(drain(local(values)));

        prop_assert_eq!(
            events.iter().filter(|event| event.is_terminal()).count(),
            1
        );
        prop_assert!(matches!(events.last(), Some(Event::Complete)));
        prop_assert_eq!(next_values(&events).len(), expected_count);
    }
}
