//! The name hash of the wire contract, computed while the macro expands.
//!
//! [`ice_rpc::codegen::method_id_of`] is the authority: it is what an observer, a
//! hand-written caller and the transport's tests use to name a method. The macro
//! needs the value **before** any generated code exists, so that two method names
//! sharing one 4-byte id are refused while the trait is read instead of silently
//! overwriting each other in the dispatcher table. That is why this module holds a
//! second, ten-line copy of FNV-1a.
//!
//! A copy is only safe as long as it cannot drift. Three pins enforce that:
//!
//! - the values asserted below, which repeat the ones
//!   `ice-rpc/src/types/header.rs` pins for the runtime function;
//! - the same literal value pinned in that file, so a change on either side fails
//!   a test;
//! - the `const` assertion the expansion emits next to every method id
//!   (`expand_service_with`), which compares the emitted literal with
//!   [`method_id_of`](ice_rpc::codegen::method_id_of) at the user's build time — a
//!   drift after both test suites were updated still fails the build of every
//!   crate that declares a `#[service]`.

/// FNV-1a, 32-bit: the shared identity primitive of the wire contract.
///
/// `const` so the generated code can carry the result as a constant, and
/// deterministic so every process derives the same value without discovery.
#[inline]
pub(crate) const fn fnv1a_u32(bytes: &[u8]) -> u32 {
    const OFFSET_BASIS: u32 = 0x811c_9dc5;
    const PRIME: u32 = 0x0100_0193;

    let mut hash = OFFSET_BASIS;
    let mut i = 0;
    while i < bytes.len() {
        hash ^= bytes[i] as u32;
        hash = hash.wrapping_mul(PRIME);
        i += 1;
    }
    hash
}

/// Stable identifier of a method inside its service (FNV-1a).
///
/// The counterpart of `ice_rpc::types::method_id_of`, with the same input and
/// therefore the same output — see the module documentation for how the two are
/// kept identical.
#[inline]
pub(crate) const fn method_id_of(name: &str) -> u32 {
    fnv1a_u32(name.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pinned values: a drift away from the runtime implementation is caught here
    /// rather than in a generated id no one can read.
    #[test]
    fn the_hash_matches_the_runtime_implementation() {
        // Offset basis of FNV-1a: pins the algorithm itself, like `header.rs`.
        assert_eq!(method_id_of(""), 0x811c_9dc5);

        // The names the golden expansion uses, plus the one `header.rs` pins for
        // its own `method_id_of`.
        assert_eq!(method_id_of("add"), 0x3b39_1274);
        assert_eq!(method_id_of("get"), 0x540c_a757);
        assert_eq!(method_id_of("put"), 0x6972_99ee);
        assert_eq!(method_id_of("notify"), 0xa06d_7e3c);
        assert_eq!(method_id_of("get_user_age"), 0xebb6_86ef);
    }

    #[test]
    fn distinct_names_usually_have_distinct_ids() {
        assert_ne!(method_id_of("get_user_age"), method_id_of("get_user_name"));
    }

    /// A genuine collision, used by the model test that refuses it.
    #[test]
    fn colliding_names_are_a_known_limit_of_a_32_bit_id() {
        assert_eq!(method_id_of("m763399"), method_id_of("m1109514"));
        assert_eq!(method_id_of("m763399"), 0xe9cf_ad21);
    }
}
