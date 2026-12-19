//! Wire encoding and decoding: the rkyv strategy the transport uses.

use super::PAYLOAD_ALIGNMENT;

/// A payload the transport can encode with its rkyv strategy.
///
/// The strategy — `to_bytes_in` into the caller's [`AlignedVec`](rkyv::util::AlignedVec),
/// with rkyv's `ArenaHandle` allocator and `Share` sharing — is the wire
/// framing, and it used to be spelled as a `where` clause at every call site
/// that framed a response. It is written once, here: a change of strategy then
/// touches this file alone, and a caller states the property it needs instead
/// of repeating the machinery.
///
/// Implemented for every type rkyv can serialize that way, `WireEvent<T, E>`
/// and the bare `RpcError` included.
pub trait WireEncode {
    /// Encodes `self` into `scratch`, returning the buffer with the payload.
    fn to_wire_bytes(
        &self,
        scratch: rkyv::util::AlignedVec<{ PAYLOAD_ALIGNMENT }>,
    ) -> Result<rkyv::util::AlignedVec<{ PAYLOAD_ALIGNMENT }>, rkyv::rancor::Error>;
}

impl<T> WireEncode for T
where
    for<'a> T: rkyv::Serialize<
            rkyv::rancor::Strategy<
                rkyv::ser::Serializer<
                    rkyv::util::AlignedVec,
                    rkyv::ser::allocator::ArenaHandle<'a>,
                    rkyv::ser::sharing::Share,
                >,
                rkyv::rancor::Error,
            >,
        >,
{
    fn to_wire_bytes(
        &self,
        scratch: rkyv::util::AlignedVec<{ PAYLOAD_ALIGNMENT }>,
    ) -> Result<rkyv::util::AlignedVec<{ PAYLOAD_ALIGNMENT }>, rkyv::rancor::Error> {
        rkyv::api::high::to_bytes_in(self, scratch)
    }
}

/// A payload the transport can decode with [`decode_aligned`].
///
/// Same purpose as [`WireEncode`] for the receiving side: the archived type,
/// its `Deserialize` and its `CheckBytes` bounds are named once, so a signature
/// that decodes a response carries `WireEvent<T, E>: WireDecode` instead of the
/// three-line expansion.
pub trait WireDecode: Sized {
    /// Decodes one payload, in place when it is already aligned.
    fn from_wire_bytes(bytes: &[u8]) -> Result<Self, rkyv::rancor::Error>;
}

impl<T> WireDecode for T
where
    T: rkyv::Archive,
    <T as rkyv::Archive>::Archived:
        rkyv::Deserialize<T, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
    for<'a> <T as rkyv::Archive>::Archived:
        rkyv::bytecheck::CheckBytes<rkyv::api::high::HighValidator<'a, rkyv::rancor::Error>>,
{
    fn from_wire_bytes(bytes: &[u8]) -> Result<Self, rkyv::rancor::Error> {
        if is_sample_aligned(bytes) {
            return rkyv::from_bytes::<T, rkyv::rancor::Error>(bytes);
        }

        // The alignment of the buffer follows the one the transport requests.
        let mut aligned =
            rkyv::util::AlignedVec::<{ PAYLOAD_ALIGNMENT }>::with_capacity(bytes.len());
        aligned.extend_from_slice(bytes);
        rkyv::from_bytes::<T, rkyv::rancor::Error>(&aligned)
    }
}

/// Decodes a rkyv payload, in place when the payload is already aligned.
///
/// A sample payload is aligned by construction — `PAYLOAD_ALIGNMENT` is the
/// alignment `rkyv::to_bytes` produces — so the common path needs neither a
/// second buffer nor a copy. `benches/hot_path.rs` measures 45.6 ns per call
/// against 1.2 ns when the copy is skipped.
///
/// The copy stays for the callers that cannot promise the alignment (a payload
/// built by hand, a buffer read outside the transport):
/// [`rkyv::from_bytes`] rejects a slice whose address does not satisfy the
/// alignment of the root type, so the two paths are not interchangeable.
///
/// The bounds live on [`WireDecode`], implemented for every type rkyv can
/// decode that way.
pub fn decode_aligned<T: WireDecode>(bytes: &[u8]) -> Result<T, rkyv::rancor::Error> {
    T::from_wire_bytes(bytes)
}

/// Whether `bytes` starts on the alignment the transport guarantees a sample.
pub(super) fn is_sample_aligned(bytes: &[u8]) -> bool {
    (bytes.as_ptr() as usize).is_multiple_of(PAYLOAD_ALIGNMENT)
}
