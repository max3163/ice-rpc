//! `#[ice_rpc::payload(recursive)]` end to end.
//!
//! The tests cover the shapes the macro handles without manual rkyv plumbing:
//! direct self-reference, recursion hidden behind a type alias (field marker),
//! mutual recursion (field marker on both edges), and a generic parameter used
//! only inside the recursive field. Each value goes through the same rkyv path
//! as the transport (`to_bytes` then `from_bytes`, which validates through
//! `HighValidator`) and through serde JSON.

#![allow(missing_docs)]
#![allow(clippy::unwrap_used)]

use ice_rpc::{Observable, service};
use rkyv::rancor::Error;

#[ice_rpc::payload(recursive)]
#[derive(Debug, Clone, PartialEq)]
pub enum LayoutNode {
    Row {
        children: Vec<LayoutNode>,
        size: i32,
    },
    Leaf {
        name: String,
    },
}

#[ice_rpc::payload(recursive)]
#[derive(Debug, Clone, PartialEq)]
pub struct LinkedNode {
    pub next: Option<Box<LinkedNode>>,
    pub value: i32,
}

pub type Kids = Vec<AliasedNode>;

#[ice_rpc::payload(recursive)]
#[derive(Debug, Clone, PartialEq)]
pub struct AliasedNode {
    #[ice_rpc(recursive)]
    pub children: Kids,
    pub value: i32,
}

#[ice_rpc::payload(recursive)]
#[derive(Debug, Clone, PartialEq)]
pub enum MutualA {
    Next {
        #[ice_rpc(recursive)]
        b: Box<MutualB>,
        n: i32,
    },
    End,
}

#[ice_rpc::payload(recursive)]
#[derive(Debug, Clone, PartialEq)]
pub enum MutualB {
    Next {
        #[ice_rpc(recursive)]
        a: Box<MutualA>,
        n: i32,
    },
    End,
}

#[ice_rpc::payload(recursive)]
#[derive(Debug, Clone, PartialEq)]
pub struct GenericNode<K> {
    pub children: Vec<(K, GenericNode<K>)>,
}

// Compile-time proof that the placement in a service signature does not
// matter: the generated request enum and response envelope are derived with
// the recursive type as a plain field type.
#[service("RecursivePayloadService")]
#[async_trait::async_trait]
pub trait RecursivePayloadService: Send + Sync + 'static {
    async fn transform(&self, node: LayoutNode) -> Observable<LayoutNode, String>;
}

macro_rules! archive_roundtrip {
    ($ty:ty, $value:expr) => {{
        let value: $ty = $value;
        let bytes = rkyv::to_bytes::<Error>(&value).unwrap();
        let decoded: $ty = rkyv::from_bytes::<$ty, Error>(&bytes).unwrap();
        assert_eq!(decoded, value);

        let json = ice_rpc::codegen::serde_json::to_string(&value).unwrap();
        let from_json: $ty = ice_rpc::codegen::serde_json::from_str(&json).unwrap();
        assert_eq!(from_json, value);
    }};
}

#[test]
fn direct_enum_roundtrips_through_rkyv_and_json() {
    archive_roundtrip!(
        LayoutNode,
        LayoutNode::Row {
            children: vec![
                LayoutNode::Leaf { name: "a".into() },
                LayoutNode::Row {
                    children: vec![LayoutNode::Leaf { name: "b".into() }],
                    size: 3,
                },
            ],
            size: 7,
        }
    );
}

#[test]
fn boxed_self_roundtrips() {
    archive_roundtrip!(
        LinkedNode,
        LinkedNode {
            next: Some(Box::new(LinkedNode {
                next: Some(Box::new(LinkedNode {
                    next: None,
                    value: 1,
                })),
                value: 2,
            })),
            value: 3,
        }
    );
}

#[test]
fn alias_field_marker_roundtrips() {
    archive_roundtrip!(
        AliasedNode,
        AliasedNode {
            children: vec![AliasedNode {
                children: vec![],
                value: 1,
            }],
            value: 2,
        }
    );
}

#[test]
fn mutual_recursion_roundtrips() {
    archive_roundtrip!(
        MutualA,
        MutualA::Next {
            b: Box::new(MutualB::Next {
                a: Box::new(MutualA::End),
                n: 4,
            }),
            n: 5,
        }
    );
}

#[test]
fn generic_recursion_roundtrips() {
    archive_roundtrip!(
        GenericNode<u32>,
        GenericNode {
            children: vec![(1u32, GenericNode { children: vec![] })],
        }
    );
}

#[test]
fn sixty_four_levels_are_accepted() {
    let mut node = LayoutNode::Leaf {
        name: "bottom".into(),
    };
    for level in 0..64 {
        node = LayoutNode::Row {
            children: vec![node],
            size: level,
        };
    }

    // rkyv validation is the path the transport uses. JSON is exercised by the
    // other tests: `serde_json`'s default recursion limit is 128 levels, and an
    // externally tagged enum costs two levels per node, so a 64-level tree is
    // rejected by the JSON reader, not by the payload contract.
    let bytes = rkyv::to_bytes::<Error>(&node).unwrap();
    let decoded: LayoutNode = rkyv::from_bytes::<LayoutNode, Error>(&bytes).unwrap();
    assert_eq!(decoded, node);
}
