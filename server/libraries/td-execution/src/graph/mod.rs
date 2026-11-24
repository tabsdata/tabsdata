//
// Copyright 2025 Tabsdata Inc.
//

pub use loops::CycleError;
pub(crate) use loops::{ensure_no_transaction_loop, ensure_no_trigger_loop};
pub use projection::Projection;
pub use topology_graph::{TopologyGraph, TransactionRoots};

mod loops;
mod projection;
mod topology_graph;
