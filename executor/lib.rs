/*
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 */

#![deny(unused_must_use)]
#![deny(elided_lifetimes_in_paths)]

use std::{fmt, slice};

use compiler::VariablePosition;
use ir::pattern::BranchID;
use tokio::sync::broadcast::error::TryRecvError;

pub mod batch;
pub mod document;
pub mod error;
pub(crate) mod instruction;
pub mod match_executor;
pub mod pipeline;
pub mod read;
pub(crate) mod reduce_executor;
pub mod row;
pub mod write;

pub use instruction::{
    has_executor::HasExecutor, has_reverse_executor::HasReverseExecutor, iterator::TupleIterator,
    links_executor::LinksExecutor, tuple::Tuple,
};

// TODO: use a bit-vec, since we have a continuously allocated range of positions
// ---> for now, using a byte vec, which is 8x wasteful and on the heap!
#[derive(Debug)]
pub(crate) struct SelectedPositions {
    selected: Vec<VariablePosition>,
}

impl SelectedPositions {
    fn new(selected: Vec<VariablePosition>) -> Self {
        Self { selected }
    }
}

impl<'a> IntoIterator for &'a SelectedPositions {
    type Item = &'a VariablePosition;

    type IntoIter = slice::Iter<'a, VariablePosition>;

    fn into_iter(self) -> Self::IntoIter {
        self.selected.iter()
    }
}

#[derive(Debug, Copy, Clone)]
pub enum InterruptType {
    TransactionClosed,
    TransactionCommitted,
    TransactionRolledback,
    WriteQueryExecution,
    SchemaQueryExecution,
    DatabaseImportAborted,
}

impl fmt::Display for InterruptType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            InterruptType::TransactionClosed => write!(f, "transaction close"),
            InterruptType::TransactionCommitted => write!(f, "transaction commit"),
            InterruptType::TransactionRolledback => write!(f, "transaction rollback"),
            InterruptType::WriteQueryExecution => write!(f, "write query"),
            InterruptType::SchemaQueryExecution => write!(f, "schema query"),
            InterruptType::DatabaseImportAborted => write!(f, "database import abort"),
        }
    }
}

#[derive(Debug)]
pub struct ExecutionInterrupt {
    signal: Option<tokio::sync::broadcast::Receiver<InterruptType>>,
}

impl ExecutionInterrupt {
    pub fn new(signal: tokio::sync::broadcast::Receiver<InterruptType>) -> Self {
        Self { signal: Some(signal) }
    }

    pub fn new_uninterruptible() -> Self {
        Self { signal: None }
    }

    pub fn check(&mut self) -> Option<InterruptType> {
        // TODO: if this becomes expensive to check frequently (try_recv may acquire locks), we could
        //       optimise it by caching the last time it was checked, and only actually check
        //       the signal once T micros/millis are elapsed... if this is really really cheap we can
        //       check the optimised interrupt in really hot loops as well.
        match &mut self.signal {
            None => None,
            Some(signal) => match signal.try_recv() {
                Ok(type_) => Some(type_),
                Err(TryRecvError::Empty) => None,
                // If lagged, the interrupt has been triggered multiple times.
                // Once we take that error state, we return the latest
                Err(TryRecvError::Lagged(_)) => signal.try_recv().ok(),
                // The transaction's owner is gone without interrupting: there is nobody left to execute for
                Err(TryRecvError::Closed) => Some(InterruptType::TransactionClosed),
            },
        }
    }
}

impl Clone for ExecutionInterrupt {
    // Note: going against tokio's broadcast signal convention, which explicitly isn't `clone()`
    fn clone(&self) -> Self {
        Self { signal: self.signal.as_ref().map(|signal| signal.resubscribe()) }
    }
}

#[derive(Debug, Copy, Clone, Hash, Eq, PartialEq)]
pub struct Provenance(pub u64);

impl Provenance {
    pub const INITIAL: Provenance = Provenance(0);

    pub(crate) fn set_branch_id(&mut self, id: BranchID) {
        if id.0 < 64 {
            self.0 |= 1 << id.0
        }
    }

    pub fn branch_ids(&self) -> impl Iterator<Item = BranchID> + use<> {
        let provenance = self.0;
        (0..64).filter(move |id| 0 != provenance & (1 << id)).map(|id| BranchID(id))
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::broadcast;

    use super::{ExecutionInterrupt, InterruptType};

    #[test]
    fn interrupt_is_checked_without_blocking() {
        let (sender, receiver) = broadcast::channel(1);
        let mut interrupt = ExecutionInterrupt::new(receiver);
        assert!(interrupt.check().is_none());
        sender.send(InterruptType::TransactionCommitted).unwrap();
        assert!(matches!(interrupt.check(), Some(InterruptType::TransactionCommitted)));
        assert!(interrupt.check().is_none());
    }

    #[test]
    fn dropped_interrupt_sender_interrupts_as_a_transaction_close() {
        let (sender, receiver) = broadcast::channel(1);
        let mut interrupt = ExecutionInterrupt::new(receiver);
        let mut cloned_interrupt = interrupt.clone();
        drop(sender);
        assert!(matches!(interrupt.check(), Some(InterruptType::TransactionClosed)));
        assert!(matches!(interrupt.check(), Some(InterruptType::TransactionClosed)));
        assert!(matches!(cloned_interrupt.check(), Some(InterruptType::TransactionClosed)));
    }

    #[test]
    fn uninterruptible_execution_is_never_interrupted() {
        assert!(ExecutionInterrupt::new_uninterruptible().check().is_none());
    }
}
