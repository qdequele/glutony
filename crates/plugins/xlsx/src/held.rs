//! Memory a workbook takes while it is open, on top of the cells read from it.

use meili_ingest_plugin_sdk::{DecodeBudget, MemoryLease, PluginError};

/// The lease grows by at least this much at a time, so that it is not locked for every
/// element of a part.
const STEP: u64 = 1024 * 1024;

/// What the parser holds until the workbook is dropped, taken from the step's memory and
/// given back with this value: exactly what was taken, whatever else the step holds.
pub(crate) struct Held {
    lease: MemoryLease,
    bytes: u64,
    leased: u64,
}

impl Held {
    pub fn new(lease: MemoryLease) -> Self {
        Self {
            lease,
            bytes: 0,
            leased: 0,
        }
    }

    /// Take `bytes` more. Fails when all of it does not fit `budget`, which is only
    /// consulted: this memory is freed before the step ends.
    pub fn add(&mut self, budget: &DecodeBudget, bytes: u64) -> Result<(), PluginError> {
        self.bytes = self.bytes.saturating_add(bytes);
        budget.check_memory(self.bytes)?;
        if self.bytes > self.leased {
            let more = (self.bytes - self.leased).max(STEP);
            self.lease.grow_blocking(more)?;
            self.leased += more;
        }
        Ok(())
    }

    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        self.lease.shrink(self.leased);
    }
}
