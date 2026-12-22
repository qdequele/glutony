//! Where a body is kept while a server sends it.
//!
//! A fetch may last for minutes, and what it holds in memory is taken from the other
//! activities of the worker. So a body that outgrows [`PART`] goes to a [`Spool`] as it
//! arrives, and is read back in one go once it is complete.

use meili_ingest_plugin_sdk::{MemoryLease, PluginError};

/// Size of the parts of a spooled body; all but the last are exactly this long.
pub const PART: usize = 8 * 1024 * 1024;

/// Keeps one body for the length of a run.
#[async_trait::async_trait]
pub trait Spool: std::fmt::Debug + Send + Sync {
    /// Start writing the body.
    async fn start(&self) -> Result<Box<dyn SpoolWriter>, PluginError>;

    /// What an earlier attempt of the run said about the complete body it left here
    /// ([`SpoolWriter::finish`]).
    async fn finished(&self) -> Result<Option<String>, PluginError>;

    /// Read the complete body, which counts in `memory`.
    async fn read(&self, memory: &MemoryLease) -> Result<Vec<u8>, PluginError>;
}

/// Writes a [`Spool`]. Dropped before it finished, it leaves nothing.
#[async_trait::async_trait]
pub trait SpoolWriter: Send {
    /// Append a part.
    async fn write(&mut self, part: Vec<u8>) -> Result<(), PluginError>;

    /// The body is complete. `about` is what a later attempt needs to know of it.
    async fn finish(self: Box<Self>, about: String) -> Result<(), PluginError>;
}
