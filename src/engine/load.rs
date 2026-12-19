//! Loads (`collection.load`): new rows given column by column, written by
//! the storage as they come ([`crate::storage::load`]) and committed at once
//! by [`EngineLoad::finish`], with the checks of a `load` stage.
#![cfg_attr(rustfmt, rustfmt_skip)]

use std::sync::Arc;

use super::{changes::Changes, execute::unsupported, storage_engine_error, Engine, EngineError, EngineResult};
use crate::{memory::{MemoryClass, MemoryGovernor}, query::{DocumentScope, ExecutionError}, storage::{CollectionId, ColumnBatch, CommitResult, StorageEngine, StorageLoad}};

/// A load in progress, see [`Engine::load`].
pub struct EngineLoad {
    load: Box<dyn StorageLoad>,
    storage: Arc<dyn StorageEngine>,
    changes: Arc<Changes>,
    governor: MemoryGovernor,
    collection: String,
    scope: Option<DocumentScope>,
    /// The collection's change before the load, to attribute it to the Place.
    before: Option<u64>,
}

impl std::fmt::Debug for EngineLoad {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.debug_struct("EngineLoad").field("collection", &self.collection).finish_non_exhaustive() }
}

impl Engine {
    /// Starts a load into the user collection `collection`. In `scope`, its
    /// rows get the scope's fields and must stay within its filters, as the
    /// rows of a scoped `load`.
    pub fn load(&self, collection: &str, scope: Option<DocumentScope>) -> EngineResult<EngineLoad> {
        if collection.starts_with('_') {
            return Err(unsupported("collection.load", "a load writes user collections only"));
        }
        let id = CollectionId::parse(collection).map_err(storage_engine_error)?;
        Ok(EngineLoad {
            before: Changes::changed(self.storage.as_ref(), collection),
            load: crate::storage::load(Arc::clone(&self.storage), &id).map_err(storage_engine_error)?,
            storage: Arc::clone(&self.storage), changes: Arc::clone(&self.changes), governor: self.memory_governor.clone(), collection: collection.to_owned(), scope,
        })
    }
}

impl EngineLoad {
    /// Adds the rows of `batch`, held under the import memory while the storage takes them.
    pub fn push(&mut self, mut batch: ColumnBatch) -> EngineResult<()> {
        let columns = &batch.columns;
        let bytes = crate::helpers::on_threads(columns.len(), &|at| Ok::<_, ()>(columns[at].1.bytes())).map_or(0, |sizes| sizes.iter().sum::<usize>());
        let _reservation = self.governor.reserve(MemoryClass::Import, bytes.saturating_mul(2)).map_err(|error| EngineError::execution(ExecutionError::memory_limit("collection.load", error)))?;
        if let Some(scope) = &self.scope {
            scope.enforce_columns(&self.collection, &mut batch).map_err(|message| EngineError::execution(ExecutionError::evaluation(message)))?;
        }
        self.load.push(batch).map_err(storage_engine_error)
    }

    /// Commits every row pushed; the change is attributed to the scope's Place.
    pub fn finish(self) -> EngineResult<CommitResult> {
        let commit = self.load.finish().map_err(storage_engine_error)?;
        self.changes.record(self.storage.as_ref(), &self.collection, self.scope.as_ref().map(DocumentScope::place_id), self.before);
        Ok(commit)
    }
}
