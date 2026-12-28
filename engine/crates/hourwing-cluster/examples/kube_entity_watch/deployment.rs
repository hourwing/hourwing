// SPDX-License-Identifier: Apache-2.0
//! Opt-in host adapter for a finite offline LIST/WATCH capture and one
//! local pool. The host authenticates the exact bytes, including every
//! relist and Binding, under the grant's immutable issuer. It attests common
//! progress across the four watches on the sample clock as in import.rs.
//! Neither these claims nor grants, routes or committed cuts follow from
//! the JSON. Each tablet keeps its own cut, with no common snapshot claim.

#[path = "import.rs"]
pub mod import;

use hourwing_cluster::entity_context::deployment::{
    DeploymentContext, DeploymentGrant, DeploymentGraph, DeploymentQuery,
};
use hourwing_cluster::entity_context::ContextError;
use hourwing_faultfs::Fs;
use hourwing_tablet_contract::series::entity::EntityScope;
use hourwing_tablet_contract::Clock;
use hourwing_tablet_store::PersistentTabletPool;

#[derive(Debug, PartialEq)]
pub enum Error {
    Import(import::Error),
    Context(ContextError),
}

#[derive(Clone, Copy)]
pub struct Capture<'a> {
    pub bytes: &'a [u8],
    /// Import index build allowance. The native input, visit and path caps
    /// still apply. Decoded objects and replay state are separate.
    pub history_bytes: usize,
}

/// The authenticated caller and host grant are independent of the capture.
/// Replay once in import_watch's placement mode. The request budget (including
/// timeout) covers one subsequent query across all days, tablets and metrics.
/// page_bytes controls the query's paged history layout.
///
/// Only a complete graph reaches consume. Inspect it here or return an owned
/// projection. Empty scans and deployment history gaps are independent.
pub fn with_deployment<F: Fs, C: Clock, R>(
    pool: &PersistentTabletPool<F, C>,
    grant: DeploymentGrant<'_>,
    page_bytes: usize,
    capture: Capture<'_>,
    caller: EntityScope<'_>,
    request: DeploymentQuery<'_>,
    consume: impl for<'a> FnOnce(DeploymentGraph<'a>) -> R,
) -> Result<R, Error> {
    if caller != grant.owner {
        return Err(Error::Context(ContextError::Forbidden));
    }
    import::with_history(
        grant.owner,
        capture.bytes,
        capture.history_bytes,
        None,
        |history, _, placements| {
            drop(history);
            let batches = [placements];
            let context = DeploymentContext::register(pool, grant, &batches, page_bytes)?;
            context.query(caller, request).map(consume)
        },
    )
    .map_err(Error::Import)?
    .map_err(Error::Context)
}
