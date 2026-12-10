use super::Confirmed;
use bytes::Bytes;
use hourwing::receipts::{verify_pair, BatchId, DurableReceipt, Instance, Placement};
use hourwing_engine::Error;

fn confirm_pair(
    admitted: Placement,
    active: Option<&Placement>,
    batch: &BatchId,
    receipts: [DurableReceipt; 2],
) -> Result<Confirmed, Error> {
    verify_pair(admitted, active, batch, receipts).map(|()| Confirmed(None))
}

#[cfg(test)]
mod tests;
