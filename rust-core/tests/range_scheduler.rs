use p2p_core::{RangeScheduler, TransferError};
use uuid::Uuid;

#[test]
fn partitions_file_without_gaps_or_overlaps_and_balances_sources() -> Result<(), TransferError> {
    let peers = [Uuid::from_u128(1), Uuid::from_u128(2), Uuid::from_u128(3)];
    let scheduler = RangeScheduler::new(25, 10, &peers, [])?;
    let ranges = scheduler.pending_ranges();
    assert_eq!(ranges.len(), 3);
    assert_eq!((ranges[0].offset, ranges[0].length), (0, 10));
    assert_eq!((ranges[1].offset, ranges[1].length), (10, 10));
    assert_eq!((ranges[2].offset, ranges[2].length), (20, 5));
    assert_ne!(ranges[0].peer_id, ranges[1].peer_id);
    assert_ne!(ranges[1].peer_id, ranges[2].peer_id);
    assert_eq!(ranges.iter().map(|range| range.length).sum::<u64>(), 25);
    Ok(())
}

#[test]
fn excludes_completed_ranges_and_accounts_partial_chunk_bytes() -> Result<(), TransferError> {
    let peers = [Uuid::from_u128(1)];
    let scheduler = RangeScheduler::new(25, 10, &peers, [0, 2])?;
    assert_eq!(scheduler.completed_ranges(), 2);
    assert_eq!(scheduler.completed_bytes(), 15);
    assert_eq!(scheduler.pending_ranges().iter().map(|range| range.index).collect::<Vec<_>>(), vec![1]);
    Ok(())
}

#[test]
fn reassigns_failed_source_and_never_reassigns_completed_range() -> Result<(), TransferError> {
    let peers = [Uuid::from_u128(1), Uuid::from_u128(2)];
    let mut scheduler = RangeScheduler::new(20, 10, &peers, [])?;
    let reassigned = scheduler.retry_on(0, peers[0], &peers)?;
    assert_eq!(reassigned.peer_id, peers[1]);
    scheduler.mark_completed(0)?;
    assert_eq!(scheduler.retry_on(0, peers[1], &peers).unwrap_err().code(), "RANGE_ALREADY_COMPLETED");
    Ok(())
}

#[test]
fn rejects_invalid_ranges_and_empty_sources() {
    assert_eq!(RangeScheduler::new(1, 0, &[Uuid::new_v4()], []).unwrap_err().code(), "INVALID_ARGUMENT");
    assert_eq!(RangeScheduler::new(1, 1, &[], []).unwrap_err().code(), "INVALID_ARGUMENT");
    assert_eq!(RangeScheduler::new(1, 1, &[Uuid::new_v4()], [1]).unwrap_err().code(), "INVALID_ARGUMENT");
}

#[test]
fn zero_byte_file_has_no_ranges() -> Result<(), TransferError> {
    let scheduler = RangeScheduler::new(0, 4, &[Uuid::new_v4()], [])?;
    assert_eq!(scheduler.total_ranges(), 0);
    assert!(scheduler.pending_ranges().is_empty());
    Ok(())
}
