use std::collections::{HashMap, HashSet};
use uuid::Uuid;

use super::TransferError;

/// A half-open byte interval assigned to one source peer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransferRange {
    pub index: usize,
    pub offset: u64,
    pub length: u64,
    pub peer_id: Uuid,
}

/// Deterministic range planner for multi-source downloads.
///
/// Each range is assigned to exactly one eligible peer. Callers may retry an
/// unfinished range with another peer after a source failure; completed ranges
/// are never reassigned.
#[derive(Clone, Debug)]
pub struct RangeScheduler {
    total_bytes: u64,
    chunk_bytes: u64,
    ranges: Vec<TransferRange>,
    completed: HashSet<usize>,
}

impl RangeScheduler {
    pub fn new(
        total_bytes: u64,
        chunk_bytes: u64,
        peers: &[Uuid],
        completed_ranges: impl IntoIterator<Item = usize>,
    ) -> Result<Self, TransferError> {
        if peers.is_empty() || peers.len() > 16 {
            return Err(TransferError::new(
                "INVALID_ARGUMENT",
                "Between 1 and 16 source peers are required.",
            ));
        }
        if chunk_bytes == 0 || chunk_bytes > 16 * 1024 * 1024 {
            return Err(TransferError::new("INVALID_ARGUMENT", "Invalid transfer range size."));
        }
        let mut unique = Vec::new();
        for peer in peers {
            if !unique.contains(peer) {
                unique.push(*peer);
            }
        }
        let count = total_bytes / chunk_bytes + u64::from(total_bytes % chunk_bytes != 0);
        if count > 1_000_000 {
            return Err(TransferError::new("FILE_TOO_LARGE", "The file requires too many transfer ranges."));
        }
        let completed: HashSet<usize> = completed_ranges.into_iter().collect();
        if completed.iter().any(|index| *index as u64 >= count) {
            return Err(TransferError::new("INVALID_ARGUMENT", "A completed range index is outside the file."));
        }

        let mut ranges = Vec::with_capacity(count as usize);
        let mut peer_load = vec![0_u64; unique.len()];
        for index in 0..count as usize {
            let offset = index as u64 * chunk_bytes;
            let length = (total_bytes - offset).min(chunk_bytes);
            let peer_index = peer_load.iter().enumerate()
                .min_by_key(|(index, load)| (**load, *index))
                .map(|(index, _)| index)
                .unwrap_or(0);
            peer_load[peer_index] += length;
            ranges.push(TransferRange { index, offset, length, peer_id: unique[peer_index] });
        }
        Ok(Self { total_bytes, chunk_bytes, ranges, completed })
    }

    pub fn total_bytes(&self) -> u64 { self.total_bytes }
    pub fn chunk_bytes(&self) -> u64 { self.chunk_bytes }
    pub fn total_ranges(&self) -> usize { self.ranges.len() }
    pub fn completed_ranges(&self) -> usize { self.completed.len() }
    pub fn completed_bytes(&self) -> u64 {
        self.completed.iter().map(|index| self.ranges[*index].length).sum()
    }

    pub fn pending_ranges(&self) -> Vec<TransferRange> {
        self.ranges.iter().filter(|range| !self.completed.contains(&range.index)).cloned().collect()
    }

    pub fn mark_completed(&mut self, index: usize) -> Result<(), TransferError> {
        if index >= self.ranges.len() {
            return Err(TransferError::new("INVALID_ARGUMENT", "Transfer range index is outside the file."));
        }
        self.completed.insert(index);
        Ok(())
    }

    /// Reassigns an unfinished range to a different eligible source.
    pub fn retry_on(&mut self, index: usize, failed_peer: Uuid, candidates: &[Uuid]) -> Result<TransferRange, TransferError> {
        if index >= self.ranges.len() {
            return Err(TransferError::new("INVALID_ARGUMENT", "Transfer range index is outside the file."));
        }
        if self.completed.contains(&index) {
            return Err(TransferError::new("RANGE_ALREADY_COMPLETED", "A completed range cannot be reassigned."));
        }
        let mut unique = Vec::new();
        for peer in candidates {
            if *peer != failed_peer && !unique.contains(peer) {
                unique.push(*peer);
            }
        }
        if unique.is_empty() {
            return Err(TransferError::new("PEER_NOT_CONNECTED", "No alternate source is available for this range."));
        }
        let mut loads: HashMap<Uuid, u64> = HashMap::new();
        for range in self.pending_ranges() {
            if range.index != index {
                *loads.entry(range.peer_id).or_default() += range.length;
            }
        }
        let peer = unique.into_iter().min_by_key(|peer| (loads.get(peer).copied().unwrap_or(0), *peer)).unwrap();
        self.ranges[index].peer_id = peer;
        Ok(self.ranges[index].clone())
    }
}
