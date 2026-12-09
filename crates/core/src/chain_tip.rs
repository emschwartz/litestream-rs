//! The WAL's running frame checksum at a level-0 file's end, which lsr writes into the LTX
//! header's node id (docs/decisions/D449.md).
//!
//! SQLite chains each frame's checksum from the frame before it back to the WAL header, so the
//! value at a file's end commits to every frame of the generation up to there. A boot that finds
//! the file's own range byte for byte in the WAL but another checksum at its end knows an earlier
//! frame was rewritten: a power loss dropped it and the application wrote other bytes in its
//! place (issue #12). Go never sets the node id, and a node id of 0 claims nothing, so a file Go
//! or an older lsr wrote falls back to comparing the staged files below it.

use lsr_wal::WalChecksum;

/// The node id that records `sum`: the first accumulator in the high half.
pub(crate) fn node_id(sum: WalChecksum) -> u64 {
    let [a, b, c, d] = sum.s0().to_be_bytes();
    let [e, f, g, h] = sum.s1().to_be_bytes();
    u64::from_be_bytes([a, b, c, d, e, f, g, h])
}

/// The checksum a file's node id records; `None` for 0, which claims nothing.
pub(crate) fn claimed(node_id: u64) -> Option<WalChecksum> {
    let [a, b, c, d, e, f, g, h] = node_id.to_be_bytes();
    (node_id != 0).then(|| {
        WalChecksum::new(
            u32::from_be_bytes([a, b, c, d]),
            u32::from_be_bytes([e, f, g, h]),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn a_nonzero_checksum_reads_back_as_written(s0 in any::<u32>(), s1 in any::<u32>()) {
            let sum = WalChecksum::new(s0, s1);
            let read = claimed(node_id(sum));
            prop_assert_eq!(read, (sum != WalChecksum::ZERO).then_some(sum));
        }
    }
}
