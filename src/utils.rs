use xxhash_rust::xxh3::xxh3_64;

#[inline]
pub fn prefetch<T>(value: &T) {
    #[cfg(target_arch = "x86_64")]
    // SAFETY: SSE is baseline on x86-64 and this reference points into
    // a live allocation. No pointer is retained after issuing the hint.
    unsafe {
        use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
        _mm_prefetch::<_MM_HINT_T0>(std::ptr::from_ref(value).cast());
    }
    #[cfg(not(target_arch = "x86_64"))]
    let _ = value;
}

pub fn hash(key: &[u8]) -> u64 {
    xxh3_64(key)
}

#[cfg(test)]
pub fn partition(key: &[u8], modulo: u64) -> u64 {
    partition_from_hash(hash(key), modulo)
}

pub fn partition_from_hash(h: u64, modulo: u64) -> u64 {
    (h ^ h.rotate_left(32)) % modulo
}

/// The high byte is shared by all ordinals of one key.
pub fn key_tag(key_hash: u64) -> u16 {
    (key_hash as u16) << 8
}

pub fn fingerprint(key_hash: u64, ordinal: u64) -> u16 {
    let mut buf = [0u8; 16];
    buf[..8].copy_from_slice(&key_hash.to_le_bytes());
    buf[8..].copy_from_slice(&ordinal.to_le_bytes());
    key_tag(key_hash) | (hash(&buf) as u16 & 0xff)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_v2_routing_and_fingerprint_bytes() {
        for h in [0, 1, 0x12345678abcdef90, u64::MAX] {
            for partitions in [1, 13, 64, 65535] {
                assert_eq!(
                    partition_from_hash(h, partitions),
                    (h ^ (h >> 32) ^ (h << 32)) % partitions
                );
            }
            for ordinal in [0u64, 1, 42, u64::MAX] {
                let pair = [h.to_le_bytes(), ordinal.to_le_bytes()].concat();
                assert_eq!(
                    fingerprint(h, ordinal).to_be_bytes(),
                    [h as u8, hash(&pair) as u8]
                );
            }
        }
    }
}
