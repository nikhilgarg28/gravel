//! crc32fast 1.5 uses PCLMUL on x86 only at 128 bytes and above.
//! A short record can still use that path without changing its on-disk
//! IEEE CRC. With the same length, the XOR of two CRCs is independent
//! of their common prefix. Compare the message with all-zero bytes:
//! crc(msg) ^ crc(zeros[n]) == crc(left_pad(msg, 128)) ^ crc(zeros[128]).

#[cfg(target_arch = "x86_64")]
static CORRECTION: std::sync::LazyLock<[u32; 128]> = std::sync::LazyLock::new(|| {
    let zero = [0; 128];
    let full = crc32fast::hash(&zero);
    std::array::from_fn(|n| crc32fast::hash(&zero[..n]) ^ full)
});

#[inline]
pub(super) fn hash(bytes: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    if (32..128).contains(&bytes.len())
        && is_x86_feature_detected!("pclmulqdq")
        && is_x86_feature_detected!("sse4.1")
    {
        let mut buf = [0; 128];
        buf[128 - bytes.len()..].copy_from_slice(bytes);
        return crc32fast::hash(&buf) ^ CORRECTION[bytes.len()];
    }
    crc32fast::hash(bytes)
}

#[cfg(test)]
#[test]
fn agrees_with_wire_crc_at_every_short_length_and_alignment() {
    let data: Vec<u8> = (0..320u64)
        .map(|i| xxhash_rust::xxh3::xxh3_64(&i.to_le_bytes()) as u8)
        .collect();
    for start in 0..64 {
        for n in 0..=256 {
            let bytes = &data[start..start + n];
            assert_eq!(hash(bytes), crc32fast::hash(bytes));
        }
    }
}
