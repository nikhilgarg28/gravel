use xxhash_rust::xxh3::xxh3_64;

// we use xxh3_64 to hash the key
pub fn hash(key: &[u8]) -> u64 {
    xxh3_64(key.as_ref())
}

/// Partition the key into a range of 0..modulo
/// This uses variant of regular key hash and isn't correlated
/// with the regular hash.
pub fn partition(key: &[u8], modulo: u64) -> u64 {
    let h = hash(key);
    // xor lower 32 bits with higher 32 bits and vice versa
    let lower = h & 0xffffffff;
    let higher = h >> 32;
    let phash = h ^ ((higher << 32) | lower);
    phash % modulo
}

pub fn fingerprint(keyhash: u64, ordinal: u64) -> (u16, u16) {
    // fp1 is the lower 16 bits of the key hash
    let fp1 = keyhash & 0xffff;
    // fp2 is the lower 16 bits of the hash of (keyhash, ordinal)
    let mut buf = vec![0u8; 16];
    buf[0..8].copy_from_slice(&keyhash.to_le_bytes());
    buf[8..16].copy_from_slice(&ordinal.to_le_bytes());
    let fp2 = hash(&buf) & 0xffff;
    (fp1 as u16, fp2 as u16)
}
