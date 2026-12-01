//! Deterministic message payloads shared with `interop/java/InteropPublisher.java` and
//! `InteropSubscriber.java`: message `i` of length `len >= 8` holds `i` as a little-endian
//! i64 followed by bytes `(i + j) & 0xff` for `j` in `8..len`.

/// Builds message `index` of `length` bytes (at least 8).
pub fn message(index: i64, length: usize) -> Vec<u8> {
    let length = length.max(8);
    let mut b = vec![0u8; length];
    b[..8].copy_from_slice(&index.to_le_bytes());
    for (j, byte) in b.iter_mut().enumerate().skip(8) {
        *byte = (index as usize).wrapping_add(j) as u8;
    }
    b
}

/// Checks `bytes` is message `expected` and returns an error describing the mismatch.
pub fn check(expected: i64, bytes: &[u8]) -> Result<(), String> {
    if bytes.len() < 8 {
        return Err(format!("message {expected}: length {} < 8", bytes.len()));
    }
    let index = i64::from_le_bytes(bytes[..8].try_into().expect("8 bytes"));
    if index != expected {
        return Err(format!("expected message {expected}, got {index}"));
    }
    for (j, byte) in bytes.iter().enumerate().skip(8) {
        if *byte != (index as usize).wrapping_add(j) as u8 {
            return Err(format!("message {index}: wrong byte at {j}"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip() {
        let m = message(300, 40);
        assert_eq!(m.len(), 40);
        assert_eq!(check(300, &m), Ok(()));
        assert!(check(301, &m).is_err());
        let mut bad = m.clone();
        bad[20] ^= 1;
        assert!(check(300, &bad).is_err());
    }
}
