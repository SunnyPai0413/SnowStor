//! Identifier helpers: ULIDs and UUID v4 identifiers for entities.

use std::time::{SystemTime, UNIX_EPOCH};

use crate::error::{CoreError, CoreResult};

/// Canonical Crockford Base32 alphabet used by ULIDs.
const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

/// Length of a canonical ULID string.
pub const ULID_LEN: usize = 26;

/// Generate a 26-character canonical ULID: 48-bit millisecond timestamp plus
/// 80 random bits sourced from a UUID v4 without adding an external crate.
pub fn generate_ulid() -> String {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0);

    // UUID v4 bytes 6 and 8 carry version/variant bits; bytes 0..6 and 9..13
    // are 10 uniformly random bytes (80 random bits).
    let uuid = uuid::Uuid::new_v4();
    let bytes = uuid.as_bytes();
    let mut randomness = [0u8; 10];
    randomness[0..6].copy_from_slice(&bytes[0..6]);
    randomness[6..10].copy_from_slice(&bytes[9..13]);

    encode_ulid(millis, &randomness)
}

fn encode_ulid(millis: u64, randomness: &[u8; 10]) -> String {
    let mut value: u128 = ((millis & 0xFFFF_FFFF_FFFF) as u128) << 80;
    for (index, byte) in randomness.iter().enumerate() {
        value |= (*byte as u128) << (8 * (9 - index));
    }

    let mut output = [0u8; ULID_LEN];
    let mut remaining = value;
    for slot in output.iter_mut().rev() {
        *slot = CROCKFORD[(remaining & 31) as usize];
        remaining >>= 5;
    }
    String::from_utf8(output.to_vec()).expect("Crockford alphabet is ASCII")
}

/// Validate a canonical 26-character uppercase Crockford Base32 ULID.
///
/// Rejects wrong lengths, lowercase or excluded letters (`I`, `L`, `O`, `U`),
/// and first characters outside `0..=7` (which would overflow 128 bits).
pub fn validate_ulid(value: &str) -> CoreResult<()> {
    if value.len() != ULID_LEN {
        return Err(CoreError::InvalidUlid);
    }
    let bytes = value.as_bytes();
    if !matches!(bytes[0], b'0'..=b'7') {
        return Err(CoreError::InvalidUlid);
    }
    if !bytes.iter().all(|byte| CROCKFORD.contains(byte)) {
        return Err(CoreError::InvalidUlid);
    }
    Ok(())
}

/// Return whether `value` is a valid canonical ULID.
pub fn is_valid_ulid(value: &str) -> bool {
    validate_ulid(value).is_ok()
}

/// Decode the 48-bit millisecond timestamp embedded in a valid ULID.
pub fn ulid_timestamp_millis(value: &str) -> CoreResult<u64> {
    validate_ulid(value)?;
    let mut millis: u64 = 0;
    for byte in value.as_bytes().iter().take(10) {
        let index = CROCKFORD
            .iter()
            .position(|candidate| candidate == byte)
            .ok_or(CoreError::InvalidUlid)? as u64;
        millis = (millis << 5) | index;
    }
    Ok(millis)
}

/// Generate a lowercase hyphenated UUID v4 string.
pub fn generate_uuid_v4() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// Generate a fresh UUID v4 entity identifier.
pub fn new_entity_id() -> String {
    generate_uuid_v4()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn generated_ulids_are_valid_unique_and_time_ordered() {
        let before = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;
        let mut seen = HashSet::new();
        for _ in 0..200 {
            let ulid = generate_ulid();
            assert_eq!(ulid.len(), ULID_LEN);
            assert_eq!(validate_ulid(&ulid), Ok(()));
            assert!(is_valid_ulid(&ulid));
            assert!(matches!(ulid.as_bytes()[0], b'0'..=b'7'));
            assert!(ulid.bytes().all(|byte| CROCKFORD.contains(&byte)));
            assert!(seen.insert(ulid.clone()), "ULID collision: {ulid}");

            let millis = ulid_timestamp_millis(&ulid).unwrap();
            assert!(millis >= before, "timestamp {millis} older than {before}");
            assert!(
                millis <= before + 60_000,
                "timestamp {millis} far in future"
            );
        }
        assert_eq!(seen.len(), 200);
    }

    #[test]
    fn known_ulid_vector_is_valid_and_decodes_timestamp() {
        let known = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
        assert_eq!(validate_ulid(known), Ok(()));
        assert_eq!(ulid_timestamp_millis(known).unwrap(), 1_469_922_850_259);
    }

    #[test]
    fn rejects_malformed_ulids() {
        let invalid = [
            "",
            "01ARZ3NDEKTSV4RRFFQ69G5FA",   // 25 chars
            "01ARZ3NDEKTSV4RRFFQ69G5FAVV", // 27 chars
            "01arz3ndektsv4rrffq69g5fav",  // lowercase
            "01ARZ3NDEKTSV4RRFFQ69G5FAI",  // I excluded
            "01ARZ3NDEKTSV4RRFFQ69G5FAL",  // L excluded
            "01ARZ3NDEKTSV4RRFFQ69G5FAO",  // O excluded
            "01ARZ3NDEKTSV4RRFFQ69G5FAU",  // U excluded
            "81ARZ3NDEKTSV4RRFFQ69G5FAV",  // first char > 7
            "Z1ARZ3NDEKTSV4RRFFQ69G5FAV",  // first char > 7
            "01ARZ3NDEKTSV4RRFFQ69G5FA-",  // invalid character
            "01ARZ3NDEKTSV4RRFFQ69G5FA ",  // trailing space
            " 1ARZ3NDEKTSV4RRFFQ69G5FAV",  // leading space
            "01ARZ3NDEKTSV4RRFFQ69G5FéV",  // non-ASCII
        ];
        for value in invalid {
            assert_eq!(
                validate_ulid(value),
                Err(CoreError::InvalidUlid),
                "expected invalid ULID: {value:?}"
            );
            assert!(!is_valid_ulid(value));
            assert_eq!(ulid_timestamp_millis(value), Err(CoreError::InvalidUlid));
        }
    }

    #[test]
    fn uuid_v4_identifiers_are_valid_and_unique() {
        let mut seen = HashSet::new();
        for _ in 0..50 {
            for id in [generate_uuid_v4(), new_entity_id()] {
                let parsed = uuid::Uuid::parse_str(&id).unwrap();
                assert_eq!(parsed.get_version_num(), 4);
                assert_eq!(id.len(), 36);
                assert!(seen.insert(id));
            }
        }
        assert_eq!(seen.len(), 100);
    }
}
