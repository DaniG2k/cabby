//! Random URL-friendly IDs (go-nanoid `Nanoid(size)`).

/// go-nanoid's alphabet: 64 URL-safe characters, so a random byte's low six
/// bits pick one with equal odds.
const ALPHABET: &[u8; 64] = b"_-0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";

/// A random URL-friendly ID of `size` characters (go-nanoid `Nanoid(size)`).
/// Upstream ignores generator errors at these call sites (the ID is then
/// empty); the OS generator does not fail in practice.
pub fn nanoid(size: usize) -> String {
    try_nanoid(size).unwrap_or_default()
}

/// [`nanoid`], or the generator's error for callers that return it.
pub fn try_nanoid(size: usize) -> Result<String, getrandom::Error> {
    let mut bytes = vec![0u8; size];
    getrandom::fill(&mut bytes)?;
    Ok(bytes.iter().map(|b| char::from(ALPHABET[usize::from(b & 63)])).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_have_the_size_asked_and_the_url_alphabet() {
        for size in [0, 3, 6, 21, 100] {
            let id = nanoid(size);
            assert_eq!(size, id.len());
            assert!(id.bytes().all(|b| ALPHABET.contains(&b)), "{id}");
        }
    }

    #[test]
    fn ids_are_random() {
        assert_ne!(nanoid(21), nanoid(21));
    }
}
