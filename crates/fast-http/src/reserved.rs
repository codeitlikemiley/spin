//! Request headers Spin reserves for itself.
//!
//! Spin adds `spin-*` headers that describe the matched route and the client. A guest must be
//! able to trust them, so a header of the same name sent by the client is never passed through
//! under that name. Like the standard server (`prepare_request_headers` in `spin-trigger-http`),
//! every fast path keeps it as `client-provided-<name>`.

/// What is put in front of the name of a client-supplied reserved header.
pub(crate) const CLIENT_PROVIDED: &str = "client-provided-";

/// Whether `name` is one of the header names Spin sets itself, in any letter case.
pub(crate) fn is_reserved(name: &[u8]) -> bool {
    const EXACT: [&[u8]; 7] = [
        b"full-url",
        b"path-info",
        b"matched-route",
        b"component-route",
        b"raw-component-route",
        b"base-path",
        b"client-addr",
    ];
    const WILDCARD: &[u8] = b"path-match-";

    let Some(rest) = name
        .split_at_checked(5)
        .and_then(|(prefix, rest)| prefix.eq_ignore_ascii_case(b"spin-").then_some(rest))
    else {
        return false;
    };
    rest.get(..WILDCARD.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(WILDCARD))
        || EXACT.iter().any(|exact| rest.eq_ignore_ascii_case(exact))
}

/// The lines of a raw `name: value\r\n` header block, each with its terminator.
fn lines(block: &[u8]) -> impl Iterator<Item = &[u8]> {
    let mut rest = block;
    std::iter::from_fn(move || {
        if rest.is_empty() {
            return None;
        }
        let end = memchr::memchr(b'\n', rest).map_or(rest.len(), |at| at + 1);
        let (line, tail) = rest.split_at(end);
        rest = tail;
        Some(line)
    })
}

fn is_reserved_line(line: &[u8]) -> bool {
    memchr::memchr(b':', line).is_some_and(|colon| is_reserved(&line[..colon]))
}

/// The length of `block` once [`copy_renaming`] has renamed its reserved headers.
pub(crate) fn renamed_len(block: &[u8]) -> usize {
    let reserved = lines(block).filter(|line| is_reserved_line(line)).count();
    block.len() + reserved * CLIENT_PROVIDED.len()
}

/// Copies a raw header block into `dst`, renaming each reserved header a client sent.
///
/// `dst` must be [`renamed_len`] bytes long.
pub(crate) fn copy_renaming(block: &[u8], dst: &mut [u8]) {
    if dst.len() == block.len() {
        // Nothing to rename: the common case, one copy.
        dst.copy_from_slice(block);
        return;
    }
    let mut at = 0;
    let mut put = |bytes: &[u8]| {
        dst[at..at + bytes.len()].copy_from_slice(bytes);
        at += bytes.len();
    };
    for line in lines(block) {
        if is_reserved_line(line) {
            put(CLIENT_PROVIDED.as_bytes());
        }
        put(line);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn renamed(block: &[u8]) -> Vec<u8> {
        let mut dst = vec![0; renamed_len(block)];
        copy_renaming(block, &mut dst);
        dst
    }

    #[test]
    fn names_spin_sets_are_reserved_in_any_case() {
        for name in [
            "spin-full-url",
            "spin-path-info",
            "spin-matched-route",
            "spin-component-route",
            "spin-raw-component-route",
            "spin-base-path",
            "spin-client-addr",
            "SPIN-Client-Addr",
            "spin-path-match-id",
            "Spin-Path-Match-",
        ] {
            assert!(is_reserved(name.as_bytes()), "{name}");
        }
        for name in [
            "",
            "spin",
            "spin-",
            "spin-other",
            "x-spin-client-addr",
            "host",
        ] {
            assert!(!is_reserved(name.as_bytes()), "{name}");
        }
    }

    #[test]
    fn a_block_without_reserved_headers_is_copied_as_is() {
        let block = b"Host: example.com\r\nAccept: */*\r\n";
        assert_eq!(renamed_len(block), block.len());
        assert_eq!(renamed(block), block);
    }

    #[test]
    fn reserved_headers_from_the_client_are_renamed() {
        assert_eq!(
            renamed(b"Host: a\r\nSpin-Client-Addr: 6.6.6.6\r\nspin-path-match-id: 1\r\nX: y\r\n"),
            b"Host: a\r\nclient-provided-Spin-Client-Addr: 6.6.6.6\r\nclient-provided-spin-path-match-id: 1\r\nX: y\r\n"
        );
        // A value that mentions a reserved name is not a reserved header.
        let block = b"X-Note: spin-client-addr: 1\r\n";
        assert_eq!(renamed(block), block);
        // The last line need not be terminated.
        assert_eq!(
            renamed(b"spin-base-path: /x"),
            b"client-provided-spin-base-path: /x"
        );
    }
}
