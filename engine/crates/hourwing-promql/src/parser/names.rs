use regex::Regex;
use std::sync::LazyLock;

pub(super) fn is_name_start(c: char) -> bool {
    if c.is_ascii() {
        return c.is_ascii_alphabetic() || c == '_';
    }
    // PromQL uses the Unicode Letter category. Alphabetic also includes
    // some combining marks and letter numbers, which must stay quoted.
    static LETTER: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\A\p{L}\z").unwrap());
    LETTER.is_match(c.encode_utf8(&mut [0; 4])) || is_unicode_17_letter(c)
}

// Prometheus 3.16 uses Unicode 17. The locked regex tables use Unicode 16;
// these are the Letter code points added in Unicode 17.
fn is_unicode_17_letter(c: char) -> bool {
    matches!(
        c,
        '\u{088f}'
            | '\u{0c5c}'
            | '\u{0cdc}'
            | '\u{a7ce}'..='\u{a7cf}'
            | '\u{a7d2}'
            | '\u{a7d4}'
            | '\u{a7f1}'
            | '\u{10940}'..='\u{10959}'
            | '\u{10ec5}'..='\u{10ec7}'
            | '\u{11db0}'..='\u{11ddb}'
            | '\u{16ea0}'..='\u{16eb8}'
            | '\u{16ebb}'..='\u{16ed3}'
            | '\u{16ff2}'..='\u{16ff3}'
            | '\u{187f8}'..='\u{187ff}'
            | '\u{18d09}'..='\u{18d1e}'
            | '\u{18d80}'..='\u{18df2}'
            | '\u{1e6c0}'..='\u{1e6de}'
            | '\u{1e6e0}'..='\u{1e6e2}'
            | '\u{1e6e4}'..='\u{1e6e5}'
            | '\u{1e6e7}'..='\u{1e6ed}'
            | '\u{1e6f0}'..='\u{1e6f4}'
            | '\u{1e6fe}'..='\u{1e6ff}'
            | '\u{2b73a}'..='\u{2b73f}'
            | '\u{2cea2}'..='\u{2cead}'
            | '\u{323b0}'..='\u{33479}'
    )
}

pub(super) fn is_name_continue(c: char) -> bool {
    c == '.' || c.is_ascii_digit() || is_name_start(c)
}

/// Whether a label can be written unquoted in PromQL output.
pub fn valid_unquoted_label(name: &str) -> bool {
    let mut chars = name.chars();
    chars.next().is_some_and(is_name_start) && chars.all(is_name_continue)
}

/// Go's printable characters, as used by the Prometheus string formatter.
pub fn is_prometheus_printable(c: char) -> bool {
    if c.is_ascii() {
        return !c.is_ascii_control();
    }
    static PRINTABLE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\A[\p{L}\p{M}\p{N}\p{P}\p{S}]\z").unwrap());
    PRINTABLE.is_match(c.encode_utf8(&mut [0; 4]))
        || is_unicode_17_letter(c)
        || is_unicode_17_printable_nonletter(c)
}

// Marks, numbers, punctuation and symbols added to the Unicode 16 regex tables.
fn is_unicode_17_printable_nonletter(c: char) -> bool {
    matches!(
        c,
        '\u{1acf}'..='\u{1add}'
            | '\u{1ae0}'..='\u{1aeb}'
            | '\u{20c1}'
            | '\u{2b96}'
            | '\u{fbc3}'..='\u{fbd2}'
            | '\u{fd90}'..='\u{fd91}'
            | '\u{fdc8}'..='\u{fdce}'
            | '\u{10ed0}'..='\u{10ed8}'
            | '\u{10efa}'..='\u{10efb}'
            | '\u{11b60}'..='\u{11b67}'
            | '\u{11de0}'..='\u{11de9}'
            | '\u{16ff4}'..='\u{16ff6}'
            | '\u{1ccfa}'..='\u{1ccfc}'
            | '\u{1ceba}'..='\u{1ced0}'
            | '\u{1cee0}'..='\u{1cef0}'
            | '\u{1e6e3}'
            | '\u{1e6e6}'
            | '\u{1e6ee}'..='\u{1e6ef}'
            | '\u{1e6f5}'
            | '\u{1f6d8}'
            | '\u{1f777}'..='\u{1f77a}'
            | '\u{1f8d0}'..='\u{1f8d8}'
            | '\u{1fa54}'..='\u{1fa57}'
            | '\u{1fa8a}'
            | '\u{1fa8e}'
            | '\u{1fac8}'
            | '\u{1facd}'
            | '\u{1faea}'
            | '\u{1faef}'
            | '\u{1fbfa}'
    )
}

pub(super) fn is_special_number(name: &str) -> bool {
    name.eq_ignore_ascii_case("inf") || name.eq_ignore_ascii_case("nan")
}
