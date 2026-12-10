use crate::parser::StringLiteral;
use crate::InstantSample;
use std::cmp::Ordering;

mod pdq;

pub(super) fn by_labels(samples: &mut [InstantSample], names: &[&StringLiteral], descending: bool) {
    pdq::sort(samples, |a, b| {
        for name in names {
            let left = a.labels.get(name.as_bytes()).map_or("", String::as_str);
            let right = b.labels.get(name.as_bytes()).map_or("", String::as_str);
            if left != right {
                return natural_less(left, right) != descending;
            }
        }
        let order = a.labels.cmp(&b.labels);
        if descending {
            order.is_gt()
        } else {
            order.is_lt()
        }
    });
}

// The pinned natsort comparator treats empty strings and differently spelled
// equal numeric chunks asymmetrically. Its callers test exact equality first.
fn natural_less(mut left: &str, mut right: &str) -> bool {
    while !left.is_empty() && !right.is_empty() {
        let (a, rest_a) = next_chunk(left);
        let (b, rest_b) = next_chunk(right);
        let order = if a == b {
            Ordering::Equal
        } else if let (Ok(x), Ok(y)) = (a.parse::<i64>(), b.parse::<i64>()) {
            x.cmp(&y)
        } else {
            a.cmp(b)
        };
        if !order.is_eq() {
            return order.is_lt();
        }
        if rest_a.is_empty() {
            return true;
        }
        (left, right) = (rest_a, rest_b);
    }
    false
}

fn next_chunk(value: &str) -> (&str, &str) {
    let digits = value.as_bytes()[0].is_ascii_digit();
    let end = value.bytes().position(|b| b.is_ascii_digit() != digits);
    value.split_at(end.unwrap_or(value.len()))
}
