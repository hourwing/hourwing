use super::group_key;
use crate::annotations::AnnotationSink;
use crate::histogram::float;
use crate::parser::Grouping;
use crate::{Error, InstantSample, Labels, Result, Value};
use std::collections::HashMap;
use xxhash_rust::xxh64::Xxh64;

pub(super) fn scalar_parameter(parameter: Option<Value>) -> Result<f64> {
    parameter
        .ok_or_else(|| Error::new("missing sampling parameter"))?
        .scalar()
}

/// Validate the entire parameter grid before selecting any samples.
pub(crate) fn validate_limit_parameters(
    op: &str,
    values: impl IntoIterator<Item = f64>,
    annotations: &mut AnnotationSink<'_>,
) -> Result<()> {
    let mut min = f64::INFINITY;
    let mut max = f64::NEG_INFINITY;
    let mut nan = false;
    for value in values {
        min = crate::math::min(min, value);
        max = crate::math::max(max, value);
        nan |= value.is_nan();
    }
    if op == "limitk" {
        if max < 1.0 {
            return Ok(());
        }
        if nan {
            return Err(Error::new("Parameter value is NaN"));
        }
        if min <= i64::MIN as f64 {
            return Err(Error::new(format!(
                "Scalar value {} underflows int64",
                format_parameter(min)
            )));
        }
        if max >= i64::MAX as f64 {
            return Err(Error::new(format!(
                "Scalar value {} overflows int64",
                format_parameter(max)
            )));
        }
    } else {
        if nan {
            return Err(Error::new("Ratio value is NaN"));
        }
        for (value, cap) in [(max, 1.0), (min, -1.0)] {
            if value * cap > 1.0 {
                annotations.warning(format_args!(
                    "ratio value should be between -1 and 1, got {}, capping to {cap}",
                    format_parameter(value)
                ));
            }
        }
    }
    Ok(())
}

fn format_parameter(value: f64) -> String {
    // The caller only formats values outside [-1, 1]. Go's shortest %g
    // switches to scientific notation at 1e6 and rounds ties to even.
    let text = super::format_float(value);
    if !value.is_finite() || value.abs() < 1e6 {
        return text;
    }
    let (sign, unsigned) = text
        .strip_prefix('-')
        .map_or(("", text.as_str()), |unsigned| ("-", unsigned));
    let exponent = unsigned.find('.').unwrap_or(unsigned.len()) - 1;
    let digits = unsigned.replace('.', "");
    let (first, rest) = digits.trim_end_matches('0').split_at(1);
    let dot = if rest.is_empty() { "" } else { "." };
    format!("{sign}{first}{dot}{rest}e+{exponent:02}")
}

enum Selection {
    Count(usize),
    Ratio(f64),
}

impl Selection {
    fn push(&self, heap: &mut Vec<InstantSample>, sample: InstantSample) {
        let keep = match *self {
            Self::Count(k) => heap.len() < k,
            Self::Ratio(ratio) => {
                let offset = sample_offset(&sample.labels);
                if ratio >= 0.0 {
                    offset < ratio
                } else {
                    offset >= 1.0 + ratio
                }
            }
        };
        if !keep {
            return;
        }

        // Prometheus emits each selected group in the order of its min heap.
        // Histograms carry zero in the heap's float field.
        let value = float(&sample.value).unwrap_or(0.0);
        let mut child = heap.len();
        heap.push(sample);
        while child > 0 {
            let parent = (child - 1) / 2;
            let parent_value = float(&heap[parent].value).unwrap_or(0.0);
            if !value.is_nan() && (value >= parent_value || parent_value.is_nan()) {
                break;
            }
            heap.swap(child, parent);
            child = parent;
        }
    }
}

pub(super) fn select(
    op: &str,
    grouping: &Grouping,
    parameter: f64,
    vector: Vec<InstantSample>,
) -> Vec<InstantSample> {
    let selection = if op == "limitk" {
        Selection::Count(parameter as usize)
    } else {
        Selection::Ratio(parameter.clamp(-1.0, 1.0))
    };
    if matches!(selection, Selection::Count(0) | Selection::Ratio(0.0)) {
        return Vec::new();
    }
    if !grouping.without && grouping.labels.is_empty() {
        let mut selected = Vec::new();
        let count = match selection {
            Selection::Count(k) => k.min(vector.len()),
            Selection::Ratio(_) => vector.len(),
        };
        for sample in vector.into_iter().take(count) {
            selection.push(&mut selected, sample);
        }
        return selected;
    }

    let mut indices = HashMap::new();
    let mut groups = Vec::new();
    for sample in vector {
        let key = group_key(&sample.labels, grouping);
        let group = *indices.entry(key).or_insert_with(|| {
            let group = groups.len();
            groups.push(Vec::new());
            group
        });
        selection.push(&mut groups[group], sample);
    }
    groups.into_iter().flatten().collect()
}

fn sample_offset(labels: &Labels) -> f64 {
    let mut hash = Xxh64::new(0);
    for (name, value) in labels {
        for bytes in [name.as_bytes(), value.as_bytes()] {
            // The official binary uses Prometheus stringlabels, whose hash
            // consumes raw strings prefixed by their byte lengths.
            let length = bytes.len();
            if length < 255 {
                hash.update(&[length as u8]);
            } else {
                let length = (length as u32).to_le_bytes();
                hash.update(&[255, length[0], length[1], length[2]]);
            }
            hash.update(bytes);
        }
    }
    hash.digest() as f64 / u64::MAX as f64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::annotations::Annotations;
    use crate::SampleValue;

    fn sample(group: &str, instance: &str, value: f64) -> InstantSample {
        InstantSample {
            labels: [
                ("__name__".into(), "http_requests".into()),
                ("group".into(), group.into()),
                ("instance".into(), instance.into()),
                ("job".into(), "api-server".into()),
            ]
            .into(),
            value: SampleValue::Float(value),
            drop_name: group == "production",
        }
    }

    #[test]
    fn limitk_takes_the_first_samples_in_each_group_and_keeps_the_heap_order() {
        let input = vec![
            sample("production", "0", 100.0),
            sample("canary", "0", 300.0),
            sample("production", "1", f64::NAN),
            sample("canary", "1", 200.0),
            sample("production", "2", -1.0),
            sample("canary", "2", -1.0),
        ];
        let grouping = Grouping {
            without: false,
            labels: vec!["group".into()],
        };
        let output = select("limitk", &grouping, 2.9, input.clone());
        assert_eq!(output.len(), 4);
        assert!(float(&output[0].value).unwrap().is_nan());
        assert_eq!(output[0].labels, input[2].labels);
        assert!(output[0].drop_name);
        assert_eq!(
            output[1..],
            [input[0].clone(), input[3].clone(), input[1].clone()]
        );
    }

    #[test]
    fn limit_ratio_matches_the_official_binary_and_its_complement() {
        let input = vec![
            sample("canary", "0", 300.0),
            sample("canary", "1", 400.0),
            sample("canary", "2", 500.0),
            sample("canary", "3", 600.0),
            sample("production", "0", 100.0),
            sample("production", "1", 200.0),
        ];
        let grouping = Grouping {
            without: true,
            labels: vec!["instance".into()],
        };
        let positive = select("limit_ratio", &grouping, 0.5, input.clone());
        let negative = select("limit_ratio", &grouping, -0.5, input.clone());
        assert_eq!(
            positive,
            [
                input[1].clone(),
                input[3].clone(),
                input[4].clone(),
                input[5].clone()
            ]
        );
        assert_eq!(negative, [input[0].clone(), input[2].clone()]);
    }

    #[test]
    fn without_ignores_metadata_for_grouping_and_preserves_the_selected_labels() {
        let mut first = sample("canary", "0", 100.0);
        first.labels.insert("__type__".into(), "gauge".into());
        first.labels.insert("__unit__".into(), "seconds".into());
        let mut second = sample("canary", "1", 200.0);
        second.labels.insert("__name__".into(), "other".into());
        let grouping = Grouping {
            without: true,
            labels: vec!["instance".into()],
        };
        assert_eq!(
            select("limitk", &grouping, 1.0, vec![first.clone(), second]),
            [first]
        );
    }

    #[test]
    fn grid_validation_uses_extrema_and_distinguishes_scalar_errors() {
        let mut annotations = Annotations::default();
        validate_limit_parameters(
            "limit_ratio",
            [2.0, -3.0, 4.0, -2.0],
            &mut annotations.at(12),
        )
        .unwrap();
        let (warnings, infos) = annotations.render("limit_ratio(time(), http_requests)");
        assert_eq!(warnings, [
            "PromQL warning: ratio value should be between -1 and 1, got -3, capping to -1 (1:13)",
            "PromQL warning: ratio value should be between -1 and 1, got 4, capping to 1 (1:13)",
        ]);
        assert!(infos.is_empty());

        let mut sink = annotations.at(0);
        assert!(validate_limit_parameters("limitk", [f64::NEG_INFINITY, 0.5], &mut sink).is_ok());
        for (op, values, message) in [
            ("limitk", [f64::NAN, 0.0], "Parameter value is NaN"),
            ("limit_ratio", [f64::NAN, 0.0], "Ratio value is NaN"),
            (
                "limitk",
                [f64::NEG_INFINITY, 1.0],
                "Scalar value -Inf underflows int64",
            ),
            (
                "limitk",
                [0.0, f64::INFINITY],
                "Scalar value +Inf overflows int64",
            ),
        ] {
            assert_eq!(
                validate_limit_parameters(op, values, &mut sink)
                    .unwrap_err()
                    .message,
                message
            );
        }
    }

    #[test]
    fn diagnostic_parameter_uses_go_shortest_scientific_format() {
        assert_eq!(format_parameter(999_999.5), "999999.5");
        assert_eq!(format_parameter(1_000_000.0), "1e+06");
        assert_eq!(
            format_parameter(1_000_000_000_000_000.0 + 0.25),
            "1.0000000000000002e+15"
        );
        assert_eq!(format_parameter(i64::MIN as f64), "-9.223372036854776e+18");
    }
}
