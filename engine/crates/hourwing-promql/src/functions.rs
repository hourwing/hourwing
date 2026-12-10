use crate::parser::Type;

/// The signature returned by Prometheus' parse_query API. The last type of a
/// variadic function is optional and may repeat (without a limit for -1).
pub struct Signature {
    pub args: &'static [Type],
    pub variadic: i8,
    pub result: Type,
}

pub fn signature(name: &str) -> Option<Signature> {
    use Type::*;
    let (args, variadic, result): (&[Type], i8, Type) = match name {
        "rate"
        | "irate"
        | "increase"
        | "delta"
        | "idelta"
        | "avg_over_time"
        | "min_over_time"
        | "max_over_time"
        | "sum_over_time"
        | "count_over_time"
        | "first_over_time"
        | "last_over_time"
        | "changes"
        | "resets"
        | "present_over_time"
        | "absent_over_time"
        | "stddev_over_time"
        | "stdvar_over_time"
        | "deriv"
        | "mad_over_time"
        | "ts_of_min_over_time"
        | "ts_of_max_over_time"
        | "ts_of_first_over_time"
        | "ts_of_last_over_time" => (&[Matrix], 0, Vector),
        "predict_linear" => (&[Matrix, Scalar], 0, Vector),
        "integral" => (&[Matrix, Scalar], 1, Vector),
        "double_exponential_smoothing" => (&[Matrix, Scalar, Scalar], 0, Vector),
        "quantile_over_time" => (&[Scalar, Matrix], 0, Vector),
        "histogram_quantile" => (&[Scalar, Vector], 0, Vector),
        "histogram_quantiles" => (&[Vector, String, Scalar, Scalar], 9, Vector),
        "histogram_fraction" => (&[Scalar, Scalar, Vector], 0, Vector),
        "clamp_min" | "clamp_max" => (&[Vector, Scalar], 0, Vector),
        "clamp" => (&[Vector, Scalar, Scalar], 0, Vector),
        "round" => (&[Vector, Scalar], 1, Vector),
        "info" => (&[Vector, Vector], 1, Vector),
        "sort_by_label" | "sort_by_label_desc" => (&[Vector, String], -1, Vector),
        "timestamp" | "start_timestamp" | "absent" | "sort" | "sort_desc" | "histogram_count"
        | "histogram_sum" | "histogram_avg" | "histogram_stddev" | "histogram_stdvar" => {
            (&[Vector], 0, Vector)
        }
        "scalar" => (&[Vector], 0, Scalar),
        "pi" | "time" | "start" | "end" | "range" | "step" => (&[], 0, Scalar),
        "min_of" | "max_of" => (&[Scalar, Scalar], 0, Scalar),
        "vector" => (&[Scalar], 0, Vector),
        "label_replace" => (&[Vector, String, String, String, String], 0, Vector),
        "label_join" => (&[Vector, String, String, String], -1, Vector),
        name if unary_math(name).is_some() => (&[Vector], 0, Vector),
        name if crate::calendar::Field::named(name).is_some() => (&[Vector], 1, Vector),
        _ => return None,
    };
    Some(Signature {
        args,
        variadic,
        result,
    })
}

pub(crate) fn unary_math(name: &str) -> Option<fn(f64) -> f64> {
    Some(match name {
        "abs" => f64::abs,
        "acos" => f64::acos,
        "acosh" => f64::acosh,
        "asin" => f64::asin,
        "asinh" => f64::asinh,
        "atan" => f64::atan,
        "atanh" => f64::atanh,
        "ceil" => f64::ceil,
        "cos" => f64::cos,
        "cosh" => f64::cosh,
        "deg" => f64::to_degrees,
        "exp" => f64::exp,
        "floor" => f64::floor,
        "ln" => f64::ln,
        "log10" => f64::log10,
        "log2" => f64::log2,
        "rad" => f64::to_radians,
        "sgn" => |v| {
            if v == 0.0 || v.is_nan() {
                v
            } else {
                v.signum()
            }
        },
        "sin" => f64::sin,
        "sinh" => f64::sinh,
        "sqrt" => f64::sqrt,
        "tan" => f64::tan,
        "tanh" => f64::tanh,
        _ => return None,
    })
}
