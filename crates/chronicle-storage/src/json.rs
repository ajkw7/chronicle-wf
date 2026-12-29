use chronicle_core::ChronicleError;
use serde::de::{DeserializeOwned, Error as _};
use serde_json::Value;

/// How deeply arrays and objects may be nested in the inputs, outputs and other payloads that a store
/// accepts. JSON parsers, the one here included, give up at 128 levels by default, and a payload is
/// itself nested in WAL frames, snapshots and API responses.
pub const MAX_PAYLOAD_DEPTH: usize = 100;

/// Up to this depth, data is parsed the ordinary way.
const PLAIN_DEPTH: usize = 120;
/// The deepest data that is read. Copying, writing and dropping the values takes up to 1.5 KiB of
/// stack per level in debug builds, on threads that may have no more than 1 MiB.
const MAX_READABLE_DEPTH: usize = 500;
/// Stack for parsing data that is nested up to [`MAX_READABLE_DEPTH`].
const DEEP_PARSE_STACK: usize = 32 * 1024 * 1024;

/// Fails if `payload` is nested more deeply than a store accepts.
pub(crate) fn check_payload(payload: &Value) -> Result<(), ChronicleError> {
    if fits(payload, MAX_PAYLOAD_DEPTH) {
        return Ok(());
    }
    Err(ChronicleError::InvalidArgument(format!(
        "payload is nested more than {MAX_PAYLOAD_DEPTH} levels deep"
    )))
}

/// Looks no further down than `levels`, so that the depth of `value` does not matter to the stack.
fn fits(value: &Value, levels: usize) -> bool {
    let fits_below = |v: &Value| levels > 0 && fits(v, levels - 1);
    match value {
        Value::Array(items) => levels > 0 && items.iter().all(fits_below),
        Value::Object(fields) => levels > 0 && fields.values().all(fits_below),
        _ => true,
    }
}

/// Parses stored data. Earlier versions accepted payloads of any depth, so unlike
/// `serde_json::from_slice` this also reads data that is nested more than 128 levels deep.
pub fn from_json_slice<T: DeserializeOwned + Send>(bytes: &[u8]) -> Result<T, serde_json::Error> {
    let depth = nesting(bytes);
    if depth <= PLAIN_DEPTH {
        return serde_json::from_slice(bytes);
    }
    if depth > MAX_READABLE_DEPTH {
        return Err(serde_json::Error::custom(format!(
            "nested {depth} levels deep, but at most {MAX_READABLE_DEPTH} can be read"
        )));
    }
    let parse = || {
        let mut deserializer = serde_json::Deserializer::from_slice(bytes);
        deserializer.disable_recursion_limit();
        let value = T::deserialize(&mut deserializer)?;
        deserializer.end()?;
        Ok(value)
    };
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .stack_size(DEEP_PARSE_STACK)
            .spawn_scoped(scope, parse)
            .map_err(serde_json::Error::custom)?
            .join()
            .unwrap_or_else(|_| Err(serde_json::Error::custom("parser panicked")))
    })
}

/// How deeply arrays and objects are nested in a JSON text.
fn nesting(json: &[u8]) -> usize {
    let (mut depth, mut deepest) = (0usize, 0usize);
    let (mut in_string, mut escaped) = (false, false);
    for byte in json {
        if in_string {
            match byte {
                _ if escaped => escaped = false,
                b'\\' => escaped = true,
                b'"' => in_string = false,
                _ => {}
            }
            continue;
        }
        match byte {
            b'"' => in_string = true,
            b'[' | b'{' => {
                depth += 1;
                deepest = deepest.max(depth);
            }
            b']' | b'}' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    deepest
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub(crate) mod tests {
    use super::*;
    use serde_json::json;

    pub(crate) fn nested(levels: usize) -> Value {
        (0..levels).fold(json!(1), |inner, n| match n % 2 {
            0 => json!([inner]),
            _ => json!({ "k": inner }),
        })
    }

    #[test]
    fn payloads_are_accepted_up_to_the_limit() {
        assert!(check_payload(&nested(MAX_PAYLOAD_DEPTH)).is_ok());
        assert!(check_payload(&nested(MAX_PAYLOAD_DEPTH + 1)).is_err());
        assert!(check_payload(&json!([1, "[", nested(MAX_PAYLOAD_DEPTH)])).is_err());
        let wide = Value::Array(vec![json!({}); 1_000]);
        assert!(check_payload(&wide).is_ok());
    }

    #[test]
    fn brackets_in_strings_are_not_nesting() {
        assert_eq!(nesting(br#"{"a[{":"\"[[[\\","b":[[]]}"#), 3);
        assert_eq!(nesting(b"1"), 0);
    }

    #[test]
    fn deep_data_is_read_up_to_a_limit() {
        for levels in [PLAIN_DEPTH, PLAIN_DEPTH + 1, 200, MAX_READABLE_DEPTH] {
            let value = nested(levels);
            let bytes = serde_json::to_vec(&value).unwrap();
            assert_eq!(from_json_slice::<Value>(&bytes).unwrap(), value);
        }
        // Far more than any stack could hold.
        let bytes = "[".repeat(10_000_000);
        let err = from_json_slice::<Value>(bytes.as_bytes()).unwrap_err();
        assert!(err.to_string().contains("levels deep"), "{err}");
        let trailing = format!("{}1{} x", "[".repeat(200), "]".repeat(200));
        assert!(from_json_slice::<Value>(trailing.as_bytes()).is_err());
    }
}
