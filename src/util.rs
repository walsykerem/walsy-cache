use serde_json::{json, Map, Value};

/// Parses JSON after removing one leading UTF-8 BOM.
pub fn parse_json(value: &str) -> Result<Value, serde_json::Error> {
    let stripped = strip_bom(value);
    serde_json::from_str(stripped)
}

fn strip_bom(value: &str) -> &str {
    value.strip_prefix('\u{FEFF}').unwrap_or(value)
}

/// Renders a number as `Number.prototype.toString` does.
fn js_number_to_string(number: f64) -> String {
    if number == 0.0 {
        return "0".to_owned();
    }
    let magnitude = number.abs();
    if magnitude >= 1e21 || magnitude < 1e-6 {
        let rendered = format!("{number:e}");
        let (mantissa, exponent) = rendered.split_once('e').unwrap_or((&rendered, "0"));
        let exponent: i64 = exponent.parse().unwrap_or(0);
        let sign = if exponent < 0 { '-' } else { '+' };
        return format!("{mantissa}e{sign}{}", exponent.abs());
    }
    number.to_string()
}

fn number_matches(raw: &str, parsed: &serde_json::Number) -> bool {
    parsed.as_f64().map(js_number_to_string).as_deref() == Some(raw)
}

/// Parses JSON strings recursively, keeping values that do not round-trip
/// (large integers, malformed JSON) as the text they arrived as.
fn parse_recursive(value: &Value) -> Value {
    match value {
        Value::String(text) => {
            let raw = strip_bom(text);
            match serde_json::from_str::<Value>(raw) {
                Ok(Value::Number(number)) if !number_matches(raw, &number) => {
                    Value::String(text.clone())
                }
                Ok(parsed) => parsed,
                Err(_) => Value::String(text.clone()),
            }
        }
        Value::Array(items) => Value::Array(items.iter().map(parse_recursive).collect()),
        other => other.clone(),
    }
}

/// Deserializes a result the same way for every command by default.
pub fn parse_response(result: Value) -> Value {
    normalize_numbers(parse_recursive(&result))
}

/// Keeps the scan cursor as a string and parses the remaining entries.
pub fn deserialize_scan_response(result: Value) -> Value {
    let Value::Array(mut items) = result else {
        return result;
    };
    if items.is_empty() {
        return Value::Array(items);
    }
    let cursor = items.remove(0);
    let mut rest = match parse_response(Value::Array(items)) {
        Value::Array(items) => items,
        _ => Vec::new(),
    };
    rest.insert(0, cursor);
    Value::Array(rest)
}

/// Pairs key and type entries returned by `SCAN ... WITHTYPE`.
pub fn deserialize_scan_with_types_response(result: Value) -> Value {
    let Value::Array(mut items) = result else {
        return result;
    };
    if items.len() < 2 {
        return Value::Array(items);
    }
    let cursor = items.remove(0);
    let keys = match items.remove(0) {
        Value::Array(keys) => keys,
        value => return Value::Array(vec![cursor, value]),
    };
    let mut parsed = Vec::with_capacity(keys.len() / 2);
    for pair in keys.chunks(2) {
        if let [key, kind] = pair {
            let mut object = Map::new();
            object.insert("key".into(), key.clone());
            object.insert("type".into(), kind.clone());
            parsed.push(Value::Object(object));
        }
    }
    Value::Array(vec![cursor, Value::Array(parsed)])
}

/// Converts `[k1, v1, k2, v2, ...]` into an object. Non-string keys are skipped.
pub fn kv_array_to_object(value: Value) -> Value {
    match value {
        Value::Object(_) => value,
        Value::Array(items) => {
            let mut object = Map::new();
            for pair in items.chunks(2) {
                if let (Some(Value::String(key)), Some(value)) = (pair.first(), pair.get(1)) {
                    object.insert(key.clone(), value.clone());
                }
            }
            Value::Object(object)
        }
        _ => Value::Object(Map::new()),
    }
}

/// Parses text like `JSON.parse`: keeps the input text when parsing fails.
pub fn parse_js_json(value: Value) -> Value {
    match value {
        Value::String(text) => serde_json::from_str::<Value>(strip_bom(&text))
            .map(normalize_numbers)
            .unwrap_or(Value::String(text)),
        other => other,
    }
}

/// Integral doubles print without a decimal part.
pub(crate) fn normalize_numbers(value: Value) -> Value {
    match value {
        Value::Number(number) => number
            .as_f64()
            .map(js_number_value)
            .unwrap_or(Value::Number(number)),
        Value::Array(items) => Value::Array(items.into_iter().map(normalize_numbers).collect()),
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(key, value)| (key, normalize_numbers(value)))
                .collect(),
        ),
        other => other,
    }
}

/// Keeps a hash value as text when `Number(value)` is not a safe integer.
fn hgetall_value(raw: Value) -> Value {
    let Value::String(text) = &raw else {
        return parse_js_json(raw);
    };
    let number = js_number_from_str(text);
    let keep_text = number
        .as_ref()
        .and_then(Value::as_f64)
        .is_some_and(|value| value.fract() != 0.0 || value.abs() > 9_007_199_254_740_991.0);
    if keep_text {
        raw
    } else {
        parse_js_json(raw)
    }
}

/// Builds the `HGETALL` object: `null` when empty, JSON values otherwise.
pub fn hgetall_pairs_to_object(value: Value) -> Value {
    pairs_to_object(value, true)
}

/// `HRANDFIELD WITHVALUES` parses every value with plain `JSON.parse`, unlike `HGETALL`.
pub fn plain_pairs_to_object(value: Value) -> Value {
    pairs_to_object(value, false)
}

fn pairs_to_object(value: Value, safe_integer_guard: bool) -> Value {
    let Value::Array(items) = value else {
        return value;
    };
    if items.is_empty() {
        return Value::Null;
    }
    let mut object = Map::new();
    for pair in items.chunks(2) {
        if let [Value::String(key), raw] = pair {
            let parsed = if safe_integer_guard {
                hgetall_value(raw.clone())
            } else {
                parse_js_json(raw.clone())
            };
            object.insert(key.clone(), parsed);
        }
    }
    Value::Object(object)
}

/// Hash field names are strings on the wire, but callers may pass numbers.
pub fn field_name(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Number(number) => number
            .as_i64()
            .map(|value| value.to_string())
            .unwrap_or_else(|| number.to_string()),
        other => other.to_string(),
    }
}

/// Builds the object returned by `HMGET`, `HGETEX` and `HGETDEL`: one entry
/// per requested field, `null` for every field when the hash is missing.
pub fn hash_fields_to_object(fields: &[Value], result: Value) -> Value {
    let Value::Array(items) = result else {
        return result;
    };
    if items.iter().all(Value::is_null) {
        return Value::Null;
    }
    let mut object = Map::new();
    for (field, value) in fields.iter().zip(items) {
        object.insert(field_name(field), parse_js_json(value));
    }
    Value::Object(object)
}

/// Builds the object returned by `XRANGE` and `XREVRANGE`: stream id to
/// field/value pairs.
pub fn stream_entries_to_object(result: Value) -> Value {
    let Value::Array(items) = result else {
        return result;
    };
    let mut object = Map::new();
    for entry in items {
        let Value::Array(pair) = entry else { continue };
        let Some(id) = pair.first() else { continue };
        let mut fields = Map::new();
        if let Some(Value::Array(values)) = pair.get(1) {
            for value in values.chunks(2) {
                if let [field, raw] = value {
                    fields.insert(field_name(field), parse_js_json(raw.clone()));
                }
            }
        }
        object.insert(field_name(id), Value::Object(fields));
    }
    Value::Object(object)
}

/// Builds the coordinates returned by `GEOPOS`, skipping members without one.
pub fn geo_pos_to_coordinates(result: Value) -> Value {
    let Value::Array(items) = result else {
        return result;
    };
    let mut coordinates = Vec::new();
    for item in items {
        let Value::Array(pair) = item else { continue };
        let (Some(longitude), Some(latitude)) = (pair.first(), pair.get(1)) else {
            continue;
        };
        // Members with a falsy coordinate are dropped, but a value `parseFloat`
        // cannot read still yields a null coordinate.
        let coordinate = |value: &Value| -> Option<Value> {
            match value {
                Value::Null => None,
                Value::String(text) if text.is_empty() => None,
                Value::String(text) => Some(
                    js_parse_float(text)
                        .filter(|number| number.is_finite())
                        .map(js_number_value)
                        .unwrap_or(Value::Null),
                ),
                Value::Number(number) if number.as_f64() == Some(0.0) => None,
                Value::Number(number) => Some(Value::Number(number.clone())),
                Value::Bool(false) => None,
                _ => None,
            }
        };
        let (Some(lng), Some(lat)) = (coordinate(longitude), coordinate(latitude)) else {
            continue;
        };
        coordinates.push(json!({ "lng": lng, "lat": lat }));
    }
    Value::Array(coordinates)
}

/// Converts a value the way `String(value)` does.
pub fn to_js_string(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Null => "null".to_owned(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(number) => match (number.as_i64(), number.as_u64()) {
            (Some(int), _) => int.to_string(),
            (_, Some(uint)) => uint.to_string(),
            _ => js_number_to_string(number.as_f64().unwrap_or(0.0)),
        },
        other => other.to_string(),
    }
}

/// Reports JavaScript truthiness for `if (!result)` checks.
pub fn js_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(number) => number.as_f64().is_some_and(|n| n != 0.0),
        Value::String(text) => !text.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

/// Converts a value the way `Number(value)` does.
/// Keeps JavaScript number formatting: a whole value prints without a decimal part.
/// `Number.parseFloat(value)` as a JSON value.
pub fn js_float_number(value: &Value) -> Value {
    match value {
        Value::String(text) => js_parse_float(text)
            .map(js_number_value)
            .unwrap_or(Value::Null),
        Value::Number(_) => value.clone(),
        _ => Value::Null,
    }
}

pub fn js_number_value(number: f64) -> Value {
    if number.fract() == 0.0 && number.abs() < 9e15 {
        json!(number as i64)
    } else {
        json!(number)
    }
}

/// Reads a numeric prefix the way `Number.parseFloat` does.
pub fn js_parse_float(text: &str) -> Option<f64> {
    let text = text.trim_start();
    let mut chars = text.char_indices().peekable();
    let mut end = 0;
    let mut digits = 0;
    if let Some((_, sign)) = chars.next_if(|(_, ch)| *ch == '+' || *ch == '-') {
        end = sign.len_utf8();
    }
    if text[end..].starts_with("Infinity") {
        return Some(if text.starts_with('-') {
            f64::NEG_INFINITY
        } else {
            f64::INFINITY
        });
    }
    while let Some((index, ch)) = chars.next_if(|(_, ch)| ch.is_ascii_digit()) {
        end = index + ch.len_utf8();
        digits += 1;
    }
    if let Some((index, ch)) = chars.next_if(|(_, ch)| *ch == '.') {
        end = index + ch.len_utf8();
        while let Some((index, ch)) = chars.next_if(|(_, ch)| ch.is_ascii_digit()) {
            end = index + ch.len_utf8();
            digits += 1;
        }
    }
    if digits == 0 {
        return None;
    }
    if let Some((index, ch)) = chars.next_if(|(_, ch)| *ch == 'e' || *ch == 'E') {
        let mut exponent_end = index + ch.len_utf8();
        let mut exponent_digits = 0;
        let mut peek = chars.clone();
        if let Some((_, sign)) = peek.next_if(|(_, ch)| *ch == '+' || *ch == '-') {
            exponent_end += sign.len_utf8();
        }
        while let Some((index, ch)) = peek.next_if(|(_, ch)| ch.is_ascii_digit()) {
            exponent_end = index + ch.len_utf8();
            exponent_digits += 1;
        }
        if exponent_digits > 0 {
            end = exponent_end;
        }
    }
    text[..end].parse::<f64>().ok()
}

/// `Number(string)` coercion: hexadecimal, binary and octal literals and the
/// empty string are numeric.
pub fn js_number_from_str(text: &str) -> Option<Value> {
    let text = text.trim();
    if text.is_empty() {
        return Some(json!(0));
    }
    for (prefix, radix) in [
        ("0x", 16),
        ("0X", 16),
        ("0b", 2),
        ("0B", 2),
        ("0o", 8),
        ("0O", 8),
    ] {
        if let Some(digits) = text.strip_prefix(prefix) {
            return u64::from_str_radix(digits, radix)
                .ok()
                .map(|number| js_number_value(number as f64));
        }
    }
    text.parse::<f64>().ok().map(js_number_value)
}

/// Converts a value the way `Number(value)` does.
pub fn to_js_number(value: &Value) -> Value {
    match value {
        Value::Number(_) => value.clone(),
        Value::String(text) => js_number_from_str(text).unwrap_or(Value::Null),
        Value::Bool(flag) => json!(*flag as i64),
        Value::Null => Value::Null,
        _ => Value::Null,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_nested_json_strings() {
        let input = json!([
            "1",
            "\"hello\"",
            "{\"a\":1}",
            "not json",
            "9007199254740993"
        ]);
        assert_eq!(
            json!(parse_response(input)),
            json!([1, "hello", {"a": 1}, "not json", "9007199254740993"])
        );
    }

    #[test]
    fn strips_one_bom() {
        assert_eq!(parse_json("\u{FEFF}\"x\"").unwrap(), json!("x"));
    }

    #[test]
    fn scan_cursor_stays_a_string() {
        let parsed = deserialize_scan_response(json!(["123", "[\"a\"]", "\"b\""]));
        assert_eq!(json!(parsed), json!(["123", ["a"], "b"]));
    }

    #[test]
    fn scan_with_types_pairs_entries() {
        let parsed =
            deserialize_scan_with_types_response(json!(["0", ["a", "string", "b", "list"]]));
        assert_eq!(
            json!(parsed),
            json!(["0", [{"key": "a", "type": "string"}, {"key": "b", "type": "list"}]])
        );
    }

    #[test]
    fn hash_fields_become_an_object_or_null() {
        let fields = vec![json!("a"), json!("b")];
        assert_eq!(
            hash_fields_to_object(&fields, json!(["1", "{\"x\":2}"])),
            json!({"a": 1, "b": {"x": 2}})
        );
        assert_eq!(
            hash_fields_to_object(&fields, json!([null, null])),
            Value::Null
        );
    }

    #[test]
    fn stream_entries_become_objects() {
        let input = json!([["1-0", ["a", "1", "b", "two"]], ["2-0", ["c", "{\"d\":3}"]]]);
        assert_eq!(
            stream_entries_to_object(input),
            json!({"1-0": {"a": 1, "b": "two"}, "2-0": {"c": {"d": 3}}})
        );
    }

    #[test]
    fn geopos_keeps_only_pairs() {
        let input = json!([["13.1", "52.5"], null, ["8.2"], ["nope", "1"]]);
        assert_eq!(
            json!(geo_pos_to_coordinates(input)),
            json!([
                {"lng": 13.1, "lat": 52.5},
                {"lng": null, "lat": 1}
            ])
        );
    }

    #[test]
    fn js_string_and_number_match_javascript() {
        assert_eq!(to_js_string(&Value::Null), "null");
        assert_eq!(to_js_string(&json!(12)), "12");
        assert_eq!(to_js_string(&json!(1.0)), "1");
        assert_eq!(to_js_string(&json!(1.5)), "1.5");
        assert_eq!(to_js_string(&json!(1e21)), "1e+21");
        assert_eq!(to_js_string(&json!(u64::MAX)), "18446744073709551615");
        assert_eq!(to_js_number(&json!("12.5")), json!(12.5));
        assert_eq!(to_js_number(&json!("nope")), Value::Null);
    }

    #[test]
    fn number_coercion_matches_javascript() {
        assert_eq!(js_number_from_str(""), Some(json!(0)));
        assert_eq!(js_number_from_str(" 12 "), Some(json!(12)));
        assert_eq!(js_number_from_str("0x10"), Some(json!(16)));
        assert_eq!(js_number_from_str("0b101"), Some(json!(5)));
        assert_eq!(js_number_from_str("abc"), None);
        assert!(!number_matches(
            "-0",
            &json!(0).as_number().unwrap().clone()
        ));
        assert!(number_matches("0", &json!(0).as_number().unwrap().clone()));
        assert!(number_matches(
            "1e+21",
            &json!(1e21).as_number().unwrap().clone()
        ));
        assert!(number_matches(
            "1e-7",
            &json!(1e-7).as_number().unwrap().clone()
        ));
        assert!(!number_matches(
            "1000000000000000000000",
            &json!(1e21).as_number().unwrap().clone()
        ));
    }

    #[test]
    fn parse_float_reads_a_prefix() {
        assert_eq!(js_parse_float("12.5abc"), Some(12.5));
        assert_eq!(js_parse_float(" 12"), Some(12.0));
        assert_eq!(js_parse_float("-1.5e2x"), Some(-150.0));
        assert_eq!(js_parse_float("abc"), None);
        assert_eq!(js_parse_float("0x10"), Some(0.0));
        assert_eq!(js_float_number(&json!("12.5abc")), json!(12.5));
        assert_eq!(js_float_number(&json!("abc")), Value::Null);
    }

    #[test]
    fn hgetall_keeps_non_integer_numbers_as_text() {
        assert_eq!(
            hgetall_pairs_to_object(json!(["a", "1.5", "b", "1e3", "c", "{\"x\":1}"])),
            json!({"a": "1.5", "b": 1000, "c": {"x": 1}})
        );
    }

    #[test]
    fn hrandfield_parses_decimals_as_numbers() {
        assert_eq!(
            plain_pairs_to_object(json!(["a", "1.5", "b", "1e3"])),
            json!({"a": 1.5, "b": 1000})
        );
    }

    #[test]
    fn hash_fields_parse_without_a_round_trip_guard() {
        assert_eq!(
            hash_fields_to_object(&[json!("f")], json!(["1e3"])),
            json!({"f": 1000})
        );
    }
}
