//! Shared Draft 2020-12 JSON Schema subset validator for `spec/*.schema.json` contract tests.

use serde_json::Value;

// Legacy test helper complexity (29/25); split during follow-up refactor.
#[allow(clippy::cognitive_complexity)]
pub fn validate_against_schema(
    root: &Value,
    schema: &Value,
    value: &Value,
    path: &str,
) -> Result<(), String> {
    if let Some(ref_str) = schema.get("$ref").and_then(Value::as_str) {
        let def_name = ref_str
            .strip_prefix("#/$defs/")
            .ok_or_else(|| format!("{path}: unsupported $ref {ref_str}"))?;
        let target = root
            .get("$defs")
            .and_then(|d| d.get(def_name))
            .ok_or_else(|| format!("{path}: missing $defs/{def_name}"))?;
        return validate_against_schema(root, target, value, path);
    }

    if let Some(const_val) = schema.get("const") {
        if value != const_val {
            return Err(format!("{path}: expected const {const_val}, got {value}"));
        }
    }

    if let Some(enum_vals) = schema.get("enum").and_then(Value::as_array) {
        if !enum_vals.iter().any(|allowed| allowed == value) {
            return Err(format!("{path}: value {value} not in enum {:?}", enum_vals));
        }
    }

    if let Some(one_of) = schema.get("oneOf").and_then(Value::as_array) {
        let mut errors = Vec::new();
        let mut matched = 0usize;
        for (idx, branch) in one_of.iter().enumerate() {
            match validate_against_schema(root, branch, value, path) {
                Ok(()) => matched += 1,
                Err(e) => errors.push(format!("branch[{idx}]: {e}")),
            }
        }
        if matched != 1 {
            return Err(format!(
                "{path}: expected exactly 1 oneOf match, got {matched} ({})",
                errors.join("; ")
            ));
        }
    }

    if let Some(all_of) = schema.get("allOf").and_then(Value::as_array) {
        for branch in all_of {
            if let Some(if_schema) = branch.get("if") {
                if validate_against_schema(root, if_schema, value, path).is_ok() {
                    if let Some(then_schema) = branch.get("then") {
                        validate_against_schema(root, then_schema, value, path)?;
                    }
                }
            } else {
                validate_against_schema(root, branch, value, path)?;
            }
        }
    }

    if let Some(type_spec) = schema.get("type") {
        let allowed_types: Vec<&str> = match type_spec {
            Value::String(s) => vec![s.as_str()],
            Value::Array(arr) => arr.iter().filter_map(Value::as_str).collect(),
            _ => Vec::new(),
        };
        let actual_matches = allowed_types.iter().any(|t| match *t {
            "null" => value.is_null(),
            "boolean" => value.is_boolean(),
            "integer" => value.as_i64().is_some() || value.as_u64().is_some(),
            "number" => value.is_number(),
            "string" => value.is_string(),
            "array" => value.is_array(),
            "object" => value.is_object(),
            _ => false,
        });
        if !allowed_types.is_empty() && !actual_matches {
            return Err(format!(
                "{path}: expected type {:?}, got {value}",
                allowed_types
            ));
        }
    }

    if let Some(s) = value.as_str() {
        if let Some(min_len) = schema.get("minLength").and_then(Value::as_u64) {
            if (s.chars().count() as u64) < min_len {
                return Err(format!("{path}: string shorter than minLength {min_len}"));
            }
        }
        if let Some(max_len) = schema.get("maxLength").and_then(Value::as_u64) {
            if (s.chars().count() as u64) > max_len {
                return Err(format!("{path}: string longer than maxLength {max_len}"));
            }
        }
    }

    if let Some(n) = value.as_i64() {
        if let Some(min) = schema.get("minimum").and_then(Value::as_i64) {
            if n < min {
                return Err(format!("{path}: {n} < minimum {min}"));
            }
        }
        if let Some(max) = schema.get("maximum").and_then(Value::as_i64) {
            if n > max {
                return Err(format!("{path}: {n} > maximum {max}"));
            }
        }
    }

    if let Some(arr) = value.as_array() {
        if let Some(min_items) = schema.get("minItems").and_then(Value::as_u64) {
            if (arr.len() as u64) < min_items {
                return Err(format!(
                    "{path}: array length {} < minItems {min_items}",
                    arr.len()
                ));
            }
        }
        if let Some(max_items) = schema.get("maxItems").and_then(Value::as_u64) {
            if (arr.len() as u64) > max_items {
                return Err(format!(
                    "{path}: array length {} > maxItems {max_items}",
                    arr.len()
                ));
            }
        }
        if let Some(item_schema) = schema.get("items") {
            for (idx, item) in arr.iter().enumerate() {
                validate_against_schema(root, item_schema, item, &format!("{path}[{idx}]"))?;
            }
        }
    }

    if let Some(obj) = value.as_object() {
        if let Some(req) = schema.get("required").and_then(Value::as_array) {
            for key in req.iter().filter_map(Value::as_str) {
                if !obj.contains_key(key) {
                    return Err(format!("{path}: missing required field \"{key}\""));
                }
            }
        }
        let props = schema.get("properties").and_then(Value::as_object);
        let disallow_additional =
            schema.get("additionalProperties").and_then(Value::as_bool) == Some(false);
        for (k, v) in obj {
            if let Some(prop_schema) = props.and_then(|p| p.get(k)) {
                validate_against_schema(root, prop_schema, v, &format!("{path}.{k}"))?;
            } else if disallow_additional {
                return Err(format!("{path}: unexpected additional property \"{k}\""));
            }
        }
    }

    Ok(())
}
