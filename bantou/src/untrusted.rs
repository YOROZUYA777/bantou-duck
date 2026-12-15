//! Checks SQL written by an agent before it runs. DuckDB has no GRANT, so the
//! parsed statement (`json_serialize_sql`) is the permission check: exactly one
//! SELECT that reads only `agent_*` views (or CTEs defined in the statement) and
//! calls no table functions, so `read_parquet` and friends cannot reach the raw
//! files behind the views.

use serde_json::Value;

/// `ast` is the output of `json_serialize_sql(sql)`.
pub fn check(ast: &Value) -> Result<(), String> {
    if ast.get("error").and_then(Value::as_bool) != Some(false) {
        let message = ast
            .get("error_message")
            .and_then(Value::as_str)
            .unwrap_or("not a SELECT statement");
        return Err(format!("only SELECT is allowed: {message}"));
    }
    let statements = ast
        .get("statements")
        .and_then(Value::as_array)
        .ok_or("unexpected parser output")?;
    if statements.len() != 1 {
        return Err("exactly one statement is allowed".into());
    }
    let mut ctes = Vec::new();
    collect_ctes(&statements[0], &mut ctes);
    walk(&statements[0], &ctes)
}

fn collect_ctes(node: &Value, out: &mut Vec<String>) {
    match node {
        Value::Object(map) => {
            if let Some(entries) = map
                .get("cte_map")
                .and_then(|m| m.get("map"))
                .and_then(Value::as_array)
            {
                for entry in entries {
                    if let Some(name) = entry.get("key").and_then(Value::as_str) {
                        out.push(name.to_ascii_lowercase());
                    }
                }
            }
            map.values().for_each(|v| collect_ctes(v, out));
        }
        Value::Array(items) => items.iter().for_each(|v| collect_ctes(v, out)),
        _ => {}
    }
}

fn walk(node: &Value, ctes: &[String]) -> Result<(), String> {
    match node {
        Value::Object(map) => {
            match map.get("type").and_then(Value::as_str) {
                Some("BASE_TABLE") => check_table(map, ctes)?,
                Some("TABLE_FUNCTION") => return Err("table functions are not allowed".into()),
                Some("SHOW_REF" | "COLUMN_DATA" | "DELIM_GET") => {
                    return Err("this kind of query is not allowed".into());
                }
                _ => {}
            }
            map.values().try_for_each(|v| walk(v, ctes))
        }
        Value::Array(items) => items.iter().try_for_each(|v| walk(v, ctes)),
        _ => Ok(()),
    }
}

fn check_table(table: &serde_json::Map<String, Value>, ctes: &[String]) -> Result<(), String> {
    let field = |k: &str| table.get(k).and_then(Value::as_str).unwrap_or_default();
    let name = field("table_name").to_ascii_lowercase();
    let qualified = !field("schema_name").is_empty() || !field("catalog_name").is_empty();
    if !qualified && ctes.contains(&name) {
        return Ok(());
    }
    if qualified || !name.starts_with("agent_") {
        return Err(format!(
            "only agent_* views can be queried, not {:?}",
            field("table_name")
        ));
    }
    Ok(())
}
