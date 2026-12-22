//! REST query-param 解析助手（整数、布尔与必填字符串参数）。
//!
//! - 缺失的必填参数返回 400 `MISSING_PARAMETER`（见 [`require_param`]）。
//! - 格式非法的整数或布尔参数返回 400 `INVALID_REQUEST`，不再返回 500。

use std::collections::HashMap;

use axum::http::StatusCode;

use crate::error::ApiError;

/// 解析可选整数 query 参数：缺省取默认值，非法值返回 400 `INVALID_REQUEST`。
///
/// # Errors
/// 参数存在但无法解析为 `i32` 时返回 400 `INVALID_REQUEST`。
pub(crate) fn parse_int_param(raw: Option<&str>, default: i32) -> Result<i32, ApiError> {
    match raw {
        None => Ok(default),
        Some(text) => text
            .trim()
            .parse::<i32>()
            .map_err(|_| ApiError::validation("Expected an integer query parameter")),
    }
}

/// 读取必填字符串 query 参数：缺省 → 400 `MISSING_PARAMETER`；空串视为已提供并原样返回。
///
/// # Errors
/// 参数缺省时返回 400 `MISSING_PARAMETER`，文案
/// `Required parameter '<name>' is missing`。
pub(crate) fn require_param<'a>(
    params: &'a HashMap<String, String>,
    name: &str,
) -> Result<&'a str, ApiError> {
    params
        .get(name)
        .map(String::as_str)
        .ok_or_else(|| ApiError {
            status: StatusCode::BAD_REQUEST,
            code: "MISSING_PARAMETER".to_owned(),
            message: format!("Required parameter '{name}' is missing"),
        })
}

/// 布尔真值集合（比较前 `trim` + 小写化）。
const BOOL_TRUE_VALUES: [&str; 4] = ["true", "on", "yes", "1"];

/// 布尔假值集合。
const BOOL_FALSE_VALUES: [&str; 4] = ["false", "off", "no", "0"];

/// 布尔 query 参数解析：`trim` 后小写化，空串 → `None`，不在两个集合内 → `Err(())`。
fn convert_bool_param(raw: &str) -> Result<Option<bool>, ()> {
    let value = raw.trim().to_ascii_lowercase();
    if value.is_empty() {
        return Ok(None);
    }
    if BOOL_TRUE_VALUES.contains(&value.as_str()) {
        return Ok(Some(true));
    }
    if BOOL_FALSE_VALUES.contains(&value.as_str()) {
        return Ok(Some(false));
    }
    Err(())
}

/// 解析必填布尔 query 参数。
///
/// # Errors
/// - 参数缺省 → 400 `MISSING_PARAMETER`；
/// - 参数为空串或不可识别（如 `enabled=maybe`）→ 400 `INVALID_REQUEST`。
pub(crate) fn require_bool_param(
    params: &HashMap<String, String>,
    name: &str,
) -> Result<bool, ApiError> {
    let raw = require_param(params, name)?;
    match convert_bool_param(raw) {
        Ok(Some(value)) => Ok(value),
        Ok(None) | Err(()) => Err(ApiError::validation(format!(
            "Expected a boolean query parameter for '{name}'"
        ))),
    }
}

/// 解析可选布尔 query 参数：缺省与空串同为 `None`。
///
/// # Errors
/// 参数不可识别时返回 400 `INVALID_REQUEST`。
pub(crate) fn optional_bool_param(
    params: &HashMap<String, String>,
    name: &str,
) -> Result<Option<bool>, ApiError> {
    match params.get(name) {
        None => Ok(None),
        Some(raw) => convert_bool_param(raw).map_err(|()| {
            ApiError::validation(format!("Expected a boolean query parameter for '{name}'"))
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_int_param_defaults_when_absent() {
        assert_eq!(parse_int_param(None, 20).expect("default"), 20);
    }

    #[test]
    fn parse_int_param_parses_valid_including_negative() {
        assert_eq!(parse_int_param(Some("50"), 20).expect("valid"), 50);
        assert_eq!(parse_int_param(Some(" 7 "), 20).expect("trimmed"), 7);
        assert_eq!(parse_int_param(Some("-3"), 20).expect("negative"), -3);
    }

    #[test]
    fn parse_int_param_malformed_maps_400() {
        let err = parse_int_param(Some("abc"), 20).expect_err("malformed");
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert_eq!(err.code, "INVALID_REQUEST");
        // i32 溢出同样走非法分支。
        let overflow = parse_int_param(Some("99999999999"), 20).expect_err("overflow");
        assert_eq!(overflow.status, StatusCode::BAD_REQUEST);
        assert_eq!(overflow.code, "INVALID_REQUEST");
    }

    #[test]
    fn require_param_missing_maps_400_missing_parameter() {
        let params = HashMap::new();
        let err = require_param(&params, "query").expect_err("missing");
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert_eq!(err.code, "MISSING_PARAMETER");
        assert_eq!(err.message, "Required parameter 'query' is missing");
    }

    #[test]
    fn require_param_present_returns_value_including_empty() {
        let mut params = HashMap::new();
        params.insert("query".to_owned(), String::new());
        assert_eq!(require_param(&params, "query").expect("present"), "");
        params.insert("sessionId".to_owned(), "s-1".to_owned());
        assert_eq!(require_param(&params, "sessionId").expect("present"), "s-1");
    }

    #[test]
    fn bool_param_accepts_all_four_synonym_pairs() {
        let mut params = HashMap::new();
        for raw in ["true", "TRUE", " on ", "Yes", "1"] {
            params.insert("enabled".to_owned(), raw.to_owned());
            assert!(require_bool_param(&params, "enabled").expect(raw));
        }
        for raw in ["false", "OFF", "no", "0"] {
            params.insert("enabled".to_owned(), raw.to_owned());
            assert!(!require_bool_param(&params, "enabled").expect(raw));
        }
    }

    #[test]
    fn require_bool_param_maps_missing_and_malformed_to_400() {
        let mut params = HashMap::new();
        let missing = require_bool_param(&params, "enabled").expect_err("missing");
        assert_eq!(missing.status, StatusCode::BAD_REQUEST);
        assert_eq!(missing.code, "MISSING_PARAMETER");
        params.insert("enabled".to_owned(), "maybe".to_owned());
        let malformed = require_bool_param(&params, "enabled").expect_err("malformed");
        assert_eq!(malformed.status, StatusCode::BAD_REQUEST);
        assert_eq!(malformed.code, "INVALID_REQUEST");
        params.insert("enabled".to_owned(), "  ".to_owned());
        let blank = require_bool_param(&params, "enabled").expect_err("blank");
        assert_eq!(blank.status, StatusCode::BAD_REQUEST);
        assert_eq!(blank.code, "INVALID_REQUEST");
    }

    #[test]
    fn optional_bool_param_treats_absent_and_blank_as_none() {
        let mut params = HashMap::new();
        assert_eq!(
            optional_bool_param(&params, "enabled").expect("absent"),
            None
        );
        params.insert("enabled".to_owned(), String::new());
        assert_eq!(
            optional_bool_param(&params, "enabled").expect("blank"),
            None
        );
        params.insert("enabled".to_owned(), "true".to_owned());
        assert_eq!(
            optional_bool_param(&params, "enabled").expect("true"),
            Some(true)
        );
        params.insert("enabled".to_owned(), "nope".to_owned());
        let err = optional_bool_param(&params, "enabled").expect_err("malformed");
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert_eq!(err.code, "INVALID_REQUEST");
    }
}
