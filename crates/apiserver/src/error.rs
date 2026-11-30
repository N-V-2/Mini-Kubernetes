//! Errors returned by request handlers.
//!
//! Every non-2xx response has a `common::ErrorResponse` JSON body.

use axum::extract::rejection::JsonRejection;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use common::ErrorResponse;

#[derive(Debug)]
pub enum ApiError {
    /// 400: the request body is malformed or invalid.
    BadRequest(String),
    /// 404: the object (or endpoint) does not exist.
    NotFound(String),
    /// 405: the path exists but not with this HTTP method.
    MethodNotAllowed,
    /// 500: something went wrong on our side (e.g. a database error).
    Internal(String),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, message) = match self {
            ApiError::BadRequest(message) => (StatusCode::BAD_REQUEST, message),
            ApiError::NotFound(message) => (StatusCode::NOT_FOUND, message),
            ApiError::MethodNotAllowed => (
                StatusCode::METHOD_NOT_ALLOWED,
                "method not allowed".to_string(),
            ),
            ApiError::Internal(message) => {
                eprintln!("internal error: {message}");
                (StatusCode::INTERNAL_SERVER_ERROR, message)
            }
        };
        (status, Json(ErrorResponse { error: message })).into_response()
    }
}

/// A body that is not valid JSON, or does not match the expected type.
impl From<JsonRejection> for ApiError {
    fn from(rejection: JsonRejection) -> Self {
        ApiError::BadRequest(rejection.body_text())
    }
}

impl From<rusqlite::Error> for ApiError {
    fn from(err: rusqlite::Error) -> Self {
        ApiError::Internal(format!("database error: {err}"))
    }
}
