//! The error type returned by request handlers.
//!
//! Every non-2xx response must carry a `common::ErrorResponse` JSON body
//! (see docs/API.md). Handlers return `Result<_, ApiError>` and use `?`;
//! axum turns the error into the right status code and body.

use axum::extract::rejection::JsonRejection;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use common::ErrorResponse;

use crate::store::StoreError;

#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    /// 400: the request body or parameters are invalid.
    #[error("{0}")]
    BadRequest(String),

    /// 404: the requested object does not exist.
    #[error("{0}")]
    NotFound(String),

    /// 409: the request conflicts with the current state
    /// (e.g. binding a pod that is already bound).
    #[error("{0}")]
    Conflict(String),

    /// 500: a bug or a database failure.
    #[error("{0}")]
    Internal(String),
}

impl ApiError {
    pub fn status(&self) -> StatusCode {
        match self {
            ApiError::BadRequest(_) => StatusCode::BAD_REQUEST,
            ApiError::NotFound(_) => StatusCode::NOT_FOUND,
            ApiError::Conflict(_) => StatusCode::CONFLICT,
            ApiError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = self.status();
        if status.is_server_error() {
            tracing::error!(error = %self, "request failed");
        } else {
            tracing::debug!(%status, error = %self, "request rejected");
        }
        let body = ErrorResponse {
            error: self.to_string(),
        };
        (status, Json(body)).into_response()
    }
}

/// Database failures are 500s. The message is passed through to the client
/// to make debugging the cluster easier (security is out of scope for this
/// project).
impl From<StoreError> for ApiError {
    fn from(err: StoreError) -> Self {
        ApiError::Internal(err.to_string())
    }
}

/// A JSON body that is missing, malformed or has the wrong shape is a 400.
/// (axum would otherwise answer with a plain-text 400/415/422.)
impl From<JsonRejection> for ApiError {
    fn from(rejection: JsonRejection) -> Self {
        ApiError::BadRequest(rejection.body_text())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

    async fn into_parts(err: ApiError) -> (StatusCode, ErrorResponse) {
        let response = err.into_response();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn each_variant_maps_to_its_status_and_json_body() {
        let cases = [
            (ApiError::BadRequest("bad".into()), StatusCode::BAD_REQUEST),
            (ApiError::NotFound("missing".into()), StatusCode::NOT_FOUND),
            (ApiError::Conflict("taken".into()), StatusCode::CONFLICT),
            (
                ApiError::Internal("boom".into()),
                StatusCode::INTERNAL_SERVER_ERROR,
            ),
        ];
        for (err, expected_status) in cases {
            let message = err.to_string();
            let (status, body) = into_parts(err).await;
            assert_eq!(status, expected_status);
            assert_eq!(body.error, message);
        }
    }

    #[tokio::test]
    async fn store_errors_become_500() {
        let (status, body) = into_parts(StoreError::Poisoned.into()).await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(body.error.contains("poisoned"));
    }
}
