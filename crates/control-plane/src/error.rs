//! Error type shared by every handler, rendered as `{"error": "...", "code": "..."}`.

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};

/// Control-plane error. Each variant maps to one HTTP status and a stable `code`.
#[derive(Debug, thiserror::Error)]
pub enum CpError {
    /// The request body is not valid JSON for the expected type (400, `bad_json`).
    #[error("invalid JSON body: {0}")]
    BadJson(String),
    /// Attempt to create, overwrite or delete a built-in pipeline (403, `builtin`).
    #[error("{0}")]
    Builtin(String),
    /// Resource not found (404, `not_found`).
    #[error("{0}")]
    NotFound(String),
    /// No pipeline matches the request (404, `no_pipeline`).
    #[error("{0}")]
    NoPipeline(String),
    /// The name is held by a row the caller cannot see by default, e.g. an archived
    /// source (409, `conflict`).
    #[error("{0}")]
    Conflict(String),
    /// Pipeline failed structural validation (422, `validation`).
    #[error("{0}")]
    Validation(String),
    /// Pipeline references a plugin nobody knows about (422, `unknown_plugin`).
    #[error("{0}")]
    UnknownPlugin(String),
    /// Missing or wrong `CONTROL_PLANE_TOKEN` on a guarded route (401, `unauthorized`).
    #[error("missing or invalid control plane token")]
    Unauthorized,
    /// A Lab project is out of credits or inactive (402, `insufficient_credits`).
    #[error("{0}")]
    InsufficientCredits(String),
    /// The Lab cannot answer a credit check and no cached lookup is recent enough
    /// (503, `lab_unavailable`): the caller must not start billable work.
    #[error("{0}")]
    LabUnavailable(String),
    /// The Lab has no Gateway for the project (404, `no_gateway`).
    #[error("{0}")]
    NoGateway(String),
    /// A route that serves secrets is refused because `/internal/*` runs without
    /// `CONTROL_PLANE_TOKEN` (403, `token_required`).
    #[error("{0}")]
    TokenRequired(String),
    /// Database failure (500, `db`).
    #[error("database error: {0}")]
    Db(#[source] sqlx::Error),
    /// Anything else (500, `internal`).
    #[error("{0}")]
    Internal(String),
}

/// JSON error body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorBody {
    /// Human-readable message.
    pub error: String,
    /// Stable machine-readable code (snake_case).
    pub code: String,
}

impl CpError {
    /// HTTP status for this error.
    pub fn status(&self) -> StatusCode {
        match self {
            CpError::BadJson(_) => StatusCode::BAD_REQUEST,
            CpError::Unauthorized => StatusCode::UNAUTHORIZED,
            CpError::Builtin(_) | CpError::TokenRequired(_) => StatusCode::FORBIDDEN,
            CpError::InsufficientCredits(_) => StatusCode::PAYMENT_REQUIRED,
            CpError::LabUnavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            CpError::NotFound(_) | CpError::NoPipeline(_) | CpError::NoGateway(_) => {
                StatusCode::NOT_FOUND
            }
            CpError::Conflict(_) => StatusCode::CONFLICT,
            CpError::Validation(_) | CpError::UnknownPlugin(_) => StatusCode::UNPROCESSABLE_ENTITY,
            CpError::Db(_) | CpError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    /// Stable machine-readable code.
    pub fn code(&self) -> &'static str {
        match self {
            CpError::BadJson(_) => "bad_json",
            CpError::Unauthorized => "unauthorized",
            CpError::Builtin(_) => "builtin",
            CpError::NotFound(_) => "not_found",
            CpError::NoPipeline(_) => "no_pipeline",
            CpError::Conflict(_) => "conflict",
            CpError::Validation(_) => "validation",
            CpError::UnknownPlugin(_) => "unknown_plugin",
            CpError::InsufficientCredits(_) => "insufficient_credits",
            CpError::LabUnavailable(_) => "lab_unavailable",
            CpError::NoGateway(_) => "no_gateway",
            CpError::TokenRequired(_) => "token_required",
            CpError::Db(_) => "db",
            CpError::Internal(_) => "internal",
        }
    }

    /// The JSON body sent to the client.
    pub fn body(&self) -> ErrorBody {
        ErrorBody {
            error: self.to_string(),
            code: self.code().to_string(),
        }
    }
}

/// Text Postgres cannot store (U+0000 in `text`, `\u0000` in `jsonb`) is the caller's
/// mistake, not an outage: 422, so nobody retries it as one.
impl From<sqlx::Error> for CpError {
    fn from(e: sqlx::Error) -> Self {
        match &e {
            sqlx::Error::Database(db)
                if matches!(db.code().as_deref(), Some("22021" | "22P05")) =>
            {
                CpError::Validation("text cannot contain the NUL character (U+0000)".into())
            }
            _ => CpError::Db(e),
        }
    }
}

impl From<serde_json::Error> for CpError {
    fn from(e: serde_json::Error) -> Self {
        CpError::Internal(format!("serialization error: {e}"))
    }
}

impl IntoResponse for CpError {
    fn into_response(self) -> Response {
        if matches!(self, CpError::Db(_) | CpError::Internal(_)) {
            tracing::error!(error = %self, code = self.code(), "request failed");
        } else {
            tracing::debug!(error = %self, code = self.code(), "request rejected");
        }
        (self.status(), Json(self.body())).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_and_code_mapping() {
        let cases: Vec<(CpError, StatusCode, &str)> = vec![
            (
                CpError::BadJson("x".into()),
                StatusCode::BAD_REQUEST,
                "bad_json",
            ),
            (
                CpError::Unauthorized,
                StatusCode::UNAUTHORIZED,
                "unauthorized",
            ),
            (
                CpError::Builtin("x".into()),
                StatusCode::FORBIDDEN,
                "builtin",
            ),
            (
                CpError::NotFound("x".into()),
                StatusCode::NOT_FOUND,
                "not_found",
            ),
            (
                CpError::NoPipeline("x".into()),
                StatusCode::NOT_FOUND,
                "no_pipeline",
            ),
            (
                CpError::Conflict("x".into()),
                StatusCode::CONFLICT,
                "conflict",
            ),
            (
                CpError::Validation("x".into()),
                StatusCode::UNPROCESSABLE_ENTITY,
                "validation",
            ),
            (
                CpError::UnknownPlugin("x".into()),
                StatusCode::UNPROCESSABLE_ENTITY,
                "unknown_plugin",
            ),
            (
                CpError::InsufficientCredits("x".into()),
                StatusCode::PAYMENT_REQUIRED,
                "insufficient_credits",
            ),
            (
                CpError::LabUnavailable("x".into()),
                StatusCode::SERVICE_UNAVAILABLE,
                "lab_unavailable",
            ),
            (
                CpError::NoGateway("x".into()),
                StatusCode::NOT_FOUND,
                "no_gateway",
            ),
            (
                CpError::TokenRequired("x".into()),
                StatusCode::FORBIDDEN,
                "token_required",
            ),
            (
                CpError::Db(sqlx::Error::RowNotFound),
                StatusCode::INTERNAL_SERVER_ERROR,
                "db",
            ),
            (
                CpError::Internal("x".into()),
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
            ),
        ];
        let codes: std::collections::HashSet<&str> =
            cases.iter().map(|(e, _, _)| e.code()).collect();
        assert_eq!(codes.len(), cases.len(), "codes are unique");
        for (err, status, code) in cases {
            assert_eq!(err.status(), status, "{err:?}");
            assert_eq!(err.code(), code, "{err:?}");
            assert_eq!(err.body().code, code);
        }
    }

    #[test]
    fn body_carries_message() {
        let b = CpError::UnknownPlugin("unknown plugin \"foo\"".into()).body();
        assert_eq!(b.error, "unknown plugin \"foo\"");
        assert_eq!(b.code, "unknown_plugin");
    }
}
