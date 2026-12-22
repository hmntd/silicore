pub mod telemetry;
pub mod worker;

use axum::extract::rejection::JsonRejection;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Serialize;
use silicore_dag::{TaskDag, validate_dag};

#[derive(Debug, Serialize)]
struct HealthResponse {
    status: &'static str,
    version: &'static str,
}

#[derive(Debug, Serialize)]
struct ValidateDagSuccess {
    valid: bool,
    topological_order: Vec<String>,
}

#[derive(Debug, Serialize)]
struct ErrorResponse {
    error: String,
}

async fn healthz() -> (StatusCode, Json<HealthResponse>) {
    (
        StatusCode::OK,
        Json(HealthResponse {
            status: "ok",
            version: env!("CARGO_PKG_VERSION"),
        }),
    )
}

async fn validate_dag_handler(payload: Result<Json<TaskDag>, JsonRejection>) -> impl IntoResponse {
    let Json(dag) = match payload {
        Ok(json) => json,
        Err(rejection) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(ErrorResponse {
                    error: rejection.body_text(),
                }),
            )
                .into_response();
        }
    };

    match validate_dag(&dag) {
        Ok(topological_order) => (
            StatusCode::OK,
            Json(ValidateDagSuccess {
                valid: true,
                topological_order,
            }),
        )
            .into_response(),
        Err(err) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(ErrorResponse {
                error: err.to_string(),
            }),
        )
            .into_response(),
    }
}

/// Builds the kernel HTTP router (`GET /healthz`, `POST /v1/dags/validate`).
pub fn build_router() -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/dags/validate", post(validate_dag_handler))
}
