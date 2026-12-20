use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::PgPool;

pub async fn init_db(pool: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS jobs (
            id         BIGSERIAL PRIMARY KEY,
            kind       TEXT NOT NULL,
            payload    JSONB NOT NULL DEFAULT '{}',
            status     TEXT NOT NULL DEFAULT 'queued'
                       CHECK (status IN ('queued', 'running', 'done', 'failed')),
            attempts   INT NOT NULL DEFAULT 0,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        )",
    )
    .execute(pool)
    .await?;

    sqlx::query(
        "ALTER TABLE jobs
                 ADD COLUMN IF NOT EXISTS max_attempts INT NOT NULL DEFAULT 3,
                 ADD COLUMN IF NOT EXISTS run_after TIMESTAMPTZ NOT NULL DEFAULT now(),
                 ADD COLUMN IF NOT EXISTS locked_at TIMESTAMPTZ,
                 ADD COLUMN IF NOT EXISTS last_error TEXT",
    )
    .execute(pool)
    .await?;

    Ok(())
}

fn empty_object() -> Value {
    json!({})
}

#[derive(Deserialize)]
struct NewJob {
    kind: String,
    #[serde(default = "empty_object")]
    payload: Value,
}

async fn enqueue(
    State(pool): State<PgPool>,
    Json(job): Json<NewJob>,
) -> Result<(StatusCode, Json<Value>), StatusCode> {
    if job.kind.trim().is_empty() {
        return Err(StatusCode::BAD_REQUEST);
    }
    let id: i64 =
        sqlx::query_scalar("INSERT INTO jobs (kind, payload) VALUES ($1, $2) RETURNING id")
            .bind(&job.kind)
            .bind(&job.payload)
            .fetch_one(&pool)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok((StatusCode::CREATED, Json(json!({ "id": id }))))
}

async fn job_status(
    State(pool): State<PgPool>,
    Path(id): Path<i64>,
) -> Result<Json<Value>, StatusCode> {
    let row: Option<(i64, String, String, i32)> =
        sqlx::query_as("SELECT id, kind, status, attempts FROM jobs WHERE id = $1")
            .bind(id)
            .fetch_optional(&pool)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let (id, kind, status, attempts) = row.ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(json!({
        "id": id, "kind": kind, "status": status, "attempts": attempts
    })))
}

pub fn app(pool: PgPool) -> Router {
    Router::new()
        .route("/jobs", post(enqueue))
        .route("/jobs/{id}", get(job_status))
        .with_state(pool)
}

pub async fn claim_next(pool: &PgPool) -> Result<Option<(i64, String, Value)>, sqlx::Error> {
    sqlx::query_as(
        "UPDATE jobs SET status = 'running', attempts = attempts + 1
        WHERE id = (
            SELECT id FROM jobs
            WHERE status = 'queued'
            ORDER BY id
            FOR UPDATE SKIP LOCKED
            LIMIT 1
        ):
        RETURNING id, kind, payload",
    )
    .fetch_optional(pool)
    .await
}

pub async fn mark_done(pool: &PgPool, id: i64) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE jobs SET status = 'done' WHERE id = $1")
        .bind(id)
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn fail_job(pool: &PgPool, id: i64, error: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE jobs SET
        status = CASE WHEN attempts >= max_attempts THEN 'failed' ELSE 'queued' END,
        run_after = now() + (power(2, attempts) * interval '1 second'),
        locked_at = NULL,
        last_error = $2
        WHERE id = $1",
    )
    .bind(id)
    .bind(error)
    .execute(pool)
    .await?;
    Ok(())
}
pub async fn requeue_stuck(pool: &PgPool, after_secs: f64) -> Result<u64, sqlx::Error> {
    let res = sqlx::query(
        "UPDATE jobs SET
            status = CASE WHEN atttempts >= max_attempts THEN 'failed'  ELSE 'queued' END,
            locked_at =  NULL,
            last_error = 'worker lost: timed out while running'
        WHERE status = 'running'
          AND locked_at < now() - ($1 * interval '1 second')",
    )
    .bind(after_secs)
    .execute(pool)
    .await?;
    Ok(res.rows_affected())
}

pub async fn run_worker(pool: PgPool, name: String) {
    let idle = std::time::Duration::from_secs(1);
    loop {
        match claim_next(&pool).await {
            Ok(Some((id, kind, payload))) => {
                println!("[{}] running job {} ({}) {}", name, id, kind, payload);
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                if let Err(e) = mark_done(&pool, id).await {
                    eprintln!("[{}] could not mark job {} done: {}", name, id, e);
                }
            }
            Ok(None) => tokio::time::sleep(idle).await,
            Err(e) => {
                eprintln!("[{}] claim error: {}", name, e);
                tokio::time::sleep(idle).await;
            }
        }
    }
}
