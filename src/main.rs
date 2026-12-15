use sqlx::postgres::PgPoolOptions;

#[tokio::main]

async fn main() {
    let url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&url)
        .await
        .expect("failed to connect to database");

    rustdb_jobs::init_db(&pool)
        .await
        .expect("failed to create table");

    let port = std::env::var("PORT").unwrap_or_else(|_| "8080".to_string());
    let addr = format!("127.0.0.1:{}", port);
    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();
    println!("Listening on {}", addr);

    let workers: usize = std::env::var("WORKERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3);
    for n in 1..=workers {
        tokio::spawn(rustdb_jobs::run_worker(
            pool.clone(),
            format!("worker-{}", n),
        ));
    }

    axum::serve(listener, rustdb_jobs::app(pool)).await.unwrap();
}
