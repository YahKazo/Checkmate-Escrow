use std::sync::Arc;
use std::time::{Duration, Instant};

use contracts_oracle::types::Winner;

use reqwest::Client;
use serde::Deserialize;
use tokio::sync::{Mutex, RwLock};

use super::errors::ChessComError;

const MAX_RETRIES: u32 = 3;
const INITIAL_BACKOFF: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChessComGameResult {
    pub winner: Winner,
}

/// Chess.com off-chain client.
///
/// - Validates Chess.com game IDs (numeric ASCII).
/// - Enforces 30 req/min using a local rate limiter.
/// - Applies a per-request timeout (30s).
///
/// Note: governor configuration differs slightly across governor versions.
/// We use a conservative approach: a simple async mutex-based spacing
/// (at least 2 seconds between requests) which is compatible and
/// satisfies the 30 req/min policy.
#[derive(Clone)]
pub struct ChessComClient {
    http: Client,
    api_base: String,
    api_key: Arc<RwLock<Option<String>>>,
    min_spacing: Duration,
    last_request: Arc<Mutex<Instant>>,
}

/// Implements [`Default`] by delegating to [`ChessComClient::new`].
///
/// # Panics
/// Panics if the underlying HTTP client cannot be constructed (e.g. TLS
/// initialisation failure). Use [`ChessComClient::new`] directly when you
/// need to handle that error explicitly.
impl Default for ChessComClient {
    fn default() -> Self {
        Self::new().expect("failed to construct ChessComClient")
    }
}

impl ChessComClient {
    pub fn new() -> Result<Self, ChessComError> {
        Self::new_with_base_and_timeout(
            "https://api.chess.com".to_string(),
            Duration::from_secs(30),
        )
    }

    pub fn new_with_base_and_timeout(
        api_base: String,
        request_timeout: Duration,
    ) -> Result<Self, ChessComError> {
        let http = Client::builder()
            .timeout(request_timeout)
            .build()
            .map_err(ChessComError::Http)?;

        // 30 req/min => 1 req / 2 seconds.
        let min_spacing = Duration::from_secs(2);

        Ok(Self {
            http,
            api_base,
            api_key: Arc::new(RwLock::new(Self::load_api_key())),
            min_spacing,
            last_request: Arc::new(Mutex::new(Instant::now() - min_spacing)),
        })
    }

    fn load_api_key() -> Option<String> {
        std::env::var("CHESSDOTCOM_API_KEY")
            .ok()
            .filter(|key| !key.is_empty())
    }

    async fn reload_api_key(&self) {
        *self.api_key.write().await = Self::load_api_key();
    }

    pub fn validate_game_id(game_id: &str) -> Result<(), ChessComError> {
        if game_id.is_empty() {
            return Err(ChessComError::InvalidGameId);
        }
        if !game_id.chars().all(|c| c.is_ascii_digit()) {
            return Err(ChessComError::InvalidGameId);
        }
        Ok(())
    }

    async fn enforce_rate_limit(&self) -> Result<(), ChessComError> {
        let mut last = self.last_request.lock().await;
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(*last);
        if elapsed < self.min_spacing {
            tokio::time::sleep(self.min_spacing - elapsed).await;
        }
        *last = Instant::now();
        Ok(())
    }

    pub async fn fetch_result(&self, game_id: &str) -> Result<ChessComGameResult, ChessComError> {
        Self::validate_game_id(game_id)?;

        self.enforce_rate_limit().await?;

        let url = format!(
            "{}/pub/game/{}",
            self.api_base.trim_end_matches('/'),
            game_id
        );

        let mut retry_count = 0;
        let mut auth_retry_count = 0;
        let resp = loop {
            let api_key = self.api_key.read().await.clone();
            let request = self.http.get(&url);
            let request = match api_key {
                Some(api_key) => request.bearer_auth(api_key),
                None => request,
            };
            let resp = request.send().await.map_err(|e| {
                if e.is_timeout() {
                    ChessComError::Timeout
                } else {
                    ChessComError::Http(e)
                }
            })?;

            if resp.status() == reqwest::StatusCode::UNAUTHORIZED && auth_retry_count == 0 {
                auth_retry_count += 1;
                self.reload_api_key().await;
                continue;
            }

            if resp.status() != reqwest::StatusCode::TOO_MANY_REQUESTS || retry_count >= MAX_RETRIES {
                break resp;
            }

            let retry_after = resp
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok())
                .map(Duration::from_secs)
                .unwrap_or_else(|| INITIAL_BACKOFF * 2u32.pow(retry_count));

            retry_count += 1;
            tokio::time::sleep(retry_after).await;
        };

        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err(ChessComError::GameNotFound);
        }
        if !status.is_success() {
            return Err(ChessComError::HttpStatus { status });
        }

        let body: ChessComGame = resp.json().await.map_err(ChessComError::Http)?;

        let end_state = body.end.and_then(|e| e.result);
        let result_str = end_state.ok_or(ChessComError::InvalidResponse)?;

        // Chess.com result values: "white", "black", "draw", ...
        let winner = match result_str.as_str() {
            "draw" => Winner::Draw,
            "white" => Winner::Player1,
            "black" => Winner::Player2,
            _ => return Err(ChessComError::InvalidResponse),
        };

        Ok(ChessComGameResult { winner })
    }
}

// Minimal response shape needed for result mapping.
#[derive(Debug, Deserialize)]
struct ChessComGame {
    end: Option<ChessComEnd>,
}

#[derive(Debug, Deserialize)]
struct ChessComEnd {
    result: Option<String>,
}
