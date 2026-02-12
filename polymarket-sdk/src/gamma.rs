//! Gamma API client for Polymarket

use crate::{models::MarketBySlug, Error, Result};
use reqwest::Client;
use std::time::Duration;

/// Gamma API client for Polymarket
pub struct GammaClient {
    client: Client,
    base_url: String,
}

impl GammaClient {
    /// Create a new Gamma API client with default configuration
    pub fn new() -> Self {
        Self::with_base_url("https://gamma-api.polymarket.com".to_string())
    }

    /// Create a new Gamma API client with a custom base URL
    pub fn with_base_url(base_url: String) -> Self {
        let client = Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .expect("Failed to create HTTP client");

        Self { client, base_url }
    }

    /// Get market by slug
    /// 
    /// # Arguments
    /// * `slug` - The market slug (e.g., "btc-updown-15m-1766503800")
    /// * `include_tag` - Optional query parameter to include tags
    pub async fn get_market_by_slug(
        &self,
        slug: &str,
        include_tag: Option<bool>,
    ) -> Result<MarketBySlug> {
        let url = format!("{}/markets/slug/{}", self.base_url, slug);
        let mut request = self.client.get(&url);

        if let Some(include) = include_tag {
            request = request.query(&[("include_tag", include.to_string())]);
        }

        let response = request.send().await?;

        if !response.status().is_success() {
            let status = response.status();
            return Err(Error::Api {
                message: format!("API returned status: {}", status),
            });
        }

        response.json().await.map_err(Into::into)
    }
}

impl Default for GammaClient {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore] // Requires network access
    async fn test_gamma_client_creation() {
        let client = GammaClient::new();
        assert!(!client.base_url.is_empty());
    }
}

