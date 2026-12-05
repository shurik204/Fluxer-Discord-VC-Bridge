use std::time::Duration;

use anyhow::{ensure, Context, Result};
use reqwest::Url;
use serde::Deserialize;

/// Service URLs advertised by a Fluxer instance.
pub struct FluxerEndpoints {
    pub gateway: String,
    /// Versioned public REST API base for bot requests.
    pub api: String,
    pub media: String,
}

#[derive(Deserialize)]
struct DiscoveryDocument {
    endpoints: AdvertisedEndpoints,
}

#[derive(Deserialize)]
struct AdvertisedEndpoints {
    gateway: String,
    api_public: Option<String>,
    api: Option<String>,
    media: String,
}

impl FluxerEndpoints {
    /// Discover an instance from a hostname or an HTTP(S) origin. Bare hosts use HTTPS.
    pub async fn discover(host: &str) -> Result<Self> {
        let host = host.trim();
        let origin = if host.contains("://") {
            host.to_owned()
        } else {
            format!("https://{host}")
        };
        let mut url = endpoint_url(&origin, "FLUXER_HOST", &["http", "https"])?;
        ensure!(
            url.path() == "/" && url.query().is_none(),
            "FLUXER_HOST must be an instance origin"
        );
        url.set_path("/.well-known/fluxer");

        let result = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?
            .get(url.clone())
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .with_context(|| format!("fetching Fluxer discovery at {url}"))?;
        let document: DiscoveryDocument = result
            .json()
            .await
            .context("reading Fluxer discovery document")?;
        Self::from_advertised(document.endpoints)
    }

    fn from_advertised(endpoints: AdvertisedEndpoints) -> Result<Self> {
        let mut gateway = endpoint_url(&endpoints.gateway, "endpoints.gateway", &["ws", "wss"])?;
        if gateway.path().is_empty() {
            gateway.set_path("/");
        }
        for (key, value) in [("v", "1"), ("encoding", "json")] {
            if !gateway.query_pairs().any(|(name, _)| name == key) {
                gateway.query_pairs_mut().append_pair(key, value);
            }
        }

        let api = endpoints
            .api_public
            .or(endpoints.api)
            .context("Fluxer discovery has no public API URL")?;
        let api = endpoint_url(&api, "endpoints.api_public", &["http", "https"])?;
        let media = endpoint_url(&endpoints.media, "endpoints.media", &["http", "https"])?;
        ensure!(
            api.query().is_none() && media.query().is_none(),
            "Fluxer API and media bases must not have a query"
        );
        Ok(Self {
            gateway: gateway.to_string(),
            api: format!("{}/v1", api.as_str().trim_end_matches('/')),
            media: media.as_str().trim_end_matches('/').to_owned(),
        })
    }
}

fn endpoint_url(value: &str, field: &str, schemes: &[&str]) -> Result<Url> {
    let url = Url::parse(value).with_context(|| format!("invalid URL for {field}"))?;
    ensure!(
        schemes.contains(&url.scheme()) && url.host_str().is_some(),
        "invalid scheme or host for {field}"
    );
    ensure!(
        url.username().is_empty() && url.password().is_none() && url.fragment().is_none(),
        "credentials and fragments are not supported in {field}"
    );
    Ok(url)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn uses_custom_instance_discovery_for_all_services() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(socket);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            assert_eq!(line, "GET /.well-known/fluxer HTTP/1.1\r\n");
            loop {
                line.clear();
                assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                assert!(!line.to_ascii_lowercase().starts_with("authorization:"));
            }
            let body = r#"{"endpoints":{
                "gateway":"wss://voice.example.org/socket?region=local",
                "api":"https://client.example.org/api",
                "api_public":"https://bot.example.org:8443/rest/",
                "media":"https://media.example.org/proxy/"
            }}"#;
            let response = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len());
            reader
                .into_inner()
                .write_all(response.as_bytes())
                .await
                .unwrap();
        });

        let endpoints = FluxerEndpoints::discover(&origin).await.unwrap();
        server.await.unwrap();
        assert_eq!(
            endpoints.gateway,
            "wss://voice.example.org/socket?region=local&v=1&encoding=json"
        );
        assert_eq!(endpoints.api, "https://bot.example.org:8443/rest/v1");
        assert_eq!(endpoints.media, "https://media.example.org/proxy");
    }

    #[test]
    fn accepts_the_legacy_api_field_and_existing_gateway_parameters() {
        let endpoints = FluxerEndpoints::from_advertised(AdvertisedEndpoints {
            gateway: "wss://example.org?v=1&encoding=json".into(),
            api_public: None,
            api: Some("https://example.org/api".into()),
            media: "https://example.org/media".into(),
        })
        .unwrap();
        assert_eq!(endpoints.gateway, "wss://example.org/?v=1&encoding=json");
        assert_eq!(endpoints.api, "https://example.org/api/v1");
    }
}
