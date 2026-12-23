use crate::outbox::{LogOutboxSink, OutboxRelayConfig, OutboxSink};
use chronicle_core::{ChronicleError, OutboxMessage, RetryPolicy};
use futures_util::future::BoxFuture;
use reqwest::{Client, Url, redirect};
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::Duration;

/// Where [`HttpOutboxSink`] posts messages. A topic without a URL of its own goes to `default_url`;
/// without that either, it is only logged.
#[derive(Clone)]
pub struct HttpOutboxConfig {
    pub default_url: Option<String>,
    pub topic_urls: BTreeMap<String, String>,
    /// Limit for one whole attempt, from connecting to the response status.
    pub timeout: Duration,
}

impl Default for HttpOutboxConfig {
    fn default() -> Self {
        Self {
            default_url: None,
            topic_urls: BTreeMap::new(),
            timeout: Duration::from_secs(10),
        }
    }
}

/// Posts each message as JSON to the URL of its topic. Only a 2xx response counts as delivered, and
/// redirects are not followed. Every URL is a lane of its own.
///
/// Delivery is at least once: `Idempotency-Key` and the body are the same on every attempt, so that
/// the receiver can recognise a repeat.
pub struct HttpOutboxSink {
    client: Client,
    timeout: Duration,
    destinations: Vec<Url>,
    default: Option<usize>,
    topics: BTreeMap<String, usize>,
}

/// The request body. It has nothing that changes from one attempt to the next.
#[derive(Serialize)]
struct Envelope<'a> {
    id: &'a str,
    topic: &'a str,
    partition_key: &'a str,
    workflow_id: &'a str,
    run_id: &'a str,
    created_at: String,
    headers: &'a BTreeMap<String, String>,
    payload: &'a Value,
}

impl HttpOutboxSink {
    pub fn new(config: HttpOutboxConfig) -> Result<Self, ChronicleError> {
        let client = Client::builder()
            .redirect(redirect::Policy::none())
            .timeout(config.timeout)
            .user_agent(concat!("chronicle-wf/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| ChronicleError::Internal(format!("HTTP client: {}", describe(e))))?;
        let mut destinations = Vec::new();
        let default = config
            .default_url
            .map(|url| destination_index(&mut destinations, &url))
            .transpose()?;
        let topics = config
            .topic_urls
            .into_iter()
            .map(|(topic, url)| Ok((topic, destination_index(&mut destinations, &url)?)))
            .collect::<Result<_, ChronicleError>>()?;
        Ok(Self {
            client,
            timeout: config.timeout,
            destinations,
            default,
            topics,
        })
    }

    /// Relay settings for remote delivery. A claimed batch is sent all at once, so the lease only
    /// has to outlast one attempt.
    pub fn relay_config(&self) -> OutboxRelayConfig {
        OutboxRelayConfig {
            batch_size: 16,
            lease_duration: self.timeout.saturating_add(Duration::from_secs(10)),
            poll_interval: Duration::from_millis(100),
            retry_policy: RetryPolicy {
                initial_interval_ms: 1_000,
                backoff_coefficient: 2.0,
                maximum_interval_ms: 300_000,
                maximum_attempts: 10,
                non_retryable_errors: Vec::new(),
                jitter_ratio: 0.2,
            },
        }
    }

    fn destination(&self, topic: &str) -> Option<usize> {
        self.topics.get(topic).copied().or(self.default)
    }

    async fn post(&self, url: &Url, msg: &OutboxMessage) -> Result<(), String> {
        let envelope = Envelope {
            id: msg.id.as_str(),
            topic: &msg.topic,
            partition_key: &msg.partition_key,
            workflow_id: msg.workflow_id.as_str(),
            run_id: msg.run_id.as_str(),
            created_at: msg.created_at.to_rfc3339(),
            headers: &msg.headers,
            payload: &msg.payload,
        };
        // Outbox ids derive from the workflow seed, which callers may reuse; run ids are unique.
        let key = format!("{}:{}", msg.run_id, msg.id);
        let response = self
            .client
            .post(url.clone())
            .header("Idempotency-Key", key)
            .json(&envelope)
            .send()
            .await
            .map_err(|e| format!("{}: {}", origin(url), describe(e)))?;
        let status = response.status();
        if status.is_success() {
            Ok(())
        } else if status.is_redirection() {
            Err(format!(
                "{}: redirect not followed (HTTP {status})",
                origin(url)
            ))
        } else {
            Err(format!("{}: HTTP {status}", origin(url)))
        }
    }
}

impl OutboxSink for HttpOutboxSink {
    fn deliver<'a>(&'a self, msg: &'a OutboxMessage) -> BoxFuture<'a, Result<(), String>> {
        match self.destination(&msg.topic) {
            Some(i) => Box::pin(self.post(&self.destinations[i], msg)),
            None => LogOutboxSink.deliver(msg),
        }
    }

    /// One per URL, and one for the topics that are only logged.
    fn lanes(&self) -> usize {
        self.destinations.len() + 1
    }

    fn lane_of(&self, msg: &OutboxMessage) -> usize {
        self.destination(&msg.topic)
            .unwrap_or(self.destinations.len())
    }
}

/// Index of `url` in `destinations`, adding it if it is new.
fn destination_index(destinations: &mut Vec<Url>, url: &str) -> Result<usize, ChronicleError> {
    // The URL may hold credentials, so the error does not repeat it.
    let url = Url::parse(url)
        .map_err(|e| ChronicleError::InvalidArgument(format!("invalid outbox URL: {e}")))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(ChronicleError::InvalidArgument(format!(
            "outbox URL must be http or https, not {}",
            url.scheme()
        )));
    }
    if let Some(known) = destinations.iter().position(|d| *d == url) {
        return Ok(known);
    }
    destinations.push(url);
    Ok(destinations.len() - 1)
}

/// The part of a URL that is safe to log and store: no credentials, path or query.
fn origin(url: &Url) -> String {
    url.origin().ascii_serialization()
}

/// The error with its causes, but without the URL, which may hold credentials.
fn describe(err: reqwest::Error) -> String {
    let err = err.without_url();
    let mut text = err.to_string();
    let mut source = std::error::Error::source(&err);
    while let Some(cause) = source {
        text.push_str(&format!(": {cause}"));
        source = cause.source();
    }
    text
}
