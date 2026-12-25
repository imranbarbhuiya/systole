use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderValue};
use reqwest::{Method, Response, Url, redirect};
use serde::de::{DeserializeOwned, Error as _};
use serde::{Deserialize, Serialize};

use crate::error::{Code, Error};
use crate::model::Refusal;
use crate::time::backoff;

/// The server closes a connection that is idle for 65 s. Stay well clear of that.
const POOL_IDLE: Duration = Duration::from_secs(30);

pub(crate) struct Transport {
    http: reqwest::Client,
    base: String,
    url_jobs: Url,
    url_jobs_batch: Url,
    url_complete: Url,
    url_claim: Url,
    url_next: Url,
    token: Option<HeaderValue>,
    timeout: Duration,
    retries: u32,
}

pub(crate) struct Call {
    method: Method,
    path: String,
    /// JSON text. A clone for each try costs nothing.
    body: Option<Bytes>,
    /// Whether running it twice does no harm. Only then is it retried when the outcome is unknown.
    repeatable: bool,
}

impl Call {
    pub(crate) fn new(method: Method, path: impl Into<String>) -> Self {
        let repeatable = method == Method::GET;
        Call { method, path: path.into(), body: None, repeatable }
    }

    pub(crate) fn get(path: impl Into<String>) -> Self {
        Call::new(Method::GET, path)
    }

    pub(crate) fn post(path: impl Into<String>) -> Self {
        Call::new(Method::POST, path)
    }

    pub(crate) fn put(path: impl Into<String>) -> Self {
        Call::new(Method::PUT, path)
    }

    pub(crate) fn body<T: Serialize + ?Sized>(mut self, body: &T) -> Result<Self, Error> {
        let text = serde_json::to_vec(body).map_err(|source| Error::decode("the request", source))?;
        self.body = Some(text.into());
        Ok(self)
    }

    pub(crate) fn raw_body(mut self, body: Bytes) -> Self {
        self.body = Some(body);
        self
    }

    pub(crate) fn repeatable(mut self, repeatable: bool) -> Self {
        self.repeatable = repeatable;
        self
    }

    /// As errors name it. The query can have a unique key or a group, which may be private.
    pub(crate) fn name(&self) -> String {
        format!("{} {}", self.method, self.path.split('?').next().unwrap_or_default())
    }
}

impl Transport {
    pub(crate) fn new(url: &str, token: Option<&str>, timeout: Duration, retries: u32) -> Result<Arc<Self>, Error> {
        let bad = |why: &str| Error::InvalidInput(format!("the server URL {url:?} {why}"));
        let parsed = Url::parse(url).map_err(|error| bad(&format!("is not a URL: {error}")))?;
        match parsed.scheme() {
            "http" => {}
            "https" if cfg!(feature = "rustls-tls") => {}
            "https" => return Err(bad("needs the `rustls-tls` feature of the systole crate")),
            _ => return Err(bad("must start with http:// or https://")),
        }
        let token = token
            .map(|token| {
                let mut value = HeaderValue::try_from(format!("Bearer {token}"))
                    .map_err(|_| Error::InvalidInput("the token has characters that a header can't carry".into()))?;
                value.set_sensitive(true);
                Ok::<_, Error>(value)
            })
            .transpose()?;
        let http = reqwest::Client::builder()
            .user_agent(concat!("systole-rust/", env!("CARGO_PKG_VERSION")))
            .tcp_nodelay(true)
            // Following one could hand the token or a payload to another host.
            .redirect(redirect::Policy::none())
            .pool_idle_timeout(POOL_IDLE)
            .build()
            .map_err(|error| Error::InvalidInput(format!("the HTTP client can't start: {error}")))?;
        let base = format!("{}{}", parsed.origin().ascii_serialization(), parsed.path().trim_end_matches('/'));
        let make_url = |suffix: &str| Url::parse(&format!("{base}{suffix}")).map_err(|error| bad(&format!("is not a URL: {error}")));
        let url_jobs = make_url("/v1/jobs")?;
        let url_jobs_batch = make_url("/v1/jobs/batch")?;
        let url_complete = make_url("/v1/complete")?;
        let url_claim = make_url("/v1/claim")?;
        let url_next = make_url("/v1/next")?;
        Ok(Arc::new(Transport { http, base, url_jobs, url_jobs_batch, url_complete, url_claim, url_next, token, timeout, retries }))
    }

    pub(crate) fn base(&self) -> &str {
        &self.base
    }

    /// Sends the call, again if that is safe, and reads the answer.
    pub(crate) async fn call<T: DeserializeOwned>(&self, call: Call) -> Result<T, Error> {
        self.call_with(call, |text| serde_json::from_slice(text)).await
    }

    /// For calls whose answer says no more than that they worked.
    pub(crate) async fn done(&self, call: Call) -> Result<(), Error> {
        #[derive(Deserialize)]
        struct Done {
            ok: bool,
        }
        let read = |text: &[u8]| match serde_json::from_slice(text)? {
            Done { ok: true } => Ok(()),
            Done { ok: false } => Err(serde_json::Error::custom("not ok")),
        };
        self.call_with(call, read).await
    }

    pub(crate) async fn call_with<T>(&self, call: Call, read: impl Fn(&[u8]) -> serde_json::Result<T>) -> Result<T, Error> {
        let mut failures = 0;
        let mut unsure = false;
        loop {
            match self.once_with(&call, self.timeout, &read).await {
                Err(error) if failures < self.retries && error.worth_repeating(call.repeatable) => {
                    unsure |= call.method != Method::GET && error.outcome_unknown();
                    tokio::time::sleep(backoff(failures, Duration::from_millis(200), Duration::from_secs(5))).await;
                    failures += 1;
                }
                Err(error) if unsure => return Err(error.after_unknown()),
                outcome => return outcome,
            }
        }
    }

    pub(crate) async fn once<T: DeserializeOwned>(&self, call: &Call, timeout: Duration) -> Result<T, Error> {
        self.once_with(call, timeout, |text| serde_json::from_slice(text)).await
    }

    pub(crate) fn timeout(&self) -> Duration {
        self.timeout
    }

    async fn once_with<T>(&self, call: &Call, timeout: Duration, read: impl Fn(&[u8]) -> serde_json::Result<T>) -> Result<T, Error> {
        let response = self.request(call, "application/json", Some(timeout)).await?;
        let status = response.status();
        let text = response.bytes().await.map_err(|error| no_answer(call, error))?;
        if !status.is_success() {
            return Err(refused(call, status.as_u16(), &text));
        }
        read(&text).map_err(|error| Error::UnexpectedResponse {
            status: status.as_u16(),
            message: format!("the answer is not what a Systole server sends: {error}"),
            request: call.name(),
        })
    }

    /// Opens the event stream. The caller reads it and decides when it has gone quiet.
    pub(crate) async fn open(&self, path: &str) -> Result<Response, Error> {
        let call = Call::get(path);
        let response = self.request(&call, "text/event-stream", None).await?;
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        let text = tokio::time::timeout(self.timeout, response.bytes()).await;
        Err(refused(&call, status.as_u16(), text.ok().and_then(Result::ok).as_deref().unwrap_or_default()))
    }

    async fn request(&self, call: &Call, accept: &'static str, timeout: Option<Duration>) -> Result<Response, Error> {
        let mut request = match call.path.as_str() {
            "/v1/jobs" => self.http.request(call.method.clone(), self.url_jobs.clone()),
            "/v1/jobs/batch" => self.http.request(call.method.clone(), self.url_jobs_batch.clone()),
            "/v1/complete" => self.http.request(call.method.clone(), self.url_complete.clone()),
            "/v1/claim" => self.http.request(call.method.clone(), self.url_claim.clone()),
            "/v1/next" => self.http.request(call.method.clone(), self.url_next.clone()),
            _ => self.http.request(call.method.clone(), format!("{}{}", self.base, call.path)),
        }
        .header(ACCEPT, HeaderValue::from_static(accept));
        if let Some(token) = &self.token {
            request = request.header(AUTHORIZATION, token.clone());
        }
        if let Some(timeout) = timeout {
            request = request.timeout(timeout);
        }
        if let Some(body) = call.body.clone() {
            request = request.header(CONTENT_TYPE, HeaderValue::from_static("application/json")).body(body);
        }
        request.send().await.map_err(|error| no_answer(call, error))
    }
}

fn no_answer(call: &Call, error: reqwest::Error) -> Error {
    Error::Network { sent: !(error.is_connect() || error.is_builder()), request: call.name(), source: Box::new(error.without_url()) }
}

fn refused(call: &Call, status: u16, text: &[u8]) -> Error {
    #[derive(Deserialize)]
    struct Answer {
        error: Refusal,
    }
    match serde_json::from_slice::<Answer>(text) {
        Ok(Answer { error: Refusal { code, message } }) => Error::Api { code: Code::parse(&code), status, message, request: call.name() },
        Err(_) => Error::UnexpectedResponse { status, message: "the answer is not a Systole server's".into(), request: call.name() },
    }
}
