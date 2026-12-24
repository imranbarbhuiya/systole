use std::error::Error as StdError;
use std::fmt;
use std::time::{Duration, SystemTime};

use base64::Engine as _;
use base64::alphabet::STANDARD;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use hmac::{Hmac, KeyInit, Mac};
use http::HeaderMap;
use serde::Deserialize;
use sha2::Sha256;

use crate::error::{Error, is_traceparent};
use crate::model::Json;
use crate::time::unix_millis;

/// Secrets are often copied without their padding.
const BASE64: GeneralPurpose =
    GeneralPurpose::new(&STANDARD, GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent));

/// Checks that a push queue's request came from your server and is recent.
///
/// Give it the body exactly as it arrived. Parsing it and writing it again breaks the signature. A
/// repeat within the tolerance passes: use the job's id and attempt to spot one.
///
/// ```
/// use systole::{PushedJob, Webhook, WebhookError};
///
/// fn receive(webhook: &Webhook, headers: &http::HeaderMap, body: &[u8]) -> Result<PushedJob, WebhookError> {
///     webhook.verify(headers, body)
/// }
///
/// # fn main() -> Result<(), systole::Error> {
/// let webhook = Webhook::new("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw")?;
/// assert!(receive(&webhook, &http::HeaderMap::new(), b"{}").is_err());
/// # Ok(()) }
/// ```
#[derive(Clone)]
pub struct Webhook {
    keys: Vec<Hmac<Sha256>>,
    tolerance: Duration,
}

impl fmt::Debug for Webhook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Webhook").field("tolerance", &self.tolerance).finish_non_exhaustive()
    }
}

/// The job in a push queue's request.
///
/// ```
/// # fn f(job: systole::PushedJob) -> Result<(), systole::Error> {
/// let to: String = job.payload.parse()?;
/// println!("attempt {} of job {} for {to}", job.attempt, job.id);
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, Deserialize)]
#[non_exhaustive]
pub struct PushedJob {
    /// The job's id.
    pub id: String,
    /// The queue it came from.
    pub queue: String,
    /// Its name.
    pub name: String,
    /// The group it counts towards, if the server says.
    pub group: Option<String>,
    /// 1 on the first try.
    pub attempt: u32,
    /// What it was enqueued with.
    pub payload: Json,
    /// The W3C trace context it was enqueued with. The signature doesn't cover this header, so only
    /// use it for tracing. [`verify_parts`](Webhook::verify_parts) leaves it `None`.
    #[serde(skip)]
    pub traceparent: Option<String>,
}

/// Why a request was refused. Answer it with `401` or `400`, and don't act on it.
///
/// ```
/// use systole::WebhookError;
/// assert_eq!(WebhookError::Signature.to_string(), "no signature matches");
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum WebhookError {
    /// This header is missing or not text.
    MissingHeader(&'static str),
    /// It was signed too long ago, or in the future.
    Timestamp,
    /// Nobody with the secret signed this.
    Signature,
    /// The signature is right, but the body is not a job, or not the one in the header.
    Body(Box<dyn StdError + Send + Sync>),
}

impl fmt::Display for WebhookError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WebhookError::MissingHeader(name) => write!(f, "the request has no {name} header"),
            WebhookError::Timestamp => f.write_str("the timestamp is outside the tolerance"),
            WebhookError::Signature => f.write_str("no signature matches"),
            WebhookError::Body(_) => f.write_str("the signature is right, but the body is not a job"),
        }
    }
}

impl StdError for WebhookError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            WebhookError::Body(source) => Some(&**source),
            _ => None,
        }
    }
}

impl Webhook {
    /// Takes the queue's secret: `whsec_` and base64.
    ///
    /// ```
    /// assert!(systole::Webhook::new("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw").is_ok());
    /// assert!(systole::Webhook::new("whsec_").is_err());
    /// ```
    pub fn new(secret: &str) -> Result<Self, Error> {
        Ok(Webhook { keys: vec![key(secret)?], tolerance: Duration::from_secs(300) })
    }

    /// Accepts a second secret too, while you replace one.
    ///
    /// ```
    /// # fn main() -> Result<(), systole::Error> {
    /// let webhook = systole::Webhook::new("whsec_bmV3IHNlY3JldA==")?.or_secret("whsec_b2xkIHNlY3JldA==")?;
    /// # Ok(()) }
    /// ```
    pub fn or_secret(mut self, secret: &str) -> Result<Self, Error> {
        self.keys.push(key(secret)?);
        Ok(self)
    }

    /// How old or how far ahead a request may be. Default 5 minutes.
    ///
    /// ```
    /// # fn main() -> Result<(), systole::Error> {
    /// use std::time::Duration;
    /// let strict = systole::Webhook::new("whsec_c2VjcmV0")?.tolerance(Duration::from_secs(30));
    /// # Ok(()) }
    /// ```
    #[must_use]
    pub fn tolerance(mut self, tolerance: Duration) -> Self {
        self.tolerance = tolerance;
        self
    }

    /// Checks a request and returns its job.
    ///
    /// ```
    /// # fn f(webhook: systole::Webhook, headers: http::HeaderMap, body: Vec<u8>) -> Result<(), systole::WebhookError> {
    /// let job = webhook.verify(&headers, &body)?;
    /// # Ok(()) }
    /// ```
    pub fn verify(&self, headers: &HeaderMap, body: &[u8]) -> Result<PushedJob, WebhookError> {
        let text = |name| headers.get(name).and_then(|value| value.to_str().ok()).unwrap_or_default();
        let mut job = self.verify_parts(text("webhook-id"), text("webhook-timestamp"), text("webhook-signature"), body)?;
        job.traceparent = Some(text("traceparent")).filter(|header| is_traceparent(header)).map(str::to_owned);
        Ok(job)
    }

    /// The same for a framework without [`http::HeaderMap`]: takes the headers `webhook-id`,
    /// `webhook-timestamp` and `webhook-signature`, empty if missing. Read `traceparent` yourself if you
    /// need it.
    ///
    /// ```
    /// # fn f(webhook: systole::Webhook) -> Result<(), systole::WebhookError> {
    /// # let (id, timestamp, signature, body) = ("", "", "", b"");
    /// let job = webhook.verify_parts(id, timestamp, signature, body)?;
    /// # Ok(()) }
    /// ```
    pub fn verify_parts(&self, id: &str, timestamp: &str, signature: &str, body: &[u8]) -> Result<PushedJob, WebhookError> {
        for (name, value) in [("webhook-id", id), ("webhook-timestamp", timestamp), ("webhook-signature", signature)] {
            if value.is_empty() {
                return Err(WebhookError::MissingHeader(name));
            }
        }
        // Digits only: `parse` would take a sign too.
        let signed_at = Some(timestamp).filter(|text| text.len() <= 12 && text.bytes().all(|byte| byte.is_ascii_digit()));
        let signed_at: u64 = signed_at.and_then(|text| text.parse().ok()).ok_or(WebhookError::Timestamp)?;
        let now = unix_millis(SystemTime::now()).unsigned_abs();
        if Duration::from_millis(now.abs_diff(signed_at.saturating_mul(1_000))) > self.tolerance {
            return Err(WebhookError::Timestamp);
        }
        let matches =
            signature.split(' ').filter_map(|part| part.strip_prefix("v1,")).filter_map(|text| BASE64.decode(text).ok()).any(|given| {
                self.keys.iter().any(|key| {
                    let mut mac = key.clone();
                    for part in [id.as_bytes(), b".", timestamp.as_bytes(), b".", body] {
                        mac.update(part);
                    }
                    mac.verify_slice(&given).is_ok() // Compares in constant time.
                })
            });
        if !matches {
            return Err(WebhookError::Signature);
        }
        let job: PushedJob = serde_json::from_slice(body).map_err(|error| WebhookError::Body(error.into()))?;
        if job.id != id {
            return Err(WebhookError::Body("it is for another job than webhook-id".into()));
        }
        Ok(job)
    }
}

fn key(secret: &str) -> Result<Hmac<Sha256>, Error> {
    let bad = || Error::InvalidInput("the webhook secret must be \"whsec_\" and base64".into());
    let bytes = BASE64.decode(secret.strip_prefix("whsec_").unwrap_or(secret)).map_err(|_| bad())?;
    if bytes.is_empty() {
        return Err(bad());
    }
    Hmac::new_from_slice(&bytes).map_err(|_| bad())
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &[u8] = b"a very secret key of some length";
    const BODY: &str = r#"{"id":"42","queue":"mail","name":"welcome","attempt":1,"payload":{"to":"ada é"}}"#;

    fn now() -> i64 {
        unix_millis(SystemTime::now()) / 1_000
    }

    fn sign(timestamp: &str, body: &str) -> String {
        let mut mac = Hmac::<Sha256>::new_from_slice(KEY).unwrap();
        mac.update(format!("42.{timestamp}.{body}").as_bytes());
        format!("v1,bm90IGl0 v1a,xx v1,{}", BASE64.encode(mac.finalize().into_bytes()))
    }

    #[test]
    fn webhooks_need_the_right_secret_body_id_and_time() {
        let secret = format!("whsec_{}", BASE64.encode(KEY));
        let webhook = Webhook::new(&secret).unwrap();
        let time = now().to_string();
        let signature = sign(&time, BODY);

        let job = webhook.verify_parts("42", &time, &signature, BODY.as_bytes()).unwrap();
        assert_eq!((job.id.as_str(), job.queue.as_str(), job.name.as_str(), job.attempt), ("42", "mail", "welcome", 1));
        assert_eq!(job.payload.get(), r#"{"to":"ada é"}"#);

        let mut headers = HeaderMap::new();
        for (name, value) in [("webhook-id", "42"), ("webhook-timestamp", &time), ("webhook-signature", &signature)] {
            headers.insert(name, value.parse().unwrap());
        }
        let both = Webhook::new("whsec_b2xk").unwrap().or_secret(secret.trim_end_matches('=')).unwrap();
        assert_eq!(both.verify(&headers, BODY.as_bytes()).unwrap().traceparent, None);
        let trace = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        for (header, seen) in [(trace, Some(trace)), ("00-a-b-01", None), ("", None)] {
            headers.insert("traceparent", header.parse().unwrap());
            assert_eq!(both.verify(&headers, BODY.as_bytes()).unwrap().traceparent.as_deref(), seen);
        }
        assert!(matches!(both.verify(&HeaderMap::new(), BODY.as_bytes()), Err(WebhookError::MissingHeader("webhook-id"))));

        let other = Webhook::new("whsec_b2xk").unwrap();
        assert!(matches!(other.verify_parts("42", &time, &signature, BODY.as_bytes()), Err(WebhookError::Signature)));
        assert!(matches!(webhook.verify_parts("42", &time, &signature, format!("{BODY} ").as_bytes()), Err(WebhookError::Signature)));
        assert!(matches!(webhook.verify_parts("43", &time, &signature, BODY.as_bytes()), Err(WebhookError::Signature)));
        for late in [now() - 400, now() + 400] {
            let late = late.to_string();
            assert!(matches!(webhook.verify_parts("42", &late, &sign(&late, BODY), BODY.as_bytes()), Err(WebhookError::Timestamp)));
        }
        for odd in ["NaN", "-1", "+1", "99999999999999999999"] {
            assert!(matches!(webhook.verify_parts("42", odd, &sign(odd, BODY), BODY.as_bytes()), Err(WebhookError::Timestamp)), "{odd}");
        }
        for body in ["[]", &BODY.replace("\"42\"", "\"43\"")] {
            assert!(matches!(webhook.verify_parts("42", &time, &sign(&time, body), body.as_bytes()), Err(WebhookError::Body(_))), "{body}");
        }
        for secret in ["", "whsec_", "whsec_!"] {
            assert!(Webhook::new(secret).is_err(), "{secret}");
        }
    }

    /// The example that the Standard Webhooks libraries test with. Its body is no job, which only a
    /// request with a good signature gets to hear.
    #[test]
    fn webhooks_match_a_known_signature() {
        let webhook = Webhook::new("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw").unwrap().tolerance(Duration::MAX);
        let verify = |body: &str| {
            let signature = "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=";
            webhook.verify_parts("msg_p5jXN8AQM9LWM0D4loKWxJek", "1614265330", signature, body.as_bytes())
        };
        assert!(matches!(verify(r#"{"test": 2432232314}"#), Err(WebhookError::Body(_))));
        assert!(matches!(verify(r#"{"test": 2432232315}"#), Err(WebhookError::Signature)));
    }
}
