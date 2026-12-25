use std::time::Duration;

use serde::Deserialize;
use tokio::time::{Instant, sleep, timeout};

use crate::error::{Error, percent_encode};
use crate::time::backoff;
use crate::transport::Transport;

/// The server sends a comment every 15 s.
const IDLE: Duration = Duration::from_secs(45);
/// The server's events are far shorter.
const MAX_LINE: usize = 64 * 1024;
const MAX_EVENT: usize = 64 * 1024;
/// The server takes about 8 KB.
const MAX_PATH: usize = 7_000;

/// What a worker wants to know. The rest of the stream is skipped.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Hint {
    /// There may be work.
    Look,
    /// This job was cancelled.
    Cancelled(String),
}

/// Keeps one event stream open for as long as it is polled.
pub(crate) async fn listen(transport: &Transport, queues: &[String], on_hint: impl Fn(Hint), on_error: impl Fn(Error)) {
    let path = path(queues);
    let mut failures: u32 = 0;
    loop {
        let mut opened_at = None;
        let outcome = follow(transport, &path, queues, &on_hint, &mut opened_at).await;
        if let Err(error) = outcome
            && failures == 0
        {
            on_error(error); // Once per outage.
        }
        // A server that accepts and then hangs up must not reset the backoff.
        let lasted = opened_at.is_some_and(|at: Instant| at.elapsed() > Duration::from_secs(5));
        failures = if lasted { 0 } else { failures.saturating_add(1) };
        sleep(backoff(failures.saturating_sub(1), Duration::from_millis(250), Duration::from_secs(15))).await;
    }
}

/// Reads one stream to its end.
async fn follow(
    transport: &Transport,
    path: &str,
    queues: &[String],
    on_hint: &impl Fn(Hint),
    opened_at: &mut Option<Instant>,
) -> Result<(), Error> {
    let lost = |source: Box<dyn std::error::Error + Send + Sync>| Error::Network { sent: true, request: "GET /v1/events".into(), source };
    let quiet = || lost("the event stream went quiet".into());
    let mut stream = timeout(IDLE, transport.open(path)).await.map_err(|_| quiet())??;
    *opened_at = Some(Instant::now());
    on_hint(Hint::Look); // Events may have passed while there was no stream.
    let mut parser = Parser::default();
    while let Some(chunk) = timeout(IDLE, stream.chunk()).await.map_err(|_| quiet())?.map_err(|error| lost(error.without_url().into()))? {
        let fits = parser.push(&chunk, |event, data| {
            if let Some(hint) = read(event, data, queues) {
                on_hint(hint);
            }
        });
        if !fits {
            return Err(lost("the event stream sent a line or event that is too long".into()));
        }
    }
    Ok(())
}

/// The server splits the list at commas after it has decoded it, so it can't take a name with one.
/// Without a list it sends the events of every queue.
fn path(queues: &[String]) -> String {
    let list = queues.iter().map(|queue| percent_encode(queue)).collect::<Vec<_>>().join(",");
    if queues.iter().any(|queue| queue.contains(',')) || list.len() > MAX_PATH {
        "/v1/events".into()
    } else {
        format!("/v1/events?queues={list}")
    }
}

/// An event we can't read is a lost hint: the regular claim and heartbeat cover it.
fn read(event: &[u8], data: &[u8], queues: &[String]) -> Option<Hint> {
    #[derive(Deserialize)]
    struct Ready {
        queue: String,
    }
    #[derive(Deserialize)]
    struct Cancelled {
        id: String,
    }
    match event {
        b"refresh" => Some(Hint::Look),
        b"ready" => serde_json::from_slice::<Ready>(data).ok().filter(|ready| queues.contains(&ready.queue)).map(|_| Hint::Look),
        b"cancelled" => serde_json::from_slice::<Cancelled>(data).ok().map(|job| Hint::Cancelled(job.id)),
        _ => None,
    }
}

/// Splits a server-sent event stream into events, whatever way the chunks fall.
#[derive(Default)]
struct Parser {
    line: Vec<u8>,
    /// The last byte was `\r`, so a `\n` now belongs to it.
    after_return: bool,
    event: Vec<u8>,
    data: Vec<u8>,
}

impl Parser {
    /// `false` once a line or unfinished event is too long. The rest of the stream is then of no use.
    #[must_use]
    fn push(&mut self, chunk: &[u8], mut on_event: impl FnMut(&[u8], &[u8])) -> bool {
        for &byte in chunk {
            let after_return = std::mem::replace(&mut self.after_return, byte == b'\r');
            match byte {
                b'\n' if after_return => {}
                b'\n' | b'\r' => {
                    if !self.end_line(&mut on_event) {
                        return false;
                    }
                }
                _ if self.line.len() == MAX_LINE => return false,
                _ => self.line.push(byte),
            }
        }
        true
    }

    #[must_use]
    fn end_line(&mut self, on_event: &mut impl FnMut(&[u8], &[u8])) -> bool {
        let line = std::mem::take(&mut self.line);
        if line.is_empty() {
            let (event, data) = (std::mem::take(&mut self.event), std::mem::take(&mut self.data));
            if let Some(data) = data.strip_suffix(b"\n") {
                on_event(&event, data);
            }
            return true;
        }
        let mut parts = line.splitn(2, |&byte| byte == b':');
        let field = parts.next().unwrap_or_default();
        let value = parts.next().unwrap_or_default();
        let value = value.strip_prefix(b" ").unwrap_or(value);
        match field {
            b"event" => self.event = value.to_vec(),
            b"data" => {
                if self.data.len() + value.len() + 1 > MAX_EVENT {
                    return false;
                }
                self.data.extend_from_slice(value);
                self.data.push(b'\n');
            }
            _ => {}
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_parse_the_same_however_the_chunks_fall() {
        let stream = b": hi\n\nevent: ready\r\ndata: {\"queue\":\"mail\"}\r\n\r\nevent: cancelled\ndata: {\"id\":\"1\",\n\
            data: \"queue\":\"mail\"}\n\ndata: broken\n\nevent: ready\rdata: {\"queue\":\"other\"}\r\revent:refresh\ndata:{}\n\nevent: ready\n\n";
        let queues = ["mail".to_owned()];
        for size in 1..=stream.len() {
            let mut parser = Parser::default();
            let (mut events, mut hints) = (0, Vec::new());
            for chunk in stream.chunks(size) {
                assert!(parser.push(chunk, |event, data| {
                    events += 1;
                    hints.extend(read(event, data, &queues));
                }));
            }
            assert_eq!((events, hints), (5, vec![Hint::Look, Hint::Cancelled("1".into()), Hint::Look]), "chunks of {size}");
        }
    }

    #[test]
    fn a_line_without_an_end_stops_the_stream() {
        let mut parser = Parser::default();
        let chunk = [b' '; 16 * 1024];
        assert!((0..4).all(|_| parser.push(&chunk, |_, _| {})));
        assert!(!parser.push(&chunk, |_, _| {}));
        assert_eq!(parser.line.len(), MAX_LINE);
    }

    #[test]
    fn an_event_without_a_blank_line_stops_the_stream() {
        let mut parser = Parser::default();
        let mut line = b"data: ".to_vec();
        line.extend_from_slice(&[b'x'; 16 * 1024 - 1]);
        line.push(b'\n');
        // Complete events separated by blank lines reset the counter and keep working.
        for _ in 0..8 {
            assert!(parser.push(&line, |_, _| {}));
            assert!(parser.push(b"\n", |_, _| {}));
        }
        // Data lines without a blank line are capped at MAX_EVENT.
        assert!((0..4).all(|_| parser.push(&line, |_, _| {})));
        assert!(!parser.push(b"data: x\n", |_, _| {}));
        assert!(parser.data.len() <= MAX_EVENT);
    }

    #[test]
    fn queues_that_the_filter_cannot_name_go_unfiltered() {
        let names = |names: &[&str]| names.iter().map(ToString::to_string).collect::<Vec<_>>();
        assert_eq!(path(&names(&["a b", "c"])), "/v1/events?queues=a%20b,c");
        assert_eq!(path(&names(&["a,b", "c"])), "/v1/events");
        assert_eq!(path(&vec!["é".repeat(100); 100]), "/v1/events");
    }
}
