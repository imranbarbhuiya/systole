//! One producer or worker process with the Rust client, like driver.mjs.
use std::collections::HashSet;
use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use systole::{Client, Context, Error, JobResult, NewJob, Worker};

#[derive(Deserialize)]
struct Opts {
    port: u16,
    token: String,
    role: String,
    n: usize,
    c: usize,
    batch: usize,
    rate: f64,
    warm: usize,
    pad: usize,
}

#[derive(Serialize, Deserialize)]
struct Item {
    id: usize,
    sent: i64,
    data: String,
}

#[derive(Default)]
struct Seen {
    ids: HashSet<usize>,
    latency: Vec<i64>,
}

fn now() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_micros() as i64
}

/// User and system time in seconds, and the memory high water mark in KiB.
fn usage() -> (f64, i64) {
    let mut u: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
    let s = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    // getrusage can include the parent's high water mark before exec.
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let peak = status.lines().find_map(|line| line.strip_prefix("VmHWM:")?.split_whitespace().next()?.parse().ok());
    (s(u.ru_utime) + s(u.ru_stime), peak.unwrap_or(u.ru_maxrss as i64 / 1024))
}

fn out(line: String) {
    let mut o = std::io::stdout().lock();
    writeln!(o, "{line}").unwrap();
    o.flush().unwrap();
}

/// The seconds it took, and how late the latest send was in ms.
async fn send(client: &Client, o: &Arc<Opts>, from: usize, end: usize) -> (f64, f64) {
    let at = Arc::new(AtomicUsize::new(from));
    let start = Instant::now();
    let mut tasks = Vec::new();
    for _ in 0..o.c {
        let (client, o, at) = (client.clone(), o.clone(), at.clone());
        tasks.push(tokio::spawn(async move {
            let mut late = Duration::ZERO;
            loop {
                let first = at.fetch_add(o.batch, Ordering::Relaxed);
                if first >= end {
                    return late;
                }
                if o.rate > 0.0 {
                    let due = start + Duration::from_secs_f64(first as f64 / o.rate);
                    tokio::time::sleep_until(due.into()).await;
                    late = late.max(due.elapsed());
                }
                let sent = now();
                let job = |id| NewJob::new("bench").name("bench").payload(&Item { id, sent, data: "x".repeat(o.pad) });
                if o.batch == 1 {
                    client.enqueue(job(first)).await.unwrap();
                } else {
                    assert_eq!(client.enqueue_many((0..o.batch).map(|i| job(first + i))).await.unwrap().len(), o.batch);
                }
            }
        }));
    }
    let mut late = Duration::ZERO;
    for task in tasks {
        late = late.max(task.await.unwrap());
    }
    (start.elapsed().as_secs_f64(), late.as_secs_f64() * 1000.0)
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let o: Arc<Opts> = Arc::new(serde_json::from_str(&std::env::args().nth(1).unwrap()).unwrap());
    let client = Client::builder().url(format!("http://127.0.0.1:{}", o.port)).token(&o.token).build()?;
    if o.role == "work" {
        let seen = Arc::new(Mutex::new(Seen::default()));
        let done = Arc::new(tokio::sync::Notify::new());
        let (s, d, p) = (seen.clone(), done.clone(), o.clone());
        let worker = Worker::builder(client.clone())
            .queue("bench")
            .concurrency(o.c)
            .on_error(|e| {
                eprintln!("worker error {e:?}");
                std::process::exit(1)
            })
            .handle("bench", move |job: Item, _: Context| {
                let start = now();
                let mut s = s.lock().unwrap();
                assert!(job.data.len() == p.pad && job.id < p.n && s.ids.insert(job.id));
                if p.rate > 0.0 && job.id >= p.warm {
                    s.latency.push(start - job.sent);
                }
                if s.ids.len() == p.n {
                    d.notify_one();
                }
                async { JobResult::Ok(()) }
            })
            .build()?;
        out("\"ready\"".into());
        let (start, (used, _)) = (Instant::now(), usage());
        tokio::spawn(worker.run());
        done.notified().await;
        loop {
            let q = client.queue("bench").await?.counts;
            if q.ready + q.active + q.waiting + q.failed == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let seconds = start.elapsed().as_secs_f64();
        let (cpu, peak) = usage();
        let s = seen.lock().unwrap();
        out(serde_json::json!({"seconds": seconds, "cpu": cpu - used, "peak": peak, "verified": s.ids.len(), "latency": s.latency}).to_string());
    } else {
        if o.rate == 0.0 {
            send(&client, &o, 0, o.warm).await;
        }
        let (used, _) = usage();
        let (seconds, lag) = send(&client, &o, if o.rate > 0.0 { 0 } else { o.warm }, o.n).await;
        let (cpu, peak) = usage();
        out(serde_json::json!({"seconds": seconds, "cpu": cpu - used, "peak": peak, "lagMs": lag}).to_string());
    }
    std::process::exit(0)
}
