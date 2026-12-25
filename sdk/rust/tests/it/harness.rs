use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use systole::{Client, JobDetail, Worker, WorkerBuilder, WorkerError, WorkerErrorKind};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::sleep;

pub(crate) const TOKEN: &str = "test-token";

pub(crate) fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// Whether the server is older than 0.`minor`. `SYSTOLE_OLD_SERVER` says so, and not the server, so
/// that a new one can't pass for an old one.
pub(crate) fn older_than(minor: u32) -> bool {
    let Ok(version) = std::env::var("SYSTOLE_OLD_SERVER") else { return false };
    let found = version.strip_prefix("0.").and_then(|rest| rest.split('.').next()?.parse::<u32>().ok());
    found.unwrap_or_else(|| panic!("SYSTOLE_OLD_SERVER must be a version such as 0.1.0, not {version:?}")) < minor
}

fn unique() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// A server of the test's own, which it may kill. Its files go away with it.
pub(crate) struct Server {
    child: Child,
    dir: PathBuf,
    pub(crate) port: u16,
}

impl Server {
    pub(crate) async fn start() -> Server {
        let dir = std::env::temp_dir().join(format!("systole-rust-{}-{}", std::process::id(), unique()));
        std::fs::create_dir_all(&dir).unwrap();
        // Another program may take the port before the server does, so try again then.
        for _ in 0..5 {
            let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
            let mut child = spawn(&dir, port);
            if up(&mut child, port).await {
                return Server { child, dir, port };
            }
        }
        panic!("the server does not start: {}", std::fs::read_to_string(dir.join("log")).unwrap_or_default());
    }

    /// `kill -9`: the server gets no chance to tidy up.
    pub(crate) async fn kill(&mut self) {
        self.child.kill().await.unwrap();
    }

    /// The same port and the same file.
    pub(crate) async fn start_again(&mut self) {
        self.child = spawn(&self.dir, self.port);
        assert!(up(&mut self.child, self.port).await, "the server does not start again");
    }

    pub(crate) fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    pub(crate) fn client(&self) -> Client {
        client(&self.url())
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn spawn(dir: &std::path::Path, port: u16) -> Child {
    static PROGRAM: OnceLock<PathBuf> = OnceLock::new();
    let program = PROGRAM.get_or_init(|| {
        let path =
            std::env::var_os("SYSTOLE_BIN").map_or_else(|| concat!(env!("CARGO_MANIFEST_DIR"), "/../../systole").into(), PathBuf::from);
        path.canonicalize().unwrap_or_else(|_| panic!("no server at {}. Build one, or set SYSTOLE_BIN to its full path", path.display()))
    });
    let log = std::fs::OpenOptions::new().create(true).append(true).open(dir.join("log")).unwrap();
    Command::new(program)
        .args(["serve", "--addr", &format!("127.0.0.1:{port}"), "--data"])
        .arg(dir.join("systole.db"))
        .env("SYSTOLE_TOKEN", TOKEN)
        .stdin(Stdio::null())
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

async fn up(child: &mut Child, port: u16) -> bool {
    for _ in 0..1_000 {
        if child.try_wait().unwrap().is_some() {
            return false;
        }
        if healthy(port).await.unwrap_or(false) {
            return true;
        }
        sleep(ms(20)).await;
    }
    false
}

async fn healthy(port: u16) -> std::io::Result<bool> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await?;
    stream.write_all(format!("GET /healthz HTTP/1.1\r\nhost: 127.0.0.1:{port}\r\nconnection: close\r\n\r\n").as_bytes()).await?;
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).await?;
    Ok(answer.starts_with(b"HTTP/1.1 200"))
}

pub(crate) fn client(url: &str) -> Client {
    Client::builder().url(url).token(TOKEN).build().unwrap()
}

#[derive(Debug, Clone)]
pub(crate) struct Sent {
    pub(crate) path: String,
    pub(crate) body: String,
}

pub(crate) enum Fault {
    /// Goes through.
    None,
    /// The request never arrives.
    Lost,
    /// It takes effect, but the answer is lost.
    Unanswered,
    /// The request arrives this much later.
    Late(Duration),
    /// The answer waits for this.
    Slow(oneshot::Receiver<()>),
    /// The server never sees it, and this comes back.
    Instead(&'static str),
    /// It takes effect, but this comes back.
    Replaced(&'static str),
}

/// A canned answer for [`Fault::Instead`] and [`Fault::Replaced`].
pub(crate) fn answer(status: &str, body: &str) -> &'static str {
    format!("HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len()).leak()
}

type Rule = Box<dyn FnMut(&Sent) -> Fault + Send>;
type Rewrite = Box<dyn Fn(&Sent, String) -> String + Send>;

/// Sits between a client and the server and makes the network fail.
pub(crate) struct Network {
    pub(crate) port: u16,
    sent: Arc<Mutex<Vec<Sent>>>,
    rule: Arc<Mutex<Rule>>,
    rewrite: Arc<Mutex<Rewrite>>,
    cuts: watch::Sender<u32>,
    accepting: JoinHandle<()>,
}

impl Network {
    pub(crate) async fn to(server: &Server) -> Network {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let sent = Arc::new(Mutex::new(Vec::new()));
        let rule: Arc<Mutex<Rule>> = Arc::new(Mutex::new(Box::new(|_| Fault::None)));
        let rewrite: Arc<Mutex<Rewrite>> = Arc::new(Mutex::new(Box::new(|_, body| body)));
        let cuts = watch::Sender::new(0);
        let (log, rules, cutter, upstream) = (Arc::clone(&sent), Arc::clone(&rule), cuts.clone(), server.port);
        let edits = Arc::clone(&rewrite);
        let accepting = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(relay(stream, upstream, Arc::clone(&log), Arc::clone(&rules), Arc::clone(&edits), cutter.subscribe()));
            }
        });
        Network { port, sent, rule, rewrite, cuts, accepting }
    }

    pub(crate) fn client(&self) -> Client {
        client(&format!("http://127.0.0.1:{}", self.port))
    }

    pub(crate) fn fault(&self, rule: impl FnMut(&Sent) -> Fault + Send + 'static) {
        *self.rule.lock().unwrap() = Box::new(rule);
    }

    /// Applies `fault` to the first request whose path has `part` in it.
    pub(crate) fn fault_once(&self, part: &'static str, fault: Fault) {
        let mut fault = Some(fault);
        self.fault(move |sent| if sent.path.contains(part) { fault.take().unwrap_or(Fault::None) } else { Fault::None });
    }

    /// Changes the bodies of answers.
    pub(crate) fn rewrite(&self, rewrite: impl Fn(&Sent, String) -> String + Send + 'static) {
        *self.rewrite.lock().unwrap() = Box::new(rewrite);
    }

    pub(crate) fn cut_streams(&self) {
        self.cuts.send_modify(|cuts| *cuts += 1);
    }

    pub(crate) fn sent(&self) -> Vec<Sent> {
        self.sent.lock().unwrap().clone()
    }

    pub(crate) fn forget(&self) {
        self.sent.lock().unwrap().clear();
    }

    pub(crate) fn count(&self, part: &str) -> usize {
        self.sent().iter().filter(|sent| sent.path.contains(part)).count()
    }
}

impl Drop for Network {
    fn drop(&mut self) {
        self.accepting.abort();
        self.cut_streams();
    }
}

/// One request per connection keeps this simple, and the client opens another.
async fn relay(
    mut stream: TcpStream,
    upstream: u16,
    log: Arc<Mutex<Vec<Sent>>>,
    rule: Arc<Mutex<Rule>>,
    rewrite: Arc<Mutex<Rewrite>>,
    mut cuts: watch::Receiver<u32>,
) -> Option<()> {
    let mut request = Vec::new();
    let mut chunk = [0; 16 * 1024];
    let (head, length) = loop {
        let read = stream.read(&mut chunk).await.ok().filter(|read| *read > 0)?;
        request.extend_from_slice(&chunk[..read]);
        let Some(end) = request.windows(4).position(|window| window == b"\r\n\r\n") else { continue };
        let head = String::from_utf8_lossy(&request[..end]).into_owned();
        let length =
            head.lines().find_map(|line| line.to_ascii_lowercase().strip_prefix("content-length:")?.trim().parse().ok()).unwrap_or(0);
        break (head, end + 4 + length);
    };
    while request.len() < length {
        let read = stream.read(&mut chunk).await.ok().filter(|read| *read > 0)?;
        request.extend_from_slice(&chunk[..read]);
    }
    let sent = Sent { path: head.split(' ').nth(1)?.to_owned(), body: String::from_utf8_lossy(&request[head.len() + 4..]).into_owned() };
    log.lock().unwrap().push(sent.clone());
    let fault = rule.lock().unwrap()(&sent);
    match &fault {
        Fault::Lost => return None,
        Fault::Instead(answer) => return stream.write_all(answer.as_bytes()).await.ok(),
        Fault::Late(delay) => sleep(*delay).await,
        _ => {}
    }
    let mut server = TcpStream::connect(("127.0.0.1", upstream)).await.ok()?;
    let stay = sent.path.starts_with("/v1/events");
    let split = head.find("\r\n")?;
    server.write_all(&request[..split]).await.ok()?;
    server.write_all(if stay { b"" } else { b"\r\nconnection: close" }).await.ok()?;
    server.write_all(&request[split..]).await.ok()?;
    if stay {
        tokio::select! {
            _ = tokio::io::copy_bidirectional(&mut stream, &mut server) => {}
            _ = cuts.changed() => {}
        }
        return None;
    }
    let mut answer = Vec::new();
    let mut eof = [0u8; 1];
    tokio::select! {
        res = server.read_to_end(&mut answer) => { res.ok()?; }
        res = stream.read(&mut eof), if matches!(fault, Fault::None) => {
            if matches!(res, Ok(0) | Err(_)) {
                return None;
            }
            server.read_to_end(&mut answer).await.ok()?;
        }
    }
    let text = String::from_utf8_lossy(&answer).into_owned();
    if let Some((head, body)) = text.split_once("\r\n\r\n") {
        let new = rewrite.lock().unwrap()(&sent, body.to_owned());
        if new != body {
            let status = head.lines().next()?;
            answer = format!("{status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{new}", new.len()).into_bytes();
        }
    }
    match fault {
        Fault::Unanswered => return None,
        Fault::Replaced(other) => return stream.write_all(other.as_bytes()).await.ok(),
        Fault::Slow(until) => drop(until.await),
        _ => {}
    }
    stream.write_all(&answer).await.ok()
}

/// What a worker reported: the job's id and the kind of error.
#[derive(Clone, Default)]
pub(crate) struct Reports(Arc<Mutex<Vec<(Option<String>, &'static str)>>>);

impl Reports {
    pub(crate) fn hear(&self) -> impl Fn(&WorkerError) + Send + Sync + 'static {
        let reports = Arc::clone(&self.0);
        move |error| {
            let kind = match error.kind {
                WorkerErrorKind::Failed(_) => "failed",
                WorkerErrorKind::LeaseLost => "lease lost",
                WorkerErrorKind::Stuck => "stuck",
                WorkerErrorKind::Server(_) => "server",
                _ => "other",
            };
            reports.lock().unwrap().push((error.job.as_ref().map(|job| job.id.clone()), kind));
        }
    }

    pub(crate) fn kinds(&self) -> Vec<&'static str> {
        self.0.lock().unwrap().iter().map(|(_, kind)| *kind).collect()
    }

    pub(crate) fn about(&self, id: &str) -> Vec<&'static str> {
        self.0.lock().unwrap().iter().filter(|(job, _)| job.as_deref() == Some(id)).map(|(_, kind)| *kind).collect()
    }
}

/// A running worker. Dropping it drops its handlers.
pub(crate) struct Working {
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
    pub(crate) reports: Reports,
}

impl Working {
    /// Shuts down and waits for the end.
    pub(crate) async fn stop(mut self) {
        self.ask_to_stop();
        self.wait().await;
    }

    pub(crate) fn ask_to_stop(&mut self) {
        let _ = self.stop.take().unwrap().send(());
    }

    pub(crate) async fn wait(&mut self) {
        (&mut self.task).await.unwrap();
    }
}

impl Drop for Working {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// A worker for the queue `q`.
pub(crate) fn work(client: &Client, configure: impl FnOnce(WorkerBuilder) -> WorkerBuilder) -> Working {
    let reports = Reports::default();
    let worker = configure(Worker::builder(client.clone()).queue("q").on_error(reports.hear())).build().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        worker
            .run_until(async {
                if stopped.await.is_err() {
                    std::future::pending::<()>().await; // The test dropped it without a shutdown.
                }
            })
            .await;
    });
    Working { stop: Some(stop), task, reports }
}

pub(crate) async fn until(what: &str, mut check: impl AsyncFnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(20);
    while Instant::now() < end {
        if check().await {
            return;
        }
        sleep(ms(10)).await;
    }
    panic!("timed out: {what}");
}

pub(crate) async fn get(client: &Client, id: &str) -> JobDetail {
    client.job(id).await.unwrap().expect("the job exists")
}

pub(crate) async fn finished(client: &Client, id: &str) -> JobDetail {
    let mut found = None;
    until(&format!("job {id} finishes"), async || {
        // The server may be down for a moment.
        found = client.job(id).await.ok().flatten().filter(|found| found.job.state.is_finished());
        found.is_some()
    })
    .await;
    found.unwrap()
}

/// Something tests share with handlers.
#[derive(Clone, Default)]
pub(crate) struct Counter(Arc<AtomicU64>);

impl Counter {
    pub(crate) fn add(&self) -> u64 {
        self.0.fetch_add(1, Ordering::SeqCst) + 1
    }

    pub(crate) fn sub(&self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }

    pub(crate) fn get(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

#[derive(Clone)]
pub(crate) struct Seen<T>(Arc<Mutex<Vec<T>>>);

impl<T: Clone> Seen<T> {
    pub(crate) fn new() -> Self {
        Seen(Arc::default())
    }

    pub(crate) fn push(&self, value: T) {
        self.0.lock().unwrap().push(value);
    }

    pub(crate) fn all(&self) -> Vec<T> {
        self.0.lock().unwrap().clone()
    }
}
