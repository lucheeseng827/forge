//! An in-process OpenAI-shaped engine that can be **killed and brought back** on the
//! same port, which is the one thing `wiremock` cannot do: dropping its server leaves
//! no way to rebind, and it never severs a connection that is mid-request.
//!
//! Hand-rolled over `TcpListener` on purpose. A kill has to look to the client the way
//! a dead box looks — established sockets reset, new ones refused — and that is only
//! guaranteed by owning the sockets.
#![allow(dead_code)] // Shared by several test crates; none uses all of it.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::Semaphore;
use tokio::task::{JoinHandle, JoinSet};

/// Knobs and counters, shared with the running server so a test can turn them mid-run.
#[derive(Default)]
pub struct EngineState {
    /// Milliseconds each completion takes.
    pub delay_ms: AtomicU64,
    /// Completions served over the engine's whole life, restarts included.
    pub served: AtomicUsize,
    /// Completion requests received, answered or not.
    pub requests: AtomicUsize,
    /// The model that each of them named, in the order they came.
    pub asked_for: Mutex<Vec<String>>,
    /// Completions in the engine now, waiting ones included.
    pub inflight: AtomicUsize,
    /// Those of them waiting for a slot. Only with [`Engine::with_slots`].
    pub waiting: AtomicUsize,
    slots: OnceLock<Semaphore>,
    pub peak: AtomicUsize,
    /// The models it serves, vLLM's way: listed at `/v1/models`, any other name a 404.
    /// Unset, it lists nothing and takes every name.
    pub models: OnceLock<Vec<&'static str>>,
    /// `/health` answers 503 while set.
    pub sick: AtomicBool,
    /// Completions answer 500 while set (an engine whose core died behind a live API).
    pub erroring: AtomicBool,
    /// A completion whose body contains `"poison"` drops the connection unanswered and
    /// leaves the engine sick for this many milliseconds: a request that takes the
    /// engine down with it. Zero disables.
    pub poison_downtime_ms: AtomicU64,
}

pub struct Engine {
    pub addr: SocketAddr,
    pub state: Arc<EngineState>,
    task: Option<JoinHandle<()>>,
    /// A dead engine's port: bound, so nobody else is given it, and not listening, so
    /// connections are refused. Freed outright, it can go to an engine another test
    /// starts, which would then answer for this one.
    reserved: Option<TcpSocket>,
}

/// Tried for a while: a process that another test is starting has a copy of every socket for
/// a moment, the one that was just closed included.
async fn reserve(addr: SocketAddr) -> TcpSocket {
    let began = std::time::Instant::now();
    loop {
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_reuseaddr(true).unwrap();
        match socket.bind(addr) {
            Ok(()) => return socket,
            Err(e) if began.elapsed() > Duration::from_secs(5) => panic!("{addr}: {e}"),
            Err(_) => tokio::time::sleep(Duration::from_millis(2)).await,
        }
    }
}

impl Engine {
    pub async fn start(delay_ms: u64) -> Self {
        let state = Arc::new(EngineState::default());
        state.delay_ms.store(delay_ms, Ordering::SeqCst);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = Some(spawn(listener, Arc::clone(&state)));
        Self {
            addr,
            state,
            task,
            reserved: None,
        }
    }

    /// An engine that runs `slots` completions at once, queues the rest, and reports both
    /// at `/metrics` the way vLLM does.
    pub async fn with_slots(delay_ms: u64, slots: usize) -> Self {
        let engine = Self::start(delay_ms).await;
        engine.state.slots.set(Semaphore::new(slots)).unwrap();
        engine
    }

    pub async fn serving(models: &[&'static str], delay_ms: u64) -> Self {
        let engine = Self::start(delay_ms).await;
        engine.state.models.set(models.to_vec()).unwrap();
        engine
    }

    pub fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn served(&self) -> usize {
        self.state.served.load(Ordering::SeqCst)
    }

    pub fn peak(&self) -> usize {
        self.state.peak.load(Ordering::SeqCst)
    }

    /// Refuse new connections and sever every open one, mid-request or not.
    pub async fn kill(&mut self) {
        if let Some(t) = self.task.take() {
            t.abort();
            let _ = t.await; // the JoinSet inside is dropped here, closing the sockets
            self.reserved = Some(reserve(self.addr).await);
        }
        self.state.inflight.store(0, Ordering::SeqCst);
    }

    /// Come back on the same address.
    pub async fn revive(&mut self) {
        let port = self.reserved.take().expect("revive after kill");
        self.task = Some(spawn(port.listen(1024).unwrap(), Arc::clone(&self.state)));
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        if let Some(t) = self.task.take() {
            t.abort();
        }
    }
}

fn spawn(listener: TcpListener, state: Arc<EngineState>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut conns = JoinSet::new();
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                return;
            };
            conns.spawn(serve(sock, Arc::clone(&state)));
        }
    })
}

/// Keep-alive HTTP/1.1, one request at a time per connection — all reqwest needs.
async fn serve(mut sock: TcpStream, st: Arc<EngineState>) {
    let mut buf: Vec<u8> = Vec::new();
    loop {
        let head_end = loop {
            if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break i + 4;
            }
            let mut chunk = [0u8; 8192];
            match sock.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(n) => buf.extend_from_slice(&chunk[..n]),
            }
        };
        let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
        let len = head
            .lines()
            .find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.eq_ignore_ascii_case("content-length")
                    .then(|| v.trim().parse::<usize>().ok())?
            })
            .unwrap_or(0);
        while buf.len() < head_end + len {
            let mut chunk = [0u8; 8192];
            match sock.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(n) => buf.extend_from_slice(&chunk[..n]),
            }
        }
        let body = String::from_utf8_lossy(&buf[head_end..head_end + len]).to_string();
        buf.drain(..head_end + len);

        let (code, reply) = if head.starts_with("GET /health") {
            if st.sick.load(Ordering::SeqCst) {
                (503, "{}".to_string())
            } else {
                (200, "{}".to_string())
            }
        } else if head.starts_with("GET /metrics") && st.slots.get().is_some() {
            let waiting = st.waiting.load(Ordering::SeqCst);
            let running = st.inflight.load(Ordering::SeqCst).saturating_sub(waiting);
            let gauges = format!(
                "vllm:num_requests_running {running}\nvllm:num_requests_waiting {waiting}\n"
            );
            (200, gauges)
        } else if let (true, Some(models)) = (head.starts_with("GET /v1/models"), st.models.get()) {
            let list: Vec<String> = models
                .iter()
                .map(|m| format!(r#"{{"id":"{m}","object":"model","owned_by":"vllm"}}"#))
                .collect();
            let list = list.join(",");
            (200, format!(r#"{{"object":"list","data":[{list}]}}"#))
        } else if head.starts_with("GET ") {
            (404, "{}".to_string())
        } else if st.models.get().is_some_and(|models| {
            let serves = |m: &&str| body.contains(&format!(r#""model":"{m}""#));
            !models.iter().any(serves)
        }) {
            (404, r#"{"error":{"message":"no such model"}}"#.to_string())
        } else {
            st.requests.fetch_add(1, Ordering::SeqCst);
            let model = body
                .split(r#""model":""#)
                .nth(1)
                .and_then(|m| m.split('"').next());
            let model = model.unwrap_or_default().to_string();
            st.asked_for.lock().unwrap().push(model);
            let downtime = st.poison_downtime_ms.load(Ordering::SeqCst);
            if downtime > 0 && body.contains("poison") {
                st.sick.store(true, Ordering::SeqCst);
                let st = Arc::clone(&st);
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(downtime)).await;
                    st.sick.store(false, Ordering::SeqCst);
                });
                return;
            }
            let now = st.inflight.fetch_add(1, Ordering::SeqCst) + 1;
            st.peak.fetch_max(now, Ordering::SeqCst);
            let _slot = match st.slots.get() {
                Some(slots) => {
                    st.waiting.fetch_add(1, Ordering::SeqCst);
                    let slot = slots.acquire().await.unwrap();
                    st.waiting.fetch_sub(1, Ordering::SeqCst);
                    Some(slot)
                }
                None => None,
            };
            // Re-read as it waits, so a test can hold requests open for as long as it needs
            // and then let them go, instead of guessing a delay that outlasts its checks.
            let began = std::time::Instant::now();
            loop {
                let delay = Duration::from_millis(st.delay_ms.load(Ordering::SeqCst));
                match delay.checked_sub(began.elapsed()) {
                    Some(left) if !left.is_zero() => {
                        tokio::time::sleep(left.min(Duration::from_millis(20))).await
                    }
                    _ => break,
                }
            }
            st.inflight.fetch_sub(1, Ordering::SeqCst);
            if st.erroring.load(Ordering::SeqCst) {
                (500, "{}".to_string())
            } else {
                st.served.fetch_add(1, Ordering::SeqCst);
                (
                    200,
                    r#"{"choices":[{"message":{"content":"ok"}}],"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}}"#
                        .to_string(),
                )
            }
        };
        let resp = format!(
            "HTTP/1.1 {code} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{reply}",
            reply.len()
        );
        if sock.write_all(resp.as_bytes()).await.is_err() {
            return;
        }
    }
}
