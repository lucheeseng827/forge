//! What may be sent to an endpoint in one day.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use forge_core::{now_ms, ForgeError, WorkerSpec};
use serde::{Deserialize, Serialize};

const DAY_MS: i64 = 24 * 60 * 60 * 1000;

/// How much of what was spent a crash can make the ledger forget.
const SAVE_EVERY: Duration = Duration::from_secs(1);

/// What the endpoints with a budget have been sent today, kept in a file so that a restart
/// does not begin the day again.
///
/// One process keeps a ledger. Two that share an endpoint each have a budget of their own.
pub struct Ledger {
    shared: Arc<Shared>,
    saver: Once,
}

/// What the thread that saves the ledger has of it.
struct Shared {
    path: Option<PathBuf>,
    book: Mutex<Book>,
    /// Held to write the file, by one at a time. Whether that failed the last time.
    failed: Mutex<bool>,
}

struct Book {
    page: Page,
    dirty: bool,
}

/// The file. Days are counted by UTC, since 1970.
#[derive(Default, Clone, Serialize, Deserialize)]
struct Page {
    day: i64,
    spent: BTreeMap<String, Spent>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct Spent {
    requests: u64,
    tokens: u64,
}

impl Ledger {
    /// A ledger that is forgotten with the process.
    pub fn in_memory() -> Arc<Self> {
        Self::with(None, Page::default())
    }

    /// The ledger at `path`, which need not exist. One that cannot be read is an error: a
    /// budget that begins again because of it is no budget.
    pub fn open(path: impl Into<PathBuf>) -> Result<Arc<Self>, ForgeError> {
        let path = path.into();
        let page = match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|e| {
                ForgeError::Config(format!(
                    "{} holds what the daily budgets have spent, and is unreadable: {e}. \
                     Remove it to begin the day again",
                    path.display()
                ))
            })?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Page::default(),
            Err(e) => return Err(e.into()),
        };
        Ok(Self::with(Some(path), page))
    }

    fn with(path: Option<PathBuf>, page: Page) -> Arc<Self> {
        let shared = Shared {
            path,
            book: Mutex::new(Book { page, dirty: false }),
            failed: Mutex::new(false),
        };
        Arc::new(Self {
            shared: Arc::new(shared),
            saver: Once::new(),
        })
    }

    /// Save it every [`SAVE_EVERY`] from now on, until it is dropped. On a thread of its own:
    /// the last request of a batch may be followed by nothing for hours, and the disk may
    /// take its time while others wait to be sent.
    fn keep_saved(&self) {
        self.saver.call_once(|| {
            if self.shared.path.is_none() {
                return;
            }
            let shared = Arc::downgrade(&self.shared);
            let save = move || loop {
                std::thread::sleep(SAVE_EVERY);
                let Some(shared) = shared.upgrade() else {
                    return;
                };
                shared.save();
            };
            let thread = std::thread::Builder::new().name("forge-budgets".into());
            if let Err(e) = thread.spawn(save) {
                tracing::error!(
                    error = %e,
                    "what the daily budgets have spent is saved only when forge ends"
                );
            }
        });
    }

    /// Look at what `who` has spent on the day of `now`, and change it if `f` does.
    fn with_spent<T>(&self, who: &str, now: i64, f: impl FnOnce(&mut Spent) -> T) -> T {
        let mut book = self.shared.book.lock().unwrap();
        let day = now.div_euclid(DAY_MS);
        // Not when a clock that was set back says it is yesterday again.
        if day > book.page.day {
            book.page.day = day;
            book.page.spent.clear();
        }
        let before = book.page.spent.get(who).copied().unwrap_or_default();
        let mut after = before;
        let out = f(&mut after);
        if after != before {
            book.page.spent.insert(who.to_string(), after);
            book.dirty = true;
        }
        out
    }
}

impl Drop for Ledger {
    fn drop(&mut self) {
        self.shared.save();
    }
}

impl Shared {
    fn save(&self) {
        let Some(path) = &self.path else {
            return;
        };
        let mut failed = self.failed.lock().unwrap();
        let page = {
            let mut book = self.book.lock().unwrap();
            if !std::mem::take(&mut book.dirty) {
                return;
            }
            book.page.clone()
        };
        let Err(e) = write(path, &page) else {
            *failed = false;
            return;
        };
        self.book.lock().unwrap().dirty = true;
        if !std::mem::replace(&mut *failed, true) {
            tracing::error!(
                path = %path.display(), error = %e,
                "could not save what the daily budgets have spent, and a restart would not know \
                 of it; trying again"
            );
        }
    }
}

/// Whole or not at all, so that a crash cannot leave a file that stops the next start.
fn write(path: &Path, page: &Page) -> std::io::Result<()> {
    let tmp = path.with_extension(format!("tmp-{}", std::process::id()));
    let bytes = serde_json::to_vec_pretty(page).map_err(std::io::Error::other)?;
    let mut file = std::fs::File::create(&tmp)?;
    file.write_all(&bytes)?;
    // Without this, a power cut can leave the new name on an empty file.
    file.sync_all()?;
    std::fs::rename(&tmp, path)
}

/// The daily budget of one endpoint.
pub(crate) struct Budget {
    who: String,
    requests: Option<u64>,
    tokens: Option<u64>,
    ledger: Arc<Ledger>,
    /// The day the operator was last told that it is spent.
    told: Mutex<i64>,
}

impl Budget {
    /// `None` for a worker that has none.
    pub(crate) fn of(spec: &WorkerSpec, ledger: Arc<Ledger>) -> Option<Arc<Self>> {
        if spec.daily_requests.is_none() && spec.daily_tokens.is_none() {
            return None;
        }
        ledger.keep_saved();
        Some(Arc::new(Self {
            // By its address too: `w0` is whichever worker is listed first.
            who: format!("{} {}", spec.worker_id, spec.shown_url()),
            requests: spec.daily_requests,
            tokens: spec.daily_tokens,
            ledger,
            told: Mutex::new(-1),
        }))
    }

    fn left(&self, spent: &Spent) -> bool {
        self.requests.is_none_or(|most| spent.requests < most)
            && self.tokens.is_none_or(|most| spent.tokens < most)
    }

    /// Whether one more request may be sent.
    pub(crate) fn lasts(&self) -> bool {
        self.lasts_at(now_ms())
    }

    fn lasts_at(&self, now: i64) -> bool {
        self.ledger.with_spent(&self.who, now, |s| self.left(s))
    }

    /// Count a request that is about to be sent, if it may be.
    pub(crate) fn take_one(&self) -> bool {
        self.take_one_at(now_ms())
    }

    fn take_one_at(&self, now: i64) -> bool {
        let (taken, lasts) = self.ledger.with_spent(&self.who, now, |s| {
            let taken = self.left(s);
            s.requests += u64::from(taken);
            (taken, self.left(s))
        });
        if !lasts {
            self.tell(now);
        }
        taken
    }

    /// Count what an answer used. Nobody knows before it has come, so those in flight when
    /// the budget runs out go over it.
    pub(crate) fn used(&self, tokens: u64) {
        let now = now_ms();
        let lasts = self.ledger.with_spent(&self.who, now, |s| {
            s.tokens = s.tokens.saturating_add(tokens);
            self.left(s)
        });
        if !lasts {
            self.tell(now);
        }
    }

    fn tell(&self, now: i64) {
        let day = now.div_euclid(DAY_MS);
        if std::mem::replace(&mut *self.told.lock().unwrap(), day) != day {
            tracing::warn!(worker = %self.who, "{}", self.why_not());
        }
    }

    pub(crate) fn why_not(&self) -> String {
        let limits = [(self.requests, "requests"), (self.tokens, "tokens")];
        let limits: Vec<String> = limits
            .iter()
            .filter_map(|(most, what)| Some(format!("{} {what}", (*most)?)))
            .collect();
        format!(
            "its daily budget of {} is spent; it is sent nothing more until 00:00 UTC",
            limits.join(" and ")
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use forge_core::EndpointKind;
    use std::time::Instant;

    fn spec() -> WorkerSpec {
        WorkerSpec::new(
            "cloud",
            "https://user:key@api.example/v1",
            EndpointKind::Chat,
        )
    }

    fn file(name: &str) -> PathBuf {
        let name = format!("forge-budget-{}-{name}.json", std::process::id());
        let path = std::env::temp_dir().join(name);
        let _ = std::fs::remove_file(&path);
        path
    }

    #[test]
    fn a_worker_without_a_budget_has_none() {
        assert!(Budget::of(&spec(), Ledger::in_memory()).is_none());
    }

    #[test]
    fn requests_stop_at_the_number_and_begin_again_the_next_day() {
        let b = Budget::of(&spec().daily_requests(2), Ledger::in_memory()).unwrap();
        let noon = 20_000 * DAY_MS + DAY_MS / 2;
        assert!(b.take_one_at(noon) && b.lasts_at(noon) && b.take_one_at(noon));
        assert!(!b.lasts_at(noon) && !b.take_one_at(noon));
        let last = 20_001 * DAY_MS - 1;
        assert!(!b.lasts_at(last));
        assert!(b.lasts_at(last + 1) && b.take_one_at(last + 1));
        // A clock set back does not give yesterday's budget again.
        assert!(b.take_one_at(noon));
        assert!(!b.take_one_at(last + 1));
    }

    #[test]
    fn tokens_stop_it_once_they_are_used() {
        let b = Budget::of(&spec().daily_tokens(100), Ledger::in_memory()).unwrap();
        b.used(99);
        assert!(b.lasts());
        b.used(50);
        assert!(!b.lasts() && !b.take_one());
    }

    #[test]
    fn a_restart_goes_on_with_what_is_left() {
        let path = file("restart");
        let limits = || spec().daily_requests(3).daily_tokens(1000);
        let open = || Budget::of(&limits(), Ledger::open(&path).unwrap()).unwrap();
        let b = open();
        assert!(b.take_one() && b.take_one());
        b.used(10);
        drop(b);
        let written = std::fs::read_to_string(&path).unwrap();
        assert!(!written.contains("key"), "no credential in it: {written}");

        let b = open();
        assert!(b.take_one());
        assert!(!b.take_one(), "two of the three were before the restart");
        drop(b);
        // Another one has not spent anything.
        let mut other = limits();
        other.worker_id = "else".into();
        let b = Budget::of(&other, Ledger::open(&path).unwrap()).unwrap();
        assert!(b.take_one());
    }

    /// A short batch, and then nothing for hours: a crash in those must not forget it.
    #[test]
    fn what_was_spent_is_saved_also_when_nothing_follows() {
        let path = file("idle");
        let b = Budget::of(&spec().daily_requests(9), Ledger::open(&path).unwrap()).unwrap();
        assert!(b.take_one());
        let deadline = Instant::now() + Duration::from_secs(10);
        while !std::fs::read_to_string(&path).is_ok_and(|s| s.contains("\"requests\": 1")) {
            assert!(Instant::now() < deadline, "never saved");
            std::thread::sleep(Duration::from_millis(20));
        }
        drop(b);
    }

    #[test]
    fn a_ledger_that_cannot_be_read_is_not_taken_for_an_empty_one() {
        let path = file("torn");
        std::fs::write(&path, "{\"day\": 20").unwrap();
        let Err(e) = Ledger::open(&path) else {
            panic!("opened a torn ledger");
        };
        assert!(e.to_string().contains("daily budgets"), "{e}");
    }
}
