//! How many requests an endpoint is given at once, and whose go next.
//!
//! One [`Limit`] per endpoint. Each batch that uses the endpoint holds a [`Share`] of it,
//! and while more is waiting than fits, the slots are divided between the shares by weight.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use forge_core::ForgeError;
use tokio::sync::oneshot;

/// Additive increase: grow the effective in-flight cap by 1 after this many
/// consecutive successes (gentle, TCP-congestion-control style).
pub(crate) const AIMD_INCREASE_AFTER: usize = 8;

/// A share that has had nothing waiting for this long (seconds) is not competing for slots.
/// Shorter gaps are only the time it takes to fetch the next items from the queue.
const STILL_COMPETING: f64 = 1.0;

/// AIMD adaptive in-flight limiter (the §7 backpressure control). Starts at the
/// declared ceiling and **multiplicatively decreases** on a transient overload
/// signal (429 / 5xx / timeout), then **additively increases** back toward the
/// ceiling on a streak of successes — converging on the engine's real throughput
/// **without hand-tuning**. Bounded to `[floor, ceiling]`, so it never oversubscribes
/// past the worker's `concurrency_limit`.
///
/// A decrease takes nothing back from what is in flight: no slot is given until enough
/// have been returned.
pub(crate) struct Limit {
    state: Mutex<State>,
    floor: usize,
    since: Instant,
}

struct State {
    /// Fixed at the declared cap, unless a [`Pace`](crate::pace::Pace) moves it.
    ceiling: usize,
    /// What congestion cut the cap to, until it has climbed back to the ceiling. Kept
    /// apart from `effective` because the ceiling can dip below it and return.
    cut: Option<usize>,
    /// The lower of the two.
    effective: usize,
    streak: usize,
    slots: Slots,
}

/// The slots in use, and the lines for the next one.
///
/// A slot goes to the line that has had the least of the endpoint for its weight. Counted in
/// slot-seconds and not in requests, or a batch of long generations would crowd out one of
/// short ones. Every line is served in the end, whatever its weight.
struct Slots {
    in_flight: usize,
    lines: Vec<Line>,
    next_id: u64,
    /// When `Line::used` was last brought up to date. All times are in seconds.
    now: f64,
    /// The `used` that a line starts to compete at: no credit for the time it asked for
    /// nothing, and no debt for the time nobody else did.
    entry: f64,
    /// How long a request holds its slot. High rather than low: the lines then settle on
    /// their shares slowly, where a low guess would have them take turns at the whole of it.
    hold: f64,
}

struct Line {
    id: u64,
    weight: f64,
    held: usize,
    /// Slot-seconds had so far, over `weight`.
    used: f64,
    waiting: VecDeque<oneshot::Sender<Permit>>,
    /// When something was last waiting.
    waited: f64,
}

impl Line {
    fn competes(&self, now: f64) -> bool {
        !self.waiting.is_empty() || now - self.waited < STILL_COMPETING
    }
}

impl Slots {
    fn new() -> Self {
        Self {
            in_flight: 0,
            lines: Vec::new(),
            next_id: 0,
            now: 0.0,
            entry: 0.0,
            hold: 1.0,
        }
    }

    fn open(&mut self, weight: u32) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        self.lines.push(Line {
            id,
            weight: f64::from(weight.max(1)),
            held: 0,
            used: 0.0,
            waiting: VecDeque::new(),
            waited: f64::NEG_INFINITY,
        });
        id
    }

    fn line(&mut self, id: u64) -> Option<&mut Line> {
        self.lines.iter_mut().find(|l| l.id == id)
    }

    /// Charge every line for what it has held up to `now`.
    fn settle(&mut self, now: f64) {
        let elapsed = (now - self.now).max(0.0);
        self.now = self.now.max(now);
        for l in &mut self.lines {
            l.used += l.held as f64 * elapsed / l.weight;
            if !l.waiting.is_empty() {
                l.waited = self.now;
            }
        }
        let competing = self.lines.iter().filter(|l| l.competes(self.now));
        let entry = match competing.map(|l| l.used).min_by(f64::total_cmp) {
            Some(least) => least,
            None => {
                let busy = self.lines.iter().filter(|l| l.held > 0);
                busy.map(|l| l.used).fold(self.entry, f64::max)
            }
        };
        self.entry = self.entry.max(entry);
    }

    fn take(&mut self, id: u64) {
        self.in_flight += 1;
        if let Some(l) = self.line(id) {
            l.held += 1;
        }
    }

    fn wait(&mut self, id: u64, waiter: oneshot::Sender<Permit>) {
        let (now, entry) = (self.now, self.entry);
        if let Some(l) = self.line(id) {
            if !l.competes(now) {
                l.used = l.used.max(entry);
            }
            l.waited = now;
            l.waiting.push_back(waiter);
        }
    }

    fn give_back(&mut self, id: u64, held_for: f64) {
        self.in_flight -= 1;
        if let Some(l) = self.line(id) {
            l.held -= 1;
        }
        self.hold = if held_for > self.hold {
            held_for
        } else {
            (self.hold + (held_for - self.hold) / 16.0).max(1e-3)
        };
    }

    /// Whose turn it is, with that turn taken. Only those still there to use it: a batch
    /// that is cancelled drops everything it had waiting.
    fn next(&mut self) -> Option<(u64, oneshot::Sender<Permit>)> {
        for l in &mut self.lines {
            while l.waiting.front().is_some_and(oneshot::Sender::is_closed) {
                l.waiting.pop_front();
            }
        }
        let hold = self.hold;
        // As if what it holds had already been held for as long as it will be. Without that,
        // slots that come free together would all go to one line.
        let had = |l: &Line| l.used + l.held as f64 * hold / l.weight;
        let line = self
            .lines
            .iter_mut()
            .filter(|l| !l.waiting.is_empty())
            .min_by(|a, b| had(a).total_cmp(&had(b)))?;
        let (id, waiter) = (line.id, line.waiting.pop_front()?);
        self.take(id);
        Some((id, waiter))
    }
}

impl Limit {
    pub(crate) fn new(ceiling: usize) -> Arc<Self> {
        let ceiling = ceiling.max(1);
        Arc::new(Self {
            state: Mutex::new(State {
                ceiling,
                cut: None,
                effective: ceiling,
                streak: 0,
                slots: Slots::new(),
            }),
            floor: 1,
            since: Instant::now(),
        })
    }

    /// A share of these slots, `weight` against the others'.
    pub(crate) fn share(self: &Arc<Self>, weight: u32) -> Share {
        Share {
            line: self.state().slots.open(weight),
            limit: Arc::clone(self),
        }
    }

    /// The state, up to date.
    fn state(&self) -> MutexGuard<'_, State> {
        let mut st = self.state.lock().unwrap();
        st.slots.settle(self.since.elapsed().as_secs_f64());
        st
    }

    /// Record one request's congestion signal: `true` for a clean 2xx (additive
    /// increase after a streak), `false` for a transient overload (multiplicative
    /// decrease). Terminal 4xx / content-validation failures are NOT congestion and
    /// must not be recorded.
    pub(crate) fn record(self: &Arc<Self>, success: bool) {
        let mut st = self.state();
        if success {
            st.streak += 1;
            let settled = st.slots.in_flight <= st.effective;
            if st.streak >= AIMD_INCREASE_AFTER && settled && st.effective < st.ceiling {
                st.effective += 1;
                st.cut = (st.effective < st.ceiling).then_some(st.effective);
                st.streak = 0;
            }
        } else {
            st.streak = 0;
            if st.effective > self.floor {
                st.effective = (st.effective / 2).max(self.floor);
                st.cut = Some(st.effective);
            }
        }
        self.hand_out(st);
    }

    /// Move the ceiling, and the cap with it up to where congestion has cut it. From there
    /// it climbs as it always does.
    pub(crate) fn set_ceiling(self: &Arc<Self>, ceiling: usize) {
        let mut st = self.state();
        st.ceiling = ceiling.max(self.floor);
        st.effective = st.cut.map_or(st.ceiling, |cut| cut.min(st.ceiling));
        self.hand_out(st);
    }

    /// Give the free slots to those waiting for one.
    fn hand_out(self: &Arc<Self>, mut st: MutexGuard<'_, State>) {
        let mut given = Vec::new();
        while st.slots.in_flight < st.effective {
            match st.slots.next() {
                Some(turn) => given.push(turn),
                None => break,
            }
        }
        // A permit that nobody is there to take any more comes back at once, for which it
        // needs the lock.
        drop(st);
        for (line, waiter) in given {
            let _ = waiter.send(self.permit(line));
        }
    }

    fn permit(self: &Arc<Self>, line: u64) -> Permit {
        Permit {
            limit: Arc::clone(self),
            line,
            since: Instant::now(),
        }
    }

    /// The cap in force right now, somewhere in `[floor, ceiling]`.
    #[cfg(test)]
    pub(crate) fn effective(&self) -> usize {
        self.state().effective
    }

    #[cfg(test)]
    pub(crate) fn free(&self) -> usize {
        let st = self.state();
        st.effective.saturating_sub(st.slots.in_flight)
    }
}

/// One batch's claim on the slots of an endpoint.
pub(crate) struct Share {
    limit: Arc<Limit>,
    line: u64,
}

impl Share {
    pub(crate) fn limit(&self) -> &Arc<Limit> {
        &self.limit
    }

    /// Take one in-flight slot, waiting for it if none is free. It is given back when the
    /// permit is dropped.
    pub(crate) async fn acquire(&self) -> Result<Permit, ForgeError> {
        let given = {
            let mut st = self.limit.state();
            // Nobody is waiting while a slot is free: each one that comes free is handed out.
            if st.slots.in_flight < st.effective {
                st.slots.take(self.line);
                drop(st);
                return Ok(self.limit.permit(self.line));
            }
            let (waiter, given) = oneshot::channel();
            st.slots.wait(self.line, waiter);
            given
        };
        given
            .await
            .map_err(|_| ForgeError::Worker("the line for a slot was closed".into()))
    }

    /// How many requests to have on the endpoint, waiting or in flight.
    ///
    /// While others are using it, twice what fits: a slot that comes free goes to whoever is
    /// waiting then, and a share that has to fetch its next item first would lose its turn,
    /// whatever its weight. Requests that started together often end together, so there have
    /// to be enough waiting for all of them.
    pub(crate) fn window(&self) -> usize {
        let st = self.limit.state();
        let mut others = st.slots.lines.iter().filter(|l| l.id != self.line);
        let contended = others.any(|l| l.held > 0 || !l.waiting.is_empty());
        st.effective * if contended { 2 } else { 1 }
    }
}

impl Drop for Share {
    fn drop(&mut self) {
        let mut st = self.limit.state();
        st.slots.lines.retain(|l| l.id != self.line);
    }
}

/// An in-flight slot. Dropping it gives it to whoever is next.
pub(crate) struct Permit {
    limit: Arc<Limit>,
    line: u64,
    since: Instant,
}

impl Drop for Permit {
    fn drop(&mut self) {
        let mut st = self.limit.state();
        st.slots
            .give_back(self.line, self.since.elapsed().as_secs_f64());
        self.limit.hand_out(st);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn a_cap_halves_on_failure_then_recovers_on_success() {
        let l = Limit::new(8);
        assert_eq!((l.effective(), l.free()), (8, 8));
        l.record(false);
        assert_eq!((l.effective(), l.free()), (4, 4));
        l.record(false);
        assert_eq!((l.effective(), l.free()), (2, 2));

        // One step per AIMD_INCREASE_AFTER successes.
        for _ in 0..AIMD_INCREASE_AFTER {
            l.record(true);
        }
        assert_eq!((l.effective(), l.free()), (3, 3));

        // Never past the ceiling.
        for _ in 0..(AIMD_INCREASE_AFTER * 100) {
            l.record(true);
        }
        assert_eq!((l.effective(), l.free()), (8, 8));
    }

    async fn hold(share: &Share, n: usize) -> Vec<Permit> {
        let mut held = Vec::new();
        for _ in 0..n {
            held.push(share.acquire().await.unwrap());
        }
        held
    }

    /// Whether `share` is given a slot without anything else happening.
    async fn at_once(share: &Share) -> bool {
        let wait = tokio::time::timeout(Duration::from_millis(20), share.acquire());
        wait.await.is_ok()
    }

    #[tokio::test]
    async fn a_smaller_cap_is_reached_as_requests_come_back() {
        let l = Limit::new(4);
        let s = l.share(1);
        let mut held = hold(&s, 4).await;
        l.record(false);
        assert_eq!((l.effective(), l.free()), (2, 0));

        held.pop();
        assert!(!at_once(&s).await, "three are still in flight");
        held.pop();
        assert!(!at_once(&s).await, "two are, and that is the cap");
        held.pop();
        assert!(at_once(&s).await);
        held.clear();
        assert_eq!(l.free(), 2);
    }

    #[tokio::test]
    async fn a_moved_ceiling_takes_the_cap_with_it() {
        let l = Limit::new(4);
        for ceiling in [6, 1, 3] {
            l.set_ceiling(ceiling);
            assert_eq!((l.effective(), l.free()), (ceiling, ceiling));
        }
    }

    #[tokio::test]
    async fn a_ceiling_that_returns_asks_for_nothing_back() {
        let l = Limit::new(4);
        let s = l.share(1);
        let mut held = hold(&s, 4).await;
        l.set_ceiling(1);
        l.set_ceiling(3);
        assert_eq!((l.effective(), l.free()), (3, 0));
        held.pop();
        assert_eq!(l.free(), 0, "three are in flight");
        held.clear();
        assert_eq!(l.free(), 3);
    }

    #[tokio::test]
    async fn a_ceiling_that_rises_lets_in_those_waiting() {
        let l = Limit::new(1);
        let s = l.share(1);
        let _held = hold(&s, 1).await;
        let waits = std::pin::pin!(s.acquire());
        let raise = async { l.set_ceiling(2) };
        let (given, ()) = tokio::join!(tokio::time::timeout(Duration::from_secs(5), waits), raise);
        assert!(given.is_ok());
    }

    #[tokio::test]
    async fn a_cap_cut_by_congestion_does_not_jump_with_the_ceiling() {
        let l = Limit::new(8);
        l.record(false);
        l.set_ceiling(16);
        assert_eq!(l.effective(), 4, "the engine said no at 8");
        for _ in 0..(AIMD_INCREASE_AFTER * 100) {
            l.record(true);
        }
        assert_eq!((l.effective(), l.free()), (16, 16));
    }

    #[tokio::test]
    async fn a_cut_is_remembered_while_the_ceiling_is_below_it() {
        let l = Limit::new(64);
        l.record(false);
        l.set_ceiling(1);
        l.record(false); // nothing left to cut, so nothing learned about 32
        for (ceiling, cap) in [(1, 1), (8, 8), (64, 32)] {
            l.set_ceiling(ceiling);
            assert_eq!((l.effective(), l.free()), (cap, cap));
        }
        for _ in 0..(AIMD_INCREASE_AFTER * 100) {
            l.record(true);
        }
        assert_eq!(l.effective(), 64);
        l.set_ceiling(80);
        assert_eq!(
            l.effective(),
            80,
            "climbed back, so nothing is cut any more"
        );
    }

    async fn polled<F: std::future::Future + Unpin>(f: &mut F) -> Option<F::Output> {
        tokio::time::timeout(Duration::ZERO, f).await.ok()
    }

    /// A batch that is cancelled takes no slot with it, whether its turn had come or not.
    #[tokio::test]
    async fn a_dropped_wait_leaves_no_slot_taken() {
        let l = Limit::new(1);
        let (gone, stays) = (l.share(100), l.share(1));
        let held = hold(&stays, 1).await;
        let mut waits = Box::pin(gone.acquire());
        assert!(polled(&mut waits).await.is_none());
        drop(waits);
        drop(held);
        assert_eq!(l.free(), 1, "nobody was there to take it");

        let held = hold(&stays, 1).await;
        let mut waits = Box::pin(gone.acquire());
        assert!(polled(&mut waits).await.is_none());
        drop(held); // given to it
        assert_eq!(l.free(), 0);
        drop(waits); // which never looked
        assert_eq!(l.free(), 1);

        let held = hold(&gone, 1).await;
        drop(gone);
        drop(held);
        assert_eq!(l.free(), 1, "a permit may outlive its share");
    }

    #[tokio::test]
    async fn a_share_asks_for_more_than_fits_only_beside_others() {
        let l = Limit::new(16);
        let (a, b) = (l.share(1), l.share(1));
        let _held = hold(&a, 1).await;
        assert_eq!((a.window(), b.window()), (16, 32));
    }

    /// One batch in [`simulate`].
    struct Batch {
        weight: u32,
        /// Seconds an item of it takes.
        takes: f64,
        /// When it starts.
        from: f64,
    }

    fn batch(weight: u32, takes: f64) -> Batch {
        Batch {
            weight,
            takes,
            from: 0.0,
        }
    }

    /// Run batches that never run out on `slots` slots, and return the slot-seconds each
    /// had between `between.0` and `between.1`. Like a run, each keeps [`Share::window`]
    /// requests here, and needs 5 ms to fetch the next one.
    fn simulate(slots: usize, batches: &[Batch], between: (f64, f64)) -> Vec<f64> {
        enum Event {
            Arrives(usize),
            Ends(usize, f64),
        }
        const FETCH: f64 = 0.005;
        let mut s = Slots::new();
        let ids: Vec<u64> = batches.iter().map(|b| s.open(b.weight)).collect();
        let mut events = Vec::new();
        for (b, batch) in batches.iter().enumerate() {
            events.extend((0..2 * slots).map(|_| (batch.from, Event::Arrives(b))));
        }
        let mut had = vec![0.0; batches.len()];
        let mut there = Vec::new();
        let mut started = std::collections::HashMap::new();
        loop {
            let first = (0..events.len()).min_by(|&a, &b| events[a].0.total_cmp(&events[b].0));
            let (now, event) = events.remove(first.unwrap());
            if now >= between.1 {
                break;
            }
            s.settle(now);
            match event {
                Event::Arrives(b) => {
                    let (waiter, given) = oneshot::channel();
                    s.wait(ids[b], waiter);
                    there.push(given);
                }
                Event::Ends(b, began) => {
                    s.give_back(ids[b], now - began);
                    events.push((now + FETCH, Event::Arrives(b)));
                }
            }
            while s.in_flight < slots {
                let Some((id, _)) = s.next() else { break };
                let b = ids.iter().position(|&i| i == id).unwrap();
                let ends = now + batches[b].takes;
                had[b] += (ends.min(between.1) - now.max(between.0)).max(0.0);
                *started.entry(b).or_insert(0) += 1;
                events.push((ends, Event::Ends(b, now)));
            }
        }
        had
    }

    /// Each batch's part of all the slot-seconds there were.
    fn parts(slots: usize, batches: &[Batch], between: (f64, f64)) -> Vec<f64> {
        let all = slots as f64 * (between.1 - between.0);
        let had = simulate(slots, batches, between);
        had.into_iter().map(|h| h / all).collect()
    }

    #[track_caller]
    fn assert_near(parts: &[f64], want: &[f64], within: f64) {
        let far = parts.iter().zip(want).any(|(p, w)| (p - w).abs() > within);
        assert!(!far, "{parts:.3?} is not {want:.3?}, give or take {within}");
    }

    #[test]
    fn slots_are_divided_by_weight() {
        let got = parts(64, &[batch(10, 4.0), batch(1, 4.0)], (20.0, 420.0));
        assert_near(&got, &[10.0 / 11.0, 1.0 / 11.0], 0.02);
        let three = [batch(1, 4.0), batch(100, 4.0), batch(10, 4.0)];
        let got = parts(64, &three, (20.0, 420.0));
        assert_near(&got, &[1.0 / 111.0, 100.0 / 111.0, 10.0 / 111.0], 0.02);
    }

    #[test]
    fn equal_batches_get_the_same_however_long_their_items() {
        let got = parts(32, &[batch(1, 1.0), batch(1, 45.0)], (100.0, 2100.0));
        assert_near(&got, &[0.5, 0.5], 0.05);
        let got = parts(32, &[batch(10, 1.0), batch(1, 45.0)], (100.0, 2100.0));
        assert_near(&got, &[10.0 / 11.0, 1.0 / 11.0], 0.05);
    }

    #[test]
    fn a_batch_due_less_than_one_slot_takes_turns_for_it() {
        let got = parts(2, &[batch(10, 2.0), batch(1, 2.0)], (50.0, 4050.0));
        assert_near(&got, &[10.0 / 11.0, 1.0 / 11.0], 0.04);
        let got = parts(1, &[batch(10, 2.0), batch(1, 2.0)], (50.0, 4050.0));
        assert_near(&got, &[10.0 / 11.0, 1.0 / 11.0], 0.04);
    }

    /// The slots are all taken when it comes, by a batch that has had them for an hour. It
    /// waits for the first to come free, and owes and is owed nothing for that hour.
    #[test]
    fn a_batch_that_comes_later_has_its_share_from_then_on() {
        for (weights, late) in [((1, 10), 10.0 / 11.0), ((10, 1), 1.0 / 11.0)] {
            let later = Batch {
                from: 3600.0,
                ..batch(weights.1, 4.0)
            };
            let got = parts(64, &[batch(weights.0, 4.0), later], (3610.0, 3710.0));
            assert_near(&got, &[1.0 - late, late], 0.04);
        }
    }

    #[test]
    fn no_batch_is_left_out() {
        let mut crowd: Vec<Batch> = (0..9).map(|_| batch(100, 3.0)).collect();
        crowd.push(batch(1, 3.0));
        let got = simulate(4, &crowd, (0.0, 3000.0));
        assert!(got[9] > 0.0, "{got:?}");
        assert_near(&got[..9], &[12_000.0 / 9.0; 9], 60.0);
    }

    #[test]
    fn slots_that_one_batch_leaves_go_to_the_other() {
        let mut s = Slots::new();
        let (high, low) = (s.open(100), s.open(1));
        let mut there = Vec::new();
        for id in [high, low, low, low] {
            let (waiter, given) = oneshot::channel();
            s.wait(id, waiter);
            there.push(given);
        }
        let turns: Vec<u64> = std::iter::from_fn(|| s.next().map(|(id, _)| id)).collect();
        assert_eq!(turns, [high, low, low, low]);
    }
}
