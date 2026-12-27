//! How much of an engine to use, decided from what the engine says about itself.
//!
//! One [`Pace`] per endpoint, moved on by one [`Reading`] per health probe. It covers two
//! independent opt-ins: **auto** finds the most requests the engine runs at once, and
//! **yield** gives way to traffic that is not forge's. Neither replaces the AIMD limiter:
//! a pace is only the ceiling that limiter works under.
//!
//! Nothing here does I/O or reads a clock, so every rule can be tested as arithmetic.

use forge_core::WorkerSpec;

/// Where `auto` starts. Below the cap of nearly any engine, and a few doublings from the
/// rest; one that runs fewer says so at the next reading.
const AUTO_START: usize = 8;

/// The window for `auto` on an engine that cannot be read: what forge uses when it is
/// told nothing at all.
pub(crate) const AUTO_UNREAD: usize = 256;

/// Readings to stay at a window found to be full before trying one more. An engine's
/// capacity moves with the length of the prompts, so it has to be tried again, but each
/// try puts a request in the engine's queue.
const HOLD: u32 = 6;

/// Readings in a row that may fail before yielding assumes the engine is in use. One is
/// a slow answer; two is not knowing who is on the GPU.
const BLIND_AFTER: u32 = 2;

/// What an engine reports about its queue, in **sequences**: one request for four
/// completions is four of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EngineLoad {
    pub running: Option<u32>,
    /// `None` when the engine does not say (llama.cpp shows its slots and nothing of what
    /// is behind them).
    pub waiting: Option<u32>,
    /// The most it can run at once, when it says.
    pub slots: Option<u32>,
}

/// One look at an engine, and the most forge had in it just before.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Sample {
    pub engine: EngineLoad,
    pub items: usize,
    /// The sequences those items make.
    pub seqs: usize,
}

impl Sample {
    /// Sequences that are not forge's. Never too many: forge counts a request from before
    /// the engine has it until after the engine is done with it.
    fn others(&self) -> usize {
        let there = self.engine.running.unwrap_or(0) as usize;
        let waiting = self.engine.waiting.unwrap_or(0) as usize;
        (there + waiting).saturating_sub(self.seqs)
    }
}

/// What a probe learned, from a few samples a moment apart. One alone misses things:
/// forge's own requests on their way in or out hide as many of someone else's, and a
/// request passes through the queue even when there is a place for it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Reading {
    /// The sample with the middling queue. `None` when the engine could not be read.
    pub usual: Option<Sample>,
    /// The most sequences that were not forge's in any of them.
    pub others: usize,
    /// The most items forge had in the engine at once since the last reading.
    pub peak: usize,
}

impl Reading {
    pub fn of(mut samples: Vec<Sample>, peak: usize) -> Self {
        // One that does not say what it is running cannot be told from an idle one.
        samples.retain(|s| s.engine.running.is_some());
        samples.sort_by_key(|s| s.engine.waiting);
        Self {
            usual: samples.get(samples.len() / 2).copied(),
            others: samples.iter().map(Sample::others).max().unwrap_or(0),
            peak,
        }
    }
}

/// A change worth telling the operator about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Event {
    /// Someone else has this many sequences in the engine.
    Yielding(usize),
    /// Nobody else is there any more.
    Resuming,
    /// The engine has a queue: this window fills it.
    Full(usize),
    /// The engine cannot be read, so the window is a guess.
    Unread,
}

#[derive(Debug, Clone)]
pub(crate) struct Pace {
    auto: bool,
    floor: Option<usize>,
    ceiling: usize,
    window: usize,
    /// The window to return to after yielding. Up to here growth doubles, because this
    /// much is known to fit.
    known: usize,
    /// How far the next growth past `known` goes. Doubles each time, so that a wrong
    /// `known` is left behind quickly.
    step: usize,
    hold: u32,
    /// Failed readings in a row.
    missed: u32,
    /// Whether the engine has ever been read.
    read: bool,
    yielding: bool,
    unread_told: bool,
    /// The window last reported as full.
    full_told: usize,
}

impl Pace {
    /// `None` when `spec` asks for neither, or names an engine that reports nothing.
    pub fn new(spec: &WorkerSpec) -> Option<Self> {
        let wanted = spec.auto_concurrency || spec.yield_floor.is_some();
        if !wanted || spec.engine_hint.metrics_path().is_none() {
            return None;
        }
        let ceiling = spec.concurrency_limit.max(1);
        let window = if spec.auto_concurrency {
            AUTO_START.min(ceiling)
        } else {
            ceiling
        };
        Some(Self {
            auto: spec.auto_concurrency,
            floor: spec.yield_floor.map(|f| f.clamp(1, ceiling)),
            ceiling,
            window,
            known: window,
            step: window,
            hold: 0,
            missed: 0,
            read: false,
            yielding: false,
            unread_told: false,
            full_told: 0,
        })
    }

    /// The most requests to have in the engine at once.
    pub fn window(&self) -> usize {
        self.window
    }

    /// Take one reading into account.
    pub fn next(&mut self, r: Reading) -> Option<Event> {
        let Some(usual) = r.usual else {
            return self.unread();
        };
        self.missed = 0;
        self.read = true;
        self.unread_told = false;

        let room = self.room(usual);
        self.window = self.window.min(room);
        self.known = self.known.min(room);

        if let Some(floor) = self.floor.filter(|_| r.others > 0) {
            self.window = floor.min(room);
            let news = !std::mem::replace(&mut self.yielding, true);
            return news.then_some(Event::Yielding(r.others));
        }
        let resumed = std::mem::take(&mut self.yielding).then_some(Event::Resuming);

        // With nothing of ours in the engine its queue says nothing about our window.
        let waiting = usual.engine.waiting.unwrap_or(0) as usize;
        if self.auto && waiting > 0 && usual.items > 0 {
            // Our share of what is running. Alone in the engine that is exactly what it
            // runs at once; beside others it asks everyone to give up the same fraction.
            let running = usual.engine.running.unwrap_or(0) as usize;
            let total = running + waiting;
            let fits = (usual.items * running + total / 2) / total;
            self.window = fits.clamp(1, self.window);
            self.known = self.window;
            self.step = 1;
            self.hold = HOLD;
            // Not each time one too many is tried and taken back.
            if self.window.abs_diff(self.full_told) > 1 + self.full_told / 4 {
                self.full_told = self.window;
                return Some(Event::Full(self.window));
            }
            return resumed;
        }

        // A window that was never filled has not been tested, so an empty queue behind it
        // is no reason to widen it.
        if r.peak < self.window {
            return resumed;
        }
        if self.window < self.known {
            self.window = (self.window * 2).min(self.known);
        } else if self.hold > 0 {
            self.hold -= 1;
        } else {
            self.window = (self.window + self.step).min(room);
            self.step = (self.step * 2).min(self.ceiling);
            self.known = self.window;
        }
        resumed
    }

    /// The most requests this engine has a place for.
    fn room(&self, now: Sample) -> usize {
        let Some(slots) = now.engine.slots.map(|n| n as usize) else {
            return self.ceiling;
        };
        // An engine that hides its queue shows other people's requests only while they
        // hold a slot, so yielding means always leaving one for them to take.
        let spare = usize::from(self.floor.is_some() && now.engine.waiting.is_none());
        let slots = slots.saturating_sub(spare);
        // Slots hold sequences and a window holds requests.
        let fit = if now.seqs > now.items {
            slots * now.items / now.seqs
        } else {
            slots
        };
        fit.clamp(1, self.ceiling)
    }

    fn unread(&mut self) -> Option<Event> {
        self.missed += 1;
        if let Some(floor) = self.floor {
            // Asked to keep out of people's way and unable to see them: assume they are
            // there. Being wrong costs time, and the other mistake is someone else's.
            if self.read && self.missed < BLIND_AFTER {
                return None;
            }
            self.window = floor;
        } else if !self.read {
            self.window = AUTO_UNREAD.min(self.ceiling);
            self.known = self.window;
        } else {
            return None; // it was read before; keep what was found
        }
        (!std::mem::replace(&mut self.unread_told, true)).then_some(Event::Unread)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use forge_core::{EndpointKind, EngineHint};

    fn spec() -> WorkerSpec {
        WorkerSpec::new("w0", "http://gpu", EndpointKind::Chat)
    }

    fn auto() -> Pace {
        Pace::new(&spec().auto_concurrency()).unwrap()
    }

    /// An engine that runs `cap` sequences at once and queues the rest.
    fn load(cap: usize, sequences: usize) -> EngineLoad {
        EngineLoad {
            running: Some(sequences.min(cap) as u32),
            waiting: Some(sequences.saturating_sub(cap) as u32),
            slots: None,
        }
    }

    fn seen(engine: EngineLoad, items: usize, seqs: usize) -> Reading {
        let sample = Sample {
            engine,
            items,
            seqs,
        };
        Reading::of(vec![sample], items)
    }

    /// `foreign` other sequences in the engine, and forge using all of its window.
    fn busy(p: &Pace, cap: usize, foreign: usize) -> Reading {
        let w = p.window();
        seen(load(cap, w + foreign), w, w)
    }

    const UNREADABLE: Reading = Reading {
        usual: None,
        others: 0,
        peak: 4,
    };

    #[test]
    fn a_reading_misses_no_one_and_believes_no_blip() {
        let sample = |running, waiting, own| Sample {
            engine: EngineLoad {
                running: Some(running),
                waiting: Some(waiting),
                slots: None,
            },
            items: own,
            seqs: own,
        };
        // Two of forge's 8 were in transit in the first and hid the visitors.
        let r = Reading::of(vec![sample(8, 0, 8), sample(10, 0, 8), sample(9, 0, 8)], 8);
        assert_eq!(r.others, 2);
        // A request passing through the queue once is not a queue.
        let queue = |r: Reading| r.usual.unwrap().engine.waiting.unwrap();
        let blip = vec![sample(7, 1, 8), sample(8, 0, 8), sample(8, 0, 8)];
        assert_eq!(queue(Reading::of(blip, 8)), 0);
        let queued = vec![sample(8, 2, 10), sample(8, 0, 10), sample(8, 2, 10)];
        assert_eq!(queue(Reading::of(queued, 10)), 2);

        assert!(Reading::of(vec![], 8).usual.is_none());
        let half_told = Sample {
            engine: EngineLoad {
                running: None,
                waiting: Some(3),
                slots: None,
            },
            items: 1,
            seqs: 1,
        };
        assert!(Reading::of(vec![half_told], 8).usual.is_none());
    }

    #[test]
    fn nothing_is_paced_unless_asked_or_where_there_is_nothing_to_read() {
        assert!(Pace::new(&spec()).is_none());
        for hint in [
            EngineHint::Router,
            EngineHint::OpenAiApi,
            EngineHint::AnthropicApi,
        ] {
            let s = spec().auto_concurrency().yield_floor(1).engine_hint(hint);
            assert!(Pace::new(&s).is_none(), "{hint:?}");
        }
    }

    #[test]
    fn auto_settles_within_one_of_any_cap() {
        for cap in 1..=1024 {
            let mut p = auto();
            for _ in 0..12 {
                p.next(busy(&p, cap, 0));
            }
            for i in 0..100 {
                p.next(busy(&p, cap, 0));
                assert!(
                    p.window().abs_diff(cap) <= 1,
                    "cap {cap}: window {} at reading {i}",
                    p.window()
                );
            }
        }
    }

    #[test]
    fn auto_reaches_a_large_cap_in_a_few_readings() {
        let mut p = auto();
        let mut told = Vec::new();
        let climb: Vec<usize> = (0..6)
            .map(|_| {
                told.extend(p.next(busy(&p, 200, 0)));
                p.window()
            })
            .collect();
        assert_eq!(climb, [16, 32, 64, 128, 256, 200]);
        for _ in 0..40 {
            told.extend(p.next(busy(&p, 200, 0)));
        }
        assert_eq!(told, [Event::Full(200)], "said once");
    }

    #[test]
    fn a_full_engine_is_rarely_given_one_too_many() {
        let mut p = auto();
        for _ in 0..12 {
            p.next(busy(&p, 32, 0));
        }
        let over = (0..70)
            .filter(|_| {
                p.next(busy(&p, 32, 0));
                p.window() > 32
            })
            .count();
        assert!((5..=10).contains(&over), "{over} of 70 readings");
    }

    #[test]
    fn auto_follows_an_engine_whose_capacity_changes() {
        let mut p = auto();
        let mut settle = |cap: usize| {
            for _ in 0..30 {
                p.next(busy(&p, cap, 0));
            }
            p.window()
        };
        assert!(settle(100).abs_diff(100) <= 1);
        // Longer prompts: the engine's memory holds fewer of them.
        assert!(settle(20).abs_diff(20) <= 1);
        assert!(settle(300).abs_diff(300) <= 1);
    }

    #[test]
    fn a_window_that_was_not_filled_does_not_grow() {
        let mut p = auto();
        for _ in 0..20 {
            p.next(seen(load(100, 3), 3, 3));
        }
        assert_eq!(p.window(), 8);
    }

    #[test]
    fn auto_beside_other_traffic_keeps_a_share_and_never_stops() {
        let mut p = auto();
        for _ in 0..40 {
            p.next(busy(&p, 64, 64));
            assert!(p.window() >= 1);
        }
        // Others' queue alone is not ours to answer for.
        let mut p = auto();
        p.next(seen(load(8, 50), 0, 0));
        assert_eq!(p.window(), 8);
    }

    #[test]
    fn auto_without_a_metric_runs_as_if_not_asked() {
        let mut p = auto();
        assert_eq!(p.next(UNREADABLE), Some(Event::Unread));
        assert_eq!(p.window(), 256);
        assert_eq!(p.next(UNREADABLE), None, "said once");
        // It answers after all.
        p.next(busy(&p, 40, 0));
        assert_eq!(p.window(), 40);
        for _ in 0..5 {
            p.next(UNREADABLE);
        }
        assert_eq!(p.window(), 40, "what was found is kept");
    }

    #[test]
    fn auto_never_passes_the_slots_an_engine_has() {
        let mut p = auto();
        for _ in 0..20 {
            let w = p.window();
            let engine = EngineLoad {
                running: Some(w.min(4) as u32),
                waiting: None,
                slots: Some(4),
            };
            p.next(seen(engine, w, w));
            assert_eq!(p.window(), 4);
        }
    }

    #[test]
    fn slots_are_shared_out_by_sequence() {
        let mut p = auto();
        // Every request asks for four completions.
        let engine = EngineLoad {
            running: Some(16),
            waiting: None,
            slots: Some(16),
        };
        p.next(seen(engine, 8, 32));
        assert_eq!(p.window(), 4);
    }

    #[test]
    fn yielding_drops_to_the_floor_and_returns_by_doubling() {
        let s = spec().concurrency(64).yield_floor(2);
        let mut p = Pace::new(&s).unwrap();
        assert_eq!(p.window(), 64, "alone, it is not held back");
        assert_eq!(p.next(busy(&p, 64, 0)), None);
        assert_eq!(p.window(), 64);

        assert_eq!(p.next(busy(&p, 64, 3)), Some(Event::Yielding(3)));
        assert_eq!(p.window(), 2);
        assert_eq!(p.next(busy(&p, 64, 1)), None, "said once");
        assert_eq!(p.window(), 2);

        assert_eq!(p.next(busy(&p, 64, 0)), Some(Event::Resuming));
        let back: Vec<usize> = (0..6)
            .map(|_| {
                let w = p.window();
                p.next(busy(&p, 64, 0));
                w
            })
            .collect();
        assert_eq!(back, [4, 8, 16, 32, 64, 64]);
    }

    #[test]
    fn requests_still_draining_are_not_taken_for_someone_elses() {
        let mut p = Pace::new(&spec().concurrency(64).yield_floor(1)).unwrap();
        p.next(busy(&p, 64, 1));
        assert_eq!(p.window(), 1);
        // The other request has gone, and forge's 60 are not finished yet.
        p.next(seen(load(64, 60), 60, 60));
        assert_eq!(p.window(), 2, "growing back, not yielding to itself");
    }

    #[test]
    fn several_completions_per_request_are_not_other_traffic() {
        let mut p = Pace::new(&spec().concurrency(8).yield_floor(1)).unwrap();
        p.next(seen(load(64, 32), 8, 32));
        assert_eq!(p.window(), 8);
    }

    #[test]
    fn auto_and_yield_together_return_to_the_window_auto_found() {
        let mut p = Pace::new(&spec().auto_concurrency().yield_floor(1)).unwrap();
        for _ in 0..12 {
            p.next(busy(&p, 50, 0));
        }
        p.next(busy(&p, 50, 5));
        assert_eq!(p.window(), 1);
        let highest = (0..60)
            .map(|_| {
                p.next(busy(&p, 50, 0));
                p.window()
            })
            .max();
        assert_eq!(
            highest,
            Some(51),
            "no second search, so no second overshoot"
        );
    }

    #[test]
    fn an_engine_that_hides_its_queue_always_has_a_slot_left_for_others() {
        let mut p = Pace::new(&spec().concurrency(32).yield_floor(1)).unwrap();
        let slots = |busy: usize| EngineLoad {
            running: Some(busy as u32),
            waiting: None,
            slots: Some(4),
        };
        let own = |busy: usize, own: usize| seen(slots(busy), own, own);
        p.next(own(0, 0));
        assert_eq!(p.window(), 3);
        // Which is what makes the next request that is not forge's visible.
        assert_eq!(p.next(own(4, 3)), Some(Event::Yielding(1)));
        assert_eq!(p.window(), 1);
    }

    #[test]
    fn yielding_assumes_company_when_it_cannot_look() {
        // Never read: from the start.
        let mut p = Pace::new(&spec().concurrency(64).yield_floor(1)).unwrap();
        assert_eq!(p.next(UNREADABLE), Some(Event::Unread));
        assert_eq!(p.window(), 1);
        // Read before: one slow answer changes nothing, two do.
        p.next(busy(&p, 64, 0));
        assert_eq!(p.window(), 2);
        assert_eq!(p.next(UNREADABLE), None);
        assert_eq!(p.window(), 2);
        assert_eq!(p.next(UNREADABLE), Some(Event::Unread));
        assert_eq!(p.window(), 1);
    }

    #[test]
    fn a_floor_above_the_ceiling_is_the_ceiling() {
        let mut p = Pace::new(&spec().concurrency(4).yield_floor(9)).unwrap();
        p.next(busy(&p, 64, 3));
        assert_eq!(p.window(), 4);
    }
}
