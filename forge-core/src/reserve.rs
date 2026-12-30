//! How much of a job goes to the reserve: workers that are only there so that it ends in
//! time, and cost more than the others.

use std::collections::VecDeque;

/// The others are taken to be this much slower than they have been.
const MARGIN: f64 = 1.1;

/// Watches how fast the other workers finish items, and says how many they will not get to
/// before the job is due. All times are epoch milliseconds.
#[derive(Debug)]
pub(crate) struct Reserve {
    due: i64,
    /// How long to watch: a tenth of the time there is, and an hour at the most. Nothing
    /// goes to the reserve before that.
    look: i64,
    began: i64,
    finished: u64,
    /// `finished` at earlier times, oldest first.
    seen: VecDeque<(i64, u64)>,
}

impl Reserve {
    pub fn new(due: i64, now: i64) -> Self {
        let left = (due - now).max(0);
        const MINUTE: i64 = 60_000;
        Self {
            due,
            look: (left / 10).clamp(MINUTE.min(left / 4), 60 * MINUTE),
            began: now,
            finished: 0,
            seen: VecDeque::from([(now, 0)]),
        }
    }

    /// One of the others has finished an item.
    pub fn others_finished_one(&mut self) {
        self.finished += 1;
    }

    /// How many more items to give to the reserve now. `left` is what is not finished and not
    /// with the reserve, `in_flight` what the others have of it, and `slowest` how long an
    /// item has taken them.
    pub fn takes(&mut self, now: i64, left: u64, in_flight: usize, slowest: i64) -> u64 {
        // Not judged on less time than it takes to finish anything.
        let span = self.look.max(slowest.saturating_mul(2));
        if self
            .seen
            .back()
            .is_none_or(|&(at, _)| now - at >= self.look / 60)
        {
            self.seen.push_back((now, self.finished));
        }
        while self.seen.get(1).is_some_and(|&(at, _)| at <= now - span) {
            self.seen.pop_front();
        }

        let time = self.due - now;
        if time <= 0 {
            return left;
        }
        if now - self.began < self.look {
            return 0;
        }
        let &(since, finished) = self.seen.front().expect("never emptied");
        let finished = match self.finished - finished {
            // As good as finished: nobody knows yet how long one takes.
            0 => in_flight as u64,
            n => n,
        };
        let speed = finished as f64 / (now - since).max(1) as f64;
        let in_time = speed * time as f64 / MARGIN;
        (left as f64 - in_time).ceil().max(0.0) as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: i64 = 60_000;
    const HOUR: i64 = 60 * MINUTE;

    /// A job of `items` due in `due`, on workers that between them finish `per_minute` of
    /// them at the time they are asked, and a reserve that finishes whatever it is given.
    /// Returns when it was done, how many the reserve did, and when it got the first.
    fn job(items: u64, due: i64, per_minute: impl Fn(i64) -> u64) -> (i64, u64, Option<i64>) {
        let mut reserve = Reserve::new(due, 0);
        let (mut left, mut given, mut first) = (items, 0, None);
        let mut now = 0;
        while left > 0 {
            now += MINUTE;
            let n = per_minute(now).min(left);
            (0..n).for_each(|_| reserve.others_finished_one());
            left -= n;
            let takes = reserve.takes(now, left, per_minute(now) as usize, MINUTE);
            if takes > 0 {
                first.get_or_insert(now);
            }
            (left, given) = (left - takes, given + takes);
        }
        (now, given, first)
    }

    #[test]
    fn a_job_that_is_on_time_needs_no_reserve() {
        assert_eq!(job(12_000, 24 * HOUR, |_| 10), (20 * HOUR, 0, None));
    }

    /// 10,000 of these do not fit in the time, and those are what the reserve is given.
    #[test]
    fn the_reserve_does_what_the_others_will_not_get_to() {
        let (done, given, first) = job(24_400, 24 * HOUR, |_| 10);
        assert!(done <= 24 * HOUR, "{done}");
        assert!((10_000..12_000).contains(&given), "{given}");
        assert_eq!(first, Some(HOUR), "once there is something to go by");
    }

    #[test]
    fn workers_that_go_away_are_made_up_for() {
        // Gone for six hours, of a job that would have had four to spare.
        let gone = |now: i64| (5 * HOUR..11 * HOUR).contains(&now);
        let (done, given, first) = job(12_000, 24 * HOUR, |now| if gone(now) { 0 } else { 10 });
        assert!(done <= 24 * HOUR, "{done}");
        assert!(first.is_some_and(|at| at > 5 * HOUR), "{first:?}");
        assert!(given < 12_000, "not all of it");
        // And if they never come back.
        let (done, given, _) = job(12_000, 24 * HOUR, |now| if now < 5 * HOUR { 10 } else { 0 });
        assert!(done <= 24 * HOUR, "{done}");
        assert!(given >= 9_000, "{given}");
    }

    /// Ten minutes for each, in a job that has twenty: there is nothing to show at first.
    #[test]
    fn slow_items_are_not_taken_for_none_at_all() {
        let mut r = Reserve::new(20 * MINUTE, 0);
        assert_eq!(r.takes(MINUTE, 100, 64, 0), 0, "too early to say");
        assert_eq!(r.takes(2 * MINUTE, 100, 64, 0), 0);
        assert!(r.takes(9 * MINUTE, 100, 64, 0) > 0, "64 in 9 minutes");
        (0..64).for_each(|_| r.others_finished_one());
        assert_eq!(r.takes(10 * MINUTE, 36, 36, 10 * MINUTE), 0);
        assert_eq!(r.takes(15 * MINUTE, 36, 36, 10 * MINUTE), 14);
    }

    #[test]
    fn a_job_that_is_late_is_everybodys() {
        assert_eq!(Reserve::new(HOUR, 2 * HOUR).takes(2 * HOUR, 7, 3, 0), 7);
        assert_eq!(Reserve::new(HOUR, 0).takes(HOUR, 7, 3, 0), 7);
    }
}
