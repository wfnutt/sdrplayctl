use crate::sdrconnect::Drained;
use std::time::{Duration, Instant};

/// How long to wait after a push before asking where the other side ended up.
pub const SETTLE_TIME: Duration = Duration::from_millis(500);

/// Decides which SDRconnect VFO events are genuine user retunes.
///
/// SDRconnect answers our own pushes with the same event it sends for a user
/// retune, possibly carrying a different frequency, so the two cannot be told
/// apart by value. Instead, nothing counts as a retune between a push and
/// SDRconnect's answer to a later "where are you?" query. The answer marks a
/// position in the message stream, so replies still sitting in the socket
/// buffer when the time runs out are discarded too.
pub struct Settle {
    mode: Mode,
    /// Queries sent but not yet answered, including any overtaken by a newer
    /// push. Answers carry no ID; only the last one describes the last push.
    unanswered: usize,
}

enum Mode {
    Settling {
        asked_for: i64,
        pushed_at: Instant,
        queried: bool,
    },
    /// `settled` is None until SDRconnect has told us a frequency.
    Following { settled: Option<i64> },
}

/// What a batch of SDRconnect messages meant.
#[derive(Debug, PartialEq)]
pub enum Outcome {
    Nothing,
    /// The user retuned SDRconnect to this frequency.
    Retune(i64),
    /// SDRconnect settled exactly where we asked.
    Followed(i64),
    /// SDRconnect settled somewhere other than where we asked.
    DidNotFollow {
        asked_for: i64,
        settled: i64,
    },
}

impl Default for Settle {
    fn default() -> Self {
        Settle {
            mode: Mode::Following { settled: None },
            unanswered: 0,
        }
    }
}

impl Settle {
    /// Call before pushing a frequency to SDRconnect.
    pub fn on_push(&mut self, asked_for: i64, now: Instant) {
        self.mode = Mode::Settling {
            asked_for,
            pushed_at: now,
            queried: false,
        };
    }

    /// True once per push, when it is time to ask SDRconnect for its VFO. The
    /// caller must then send that query.
    pub fn take_query_due(&mut self, now: Instant) -> bool {
        match &mut self.mode {
            Mode::Settling {
                pushed_at, queried, ..
            } if !*queried && now.duration_since(*pushed_at) >= SETTLE_TIME => {
                *queried = true;
                self.unanswered += 1;
                true
            }
            _ => false,
        }
    }

    pub fn is_following(&self) -> bool {
        matches!(self.mode, Mode::Following { .. })
    }

    pub fn on_drained(&mut self, drained: &Drained) -> Outcome {
        self.unanswered = self.unanswered.saturating_sub(drained.answers);

        match self.mode {
            Mode::Settling {
                asked_for, queried, ..
            } => {
                let Some(answer) = drained.last_answer else {
                    return Outcome::Nothing;
                };
                if !queried || self.unanswered > 0 {
                    return Outcome::Nothing; // answers a query from before this push
                }
                self.mode = Mode::Following {
                    settled: Some(answer),
                };
                // An event after the answer is a retune; it supersedes the answer.
                match self.retune(drained.vfo_change) {
                    Outcome::Nothing if answer == asked_for => Outcome::Followed(answer),
                    Outcome::Nothing => Outcome::DidNotFollow {
                        asked_for,
                        settled: answer,
                    },
                    outcome => outcome,
                }
            }
            Mode::Following { .. } => self.retune(drained.vfo_change),
        }
    }

    fn retune(&mut self, vfo_change: Option<i64>) -> Outcome {
        match (vfo_change, &mut self.mode) {
            (Some(hz), Mode::Following { settled }) if *settled != Some(hz) => {
                *settled = Some(hz);
                Outcome::Retune(hz)
            }
            _ => Outcome::Nothing,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(hz: i64) -> Drained {
        Drained {
            vfo_change: Some(hz),
            ..Drained::default()
        }
    }

    fn answers(count: usize, last: i64) -> Drained {
        Drained {
            answers: count,
            last_answer: Some(last),
            vfo_change: None,
        }
    }

    #[test]
    fn query_is_due_exactly_at_settle_time_and_only_once() {
        let start = Instant::now();
        let mut settle = Settle::default();
        assert!(
            !settle.take_query_due(start + SETTLE_TIME),
            "nothing pushed yet"
        );
        settle.on_push(7, start);
        assert!(!settle.take_query_due(start + SETTLE_TIME - Duration::from_nanos(1)));
        assert!(settle.take_query_due(start + SETTLE_TIME));
        assert!(!settle.take_query_due(start + SETTLE_TIME));
    }

    #[test]
    fn events_are_ignored_until_answered_then_followed() {
        let start = Instant::now();
        let mut settle = Settle::default();
        settle.on_push(7, start);
        assert_eq!(settle.on_drained(&event(28)), Outcome::Nothing);
        assert!(settle.take_query_due(start + SETTLE_TIME));
        assert_eq!(settle.on_drained(&event(28)), Outcome::Nothing);
        assert!(!settle.is_following());
        assert_eq!(settle.on_drained(&answers(1, 7)), Outcome::Followed(7));
        assert!(settle.is_following());
        assert_eq!(settle.on_drained(&event(7)), Outcome::Nothing);
        assert_eq!(settle.on_drained(&event(8)), Outcome::Retune(8));
        assert_eq!(settle.on_drained(&event(8)), Outcome::Nothing);
        assert_eq!(settle.on_drained(&event(7)), Outcome::Retune(7));
    }

    #[test]
    fn settling_elsewhere_is_reported_and_repeats_are_not_retunes() {
        let start = Instant::now();
        let mut settle = Settle::default();
        settle.on_push(7, start);
        assert!(settle.take_query_due(start + SETTLE_TIME));
        assert_eq!(
            settle.on_drained(&answers(1, 28)),
            Outcome::DidNotFollow {
                asked_for: 7,
                settled: 28
            }
        );
        assert_eq!(settle.on_drained(&event(28)), Outcome::Nothing);
    }

    #[test]
    fn event_after_the_answer_in_the_same_batch_is_a_retune() {
        let start = Instant::now();
        let mut settle = Settle::default();
        settle.on_push(7, start);
        assert!(settle.take_query_due(start + SETTLE_TIME));
        let batch = Drained {
            vfo_change: Some(8),
            ..answers(1, 7)
        };
        assert_eq!(settle.on_drained(&batch), Outcome::Retune(8));
    }

    #[test]
    fn answer_to_a_query_overtaken_by_a_newer_push_does_not_settle() {
        let start = Instant::now();
        let mut settle = Settle::default();
        settle.on_push(7, start);
        assert!(settle.take_query_due(start + SETTLE_TIME));
        settle.on_push(14, start + SETTLE_TIME);
        assert!(settle.take_query_due(start + 2 * SETTLE_TIME));
        assert_eq!(settle.on_drained(&answers(1, 7)), Outcome::Nothing);
        assert!(!settle.is_following());
        assert_eq!(settle.on_drained(&answers(1, 14)), Outcome::Followed(14));
        assert!(settle.is_following());
    }
}
