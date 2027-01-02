use std::collections::VecDeque;

#[derive(Clone, Default)]
pub struct EventHub {
    inner: std::sync::Arc<(std::sync::Mutex<EventHubState>, std::sync::Condvar)>,
}

#[derive(Default)]
struct EventHubState {
    next_sequence: u64,
    events: VecDeque<(u64, crate::api::types::EventEnvelope)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EventHistoryError {
    Lost,
    Unavailable,
}

impl EventHub {
    pub(super) const MAX_EVENTS: usize = 4096;

    pub fn push(&self, event: crate::api::types::EventEnvelope) {
        let (lock, condvar) = &*self.inner;
        let Ok(mut state) = lock.lock() else {
            return;
        };
        state.next_sequence += 1;
        let sequence = state.next_sequence;
        state.events.push_back((sequence, event));
        while state.events.len() > Self::MAX_EVENTS {
            state.events.pop_front();
        }
        drop(state);
        condvar.notify_all();
    }

    pub fn events_after(&self, sequence: u64) -> Vec<(u64, crate::api::types::EventEnvelope)> {
        let Ok(state) = self.inner.0.lock() else {
            return Vec::new();
        };
        let Some((first_sequence, _)) = state.events.front() else {
            return Vec::new();
        };
        if sequence >= state.next_sequence {
            return Vec::new();
        }
        let skip = usize::try_from(sequence.saturating_add(1).saturating_sub(*first_sequence))
            .unwrap_or(state.events.len())
            .min(state.events.len());
        state.events.range(skip..).cloned().collect()
    }

    pub(super) fn events_after_checked(
        &self,
        sequence: u64,
    ) -> Result<Vec<(u64, crate::api::types::EventEnvelope)>, EventHistoryError> {
        let state = self
            .inner
            .0
            .lock()
            .map_err(|_| EventHistoryError::Unavailable)?;
        let Some((first_sequence, _)) = state.events.front() else {
            return Ok(Vec::new());
        };
        if sequence < first_sequence.saturating_sub(1) {
            return Err(EventHistoryError::Lost);
        }
        if sequence >= state.next_sequence {
            return Ok(Vec::new());
        }
        let skip = usize::try_from(sequence.saturating_add(1).saturating_sub(*first_sequence))
            .unwrap_or(state.events.len())
            .min(state.events.len());
        Ok(state.events.range(skip..).cloned().collect())
    }

    pub fn current_sequence(&self) -> u64 {
        let Ok(state) = self.inner.0.lock() else {
            return 0;
        };
        state.next_sequence
    }

    pub(super) fn wait_after(&self, sequence: u64, timeout: std::time::Duration) {
        let (lock, condvar) = &*self.inner;
        let Ok(state) = lock.lock() else {
            std::thread::sleep(timeout);
            return;
        };
        if state.next_sequence > sequence {
            return;
        }
        let _ = condvar.wait_timeout_while(state, timeout, |state| {
            state.next_sequence <= sequence
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::types::{EventData, EventEnvelope, EventKind};

    fn event() -> EventEnvelope {
        EventEnvelope {
            event: EventKind::WorkspaceFocused,
            data: EventData::WorkspaceFocused {
                workspace_id: "workspace_1".into(),
            },
        }
    }

    #[test]
    fn checked_history_distinguishes_retained_boundary_from_lost_events() {
        let hub = EventHub::default();
        assert!(hub.events_after_checked(0).unwrap().is_empty());
        for _ in 0..EventHub::MAX_EVENTS {
            hub.push(event());
        }
        assert_eq!(
            hub.events_after_checked(0).unwrap().len(),
            EventHub::MAX_EVENTS
        );
        hub.push(event());
        assert_eq!(hub.events_after_checked(0), Err(EventHistoryError::Lost));
        let retained = hub.events_after_checked(1).unwrap();
        assert_eq!(retained.len(), EventHub::MAX_EVENTS);
        assert_eq!(retained.first().unwrap().0, 2);
        assert_eq!(retained.last().unwrap().0, hub.current_sequence());
        assert!(hub
            .events_after_checked(hub.current_sequence())
            .unwrap()
            .is_empty());
    }

    #[test]
    fn checked_history_reports_unavailable_instead_of_empty_after_poison() {
        let hub = EventHub::default();
        assert!(std::panic::catch_unwind(|| {
            let _guard = hub.inner.0.lock().unwrap();
            panic!("poison the test event history");
        })
        .is_err());
        assert_eq!(
            hub.events_after_checked(0),
            Err(EventHistoryError::Unavailable)
        );
    }
}
