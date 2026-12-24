//! Zero-allocation compact event representation for `QueueEventRing` (`PUSH`/`PULL`/`ACK` hot paths).
//! Materializes into full `JobEvent` lazily only when live subscribers exist or `Last-Event-ID`
//! replay is requested.

use std::collections::VecDeque;
use xqueue_core::{CompactJobId, EventType, GroupSym, JobEvent, NameId, SymbolInterner};

#[derive(Clone)]
pub struct CompactEvent {
    pub event_type: EventType,
    pub timestamp: i64,
    pub seq: u64,
    pub job_id: CompactJobId,
    pub name_id: Option<NameId>,
    pub group_sym: Option<GroupSym>,
    pub data_msgpack: Option<Box<[u8]>>,
}

impl CompactEvent {
    pub fn materialize(&self, queue: &str, interner: Option<&SymbolInterner>) -> JobEvent {
        let name = self.name_id.and_then(|nid| {
            interner
                .and_then(|i| i.resolve(nid.0))
                .or_else(|| (nid.0 == 0).then(|| "default".to_string()))
        });
        let group_id = self
            .group_sym
            .and_then(|gs| interner.and_then(|i| i.resolve(gs.0)));
        let data = self
            .data_msgpack
            .as_deref()
            .map(xqueue_core::codec::msgpack_bytes_to_json);
        JobEvent {
            event_type: self.event_type.as_str().to_string(),
            queue: queue.to_string(),
            job_id: self.job_id.to_string_owned(),
            timestamp: self.timestamp,
            event_id: Some(format!("{}-{}", self.timestamp, self.seq)),
            data,
            name,
            group_id,
            ..Default::default()
        }
    }
}

pub(crate) enum RingEvent {
    Compact(CompactEvent),
    Full(Box<JobEvent>),
}

impl RingEvent {
    pub(crate) fn parsed_id(&self) -> Option<(Option<i64>, u64)> {
        match self {
            Self::Compact(c) => Some((Some(c.timestamp), c.seq)),
            Self::Full(ev) => ev.event_id.as_deref().and_then(parse_event_id),
        }
    }

    pub(crate) fn materialize(&self, queue: &str, interner: Option<&SymbolInterner>) -> JobEvent {
        match self {
            Self::Compact(c) => c.materialize(queue, interner),
            Self::Full(ev) => (**ev).clone(),
        }
    }
}

pub(crate) fn parse_event_id(id: &str) -> Option<(Option<i64>, u64)> {
    if let Some((ts, seq)) = id.split_once('-') {
        if ts.is_empty()
            || seq.is_empty()
            || !ts.bytes().all(|b| b.is_ascii_digit())
            || !seq.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        return Some((Some(ts.parse().ok()?), seq.parse().ok()?));
    }
    if !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()) {
        return Some((None, id.parse().ok()?));
    }
    None
}

pub(crate) struct QueueEventRing {
    events: VecDeque<RingEvent>,
    max_len: usize,
    total_events: u64,
}

impl QueueEventRing {
    pub(crate) fn new(max_len: usize) -> Self {
        Self {
            events: VecDeque::new(),
            max_len: max_len.max(1),
            total_events: 0,
        }
    }

    #[inline]
    pub(crate) fn push(&mut self, ev: RingEvent) {
        self.total_events += 1;
        if self.events.len() >= self.max_len {
            self.events.pop_front();
        }
        self.events.push_back(ev);
    }

    pub(crate) fn push_compact_batch(&mut self, events: Vec<CompactEvent>) {
        let n = events.len();
        self.total_events += n as u64;
        if n >= self.max_len {
            self.events.clear();
            let skip = n - self.max_len;
            self.events.extend(events.into_iter().skip(skip).map(RingEvent::Compact));
            return;
        }
        let excess = (self.events.len() + n).saturating_sub(self.max_len);
        if excess > 0 {
            self.events.drain(..excess);
        }
        self.events.extend(events.into_iter().map(RingEvent::Compact));
    }

    pub(crate) fn trim(&mut self, max_len: usize) -> usize {
        let mut removed = 0;
        while self.events.len() > max_len {
            self.events.pop_front();
            removed += 1;
        }
        removed
    }

    pub(crate) fn since(
        &self,
        queue: &str,
        last_event_id: &str,
        interner: Option<&SymbolInterner>,
    ) -> Vec<JobEvent> {
        if last_event_id == "$" {
            return Vec::new();
        }
        if last_event_id.is_empty() || last_event_id == "0-0" || last_event_id == "0" {
            return self
                .events
                .iter()
                .map(|e| e.materialize(queue, interner))
                .collect();
        }
        let Some(target) = parse_event_id(last_event_id) else {
            return Vec::new();
        };
        self.events
            .iter()
            .filter(|ev| {
                let Some(cur) = ev.parsed_id() else {
                    return false;
                };
                match (cur, target) {
                    ((Some(ct), cs), (Some(tt), ts)) => ct > tt || (ct == tt && cs > ts),
                    ((_, cs), (None, ts)) => cs > ts,
                    ((None, _), (Some(_), _)) => false,
                }
            })
            .map(|e| e.materialize(queue, interner))
            .collect()
    }
}
