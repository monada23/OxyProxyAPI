use super::{MAX_CREDIT_ROUNDS, Slot};
use crate::core::CredentialId;
use std::sync::Arc;

struct Member {
    id: CredentialId,
    epoch: u64,
    weight: i64,
    current: i64,
}
pub(super) struct WeightedPool {
    members: Vec<Member>,
    pub dynamic: bool,
    pub reserved: bool,
    pending: Vec<(usize, i64)>,
    selected: usize,
    bound: bool,
    total: i64,
    peak: usize,
}
impl WeightedPool {
    pub fn new(ready: &[usize], slots: &[Arc<Slot>], dynamic: bool) -> Self {
        Self {
            members: ready
                .iter()
                .map(|i| {
                    let c = &slots[*i].credential;
                    Member {
                        id: Arc::clone(&c.id),
                        epoch: c.registration_epoch,
                        weight: i64::from(c.weight),
                        current: 0,
                    }
                })
                .collect(),
            dynamic,
            reserved: false,
            pending: Vec::with_capacity(ready.len()),
            selected: 0,
            bound: false,
            total: 0,
            peak: ready.len(),
        }
    }
    pub fn matches(&self, ready: &[usize], slots: &[Arc<Slot>], dynamic: bool) -> bool {
        if self.dynamic {
            return dynamic;
        }
        !dynamic
            && self.members.len() == ready.len()
            && self
                .members
                .iter()
                .zip(ready)
                .all(|(m, i)| m.id == slots[*i].credential.id)
    }
    pub fn pick(&mut self, ready: &[usize], slots: &[Arc<Slot>], bound: Option<usize>) -> usize {
        self.peak = self.peak.max(ready.len());
        if self.dynamic && self.members.len() > super::MAX_WEIGHTED_MEMBERS.max(2 * self.peak) {
            self.members.retain(|member| {
                ready
                    .binary_search_by(|index| slots[*index].credential.id.cmp(&member.id))
                    .is_ok()
            });
        }
        let changed = ready.iter().any(|i| {
            let c = &slots[*i].credential;
            self.members
                .binary_search_by(|m| m.id.cmp(&c.id))
                .is_ok_and(|index| self.members[index].weight != i64::from(c.weight))
        });
        if changed {
            for member in &mut self.members {
                member.current = 0;
            }
        }
        self.pending.clear();
        self.total = 0;
        let mut selected = ready[0];
        let mut highest = i64::MIN;
        for i in ready {
            let c = &slots[*i].credential;
            let index = match self.members.binary_search_by(|m| m.id.cmp(&c.id)) {
                Ok(index) => index,
                Err(index) => {
                    self.members.insert(
                        index,
                        Member {
                            id: Arc::clone(&c.id),
                            epoch: c.registration_epoch,
                            weight: i64::from(c.weight),
                            current: 0,
                        },
                    );
                    index
                }
            };
            let member = &mut self.members[index];
            if member.epoch != c.registration_epoch {
                member.current = 0;
                member.epoch = c.registration_epoch;
            }
            member.weight = i64::from(c.weight);
            self.total = self.total.saturating_add(member.weight);
            if bound.is_none_or(|b| b == *i) {
                let score = member.current.saturating_add(member.weight);
                if score > highest {
                    highest = score;
                    selected = *i;
                }
            }
        }
        // Build deltas after inserting all dynamic members: insertion shifts indices.
        let selected_id = &slots[selected].credential.id;
        self.selected = self
            .members
            .binary_search_by(|m| m.id.cmp(selected_id))
            .unwrap();
        for i in ready {
            let index = self
                .members
                .binary_search_by(|m| m.id.cmp(&slots[*i].credential.id))
                .unwrap();
            self.pending.push((
                index,
                self.members[index].weight
                    - if index == self.selected {
                        self.total
                    } else {
                        0
                    },
            ));
        }
        self.bound = bound.is_some();
        let limit = self
            .members
            .iter()
            .map(|m| m.weight)
            .fold(0i64, i64::saturating_add)
            .max(self.total)
            .saturating_mul(MAX_CREDIT_ROUNDS);
        self.reserved = !self.bound
            || self.pending.iter().all(|(i, delta)| {
                let next = self.members[*i].current.saturating_add(*delta);
                next >= -limit && next <= limit
            });
        selected
    }
    pub fn finish(&mut self, committed: bool) {
        if !self.reserved {
            return;
        }
        self.reserved = false;
        if committed {
            for (index, delta) in &self.pending {
                self.members[*index].current = self.members[*index].current.saturating_add(*delta);
            }
            let limit = self
                .members
                .iter()
                .map(|m| m.weight)
                .fold(0i64, i64::saturating_add)
                .saturating_mul(MAX_CREDIT_ROUNDS);
            let min = self.members.iter().map(|m| m.current).min().unwrap_or(0);
            let max = self.members.iter().map(|m| m.current).max().unwrap_or(0);
            let min_offset = max.saturating_sub(limit);
            let max_offset = min.saturating_add(limit);
            let offset = if min_offset > 0 || min_offset > max_offset {
                min_offset
            } else if max_offset < 0 {
                max_offset
            } else {
                0
            };
            for m in &mut self.members {
                m.current = m.current.saturating_sub(offset).max(-limit);
            }
        }
    }
}
