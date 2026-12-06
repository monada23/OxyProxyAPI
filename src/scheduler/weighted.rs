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
    active: Vec<usize>,
    winner: usize,
    total: i64,
    limit: i64,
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
            active: Vec::with_capacity(if dynamic { ready.len() } else { 0 }),
            winner: 0,
            total: 0,
            limit: 0,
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
    fn member_index(&self, position: usize) -> usize {
        if self.dynamic {
            self.active[position]
        } else {
            position
        }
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
        let mut next = 0;
        let mut changed = false;
        self.active.clear();
        let mut total = 0i64;
        for (position, &slot_index) in ready.iter().enumerate() {
            let c = &slots[slot_index].credential;
            let index = if self.dynamic {
                // Increasing ready IDs keep earlier active indices stable across insertions.
                while next < self.members.len() && self.members[next].id < c.id {
                    next += 1;
                }
                if self.members.get(next).is_none_or(|m| m.id != c.id) {
                    self.members.insert(
                        next,
                        Member {
                            id: Arc::clone(&c.id),
                            epoch: c.registration_epoch,
                            weight: i64::from(c.weight),
                            current: 0,
                        },
                    );
                }
                self.active.push(next);
                let index = next;
                next += 1;
                index
            } else {
                position
            };
            let member = &mut self.members[index];
            if member.epoch != c.registration_epoch {
                member.current = 0;
                member.epoch = c.registration_epoch;
            }
            changed |= member.weight != i64::from(c.weight);
            member.weight = i64::from(c.weight);
            total = total.saturating_add(member.weight);
        }
        if changed {
            for member in &mut self.members {
                member.current = 0;
            }
        }
        let mut winner = 0;
        if let Some(bound) = bound {
            winner = ready.binary_search(&bound).unwrap();
        } else {
            let mut highest = i64::MIN;
            for position in 0..ready.len() {
                let member = &self.members[self.member_index(position)];
                let score = member.current.saturating_add(member.weight);
                if score > highest {
                    highest = score;
                    winner = position;
                }
            }
        }
        self.winner = self.member_index(winner);
        self.total = total;
        let pool_weight = if self.dynamic {
            self.members
                .iter()
                .map(|m| m.weight)
                .fold(0, i64::saturating_add)
        } else {
            total
        };
        self.limit = pool_weight.saturating_mul(MAX_CREDIT_ROUNDS);
        ready[winner]
    }
    pub fn commit(&mut self, bound: bool) {
        let active_len = if self.dynamic {
            self.active.len()
        } else {
            self.members.len()
        };
        let winner = self.winner;
        let total = self.total;
        let next_credit = |index: usize, member: &Member| {
            let delta = if index == winner {
                member.weight - total
            } else {
                member.weight
            };
            member.current.saturating_add(delta)
        };
        if bound
            && (0..active_len).any(|position| {
                let index = self.member_index(position);
                let next = next_credit(index, &self.members[index]);
                next < -self.limit || next > self.limit
            })
        {
            return;
        }
        for position in 0..active_len {
            let index = self.member_index(position);
            let member = &mut self.members[index];
            member.current = next_credit(index, member);
        }
        let (min, max) = self
            .members
            .iter()
            .fold((i64::MAX, i64::MIN), |(min, max), m| {
                (min.min(m.current), max.max(m.current))
            });
        let min_offset = max.saturating_sub(self.limit);
        let max_offset = min.saturating_add(self.limit);
        let offset = if min_offset > 0 || min_offset > max_offset {
            min_offset
        } else if max_offset < 0 {
            max_offset
        } else {
            return;
        };
        for m in &mut self.members {
            m.current = m.current.saturating_sub(offset).max(-self.limit);
        }
    }
}
