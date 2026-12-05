use std::collections::BTreeMap;

use chrono::{DateTime, Utc};

use super::Application;

impl Application {
    pub fn in_flight_snapshot(&self) -> (i64, Option<DateTime<Utc>>, BTreeMap<String, i64>) {
        self.coordinator.in_flight_snapshot()
    }
}
