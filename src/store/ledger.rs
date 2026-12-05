use super::*;
use crate::core::UsageRecord;

const KINDS: [&str; 4] = ["quota", "5h", "1d", "7d"];
fn accounting_overflow() -> StoreError {
    StoreError::Accounting
}
fn duration(kind: &str) -> i64 {
    match kind {
        "5h" => 18000,
        "1d" => 86400,
        "7d" => 604800,
        _ => 0,
    }
}
fn day(when: i64) -> Result<String, StoreError> {
    Ok(chrono::DateTime::from_timestamp(when, 0)
        .ok_or_else(|| StoreError::Invalid("invalid timestamp".into()))?
        .format("%Y-%m-%d")
        .to_string())
}
fn finite(conn: &Connection, key: i64) -> Result<bool, StoreError> {
    Ok(limits(conn, key)?.iter().any(|n| *n > 0))
}
pub(super) fn has_finite_limits(conn: &Connection, key: i64) -> Result<bool, StoreError> {
    finite(conn, key)
}
fn limits(conn: &Connection, key: i64) -> Result<[i64; 4], StoreError> {
    Ok(conn.query_row(
        "SELECT quota_usd,limit_5h_usd,limit_1d_usd,limit_7d_usd FROM key_policy WHERE key_id=?",
        [key],
        |r| Ok([r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?]),
    )?)
}
fn counter(conn: &Connection, key: i64, kind: &str) -> Result<(i64, i64, Option<i64>), StoreError> {
    Ok(conn.query_row("SELECT generation,used_usd,window_start FROM quota_counters WHERE key_id=? AND counter_kind=? ORDER BY generation DESC LIMIT 1",params![key,kind],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?)
}
fn roll(tx: &Transaction<'_>, key: i64, kind: &str, generation: i64) -> Result<i64, StoreError> {
    let next = generation.checked_add(1).ok_or_else(accounting_overflow)?;
    tx.execute(
        "INSERT INTO quota_counters(key_id,counter_kind,generation) VALUES (?,?,?)",
        params![key, kind, next],
    )?;
    Ok(next)
}

pub(super) fn migrate_counters(tx: &Transaction<'_>) -> Result<(), StoreError> {
    let generation_pk = {
        let mut q = tx.prepare("PRAGMA table_info(quota_counters)")?;
        let rows = q
            .query_map([], |r| Ok((r.get::<_, String>(1)?, r.get::<_, i64>(5)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        rows.iter()
            .any(|(name, pk)| name == "generation" && *pk > 0)
    };
    if !generation_pk {
        tx.execute_batch("ALTER TABLE quota_counters RENAME TO quota_counters_v1;CREATE TABLE quota_counters(key_id INTEGER NOT NULL REFERENCES client_keys(id),counter_kind TEXT NOT NULL,generation INTEGER NOT NULL DEFAULT 0,used_usd INTEGER NOT NULL DEFAULT 0 CHECK(used_usd>=0),window_start INTEGER,PRIMARY KEY(key_id,counter_kind,generation));INSERT INTO quota_counters SELECT * FROM quota_counters_v1;DROP TABLE quota_counters_v1;")?;
    }
    Ok(())
}

pub(super) fn migrate_usage_parts(tx: &Transaction<'_>) -> Result<(), StoreError> {
    let done: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version=3)",
        [],
        |r| r.get(0),
    )?;
    if !done {
        tx.execute_batch("CREATE TABLE usage_parts_v3(id INTEGER PRIMARY KEY AUTOINCREMENT,execution_id TEXT NOT NULL,attempt_id TEXT NOT NULL REFERENCES attempts(attempt_id),parent_attempt_id TEXT NOT NULL REFERENCES attempts(attempt_id),request_id TEXT NOT NULL REFERENCES admissions(request_id),key_id INTEGER NOT NULL REFERENCES client_keys(id),provider_id TEXT NOT NULL,credential_id TEXT NOT NULL,model TEXT NOT NULL,requested_model TEXT NOT NULL,service_tier TEXT NOT NULL,operation TEXT NOT NULL,additional INTEGER NOT NULL,failed INTEGER NOT NULL,completed_at INTEGER NOT NULL,detail TEXT NOT NULL,billing_status TEXT NOT NULL,cost_usd INTEGER,raw_cost TEXT,pricing_id INTEGER,pricing_revision INTEGER,UNIQUE(key_id,execution_id));INSERT INTO usage_parts_v3 SELECT * FROM usage_parts;DROP TABLE usage_parts;ALTER TABLE usage_parts_v3 RENAME TO usage_parts;CREATE INDEX usage_parts_key_id_id ON usage_parts(key_id,id);INSERT INTO schema_migrations(version) VALUES(3);")?;
    }
    Ok(())
}

pub(super) fn admit(
    conn: &mut Connection,
    request: AdmissionRequest,
) -> Result<Admission, StoreError> {
    let tx = conn.transaction()?;
    if let Some(existing) = tx
        .query_row(
            "SELECT key_id FROM admissions WHERE request_id=?",
            [request.request_id.to_string()],
            |r| r.get::<_, i64>(0),
        )
        .optional()?
    {
        if existing != request.key_id {
            return Err(StoreError::Conflict("request_id_reused".into()));
        }
        return admission_read(&tx, request.request_id);
    }
    let (status, revoked, expires, source, present): (String, i64, Option<i64>, String, i64) = tx
        .query_row(
            "SELECT status,revoked,expires_at,source,config_present FROM client_keys WHERE id=?",
            [request.key_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .optional()?
        .ok_or(StoreError::NotFound)?;
    if status != "active" || revoked != 0 || (source == "config" && present == 0) {
        return Err(StoreError::Disabled);
    }
    if expires.is_some_and(|at| at <= request.now) {
        return Err(StoreError::Expired);
    }
    let caps = limits(&tx, request.key_id)?;
    let pending:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM usage_parts WHERE key_id=?1 AND billing_status='pending') OR EXISTS(SELECT 1 FROM liability_blocks WHERE key_id=?1)",[request.key_id],|r|r.get(0))?;
    if pending && caps.iter().any(|n| *n > 0) {
        return Err(StoreError::PendingReconciliation);
    }
    let mut generations = [0; 4];
    for (i, kind) in KINDS.into_iter().enumerate() {
        let (generation, used, start) = counter(&tx, request.key_id, kind)?;
        let length = duration(kind);
        let expired = length > 0 && start.is_some_and(|s| request.now.saturating_sub(s) >= length);
        generations[i] = if expired {
            roll(&tx, request.key_id, kind, generation)?
        } else {
            generation
        };
        if caps[i] > 0 && !expired && used >= caps[i] {
            let code = match kind {
                "quota" => "api_key_quota_exhausted",
                "5h" => "api_key_rate_5h_exceeded",
                "1d" => "api_key_rate_1d_exceeded",
                _ => "api_key_rate_7d_exceeded",
            };
            return Err(StoreError::QuotaExhausted {
                code: code.into(),
                retry_at: if length == 0 {
                    None
                } else {
                    start.and_then(|s| s.checked_add(length))
                },
            });
        }
    }
    let scope = scope_info_tx(&tx, request.key_id)?;
    tx.execute("INSERT INTO admissions(request_id,key_id,admitted_at,quota_generation,generation_5h,generation_1d,generation_7d,provider_group_id,credential_group_id,policy_revision) VALUES (?,?,?,?,?,?,?,?,?,?)",params![request.request_id.to_string(),request.key_id,request.now,generations[0],generations[1],generations[2],generations[3],scope.scope.provider_group_id,scope.scope.credential_group_id,i64::try_from(scope.scope.revision).map_err(|_|StoreError::Accounting)?])?;
    let admission = Admission {
        request_id: request.request_id,
        key_id: request.key_id,
        scope: scope_from_info(scope),
        generations,
    };
    tx.commit()?;
    Ok(admission)
}

pub(super) fn start_attempt(
    conn: &mut Connection,
    request: AttemptStart,
    prices: Option<PriceBook>,
) -> Result<(), StoreError> {
    let tx = conn.transaction()?;
    let key: Option<i64> = tx
        .query_row(
            "SELECT key_id FROM admissions WHERE request_id=?",
            [request.admission.request_id.to_string()],
            |r| r.get(0),
        )
        .optional()?;
    if key != Some(request.admission.key_id) {
        return Err(StoreError::Conflict("admission_mismatch".into()));
    }
    let current = read_scope_info(&tx, request.admission.key_id)?;
    if current.scope != request.admission.scope.scope {
        return Err(StoreError::PolicyChanged);
    }
    let (status, revoked, expires, source, present): (String, i64, Option<i64>, String, i64) = tx
        .query_row(
        "SELECT status,revoked,expires_at,source,config_present FROM client_keys WHERE id=?",
        [request.admission.key_id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    )?;
    if status != "active" || revoked != 0 || (source == "config" && present == 0) {
        return Err(StoreError::Disabled);
    }
    if expires.is_some_and(|at| at <= request.now) {
        return Err(StoreError::Expired);
    }
    if (current.scope.provider_group_id.is_some()
        && !current.providers.iter().any(|p| p == &*request.provider))
        || (current.scope.credential_group_id.is_some()
            && !current
                .credentials
                .iter()
                .any(|c| c == &*request.credential_id))
    {
        return Err(StoreError::PolicyChanged);
    }
    let valid:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM credential_inventory c JOIN provider_inventory p ON p.provider_id=c.provider_id WHERE c.credential_id=? AND c.provider_id=? AND c.active=1 AND p.active=1)",params![&*request.credential_id,&*request.provider],|r|r.get(0))?;
    if !valid {
        return Err(StoreError::PolicyChanged);
    }
    let matched = price_match(
        &tx,
        &request.provider,
        &request.model,
        &request.service_tier,
        &request.operation,
    )?
    .map(|p| (p.id, p.revision));
    if matched != request.pricing_revision {
        return Err(StoreError::PolicyChanged);
    }
    if finite(&tx, request.admission.key_id)? && matched.is_none() {
        return Err(StoreError::PricingUnavailable);
    }
    let book = if let Some(book) = prices {
        book
    } else {
        price_book(&tx)?
    };
    if book
        .find(
            &request.provider,
            &request.model,
            &request.service_tier,
            &request.operation,
        )
        .map(|p| (p.id, p.revision))
        != matched
    {
        return Err(StoreError::PolicyChanged);
    }
    for snapshot in book.snapshots.iter() {
        let spec = price_revision(&tx, snapshot.id, snapshot.revision)?
            .ok_or(StoreError::PolicyChanged)?;
        let identity: (String, String, String, String) = tx.query_row(
            "SELECT provider_id,upstream_model,service_tier,operation FROM prices WHERE id=?",
            [snapshot.id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?;
        if identity.0 != snapshot.provider_id
            || identity.1 != snapshot.upstream_model
            || identity.2 != snapshot.service_tier
            || identity.3 != snapshot.operation
            || spec != snapshot.spec
        {
            return Err(StoreError::PolicyChanged);
        }
    }
    let existing:Option<(String,i64,String,String,String,String,String,Option<i64>,Option<i64>)>=tx.query_row("SELECT request_id,key_id,credential_id,provider_id,model,service_tier,operation,pricing_id,pricing_revision FROM attempts WHERE attempt_id=?",[request.attempt_id.to_string()],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?,r.get(8)?))).optional()?;
    if let Some(old) = existing {
        if old
            != (
                request.admission.request_id.to_string(),
                request.admission.key_id,
                request.credential_id.to_string(),
                request.provider.to_string(),
                request.model.to_string(),
                request.service_tier.to_string(),
                request.operation.to_string(),
                matched.map(|p| p.0),
                matched.map(|p| p.1),
            )
        {
            return Err(StoreError::Conflict("attempt_id_reused".into()));
        }
        return Ok(());
    }
    tx.execute("INSERT INTO attempts(attempt_id,request_id,key_id,credential_id,provider_id,model,requested_model,service_tier,operation,pricing_id,pricing_revision,started_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",params![request.attempt_id.to_string(),request.admission.request_id.to_string(),request.admission.key_id,&*request.credential_id,&*request.provider,&*request.model,&*request.requested_model,&*request.service_tier,&*request.operation,matched.map(|p|p.0),matched.map(|p|p.1),request.now])?;
    tx.execute(
        "INSERT INTO attempt_price_books(attempt_id,book,scope_revision) VALUES (?,?,?)",
        params![
            request.attempt_id.to_string(),
            serde_json::to_string(&book).map_err(|e| StoreError::Invalid(e.to_string()))?,
            i64::try_from(current.scope.revision).map_err(|_| StoreError::Accounting)?
        ],
    )?;
    tx.commit()?;
    Ok(())
}

pub(super) fn settle(conn: &mut Connection, settlement: &mut Settlement) -> Result<(), StoreError> {
    settle_inner(conn, settlement, None)
}

pub(super) fn settle_phases(
    conn: &mut Connection,
    settlement: &mut Settlement,
    completions: Vec<PhaseCompletion>,
) -> Result<(), StoreError> {
    settle_inner(conn, settlement, Some(completions))
}

fn settle_inner(
    conn: &mut Connection,
    settlement: &mut Settlement,
    completions: Option<Vec<PhaseCompletion>>,
) -> Result<(), StoreError> {
    let tx = conn.transaction()?;
    let completions = match completions {
        Some(completions) => Some(completions),
        None => phases::conservative_legacy(&tx, settlement)?,
    };
    let phase_info = completions
        .map(|completions| phases::prepare(&tx, settlement, completions))
        .transpose()?;
    let attempt = settlement.attempt_id.to_string();
    let row:Option<(i64,String,Option<i64>,Option<i64>,String,String,String,String,String,String,String)>=tx.query_row("SELECT key_id,request_id,pricing_id,pricing_revision,credential_id,provider_id,model,requested_model,service_tier,operation,billing_status FROM attempts WHERE attempt_id=?",[&attempt],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?,r.get(8)?,r.get(9)?,r.get(10)?))).optional()?;
    let Some((
        key,
        request_text,
        price_id,
        price_revision_id,
        credential,
        provider,
        model,
        requested,
        tier,
        operation,
        state,
    )) = row
    else {
        return Err(StoreError::NotFound);
    };
    if key != settlement.key_id {
        return Err(StoreError::Conflict("attempt_key_mismatch".into()));
    }
    let request = Uuid::parse_str(&request_text).map_err(|e| StoreError::Storage(e.to_string()))?;
    let finite = finite(&tx, key)?;
    let book_text: Option<String> = tx
        .query_row(
            "SELECT book FROM attempt_price_books WHERE attempt_id=?",
            [&attempt],
            |r| r.get(0),
        )
        .optional()?;
    let book: PriceBook = book_text
        .map(|s| serde_json::from_str(&s).map_err(|e| StoreError::Storage(e.to_string())))
        .transpose()?
        .unwrap_or_default();
    let primary_spec = price_id
        .zip(price_revision_id)
        .map(|(id, revision)| price_revision(&tx, id, revision))
        .transpose()?
        .flatten();
    let reported_parent = primary_spec
        .as_ref()
        .is_some_and(|s| matches!(s.mode, PricingMode::Reported));
    if settlement.records.iter().filter(|r| !r.additional).count() > 1 {
        return Err(StoreError::Conflict("multiple_primary_executions".into()));
    }
    let missing_primary = phase_info.is_none()
        && settlement.accepted
        && !settlement.records.iter().any(|r| !r.additional);
    if missing_primary {
        settlement.records.push(UsageRecord {
            execution_id: settlement.attempt_id,
            parent_attempt_id: settlement.attempt_id,
            request_id: request,
            key_id: key,
            provider: provider.clone().into(),
            credential_id: credential.clone().into(),
            model: model.clone().into(),
            requested_model: requested.clone().into(),
            service_tier: tier.clone().into(),
            operation: operation.clone().into(),
            pricing_revision: price_id.zip(price_revision_id),
            additional: false,
            failed: settlement.failed,
            completed_at: settlement.completed_at,
            detail: serde_json::json!({}),
        });
    }
    for record in &mut settlement.records {
        if record.key_id != key
            || record.request_id != request
            || record.parent_attempt_id != settlement.attempt_id
            || &*record.provider != provider
            || &*record.credential_id != credential
        {
            return Err(StoreError::Conflict("execution_identity_mismatch".into()));
        }
        if phase_info.is_none()
            && !record.additional
            && (&*record.model != model
                || &*record.service_tier != tier
                || &*record.operation != operation)
        {
            return Err(StoreError::Conflict(
                "primary_billing_identity_changed".into(),
            ));
        }
        let registered: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM execution_phases WHERE execution_id=?)",
            [record.execution_id.to_string()],
            |r| r.get(0),
        )?;
        if phase_info.is_none() && registered {
            return Err(StoreError::Conflict("execution_id_reused".into()));
        }
        let captured = if phase_info.is_some() {
            record.pricing_revision
        } else if record.additional {
            book.find(
                &record.provider,
                &record.model,
                &record.service_tier,
                &record.operation,
            )
            .map(|p| (p.id, p.revision))
        } else {
            price_id.zip(price_revision_id)
        };
        if record.pricing_revision.is_some() && record.pricing_revision != captured {
            return Err(StoreError::Conflict("pricing_revision_mismatch".into()));
        }
        record.pricing_revision = captured;
        record.detail = usage::normalize_detail(&record.detail, &record.provider, "");
    }
    settlement.records.sort_by_key(|r| r.execution_id);
    let mut unknown: Vec<_> = phase_info
        .as_ref()
        .map(|p| p.unknown.iter().copied().collect())
        .unwrap_or_default();
    unknown.sort_unstable();
    let mut delivery = serde_json::json!({"records":settlement.records,"accepted":settlement.accepted,"failed":settlement.failed,"completed_at":settlement.completed_at,"missing_primary":missing_primary});
    if let Some(phases) = &phase_info {
        delivery["phase_results"] = serde_json::to_value(&phases.completions)
            .map_err(|e| StoreError::Invalid(e.to_string()))?;
        delivery["unknown_phases"] =
            serde_json::to_value(unknown).map_err(|e| StoreError::Invalid(e.to_string()))?;
    }
    let digest = Sha256::digest(
        serde_json::to_vec(&delivery).map_err(|e| StoreError::Invalid(e.to_string()))?,
    )
    .to_vec();
    if let Some(old) = tx
        .query_row(
            "SELECT digest FROM settlement_deliveries WHERE attempt_id=?",
            [&attempt],
            |r| r.get::<_, Vec<u8>>(0),
        )
        .optional()?
    {
        return if old == digest {
            Ok(())
        } else {
            Err(StoreError::Conflict("settlement_conflict".into()))
        };
    }
    if state != "started" {
        return Err(StoreError::Conflict("attempt_already_completed".into()));
    }
    let mut pending = false;
    for record in &settlement.records {
        let revision = record.pricing_revision;
        let spec = revision
            .map(|(id, revision)| price_revision(&tx, id, revision))
            .transpose()?
            .flatten();
        let covered = phase_info
            .as_ref()
            .map_or(reported_parent && record.additional, |p| {
                p.covered.contains(&record.execution_id)
            });
        let unknown = (missing_primary && !record.additional)
            || phase_info
                .as_ref()
                .is_some_and(|p| p.unknown.contains(&record.execution_id));
        let priced = if unknown || covered {
            None
        } else {
            spec.as_ref()
                .map(|spec| usage::price_execution(&record.detail, spec))
        };
        let (status, cost, raw) = match priced {
            Some(Ok(result)) if result.cost_ticks.is_some() => (
                if result.cost_ticks == Some(0) {
                    "zero"
                } else {
                    "charged"
                },
                result.cost_ticks,
                result.raw_cost,
            ),
            Some(Err(usage::UsageError::Overflow)) => return Err(accounting_overflow()),
            _ if covered => (
                "covered_by_parent",
                None,
                record
                    .detail
                    .get("cost_details")
                    .and_then(|v| v.get("cost").or_else(|| v.get("cost_in_usd_ticks")))
                    .map(Value::to_string),
            ),
            _ => (if finite { "pending" } else { "unpriced" }, None, None),
        };
        pending |= status == "pending";
        let duplicate: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM usage_parts WHERE key_id=? AND execution_id=?)",
            params![key, record.execution_id.to_string()],
            |r| r.get(0),
        )?;
        if duplicate {
            return Err(StoreError::Conflict("execution_id_reused".into()));
        }
        insert_usage_part(
            &tx,
            record.execution_id,
            settlement.attempt_id,
            record.parent_attempt_id,
            record.request_id,
            key,
            &record.provider,
            &record.credential_id,
            &record.model,
            &record.requested_model,
            &record.service_tier,
            &record.operation,
            record.additional,
            record.failed,
            record.completed_at,
            &record.detail,
            status,
            cost,
            raw.as_deref(),
            revision.map(|r| r.0),
            revision.map(|r| r.1),
        )?;
        if let Some(amount) = cost {
            tx.execute("INSERT INTO billing_settlements(key_id,execution_id,cost_usd,status) VALUES (?,?,?,'settled')",params![key,record.execution_id.to_string(),amount])?;
            add_charge(
                &tx,
                key,
                amount,
                settlement.completed_at,
                record.completed_at,
            )?;
        }
    }
    update_request_outcome(
        &tx,
        &request_text,
        key,
        settlement.failed,
        settlement.completed_at,
    )?;
    tx.execute(
        "UPDATE attempts SET settled_at=?,accepted=?,failed=?,billing_status=? WHERE attempt_id=?",
        params![
            settlement.completed_at,
            settlement.accepted,
            settlement.failed,
            if pending { "pending" } else { "settled" },
            attempt
        ],
    )?;
    tx.execute(
        "DELETE FROM liability_blocks WHERE attempt_id=?",
        [&attempt],
    )?;
    tx.execute(
        "INSERT INTO settlement_deliveries(attempt_id,digest) VALUES (?,?)",
        params![attempt, digest],
    )?;
    tx.commit()?;
    Ok(())
}

fn update_request_outcome(
    tx: &Transaction<'_>,
    request: &str,
    key: i64,
    failed: bool,
    when: i64,
) -> Result<(), StoreError> {
    let date = day(when)?;
    let old: Option<(String, bool)> = tx
        .query_row(
            "SELECT day,failed FROM request_outcomes WHERE request_id=?",
            [request],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let failed = old.as_ref().is_none_or(|(_, old_failed)| *old_failed) && failed;
    tx.execute("INSERT INTO request_outcomes(request_id,key_id,day,failed) VALUES (?,?,?,?) ON CONFLICT(request_id) DO UPDATE SET day=excluded.day,failed=excluded.failed",params![request,key,date,failed])?;
    Ok(())
}

pub(super) fn add_charge(
    tx: &Transaction<'_>,
    key: i64,
    charge: i64,
    when: i64,
    completed: i64,
) -> Result<(), StoreError> {
    if charge < 0 {
        return Err(StoreError::Invalid("negative charge".into()));
    }
    for kind in KINDS {
        let (mut generation, mut used, start) = counter(tx, key, kind)?;
        let length = duration(kind);
        let expired = length > 0 && start.is_some_and(|s| when.saturating_sub(s) >= length);
        if expired {
            generation = roll(tx, key, kind, generation)?;
            used = 0;
        }
        let next = used.checked_add(charge).ok_or_else(accounting_overflow)?;
        let start = if kind == "quota" {
            None
        } else if start.is_none() || expired {
            Some(if kind == "5h" {
                when
            } else {
                when.div_euclid(86400) * 86400
            })
        } else {
            start
        };
        tx.execute("UPDATE quota_counters SET used_usd=?,window_start=? WHERE key_id=? AND counter_kind=? AND generation=?",params![next,start,key,kind,generation])?;
    }
    let date = day(completed)?;
    let old: i64 = tx
        .query_row(
            "SELECT charged_usd FROM usage_daily WHERE key_id=? AND day=?",
            params![key, date],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(0);
    tx.execute("INSERT INTO usage_daily(key_id,day,charged_usd) VALUES (?,?,?) ON CONFLICT(key_id,day) DO UPDATE SET charged_usd=excluded.charged_usd",params![key,date,old.checked_add(charge).ok_or_else(accounting_overflow)?])?;
    Ok(())
}

pub(super) fn reset(
    conn: &mut Connection,
    request: ResetCommand,
) -> Result<ResetResult, StoreError> {
    if request.counters.is_empty() {
        return Err(StoreError::Invalid("counters must not be empty".into()));
    }
    let mut unique = HashSet::new();
    for kind in &request.counters {
        if !KINDS.contains(&kind.as_str()) || !unique.insert(kind.as_str()) {
            return Err(StoreError::Invalid(
                "counters must be supported and unique".into(),
            ));
        }
    }
    let tx = conn.transaction()?;
    row_key(&tx, request.key_id)?;
    let mut generations = [0; 4];
    for (i, kind) in KINDS.into_iter().enumerate() {
        let (generation, _, _) = counter(&tx, request.key_id, kind)?;
        generations[i] = if unique.contains(kind) {
            let next = roll(&tx, request.key_id, kind, generation)?;
            tx.execute("INSERT INTO quota_resets(key_id,counter_kind,old_generation,new_generation,reset_at) VALUES (?,?,?,?,?)",params![request.key_id,kind,generation,next,request.now])?;
            next
        } else {
            generation
        };
    }
    tx.commit()?;
    Ok(ResetResult {
        key_id: request.key_id,
        generations,
    })
}

pub(super) fn recover_started(conn: &mut Connection) -> Result<(), StoreError> {
    recover_attempt(conn, None)
}
pub(super) fn persist_failed_settlement(
    conn: &mut Connection,
    settlement: &Settlement,
) -> Result<(), StoreError> {
    persist_failed_inner(conn, &mut settlement.clone(), None)
}

pub(super) fn persist_failed_phases(
    conn: &mut Connection,
    mut settlement: Settlement,
    completions: Vec<PhaseCompletion>,
) -> Result<(), StoreError> {
    persist_failed_inner(conn, &mut settlement, Some(completions))
}

fn persist_failed_inner(
    conn: &mut Connection,
    settlement: &mut Settlement,
    completions: Option<Vec<PhaseCompletion>>,
) -> Result<(), StoreError> {
    let tx = conn.transaction()?;
    let completions = match completions {
        Some(completions) => Some(completions),
        None => phases::conservative_legacy(&tx, settlement)?,
    };
    let phase_info = completions
        .map(|completions| phases::prepare(&tx, settlement, completions))
        .transpose()?;
    let attempt = settlement.attempt_id.to_string();
    let state: Option<(i64, String)> = tx
        .query_row(
            "SELECT key_id,billing_status FROM attempts WHERE attempt_id=?",
            [&attempt],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if state != Some((settlement.key_id, "started".into())) {
        return Err(StoreError::Conflict("attempt_already_completed".into()));
    }
    let status = if finite(&tx, settlement.key_id)? {
        "pending"
    } else {
        "unpriced"
    };
    let primary_revision: Option<(Option<i64>, Option<i64>)> = tx
        .query_row(
            "SELECT pricing_id,pricing_revision FROM attempts WHERE attempt_id=?",
            [&attempt],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let primary_spec = primary_revision
        .and_then(|(id, rev)| id.zip(rev))
        .map(|(id, rev)| price_revision(&tx, id, rev))
        .transpose()?
        .flatten();
    let reported_parent = primary_spec.is_some_and(|s| matches!(s.mode, PricingMode::Reported));
    for record in &settlement.records {
        let detail = usage::sanitize_detail(&record.detail);
        let revision = record.pricing_revision;
        let spec = revision
            .map(|(id, rev)| price_revision(&tx, id, rev))
            .transpose()?
            .flatten();
        let raw = spec
            .as_ref()
            .and_then(|s| s.reported_field.as_deref())
            .and_then(|field| {
                detail
                    .get(field)
                    .or_else(|| detail.get("cost_details").and_then(|v| v.get(field)))
            })
            .map(Value::to_string);
        let covered = phase_info
            .as_ref()
            .map_or(reported_parent && record.additional, |p| {
                p.covered.contains(&record.execution_id)
            });
        let record_status = if covered { "covered_by_parent" } else { status };
        insert_usage_part(
            &tx,
            record.execution_id,
            settlement.attempt_id,
            record.parent_attempt_id,
            record.request_id,
            settlement.key_id,
            &record.provider,
            &record.credential_id,
            &record.model,
            &record.requested_model,
            &record.service_tier,
            &record.operation,
            record.additional,
            record.failed,
            record.completed_at,
            &detail,
            record_status,
            None,
            raw.as_deref(),
            revision.map(|p| p.0),
            revision.map(|p| p.1),
        )?;
    }
    tx.execute(
        "UPDATE attempts SET billing_status=?,settled_at=?,accepted=?,failed=? WHERE attempt_id=?",
        params![
            status,
            settlement.completed_at,
            settlement.accepted,
            settlement.failed,
            attempt
        ],
    )?;
    tx.execute(
        "DELETE FROM liability_blocks WHERE attempt_id=?",
        [&attempt],
    )?;
    if let Some(record) = settlement.records.first() {
        update_request_outcome(
            &tx,
            &record.request_id.to_string(),
            settlement.key_id,
            settlement.failed,
            settlement.completed_at,
        )?;
    }
    tx.commit()?;
    Ok(())
}
pub(super) fn recover_attempt(conn: &mut Connection, only: Option<Uuid>) -> Result<(), StoreError> {
    let tx = conn.transaction()?;
    let rows = {
        let mut q=tx.prepare("SELECT attempt_id,key_id,request_id,credential_id,provider_id,model,requested_model,service_tier,operation,started_at,pricing_id,pricing_revision FROM attempts WHERE billing_status='started' AND (?1 IS NULL OR attempt_id=?1)")?;
        q.query_map([only.map(|id| id.to_string())], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, String>(7)?,
                r.get::<_, String>(8)?,
                r.get::<_, i64>(9)?,
                r.get::<_, Option<i64>>(10)?,
                r.get::<_, Option<i64>>(11)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    for (
        attempt,
        key,
        request,
        credential,
        provider,
        model,
        requested,
        tier,
        operation,
        started,
        price,
        revision,
    ) in rows
    {
        let uuid = Uuid::parse_str(&attempt).map_err(|e| StoreError::Storage(e.to_string()))?;
        let request_uuid =
            Uuid::parse_str(&request).map_err(|e| StoreError::Storage(e.to_string()))?;
        let status = if finite(&tx, key)? {
            "pending"
        } else {
            "unpriced"
        };
        let registered = phases::descriptors(&tx, uuid)?;
        if registered.is_empty() {
            insert_usage_part(
                &tx,
                uuid,
                uuid,
                uuid,
                request_uuid,
                key,
                &provider,
                &credential,
                &model,
                &requested,
                &tier,
                &operation,
                false,
                true,
                started,
                &serde_json::json!({}),
                status,
                None,
                None,
                price,
                revision,
            )?;
        } else {
            for (index, phase) in registered.iter().enumerate() {
                insert_usage_part(
                    &tx,
                    phase.execution_id,
                    uuid,
                    uuid,
                    request_uuid,
                    key,
                    &provider,
                    &credential,
                    &phase.model,
                    &requested,
                    &phase.service_tier,
                    &phase.operation,
                    index != 0,
                    true,
                    phase.started_at,
                    &serde_json::json!({}),
                    status,
                    None,
                    None,
                    phase.pricing_revision.map(|p| p.0),
                    phase.pricing_revision.map(|p| p.1),
                )?;
            }
        }
        tx.execute("UPDATE attempts SET billing_status=?,failed=1,accepted=1,settled_at=? WHERE attempt_id=?",params![status,started,attempt])?;
        tx.execute(
            "DELETE FROM liability_blocks WHERE attempt_id=?",
            [&attempt],
        )?;
        update_request_outcome(&tx, &request, key, true, started)?;
    }
    tx.commit()?;
    Ok(())
}

fn bounds(
    from: Option<String>,
    to: Option<String>,
    now: i64,
) -> Result<(String, String), StoreError> {
    let today = chrono::DateTime::from_timestamp(now, 0)
        .ok_or_else(|| StoreError::Invalid("invalid timestamp".into()))?
        .date_naive();
    let parse = |s: String| {
        chrono::NaiveDate::parse_from_str(&s, "%Y-%m-%d")
            .map_err(|_| StoreError::Invalid("usage dates must be UTC YYYY-MM-DD".into()))
    };
    let end = to.map(parse).transpose()?.unwrap_or(
        today
            .checked_add_signed(chrono::Duration::days(1))
            .ok_or_else(accounting_overflow)?,
    );
    let start = from.map(parse).transpose()?.unwrap_or(
        end.checked_sub_signed(chrono::Duration::days(30))
            .ok_or_else(accounting_overflow)?,
    );
    if end <= start || end.signed_duration_since(start).num_days() > 90 {
        return Err(StoreError::Invalid("usage range must be 1-90 days".into()));
    }
    Ok((start.to_string(), end.to_string()))
}
fn increment(value: &mut i64, amount: i64) -> Result<(), StoreError> {
    *value = value.checked_add(amount).ok_or_else(accounting_overflow)?;
    Ok(())
}
fn aggregate(conn: &Connection, key: i64, from: &str, to: &str) -> Result<UsageTotals, StoreError> {
    let mut total = UsageTotals {
        charged_usd: usage::ticks_decimal(0),
        ..UsageTotals::default()
    };
    total.token_breakdown = usage::TokenBreakdown {
        schema_version: 2,
        ..usage::TokenBreakdown::default()
    };
    let mut q=conn.prepare("SELECT billing_status,cost_usd,detail FROM usage_parts WHERE key_id=? AND date(completed_at,'unixepoch')>=? AND date(completed_at,'unixepoch')<? ORDER BY id")?;
    let mut charged = 0i64;
    for row in q.query_map(params![key, from, to], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, Option<i64>>(1)?,
            r.get::<_, String>(2)?,
        ))
    })? {
        let (status, cost, text) = row?;
        if let Some(cost) = cost {
            increment(&mut charged, cost)?;
        }
        if status == "pending" {
            increment(&mut total.pending, 1)?
        }
        if status == "unpriced" {
            increment(&mut total.unpriced, 1)?
        }
        let detail: Value =
            serde_json::from_str(&text).map_err(|e| StoreError::Storage(e.to_string()))?;
        if let Ok(Some(b)) = usage::parse_token_breakdown(&detail) {
            let dst = &mut total.token_breakdown;
            for (value, amount) in [
                (&mut dst.total_tokens, b.total_tokens),
                (&mut dst.input.total_tokens, b.input.total_tokens),
                (&mut dst.input.uncached_tokens, b.input.uncached_tokens),
                (&mut dst.input.cache_read_tokens, b.input.cache_read_tokens),
                (
                    &mut dst.input.cache_write_tokens,
                    b.input.cache_write_tokens,
                ),
                (&mut dst.output.total_tokens, b.output.total_tokens),
                (
                    &mut dst.output.non_reasoning_tokens,
                    b.output.non_reasoning_tokens,
                ),
                (&mut dst.output.reasoning_tokens, b.output.reasoning_tokens),
                (&mut dst.unclassified_tokens, b.unclassified_tokens),
            ] {
                increment(value, amount)?;
            }
            if b.quality == usage::AccountingQuality::Inconsistent {
                dst.quality = b.quality
            } else if b.quality == usage::AccountingQuality::Unclassified
                && dst.quality != usage::AccountingQuality::Inconsistent
            {
                dst.quality = b.quality
            }
        }
        super::statistics::aggregate_detail(&mut total, &detail)?;
        if let Some(object) = detail.as_object() {
            for name in usage::MEDIA_METRICS {
                if let Some(value) = usage::metric_value(object, name) {
                    let old = total
                        .media
                        .entry((*name).into())
                        .or_insert_with(|| "0".into());
                    match usage::add_decimal(old, value) {
                        Ok(sum) => *old = sum,
                        Err(usage::UsageError::Overflow) => return Err(StoreError::Accounting),
                        Err(_) => {
                            total.token_breakdown.quality = usage::AccountingQuality::Inconsistent
                        }
                    }
                }
            }
            for name in usage::TOOL_METRICS {
                if let Some(value) = usage::metric_value(object, name) {
                    if let Some(amount) = value.as_i64().filter(|n| *n >= 0) {
                        increment(total.tool.entry((*name).into()).or_default(), amount)?;
                    } else {
                        total.token_breakdown.quality = usage::AccountingQuality::Inconsistent;
                    }
                }
            }
        }
    }
    total.charged_usd = usage::ticks_decimal(charged);
    total.input_tokens = total.token_breakdown.input.uncached_tokens;
    total.output_tokens = total.token_breakdown.output.non_reasoning_tokens;
    total.reasoning_tokens = total.token_breakdown.output.reasoning_tokens;
    total.cache_read_tokens = total.token_breakdown.input.cache_read_tokens;
    total.cache_write_tokens = total.token_breakdown.input.cache_write_tokens;
    total.unclassified_tokens = total.token_breakdown.unclassified_tokens;
    let mut q =
        conn.prepare("SELECT failed FROM request_outcomes WHERE key_id=? AND day>=? AND day<?")?;
    for row in q.query_map(params![key, from, to], |r| r.get::<_, bool>(0))? {
        increment(&mut total.requests, 1)?;
        if row? {
            increment(&mut total.failures, 1)?
        } else {
            increment(&mut total.successes, 1)?
        }
    }
    total.attempts=conn.query_row("SELECT COUNT(*) FROM attempts WHERE key_id=? AND date(COALESCE(settled_at,started_at),'unixepoch')>=? AND date(COALESCE(settled_at,started_at),'unixepoch')<?",params![key,from,to],|r|r.get(0))?;
    let open:i64=conn.query_row("SELECT COUNT(*) FROM admissions a WHERE key_id=? AND date(admitted_at,'unixepoch')>=? AND date(admitted_at,'unixepoch')<? AND NOT EXISTS(SELECT 1 FROM request_outcomes r WHERE r.request_id=a.request_id)",params![key,from,to],|r|r.get(0))?;
    increment(&mut total.requests, open)?;
    Ok(total)
}

pub(super) fn usage_summary(
    conn: &Connection,
    key: i64,
    from: Option<String>,
    to: Option<String>,
    now: i64,
) -> Result<UsageSummary, StoreError> {
    let resource = row_key(conn, key)?;
    let caps = limits(conn, key)?;
    let (from, to) = bounds(from, to, now)?;
    let mut views = BTreeMap::new();
    for (i, kind) in KINDS.into_iter().enumerate() {
        let (generation, used, start) = counter(conn, key, kind)?;
        let length = duration(kind);
        let expired = length > 0 && start.is_some_and(|s| now.saturating_sub(s) >= length);
        let used = if expired { 0 } else { used };
        views.insert(
            kind.to_string(),
            CounterView {
                limit_usd: usage::ticks_decimal(caps[i]),
                used_usd: usage::ticks_decimal(used),
                remaining_usd: (caps[i] > 0)
                    .then(|| usage::ticks_decimal(caps[i].saturating_sub(used).max(0))),
                generation,
                window_start: if expired { None } else { start },
                reset_at: if expired || length == 0 {
                    None
                } else {
                    start.and_then(|s| s.checked_add(length))
                },
            },
        );
    }
    let quota = views.remove("quota").ok_or_else(accounting_overflow)?;
    let totals = aggregate(conn, key, &from, &to)?;
    let dates = {
        let mut q=conn.prepare("SELECT day FROM request_outcomes WHERE key_id=? AND day>=? AND day<? UNION SELECT date(completed_at,'unixepoch') FROM usage_parts WHERE key_id=? AND date(completed_at,'unixepoch')>=? AND date(completed_at,'unixepoch')<? UNION SELECT date(admitted_at,'unixepoch') FROM admissions WHERE key_id=? AND date(admitted_at,'unixepoch')>=? AND date(admitted_at,'unixepoch')<? ORDER BY 1")?;
        q.query_map(params![key, from, to, key, from, to, key, from, to], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    let mut daily = Vec::with_capacity(dates.len());
    for date in dates {
        let next = chrono::NaiveDate::parse_from_str(&date, "%Y-%m-%d")
            .map_err(|e| StoreError::Storage(e.to_string()))?
            .succ_opt()
            .ok_or_else(accounting_overflow)?
            .to_string();
        daily.push(DailyUsage {
            totals: aggregate(conn, key, &date, &next)?,
            date,
        });
    }
    let unresolved=conn.query_row("SELECT COUNT(*) FROM(SELECT attempt_id FROM usage_parts WHERE key_id=?1 AND billing_status IN ('pending','unpriced') UNION SELECT attempt_id FROM liability_blocks WHERE key_id=?1 UNION SELECT attempt_id FROM attempts WHERE key_id=?1 AND billing_status='started')",[key],|r|r.get(0))?;
    let _ = resource;
    Ok(UsageSummary {
        key_id: key,
        as_of: now,
        quota,
        windows: views,
        totals,
        daily,
        unresolved_attempts: unresolved,
    })
}
