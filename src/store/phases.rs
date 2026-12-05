use super::*;
use crate::core::UsageRecord;
use std::collections::HashMap;

pub(super) struct Descriptor {
    pub execution_id: Uuid,
    pub model: String,
    pub service_tier: String,
    pub operation: String,
    pub started_at: i64,
    pub pricing_revision: Option<(i64, i64)>,
}

pub(super) fn descriptors(conn: &Connection, attempt: Uuid) -> Result<Vec<Descriptor>, StoreError> {
    let mut q = conn.prepare("SELECT execution_id,model,service_tier,operation,started_at,pricing_id,pricing_revision FROM execution_phases WHERE parent_attempt_id=? ORDER BY rowid")?;
    let rows = q.query_map([attempt.to_string()], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, String>(3)?,
            r.get::<_, i64>(4)?,
            r.get::<_, Option<i64>>(5)?,
            r.get::<_, Option<i64>>(6)?,
        ))
    })?;
    rows.map(|row| {
        let (id, model, service_tier, operation, started_at, price, revision) = row?;
        Ok(Descriptor {
            execution_id: Uuid::parse_str(&id).map_err(|e| StoreError::Storage(e.to_string()))?,
            model,
            service_tier,
            operation,
            started_at,
            pricing_revision: price.zip(revision),
        })
    })
    .collect()
}

pub(super) fn begin_phase(conn: &mut Connection, phase: PhaseStart) -> Result<(), StoreError> {
    let tx = conn.transaction()?;
    let attempt = phase.parent_attempt_id.to_string();
    let (key, credential, provider, model, tier, operation, price, revision, state): (
        i64, String, String, String, String, String, Option<i64>, Option<i64>, String,
    ) = tx.query_row("SELECT key_id,credential_id,provider_id,model,service_tier,operation,pricing_id,pricing_revision,billing_status FROM attempts WHERE attempt_id=?", [&attempt], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?,r.get(8)?))).optional()?.ok_or(StoreError::NotFound)?;
    if state != "started" {
        return Err(StoreError::Conflict("attempt_already_completed".into()));
    }
    let (book, scope_revision): (String, i64) = tx.query_row(
        "SELECT book,scope_revision FROM attempt_price_books WHERE attempt_id=?",
        [&attempt],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let current = read_scope_info(&tx, key)?;
    if i64::try_from(current.scope.revision).map_err(|_| StoreError::Accounting)? != scope_revision
        || (current.scope.provider_group_id.is_some()
            && !current.providers.iter().any(|p| p == &provider))
        || (current.scope.credential_group_id.is_some()
            && !current.credentials.iter().any(|c| c == &credential))
    {
        return Err(StoreError::PolicyChanged);
    }
    let (status, revoked, expires, source, present): (String, bool, Option<i64>, String, bool) = tx
        .query_row(
            "SELECT status,revoked,expires_at,source,config_present FROM client_keys WHERE id=?",
            [key],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )?;
    if status != "active" || revoked || (source == "config" && !present) {
        return Err(StoreError::Disabled);
    }
    if expires.is_some_and(|at| at <= phase.now) {
        return Err(StoreError::Expired);
    }
    let valid: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM credential_inventory c JOIN provider_inventory p ON p.provider_id=c.provider_id WHERE c.credential_id=? AND c.provider_id=? AND c.active=1 AND p.active=1)", params![credential,provider], |r| r.get(0))?;
    if !valid {
        return Err(StoreError::PolicyChanged);
    }
    let first: bool = tx.query_row(
        "SELECT NOT EXISTS(SELECT 1 FROM execution_phases WHERE parent_attempt_id=?)",
        [&attempt],
        |r| r.get(0),
    )?;
    if first
        && (&*phase.model != model
            || &*phase.service_tier != tier
            || &*phase.operation != operation)
    {
        return Err(StoreError::Conflict("first_phase_identity_mismatch".into()));
    }
    let book: PriceBook =
        serde_json::from_str(&book).map_err(|e| StoreError::Storage(e.to_string()))?;
    let captured = book
        .find(
            &provider,
            &phase.model,
            &phase.service_tier,
            &phase.operation,
        )
        .map(|p| (p.id, p.revision));
    if first && captured != price.zip(revision) {
        return Err(StoreError::Conflict("pricing_revision_mismatch".into()));
    }
    if ledger::has_finite_limits(&tx, key)? && captured.is_none() {
        return Err(StoreError::PricingUnavailable);
    }
    let duplicate: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM execution_phases WHERE execution_id=?1) OR EXISTS(SELECT 1 FROM usage_parts WHERE execution_id=?1) OR EXISTS(SELECT 1 FROM attempts WHERE attempt_id=?1 AND attempt_id<>?2)", params![phase.execution_id.to_string(),attempt], |r| r.get(0))?;
    if duplicate {
        return Err(StoreError::Conflict("execution_id_reused".into()));
    }
    tx.execute("INSERT INTO execution_phases(execution_id,parent_attempt_id,model,service_tier,operation,started_at,pricing_id,pricing_revision) VALUES (?,?,?,?,?,?,?,?)", params![phase.execution_id.to_string(),attempt,&*phase.model,&*phase.service_tier,&*phase.operation,phase.now,captured.map(|p|p.0),captured.map(|p|p.1)])?;
    tx.commit()?;
    Ok(())
}

pub(super) struct PreparedPhases {
    pub completions: Vec<PhaseCompletion>,
    pub unknown: HashSet<Uuid>,
    pub covered: HashSet<Uuid>,
}

pub(super) fn conservative_legacy(
    tx: &Transaction<'_>,
    settlement: &mut Settlement,
) -> Result<Option<Vec<PhaseCompletion>>, StoreError> {
    let registered = descriptors(tx, settlement.attempt_id)?;
    let Some(first) = registered.first() else {
        return Ok(None);
    };
    let (request, key, provider, credential, model, tier, operation): (String, i64, String, String, String, String, String) = tx.query_row(
        "SELECT request_id,key_id,provider_id,credential_id,model,service_tier,operation FROM attempts WHERE attempt_id=?",
        [settlement.attempt_id.to_string()],
        |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?)),
    )?;
    if key != settlement.key_id || settlement.records.iter().filter(|r| !r.additional).count() > 1 {
        return Err(StoreError::Conflict("execution_identity_mismatch".into()));
    }
    for record in &settlement.records {
        if record.request_id.to_string() != request
            || record.key_id != key
            || record.parent_attempt_id != settlement.attempt_id
            || &*record.provider != provider
            || &*record.credential_id != credential
        {
            return Err(StoreError::Conflict("execution_identity_mismatch".into()));
        }
        if !record.additional
            && (&*record.model != model
                || &*record.service_tier != tier
                || &*record.operation != operation)
        {
            return Err(StoreError::Conflict(
                "primary_billing_identity_changed".into(),
            ));
        }
    }
    // A canceled begin future can leave only the durable descriptors, not phase handles.
    let ids: HashSet<_> = registered.iter().map(|p| p.execution_id).collect();
    settlement
        .records
        .retain(|r| r.additional && !ids.contains(&r.execution_id));
    Ok(Some(
        registered
            .iter()
            .map(|p| PhaseCompletion {
                execution_id: p.execution_id,
                accepted: true,
                terminal: false,
                failed: true,
                primary: p.execution_id == first.execution_id,
                additional_execution_ids: vec![],
            })
            .collect(),
    ))
}

pub(super) fn prepare(
    tx: &Transaction<'_>,
    settlement: &mut Settlement,
    mut completions: Vec<PhaseCompletion>,
) -> Result<PreparedPhases, StoreError> {
    let phases = descriptors(tx, settlement.attempt_id)?;
    if phases.is_empty() {
        return Err(StoreError::Conflict("phases_not_started".into()));
    }
    let (key, request, credential, provider, requested, parent_price, parent_revision, book): (
        i64, String, String, String, String, Option<i64>, Option<i64>, String,
    ) = tx.query_row("SELECT a.key_id,a.request_id,a.credential_id,a.provider_id,a.requested_model,a.pricing_id,a.pricing_revision,b.book FROM attempts a JOIN attempt_price_books b ON b.attempt_id=a.attempt_id WHERE a.attempt_id=?", [settlement.attempt_id.to_string()], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?)))?;
    if key != settlement.key_id {
        return Err(StoreError::Conflict("attempt_key_mismatch".into()));
    }
    let request = Uuid::parse_str(&request).map_err(|e| StoreError::Storage(e.to_string()))?;
    let book: PriceBook =
        serde_json::from_str(&book).map_err(|e| StoreError::Storage(e.to_string()))?;
    let by_id: HashMap<_, _> = phases.iter().map(|p| (p.execution_id, p)).collect();
    let mut outcomes = HashMap::with_capacity(completions.len());
    let mut children = HashMap::new();
    if completions.iter().filter(|c| c.primary).count() != 1 {
        return Err(StoreError::Conflict("phase_primary_required".into()));
    }
    completions.sort_by_key(|c| c.execution_id);
    for (i, completion) in completions.iter_mut().enumerate() {
        if !by_id.contains_key(&completion.execution_id)
            || outcomes.insert(completion.execution_id, i).is_some()
        {
            return Err(StoreError::Conflict("phase_completion_mismatch".into()));
        }
        completion.additional_execution_ids.sort_unstable();
        for child in &completion.additional_execution_ids {
            if by_id.contains_key(child)
                || children.insert(*child, completion.execution_id).is_some()
            {
                return Err(StoreError::Conflict("phase_child_mismatch".into()));
            }
        }
    }
    let mut observed = HashSet::with_capacity(settlement.records.len());
    let parent_reported = parent_price
        .zip(parent_revision)
        .map(|(id, rev)| price_revision(tx, id, rev))
        .transpose()?
        .flatten()
        .is_some_and(|spec| matches!(spec.mode, PricingMode::Reported));
    let mut covered = HashSet::new();
    for record in &mut settlement.records {
        if !observed.insert(record.execution_id) {
            return Err(StoreError::Conflict("execution_id_reused".into()));
        }
        if record.key_id != key
            || record.request_id != request
            || record.parent_attempt_id != settlement.attempt_id
            || &*record.provider != provider
            || &*record.credential_id != credential
            || &*record.requested_model != requested
        {
            return Err(StoreError::Conflict("execution_identity_mismatch".into()));
        }
        let captured = if let Some(phase) = by_id.get(&record.execution_id) {
            let completion = outcomes
                .get(&record.execution_id)
                .map(|i| &completions[*i])
                .ok_or_else(|| StoreError::Conflict("phase_detail_without_completion".into()))?;
            if !completion.terminal
                || record.additional == completion.primary
                || &*record.model != phase.model
                || &*record.service_tier != phase.service_tier
                || &*record.operation != phase.operation
            {
                return Err(StoreError::Conflict("phase_execution_mismatch".into()));
            }
            record.failed = completion.failed;
            phase.pricing_revision
        } else {
            let registered: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM execution_phases WHERE execution_id=?1) OR EXISTS(SELECT 1 FROM attempts WHERE attempt_id=?1) OR EXISTS(SELECT 1 FROM usage_parts WHERE execution_id=?1 AND attempt_id<>?2)", params![record.execution_id.to_string(),settlement.attempt_id.to_string()], |r| r.get(0))?;
            if !record.additional || registered {
                return Err(StoreError::Conflict(
                    "phase_execution_not_registered".into(),
                ));
            }
            let reported = if let Some(phase) = children.get(&record.execution_id) {
                by_id[phase]
                    .pricing_revision
                    .map(|(id, rev)| price_revision(tx, id, rev))
                    .transpose()?
                    .flatten()
                    .is_some_and(|spec| matches!(spec.mode, PricingMode::Reported))
            } else {
                parent_reported
            };
            if reported {
                covered.insert(record.execution_id);
            }
            book.find(
                &record.provider,
                &record.model,
                &record.service_tier,
                &record.operation,
            )
            .map(|p| (p.id, p.revision))
        };
        if record.pricing_revision.is_some() && record.pricing_revision != captured {
            return Err(StoreError::Conflict("pricing_revision_mismatch".into()));
        }
        record.pricing_revision = captured;
    }
    if children.keys().any(|id| !observed.contains(id)) {
        return Err(StoreError::Conflict("phase_child_without_record".into()));
    }
    let mut unknown = HashSet::new();
    for phase in &phases {
        if observed.contains(&phase.execution_id) {
            continue;
        }
        let completion = outcomes.get(&phase.execution_id).map(|i| &completions[*i]);
        // Only an explicit nonacceptance without observed usage proves no liability.
        if completion.is_some_and(|c| !c.accepted) {
            continue;
        }
        unknown.insert(phase.execution_id);
        settlement.records.push(UsageRecord {
            execution_id: phase.execution_id,
            parent_attempt_id: settlement.attempt_id,
            request_id: request,
            key_id: key,
            provider: provider.clone().into(),
            credential_id: credential.clone().into(),
            model: phase.model.clone().into(),
            requested_model: requested.clone().into(),
            service_tier: phase.service_tier.clone().into(),
            operation: phase.operation.clone().into(),
            pricing_revision: phase.pricing_revision,
            additional: !completion.is_some_and(|c| c.primary),
            failed: completion.is_none_or(|c| c.failed),
            completed_at: settlement.completed_at,
            detail: serde_json::json!({}),
        });
    }
    for completion in &completions {
        tx.execute("UPDATE execution_phases SET accepted=?,terminal=?,failed=?,selected_primary=? WHERE execution_id=?", params![completion.accepted,completion.terminal,completion.failed,completion.primary,completion.execution_id.to_string()])?;
        for child in &completion.additional_execution_ids {
            tx.execute("INSERT INTO execution_phase_children(execution_id,phase_execution_id) VALUES (?,?) ON CONFLICT(execution_id) DO NOTHING", params![child.to_string(),completion.execution_id.to_string()])?;
        }
    }
    Ok(PreparedPhases {
        completions,
        unknown,
        covered,
    })
}
