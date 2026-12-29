use super::*;

impl Node {
    pub(crate) fn apply_to_projection(&mut self, event: &Event) -> Result<()> {
        self.store.begin_tx()?;
        let result = self.apply_to_projection_inner(event);
        if result.is_ok() {
            self.store.commit_tx()?;
        } else {
            self.store.rollback_tx()?;
        }
        result
    }

    fn apply_to_projection_inner(&mut self, event: &Event) -> Result<()> {
        match &event.payload {
            EventPayload::TaskCreated(contract) => {
                self.store.upsert_task_contract(contract, event.epoch)?;
                let hits = self.lookup_knowledge_hits(contract)?;
                self.record_knowledge_lookup(
                    contract,
                    event.created_at,
                    usize::min(hits.len(), 5) as u32,
                    false,
                    &hits,
                )?;
            }
            EventPayload::TaskClaimed(claim) => {
                self.store.upsert_lease(
                    &claim.task_id,
                    claim_role_str(claim.role),
                    &claim.claimer_node_id,
                    &claim.execution_id,
                    claim.lease_until,
                )?;
            }
            EventPayload::TaskClaimRenewed(claim) => {
                self.store.upsert_lease(
                    &claim.task_id,
                    claim_role_str(claim.role),
                    &claim.claimer_node_id,
                    &claim.execution_id,
                    claim.lease_until,
                )?;
            }
            EventPayload::TaskClaimReleased(claim) => {
                self.store.release_lease(
                    &claim.task_id,
                    claim_role_str(claim.role),
                    &claim.claimer_node_id,
                    &claim.execution_id,
                )?;
            }
            EventPayload::TaskClaimDecided(_)
            | EventPayload::TaskCompleted(_)
            | EventPayload::TaskCompletionDecided(_)
            | EventPayload::TaskSettled(_) => {}
            EventPayload::CandidateProposed(payload) => {
                let mut candidate = payload.candidate.clone();
                if !candidate.has_resolved_output()
                    && let Some(cached_output) = self
                        .store
                        .cached_candidate_output(&payload.task_id, &candidate.candidate_id)?
                {
                    candidate.output = cached_output;
                }
                self.store
                    .put_candidate(&payload.task_id, &event.author_node_id, &candidate)?;
                for reference in &candidate.evidence_refs {
                    self.store.upsert_evidence_summary(
                        &reference.digest,
                        &reference.mime,
                        reference.size_bytes,
                        &sha256_hex(reference.uri.as_bytes()),
                        event.created_at,
                    )?;
                }
            }
            EventPayload::EvidenceAdded(payload) => {
                for reference in &payload.evidence_refs {
                    self.store.put_evidence_added(
                        &payload.task_id,
                        &payload.candidate_id,
                        reference,
                    )?;
                    self.store.upsert_evidence_summary(
                        &reference.digest,
                        &reference.mime,
                        reference.size_bytes,
                        &sha256_hex(reference.uri.as_bytes()),
                        event.created_at,
                    )?;
                }
            }
            EventPayload::EvidenceAvailable(payload) => {
                self.store.put_evidence_available(
                    &payload.task_id,
                    &payload.candidate_id,
                    &event.author_node_id,
                    &payload.evidence_digest,
                    event.created_at,
                )?;
            }
            EventPayload::VerifierResultSubmitted(payload) => {
                self.store.put_verifier_result(
                    &payload.task_id,
                    &event.author_node_id,
                    &payload.result,
                )?;
                self.record_unknown_reason_observations(
                    Some(&payload.task_id),
                    &payload.result.reason_codes,
                    &event.author_node_id,
                    &event.protocol_version,
                    event.created_at,
                )?;
                self.update_runtime_metrics_for_verifier_result(
                    &payload.task_id,
                    &payload.result,
                    event.created_at,
                )?;
                self.update_reputation_for_verifier_result(&payload.result, event.created_at)?;
            }
            EventPayload::VoteCommit(payload) => {
                self.store.put_vote_commit(
                    &payload.task_id,
                    &event.author_node_id,
                    &payload.candidate_hash,
                    &payload.commit_hash,
                    &payload.verifier_result_hash,
                    &payload.execution_id,
                    event.created_at,
                )?;
            }
            EventPayload::VoteReveal(payload) => {
                self.store.put_vote_reveal(&VoteRevealRow {
                    task_id: payload.task_id.clone(),
                    voter_node_id: event.author_node_id.clone(),
                    candidate_id: payload.candidate_id.clone(),
                    candidate_hash: payload.candidate_hash.clone(),
                    vote: payload.vote.clone(),
                    salt: payload.salt.clone(),
                    verifier_result_hash: payload.verifier_result_hash.clone(),
                    valid: true,
                    created_at: event.created_at,
                })?;
            }
            EventPayload::DecisionCommitted(payload) => {
                self.store
                    .set_task_committed(&payload.task_id, &payload.candidate_id)?;
            }
            EventPayload::DecisionFinalized(payload) => {
                let proof_json = serde_json::to_string(&payload.finality_proof)?;
                self.store.put_finalization(
                    &payload.task_id,
                    payload.epoch,
                    &payload.candidate_id,
                    &proof_json,
                    &event.event_id,
                )?;
                let task_for_mode = self.require_task(&payload.task_id)?;
                if matches!(
                    task_for_mode.contract.task_mode,
                    crate::types::TaskMode::OneShot
                ) {
                    self.store
                        .set_task_finalized(&payload.task_id, &payload.candidate_id)?;
                } else {
                    // Continuous mode: record both committed and finalized so
                    // settlement feedback penalty can locate the winning candidate.
                    self.store
                        .set_task_committed(&payload.task_id, &payload.candidate_id)?;
                    self.store.set_task_finalized_candidate_only(
                        &payload.task_id,
                        &payload.candidate_id,
                    )?;
                }
                let task = self.require_task(&payload.task_id)?;
                let candidate = self
                    .store
                    .get_candidate_by_id(&payload.task_id, &payload.candidate_id)?
                    .ok_or_else(|| {
                        SwarmError::NotFound("candidate missing for finalization".into())
                    })?;
                let output_digest = if candidate.has_resolved_output() {
                    sha256_hex(&serde_json::to_vec(&candidate.output)?)
                } else {
                    candidate
                        .output_ref
                        .digest
                        .strip_prefix("sha256:")
                        .unwrap_or(&candidate.output_ref.digest)
                        .to_owned()
                };
                let policy_snapshot_digest = sha256_hex(&serde_json::to_vec(
                    &task.contract.acceptance.verifier_policy,
                )?);
                let reason_codes: Vec<u16> = vec![REASON_SCHEMA_OK];
                let approvals = self.store.count_valid_votes_for_candidate_hash(
                    &payload.task_id,
                    &payload.winning_candidate_hash,
                    VoteChoice::Approve,
                )?;
                let rejects = self.store.count_valid_votes_for_candidate_hash(
                    &payload.task_id,
                    &payload.winning_candidate_hash,
                    VoteChoice::Reject,
                )?;
                let reveal_voter_count =
                    self.store.list_vote_reveal_voters(&payload.task_id)?.len();
                let quorum_result = serde_json::json!({
                    "approvals": approvals,
                    "rejects": rejects,
                    "quorum_threshold": task.contract.acceptance.quorum_threshold,
                    "reveal_voter_count": reveal_voter_count
                });
                let reason_details = serde_json::json!({
                    "status": "FINALIZED",
                    "candidate_id": payload.candidate_id
                });
                self.store.put_decision_memory(
                    &payload.task_id,
                    payload.epoch,
                    &event.event_id,
                    event.created_at,
                    &payload.winning_candidate_hash,
                    &output_digest,
                    &candidate.output,
                    &quorum_result,
                    &reason_codes,
                    &reason_details,
                    &policy_snapshot_digest,
                    &task.contract.task_type,
                    &sha256_hex(&serde_json::to_vec(&task.contract.inputs)?),
                    &sha256_hex(&serde_json::to_vec(&task.contract.output_schema)?),
                    &task.contract.acceptance.verifier_policy.policy_id,
                    &sha256_hex(&serde_json::to_vec(
                        &task.contract.acceptance.verifier_policy.policy_params,
                    )?),
                )?;
                let window_end = event
                    .created_at
                    .saturating_add(task.contract.acceptance.settlement.window_ms);
                self.store.put_task_settlement(
                    &payload.task_id,
                    payload.epoch,
                    event.created_at,
                    window_end,
                )?;
            }
            EventPayload::TaskError(payload) => {
                let task = self.require_task(&payload.task_id)?;
                let policy_snapshot_digest = sha256_hex(&serde_json::to_vec(
                    &task.contract.acceptance.verifier_policy,
                )?);
                let reason_details = serde_json::json!({
                    "message": payload.message,
                    "custom_reason_namespace": payload.custom_reason_namespace.as_deref(),
                    "custom_reason_code": payload.custom_reason_code.as_deref(),
                    "custom_reason_message": payload.custom_reason_message.as_deref()
                });
                self.store.put_decision_memory(
                    &payload.task_id,
                    event.epoch,
                    &event.event_id,
                    event.created_at,
                    "",
                    "",
                    &serde_json::json!({"task_error": payload.message}),
                    &serde_json::json!({}),
                    &payload.reason_codes,
                    &reason_details,
                    &policy_snapshot_digest,
                    &task.contract.task_type,
                    &sha256_hex(&serde_json::to_vec(&task.contract.inputs)?),
                    &sha256_hex(&serde_json::to_vec(&task.contract.output_schema)?),
                    &task.contract.acceptance.verifier_policy.policy_id,
                    &sha256_hex(&serde_json::to_vec(
                        &task.contract.acceptance.verifier_policy.policy_params,
                    )?),
                )?;
                self.record_unknown_reason_observations(
                    Some(&payload.task_id),
                    &payload.reason_codes,
                    &event.author_node_id,
                    &event.protocol_version,
                    event.created_at,
                )?;
            }
            EventPayload::TaskRetryScheduled(payload) => {
                self.store
                    .set_task_retry_attempt(&payload.task_id, payload.attempt)?;
                self.store.clear_votes_for_task(&payload.task_id)?;
            }
            EventPayload::TaskExpired(payload) => {
                self.store
                    .set_task_terminal_state(&payload.task_id, TaskTerminalState::Expired)?;
                if let Ok(task) = self.require_task(&payload.task_id) {
                    let policy_snapshot_digest = sha256_hex(&serde_json::to_vec(
                        &task.contract.acceptance.verifier_policy,
                    )?);
                    self.store.put_decision_memory(
                        &payload.task_id,
                        event.epoch,
                        &event.event_id,
                        event.created_at,
                        "",
                        "",
                        &serde_json::json!({"expired": true}),
                        &serde_json::json!({}),
                        &[REASON_TASK_EXPIRED],
                        &serde_json::json!({"reason":"expiry_ms reached"}),
                        &policy_snapshot_digest,
                        &task.contract.task_type,
                        &sha256_hex(&serde_json::to_vec(&task.contract.inputs)?),
                        &sha256_hex(&serde_json::to_vec(&task.contract.output_schema)?),
                        &task.contract.acceptance.verifier_policy.policy_id,
                        &sha256_hex(&serde_json::to_vec(
                            &task.contract.acceptance.verifier_policy.policy_params,
                        )?),
                    )?;
                }
            }
            EventPayload::EpochEnded(payload) => {
                let task = self.require_task(&payload.task_id)?;
                if matches!(task.contract.task_mode, crate::types::TaskMode::Continuous) {
                    self.store
                        .advance_task_epoch(&payload.task_id, payload.epoch.saturating_add(1))?;
                }
            }
            EventPayload::TaskStopped(payload) => {
                self.store
                    .set_task_terminal_state(&payload.task_id, TaskTerminalState::Stopped)?;
            }
            EventPayload::TaskSuspended(payload) => {
                self.store
                    .set_task_terminal_state(&payload.task_id, TaskTerminalState::Suspended)?;
            }
            EventPayload::TaskKilled(payload) => {
                self.store
                    .set_task_terminal_state(&payload.task_id, TaskTerminalState::Killed)?;
            }
            EventPayload::CheckpointCreated(payload) => {
                self.store.put_checkpoint(
                    &payload.checkpoint_id,
                    payload.up_to_seq,
                    &event.event_id,
                )?;
            }
            EventPayload::FeedSubscriptionUpdated(payload) => {
                let scope_hint = crate::types::normalized_scope_hint(&payload.scope_hint);
                // Addressed backfill starts at the last join, not a mode change
                // or renewal while the subscription was continuously active.
                let mut updated_at = event.created_at;
                if payload.active
                    && payload
                        .gossip_kinds
                        .iter()
                        .any(|kind| kind == "addressed_messages")
                    && let Some(previous) = self.store.get_feed_subscription(
                        &payload.network_id,
                        &payload.subscriber_node_id,
                        &payload.feed_key,
                        &scope_hint,
                    )?
                    && previous.active
                {
                    updated_at = previous.updated_at;
                }
                self.store
                    .upsert_feed_subscription_with_provider_capabilities(
                        crate::storage::FeedSubscriptionUpsert {
                            network_id: &payload.network_id,
                            subscriber_node_id: &payload.subscriber_node_id,
                            feed_key: &payload.feed_key,
                            scope_hint: &scope_hint,
                            gossip_kinds: &payload.gossip_kinds,
                            provider_capabilities: payload.provider_capabilities.as_ref(),
                            active: payload.active,
                            updated_at,
                        },
                    )?;
            }
            EventPayload::TaskAnnounced(payload) => {
                let scope_hint = crate::types::normalized_scope_hint(&payload.scope_hint);
                self.store.put_task_announcement(
                    &payload.task_id,
                    &payload.announcement_id,
                    &payload.feed_key,
                    &scope_hint,
                    &payload.summary,
                    payload.detail_ref.as_ref(),
                    &event.author_node_id,
                    event.created_at,
                )?;
            }
            EventPayload::ExecutionIntentDeclared(payload) => {
                let scope_hint = crate::types::normalized_scope_hint(&payload.scope_hint);
                self.store.upsert_execution_set_member(
                    &payload.task_id,
                    &payload.execution_set_id,
                    &payload.participant_node_id,
                    &payload.role_hint,
                    &scope_hint,
                    &payload.intent,
                    None,
                    event.created_at,
                )?;
            }
            EventPayload::ExecutionSetConfirmed(payload) => {
                let scope_hint = crate::types::normalized_scope_hint(&payload.scope_hint);
                for member in &payload.members {
                    self.store.upsert_execution_set_member(
                        &payload.task_id,
                        &payload.execution_set_id,
                        &member.participant_node_id,
                        &member.role_hint,
                        &scope_hint,
                        "confirmed",
                        Some(&payload.confirmed_by_node_id),
                        event.created_at,
                    )?;
                }
            }
            EventPayload::TopicMessagePosted(payload) => {
                let scope_hint = crate::types::normalized_scope_hint(&payload.scope_hint);
                self.store.put_topic_message(
                    &event.event_id,
                    &payload.network_id,
                    &payload.feed_key,
                    &scope_hint,
                    &event.author_node_id,
                    payload.agent_envelope.as_ref(),
                    &payload.content_ref,
                    payload.local_content_cache.as_ref(),
                    payload.reply_to_message_id.as_deref(),
                    event.created_at,
                )?;
            }
            EventPayload::AgentPaymentPosted(_) | EventPayload::EventAnnouncement(_) => {}
            EventPayload::MembershipUpdated(payload) => {
                self.store
                    .put_membership(&serde_json::to_string(&payload.new_membership)?)?;
            }
            EventPayload::PolicyTuned(payload) => {
                if let Some(version) = self
                    .policy_registry
                    .get(&payload.policy_id)
                    .map(|policy| policy.version().to_owned())
                {
                    self.policy_registry.allow_compatible_hash(
                        &payload.policy_id,
                        &version,
                        &payload.to_policy_hash,
                    );
                }
            }
            EventPayload::NetworkParamsUpdated(payload) => {
                self.store.put_signed_network_protocol_params(
                    &payload.signed_params.network_id,
                    &payload.signed_params,
                )?;
                let (_, head_hash) = self
                    .store
                    .network_control_head(&payload.signed_params.network_id)?;
                if head_hash.as_deref() != Some(payload.control_record.control_hash.as_str()) {
                    self.store
                        .append_network_control_record(&payload.control_record)?;
                }
            }
            EventPayload::AdvisoryCreated(payload) => {
                self.store.put_advisory_created(
                    &payload.advisory_id,
                    &payload.policy_id,
                    &payload.suggested_policy_hash,
                    event.created_at,
                )?;
            }
            EventPayload::AdvisoryApproved(payload) => {
                self.store.mark_advisory_approved(
                    &payload.advisory_id,
                    &payload.admin_node_id,
                    event.created_at,
                )?;
            }
            EventPayload::AdvisoryApplied(payload) => {
                self.store.mark_advisory_applied(
                    &payload.advisory_id,
                    &payload.applied_policy_hash,
                    event.created_at,
                )?;
            }
            EventPayload::TaskFeedbackReported(payload) => {
                self.store.mark_task_bad_feedback(
                    &payload.task_id,
                    payload.epoch,
                    payload.timestamp,
                )?;
                self.apply_bad_feedback_penalty(
                    &payload.task_id,
                    payload.epoch,
                    payload.timestamp,
                )?;
            }
            EventPayload::ReuseRejectRecorded(payload) => {
                self.store
                    .mark_decision_deprecated_by_hash(&payload.decision_ref.final_commit_hash)?;
                self.store.add_reuse_blacklist(
                    &payload.task_id,
                    event.epoch,
                    &payload.candidate_hash,
                )?;
            }
            EventPayload::EventRevoked(payload) => {
                self.store.put_event_revocation(
                    &payload.target_event_id,
                    &payload.reason,
                    &event.author_node_id,
                    event.created_at,
                )?;
            }
            EventPayload::SummaryRevoked(payload) => {
                self.store.put_summary_revocation(
                    &payload.target_summary_id,
                    &payload.summary_kind,
                    &payload.reason,
                    &event.author_node_id,
                    event.created_at,
                )?;
                self.store
                    .revoke_imported_decision_memory_by_summary(&payload.target_summary_id)?;
                self.store
                    .revoke_imported_reputation_by_summary(&payload.target_summary_id)?;
                self.store
                    .revoke_imported_task_outcomes_by_summary(&payload.target_summary_id)?;
            }
            EventPayload::NodePenalized(payload) => {
                self.store.put_node_penalty_with_network_ban(
                    &payload.penalized_node_id,
                    &payload.reason,
                    payload.block_summaries,
                    payload.network_ban,
                    payload.network_ban_until,
                    &event.author_node_id,
                    event.created_at,
                )?;
                for event_id in &payload.revoked_event_ids {
                    self.store.put_event_revocation(
                        event_id,
                        &payload.reason,
                        &event.author_node_id,
                        event.created_at,
                    )?;
                }
                for summary_id in &payload.revoked_summary_ids {
                    self.store.put_summary_revocation(
                        summary_id,
                        "penalty_cascade_v1",
                        &payload.reason,
                        &event.author_node_id,
                        event.created_at,
                    )?;
                    self.store
                        .revoke_imported_decision_memory_by_summary(summary_id)?;
                    self.store
                        .revoke_imported_reputation_by_summary(summary_id)?;
                    self.store
                        .revoke_imported_task_outcomes_by_summary(summary_id)?;
                }
                if payload.block_summaries {
                    self.store
                        .revoke_imported_decision_memory_by_source(&payload.penalized_node_id)?;
                    self.store
                        .revoke_imported_reputation_by_source(&payload.penalized_node_id)?;
                    self.store
                        .revoke_imported_task_outcomes_by_source(&payload.penalized_node_id)?;
                }
            }
        }
        if let Some(task_id) = event.task_id.as_deref() {
            if let Some((stage, cost)) = stage_cost_for_payload(&event.payload) {
                self.store
                    .mark_stage_cost(task_id, event.epoch, stage, cost)?;
            }
            self.refresh_task_cost_report(task_id, event.epoch)?;
        }
        self.apply_due_implicit_settlements(event.created_at)?;
        Ok(())
    }

    pub(crate) fn load_membership(&self) -> Result<Membership> {
        if let Some(raw) = self.store.load_membership()? {
            let parsed = serde_json::from_str::<Membership>(&raw)?;
            Ok(parsed)
        } else {
            Ok(self.genesis_membership.clone())
        }
    }
}
