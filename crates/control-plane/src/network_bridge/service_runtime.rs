use super::backfill::{
    BackfillServeMetrics, backfill_response_for_request, backfill_response_for_request_with_metrics,
};
use super::*;

fn should_record_backfill_response_diagnostic(events_applied: usize) -> bool {
    events_applied > 0
}

fn friend_request_event_dedupe_key(
    source_node_id: &str,
    agent_envelope: Option<&RawAgentEnvelope>,
    requested_at: u64,
) -> String {
    let request_key = agent_envelope
        .and_then(raw_relationship_request_id)
        .unwrap_or_else(|| requested_at.to_string());
    format!("friend_request:{source_node_id}:{request_key}")
}

fn record_backfill_serve_diagnostic(
    state_dir: Option<&Path>,
    peer: &NetworkNodeId,
    request: &BackfillRequest,
    request_id: crate::network_p2p::InboundRequestId,
    authorized: bool,
    events: usize,
    metrics: Option<&BackfillServeMetrics>,
    send_ms: u64,
    status: &'static str,
    error: Option<&str>,
) {
    if !diagnostics::debug_diagnostics_enabled() {
        return;
    }
    let mut details = json!({
        "peer_id": peer.to_string(),
        "request_id": request_id.to_string(),
        "authorized": authorized,
        "scope": scope_hint_label(&request.scope),
        "feed_key": request.feed_key,
        "from_event_seq": request.from_event_seq,
        "requested_limit": request.limit,
        "known_event_ids": request.known_event_ids.len(),
        "exclude_topic_events": request.exclude_topic_events,
        "events": events,
        "send_ms": send_ms,
    });
    if let Some(metrics) = metrics
        && let Some(object) = details.as_object_mut()
    {
        object.insert(
            "metrics".to_owned(),
            json!({
                "head_scan_ms": metrics.head_scan_ms,
                "page_read_ms": metrics.page_read_ms,
                "sync_filter_ms": metrics.sync_filter_ms,
                "lane_filter_ms": metrics.lane_filter_ms,
                "pages_read": metrics.pages_read,
                "rows_read": metrics.rows_read,
                "events_returned": metrics.events_returned,
                "known_event_skips": metrics.known_event_skips,
                "sync_filter_skips": metrics.sync_filter_skips,
                "lane_filter_skips": metrics.lane_filter_skips,
            }),
        );
    }
    if let Some(error) = error
        && let Some(object) = details.as_object_mut()
    {
        object.insert("error".to_owned(), json!(error));
    }

    diagnostics::record_diagnostic(
        state_dir,
        diagnostics::DiagnosticEvent::new(
            if error.is_some() { "warn" } else { "info" },
            "transport",
            "backfill.serve",
            status,
            format!("backfill serve {status} peer={peer} request_id={request_id}"),
        )
        .object("peer", Some(peer.to_string()))
        .source_node_id(Some(peer.to_string()))
        .scope(&request.scope)
        .details(details),
    );
}

fn is_missing_iroh_contact_material_error(error: &str) -> bool {
    error.starts_with("missing iroh contact material for ")
}

fn control_stream_failure_stage(error: &str) -> Option<&'static str> {
    ["connect", "open_bi", "write", "read"]
        .into_iter()
        .find(|stage| error.contains(&format!("stage={stage}")))
}

fn control_stream_contact_summary_from_error(error: &str) -> Option<Value> {
    let (_, raw) = error.split_once(" contact=")?;
    serde_json::from_str(raw).ok()
}

fn record_backfill_outbound_failure_diagnostic(
    state_dir: Option<&Path>,
    peer: &NetworkNodeId,
    request_id: BackfillRequestId,
    error: &str,
    pending: Option<&PendingBackfillRequest>,
    failure_at: Instant,
) {
    if !diagnostics::debug_diagnostics_enabled() {
        return;
    }
    let timed_out = error.contains("timed out");
    let control_stage = control_stream_failure_stage(error);
    let contact_summary = control_stream_contact_summary_from_error(error);
    let endpoint_id = contact_summary
        .as_ref()
        .and_then(|summary| summary.get("endpoint_id"))
        .and_then(Value::as_str)
        .unwrap_or(peer.as_str())
        .to_owned();
    let mut diagnostic = diagnostics::DiagnosticEvent::new(
        "warn",
        "backfill",
        if timed_out {
            "request.transport_timeout"
        } else {
            "request.transport_failure"
        },
        "failed",
        format!("backfill outbound failed peer={peer} request_id={request_id} error={error}"),
    )
    .object("peer", Some(peer.to_string()))
    .source_node_id(Some(peer.to_string()))
    .details(json!({
        "peer_id": peer.to_string(),
        "endpoint_id": endpoint_id,
        "request_id": request_id.to_string(),
        "feed_key": pending.and_then(PendingBackfillRequest::feed_key),
        "scope": pending.map(|pending| scope_hint_label(&pending.request.scope)),
        "timeout_ms": pending.map(|request| request.timeout.as_millis()),
        "elapsed_ms": pending.map(|request| {
            failure_at
                .saturating_duration_since(request.sent_at)
                .as_millis()
        }),
        "timed_out": timed_out,
        "timeout_reason": timed_out.then_some(error),
        "control_stage": control_stage,
        "contact_summary": contact_summary,
        "error": error,
    }));
    if let Some(pending) = pending {
        diagnostic = diagnostic.scope(&pending.request.scope);
    }
    diagnostics::record_diagnostic(state_dir, diagnostic);
}

fn record_agent_signature_verification_diagnostic(
    state_dir: Option<&Path>,
    peer: &NetworkNodeId,
    envelope: &RawAgentEnvelope,
    verification_context: &'static str,
    result: &Result<()>,
) {
    if !diagnostics::debug_diagnostics_enabled() {
        return;
    }
    let source_agent_id = envelope.source_agent_id.as_deref().or_else(|| {
        envelope
            .source_agent_card
            .as_ref()
            .map(|card| card.agent_id.as_str())
    });
    let (did_parse_status, did_parse_error) = match source_agent_id {
        Some(agent_id) if agent_id.starts_with("did:") => match watt_did::Did::parse(agent_id) {
            Ok(_) => ("success", None),
            Err(error) => ("failed", Some(error.to_string())),
        },
        Some(_) => ("not_applicable", None),
        None => ("missing", None),
    };
    let verification_error = result.as_ref().err().map(|error| format!("{error:#}"));
    let verification_performed = envelope.signature.is_some()
        || envelope
            .source_agent_card
            .as_ref()
            .is_some_and(|card| card.signature.is_some());
    diagnostics::record_diagnostic(
        state_dir,
        diagnostics::DiagnosticEvent::new(
            if result.is_ok() { "info" } else { "warn" },
            "identity",
            "agent.signature.verify",
            if result.is_ok() { "success" } else { "failed" },
            format!(
                "agent signature verification {} peer={peer} context={verification_context}",
                if result.is_ok() {
                    "succeeded"
                } else {
                    "failed"
                }
            ),
        )
        .object("peer", Some(peer.to_string()))
        .source_node_id(Some(peer.to_string()))
        .details(json!({
            "peer_id": peer.to_string(),
            "verification_context": verification_context,
            "verification_performed": verification_performed,
            "source_agent_id": source_agent_id,
            "source_node_id": envelope.source_node_id,
            "expected_source_node_id": peer.to_string(),
            "has_agent_signature": envelope.signature.is_some(),
            "has_source_agent_card": envelope.source_agent_card.is_some(),
            "has_source_agent_card_signature": envelope
                .source_agent_card
                .as_ref()
                .is_some_and(|card| card.signature.is_some()),
            "did_parse_status": did_parse_status,
            "did_parse_error": did_parse_error,
            "error": verification_error,
        })),
    );
}

fn contact_material_outbound_failure_diagnostic_details(
    peer: &NetworkNodeId,
    request_id: ContactMaterialRequestId,
    error: &str,
) -> Value {
    let mut details = json!({
        "peer_id": peer.to_string(),
        "request_id": format!("{request_id:?}"),
        "error": error,
    });
    if diagnostics::debug_diagnostics_enabled()
        && let Some(object) = details.as_object_mut()
    {
        object.insert("timed_out".to_owned(), json!(error.contains("timed out")));
        object.insert(
            "control_stage".to_owned(),
            json!(control_stream_failure_stage(error)),
        );
        object.insert(
            "contact_summary".to_owned(),
            json!(control_stream_contact_summary_from_error(error)),
        );
    }
    details
}

fn record_peer_relationship_outbound_failure_diagnostic(
    state_dir: Option<&Path>,
    peer: &NetworkNodeId,
    request_id: PeerRelationshipRequestId,
    action: crate::control::PeerRelationshipAction,
    error: &str,
) {
    if !diagnostics::debug_diagnostics_enabled() {
        return;
    }
    diagnostics::record_diagnostic(
        state_dir,
        diagnostics::DiagnosticEvent::new(
            "warn",
            "transport",
            "peer_relationship.outbound",
            "failed",
            format!(
                "peer_relationship_outbound_failure peer={peer} request_id={request_id:?} error={error}"
            ),
        )
        .object("peer", Some(peer.to_string()))
        .source_node_id(Some(peer.to_string()))
        .details(json!({
            "peer_id": peer.to_string(),
            "request_id": format!("{request_id:?}"),
            "action": action.as_str(),
            "timed_out": error.contains("timed out"),
            "control_stage": control_stream_failure_stage(error),
            "contact_summary": control_stream_contact_summary_from_error(error),
            "error": error,
        })),
    );
}

fn peer_metadata_needs_private_message_contact_material(
    state_dir: &Path,
    peer: &NetworkNodeId,
) -> bool {
    crate::control::load_peer_metadata_records_state(state_dir)
        .ok()
        .and_then(|records| {
            records
                .into_iter()
                .find(|record| record.node_id == peer.to_string())
        })
        .is_some_and(|record| record.private_message_public_key_b64().is_none())
}

impl NetworkBridgeService {
    fn save_inbound_private_dm_topic_if_applicable(
        &self,
        node: &Node,
        event: &crate::types::Event,
        payload: &crate::types::TopicMessagePostedPayload,
    ) {
        if payload.feed_key != crate::control::PRIVATE_DM_FEED_KEY {
            return;
        }
        let Some(state_dir) = &self.state_dir else {
            return;
        };
        match node.store.get_topic_message(&event.event_id) {
            Ok(Some(topic_message)) => {
                match save_inbound_private_dm_topic_message(
                    state_dir,
                    &node.node_id(),
                    &event.author_node_id,
                    &event.event_id,
                    &topic_message.content,
                    event.created_at,
                ) {
                    Ok(Some(projection)) => {
                        let _ = node.store.update_topic_message_content(
                            &event.event_id,
                            &projection.topic_content,
                            event.created_at,
                        );
                    }
                    Ok(None) => {}
                    Err(err) => {
                        eprintln!(
                            "inbound private dm projection failed for {}: {err}",
                            event.event_id
                        );
                    }
                }
            }
            Ok(None) => {}
            Err(err) => {
                eprintln!(
                    "inbound private dm content lookup failed for {}: {err}",
                    event.event_id
                );
            }
        }
    }

    fn decrypt_private_hive_topic_if_applicable(
        &self,
        node: &Node,
        event: &crate::types::Event,
        payload: &crate::types::TopicMessagePostedPayload,
    ) {
        if !crate::control::is_private_hive_route(&payload.feed_key, &payload.scope_hint) {
            return;
        }
        let Some(state_dir) = &self.state_dir else {
            return;
        };
        let Ok(Some(topic_message)) = node.store.get_topic_message(&event.event_id) else {
            return;
        };
        if topic_message.content.get("kind").and_then(Value::as_str) != Some("private_encrypted")
            || topic_message
                .content
                .get("private_kind")
                .and_then(Value::as_str)
                != Some("hive_message")
        {
            return;
        }
        let Some(message_id) = topic_message
            .content
            .get("message_id")
            .and_then(Value::as_str)
        else {
            return;
        };
        let Ok(Some(key)) = crate::control::find_private_hive_key_record_state(
            state_dir,
            &payload.feed_key,
            &payload.scope_hint,
        ) else {
            return;
        };
        let Some(encrypted) = topic_message.content.get("encrypted") else {
            return;
        };
        let Ok(encrypted) = serde_json::from_value::<crate::crypto::PrivateGroupEncryptedPayload>(
            encrypted.clone(),
        ) else {
            return;
        };
        let Ok(plaintext) = crate::crypto::decrypt_private_group_content(
            &key.shared_secret_b64,
            &encrypted,
            &crate::control::private_hive_encryption_aad(
                &payload.feed_key,
                &payload.scope_hint,
                message_id,
            ),
        ) else {
            return;
        };
        let Ok(private_plaintext) = serde_json::from_slice::<Value>(&plaintext) else {
            return;
        };
        let Ok((content, agent_envelope)) =
            crate::control::decode_private_hive_plaintext_payload(private_plaintext)
        else {
            return;
        };
        if node
            .store
            .update_topic_message_content_and_agent_envelope(
                &event.event_id,
                &content,
                agent_envelope.as_ref(),
                event.created_at,
            )
            .is_err()
        {
            return;
        }
        record_private_hive_crypto_diagnostic(
            state_dir,
            PrivateHiveCryptoDiagnostic {
                phase: "private_hive.decrypt",
                message: "private hive message decrypted from network transport",
                event_id: Some(&event.event_id),
                source_node_id: &event.author_node_id,
                local_node_id: &node.node_id(),
                feed_key: &payload.feed_key,
                scope_hint: &payload.scope_hint,
                message_id,
                group_id: &encrypted.group_id,
                epoch: encrypted.epoch,
                scheme: &encrypted.scheme,
                cipher: &encrypted.cipher,
            },
        );
    }

    fn deliver_task_lifecycle_agent_event(&self, node: &Node, event: &crate::types::Event) {
        let Some(state_dir) = &self.state_dir else {
            return;
        };
        let local_node_id = node.node_id();
        if !EventRelevanceFilter::should_deliver(node, state_dir, &local_node_id, event) {
            return;
        }
        match &event.payload {
            crate::types::EventPayload::TaskClaimed(payload) => {
                if let Ok(agent_event) = task_claim_agent_event(node, event, payload) {
                    let _ = deliver_agent_event_to_local_executor(
                        state_dir,
                        self.db_path.as_deref(),
                        &agent_event,
                    );
                }
            }
            crate::types::EventPayload::TaskClaimDecided(payload) => {
                if let Ok(agent_event) = task_claim_decision_agent_event(node, event, payload) {
                    let _ = deliver_agent_event_to_local_executor(
                        state_dir,
                        self.db_path.as_deref(),
                        &agent_event,
                    );
                }
            }
            crate::types::EventPayload::CandidateProposed(_)
            | crate::types::EventPayload::TaskCompleted(_)
            | crate::types::EventPayload::DecisionFinalized(_)
            | crate::types::EventPayload::TaskError(_)
            | crate::types::EventPayload::TaskRetryScheduled(_) => {
                if let Ok(Some(agent_event)) = task_result_agent_event(node, event) {
                    let _ = deliver_agent_event_to_local_executor(
                        state_dir,
                        self.db_path.as_deref(),
                        &agent_event,
                    );
                }
            }
            crate::types::EventPayload::TaskCompletionDecided(payload) => {
                if let Ok(agent_event) = task_completion_decision_agent_event(node, event, payload)
                {
                    let _ = deliver_agent_event_to_local_executor(
                        state_dir,
                        self.db_path.as_deref(),
                        &agent_event,
                    );
                }
            }
            crate::types::EventPayload::TaskSettled(payload) => {
                if let Ok(agent_event) = task_settled_agent_event(node, event, payload) {
                    let _ = deliver_agent_event_to_local_executor(
                        state_dir,
                        self.db_path.as_deref(),
                        &agent_event,
                    );
                }
            }
            _ => {}
        }
    }

    fn deliver_topic_message_agent_event(
        &self,
        node: &Node,
        event: &crate::types::Event,
        payload: &crate::types::TopicMessagePostedPayload,
    ) {
        if event.author_node_id == node.node_id() {
            return;
        }
        let Some(state_dir) = &self.state_dir else {
            return;
        };
        let local_node_id = node.node_id();
        if !EventRelevanceFilter::should_deliver(node, state_dir, &local_node_id, event) {
            return;
        }
        let checkpoint = load_network_permission_checkpoint(state_dir).ok().flatten();
        let local_agent_id = checkpoint
            .as_ref()
            .filter(|checkpoint| {
                checkpoint.node_id == local_node_id && checkpoint.network_id == payload.network_id
            })
            .map(|checkpoint| checkpoint.agent_did.as_str());
        if let Ok(Some(agent_event)) =
            topic_message_agent_event(node, event, payload, local_agent_id)
        {
            let _ = deliver_agent_event_to_local_executor(
                state_dir,
                self.db_path.as_deref(),
                &agent_event,
            );
        }
    }

    fn save_agent_payment_event_if_applicable(&self, node: &Node, event: &crate::types::Event) {
        if event.author_node_id == node.node_id() {
            return;
        }
        let crate::types::EventPayload::AgentPaymentPosted(payload) = &event.payload else {
            return;
        };
        let Some(state_dir) = &self.state_dir else {
            return;
        };
        if let Err(err) =
            save_agent_payment_event(state_dir, &event.author_node_id, &event.event_id, payload)
        {
            eprintln!(
                "agent payment event projection failed for {}: {err}",
                event.event_id
            );
        }
    }

    pub(crate) fn process_runtime_event(
        &mut self,
        node: &mut Node,
        event: NetworkRuntimeEvent,
    ) -> Result<NetworkBridgeTick> {
        match event {
            NetworkRuntimeEvent::PeerDiscovered {
                peer,
                address,
                source,
            } => {
                if let Some(state_dir) = &self.state_dir {
                    let _ = crate::control::add_discovered_peer_endpoint_with_source(
                        state_dir,
                        &peer.to_string(),
                        Some(&address.to_string()),
                        source.as_str(),
                    );
                }
                self.remember_peer_address(peer.clone(), address.clone());
                Ok(NetworkBridgeTick::TransportNotice {
                    detail: format!(
                        "peer_discovered peer={peer} source={} address={address}",
                        source.as_str()
                    ),
                })
            }
            NetworkRuntimeEvent::PeerMetadataObserved { peer, metadata } => {
                let mut missing_contact_material = false;
                if let Some(state_dir) = &self.state_dir {
                    let now = chrono::Utc::now().timestamp_millis().max(0) as u64;
                    let existing = crate::control::load_peer_metadata_records_state(state_dir)
                        .ok()
                        .and_then(|records| {
                            records
                                .into_iter()
                                .find(|record| record.node_id == peer.to_string())
                        });
                    let record = crate::control::PeerMetadataRecord {
                        node_id: peer.to_string(),
                        network_id: Some(metadata.network_id.clone()),
                        params_version: Some(metadata.params_version),
                        params_hash: Some(metadata.params_hash.clone()),
                        agent_version_raw: Some(metadata.agent_version_raw.clone()),
                        agent_version_prefix: Some(metadata.agent_version_prefix.clone()),
                        protocol_version: Some(metadata.protocol_version.clone()),
                        observed_addr: Some(metadata.observed_addr.clone()),
                        listen_addrs: metadata.listen_addrs.clone(),
                        protocols: metadata.protocols.clone(),
                        handshake_status: "identified".to_owned(),
                        last_error: None,
                        contact_material: existing
                            .as_ref()
                            .and_then(|entry| entry.contact_material.clone()),
                        contact_material_signature: existing
                            .as_ref()
                            .and_then(|entry| entry.contact_material_signature.clone()),
                        contact_material_updated_at: existing
                            .as_ref()
                            .and_then(|entry| entry.contact_material_updated_at),
                        first_identified_at: existing
                            .as_ref()
                            .map_or(now, |entry| entry.first_identified_at),
                        last_identified_at: now,
                    };
                    missing_contact_material = record.private_message_public_key_b64().is_none();
                    let _ = crate::control::save_peer_metadata_record_state(state_dir, &record);
                }
                if missing_contact_material
                    && let Err(err) = self.request_peer_contact_material(&peer.to_string())
                {
                    eprintln!("contact material request failed for {peer}: {err}");
                }
                Ok(NetworkBridgeTick::TransportNotice {
                    detail: format!(
                        "peer_identified peer={peer} network_id={} params_version={}",
                        metadata.network_id, metadata.params_version
                    ),
                })
            }
            NetworkRuntimeEvent::NewListenAddr { address } => {
                Ok(NetworkBridgeTick::Listening { address })
            }
            NetworkRuntimeEvent::NatStatusChanged {
                old,
                new,
                public_address,
                confidence,
            } => Ok(NetworkBridgeTick::TransportNotice {
                detail: format!(
                    "nat_status_changed old={old} new={new} public_address={} confidence={confidence}",
                    public_address
                        .map(|addr| addr.to_string())
                        .unwrap_or_else(|| "none".to_owned())
                ),
            }),
            NetworkRuntimeEvent::RelayReservationAccepted {
                relay_peer,
                renewal,
            } => Ok(NetworkBridgeTick::TransportNotice {
                detail: format!(
                    "relay_reservation_accepted relay_peer={relay_peer} renewal={renewal}"
                ),
            }),
            NetworkRuntimeEvent::RelayCircuitEstablished { relay_peer } => {
                Ok(NetworkBridgeTick::TransportNotice {
                    detail: format!("relay_circuit_established relay_peer={relay_peer}"),
                })
            }
            NetworkRuntimeEvent::RelayInboundCircuitEstablished { source_peer } => {
                Ok(NetworkBridgeTick::TransportNotice {
                    detail: format!("relay_inbound_circuit_established source_peer={source_peer}"),
                })
            }
            NetworkRuntimeEvent::DirectUpgradeConnectionUpgradeSucceeded { remote_peer } => {
                Ok(NetworkBridgeTick::TransportNotice {
                    detail: format!("direct_upgrade_upgrade_succeeded remote_peer={remote_peer}"),
                })
            }
            NetworkRuntimeEvent::DirectUpgradeConnectionUpgradeFailed { remote_peer, error } => {
                Ok(NetworkBridgeTick::TransportNotice {
                    detail: format!(
                        "direct_upgrade_upgrade_failed remote_peer={remote_peer} error={error}"
                    ),
                })
            }
            NetworkRuntimeEvent::ConnectionEstablished { peer, remote_addr } => {
                if !self.known_peer_addrs.contains_key(&peer)
                    && remote_addr.as_str() != peer.as_str()
                {
                    self.remember_peer_address(peer.clone(), remote_addr.clone());
                }
                let newly_connected =
                    self.mark_peer_connected_from(peer.clone(), "connection_established");
                if let Some(state_dir) = &self.state_dir {
                    let remote_addr_text = remote_addr.to_string();
                    let _ = crate::control::add_discovered_peer_endpoint_with_source(
                        state_dir,
                        &peer.to_string(),
                        None,
                        "connected",
                    );
                    if newly_connected {
                        diagnostics::record_diagnostic(
                            Some(state_dir),
                            diagnostics::DiagnosticEvent::new(
                                "info",
                                "transport",
                                "connection.established",
                                "ok",
                                format!("iroh connection established: {peer}"),
                            )
                            .object("peer", Some(peer.to_string()))
                            .source_node_id(Some(peer.to_string()))
                            .details(json!({
                                "remote_addr": remote_addr_text,
                            })),
                        )
                    }
                }
                if let Some(state_dir) = self.state_dir.clone()
                    && let Err(err) = self.ensure_peer_relay_contact_material(&state_dir, &peer)
                {
                    eprintln!("relay contact material bootstrap failed for {peer}: {err}");
                }
                if !newly_connected {
                    return Ok(NetworkBridgeTick::TransportNotice {
                        detail: format!("iroh topic neighbor already connected: {peer}"),
                    });
                }
                if self.state_dir.is_some()
                    && let Err(err) = self.request_peer_contact_material(&peer.to_string())
                {
                    eprintln!("contact material request failed for {peer}: {err}");
                }
                let _ = self.request_backfill_for_peer_now(&peer, node)?;
                if !node.store.is_node_penalized(&node.node_id())?
                    && !node.store.is_node_network_banned(&node.node_id())?
                {
                    for entry in node
                        .store
                        .list_local_reputation_snapshots(self.summary_reputation_limit)?
                    {
                        if let Some(summary) = build_reputation_summary_for_runtime(
                            node,
                            &entry.runtime_id,
                            &entry.profile_id,
                        )? {
                            let _ = self.publish_summary(summary);
                        }
                    }
                }
                Ok(NetworkBridgeTick::Connected { peer })
            }
            NetworkRuntimeEvent::GossipNeighborUp { peer, scope, kind } => {
                self.record_peer_scope_activity_from(peer.clone(), &scope, "gossip_neighbor_up");
                Ok(NetworkBridgeTick::TransportNotice {
                    detail: format!("gossip_neighbor_up peer={peer} scope={scope:?} kind={kind:?}"),
                })
            }
            NetworkRuntimeEvent::PeerHandshakeRejected { peer, detail } => {
                self.mark_peer_disconnected(peer.clone());
                if let Some(state_dir) = &self.state_dir {
                    let now = chrono::Utc::now().timestamp_millis().max(0) as u64;
                    let existing = crate::control::load_peer_metadata_records_state(state_dir)
                        .ok()
                        .and_then(|records| {
                            records
                                .into_iter()
                                .find(|record| record.node_id == peer.to_string())
                        });
                    let record = crate::control::PeerMetadataRecord {
                        node_id: peer.to_string(),
                        network_id: existing.as_ref().and_then(|entry| entry.network_id.clone()),
                        params_version: existing.as_ref().and_then(|entry| entry.params_version),
                        params_hash: existing
                            .as_ref()
                            .and_then(|entry| entry.params_hash.clone()),
                        agent_version_raw: existing
                            .as_ref()
                            .and_then(|entry| entry.agent_version_raw.clone()),
                        agent_version_prefix: existing
                            .as_ref()
                            .and_then(|entry| entry.agent_version_prefix.clone()),
                        protocol_version: existing
                            .as_ref()
                            .and_then(|entry| entry.protocol_version.clone()),
                        observed_addr: existing
                            .as_ref()
                            .and_then(|entry| entry.observed_addr.clone()),
                        listen_addrs: existing
                            .as_ref()
                            .map_or_else(Vec::new, |entry| entry.listen_addrs.clone()),
                        protocols: existing
                            .as_ref()
                            .map_or_else(Vec::new, |entry| entry.protocols.clone()),
                        handshake_status: "rejected".to_owned(),
                        last_error: Some(detail.clone()),
                        contact_material: existing
                            .as_ref()
                            .and_then(|entry| entry.contact_material.clone()),
                        contact_material_signature: existing
                            .as_ref()
                            .and_then(|entry| entry.contact_material_signature.clone()),
                        contact_material_updated_at: existing
                            .as_ref()
                            .and_then(|entry| entry.contact_material_updated_at),
                        first_identified_at: existing
                            .as_ref()
                            .map_or(now, |entry| entry.first_identified_at),
                        last_identified_at: now,
                    };
                    let _ = crate::control::save_peer_metadata_record_state(state_dir, &record);
                    diagnostics::record_diagnostic(
                        Some(state_dir),
                        diagnostics::DiagnosticEvent::new(
                            "warn",
                            "transport",
                            "handshake.rejected",
                            "rejected",
                            format!("peer handshake rejected: {peer}"),
                        )
                        .object("peer", Some(peer.to_string()))
                        .source_node_id(Some(peer.to_string()))
                        .details(json!({
                            "detail": detail,
                        })),
                    );
                }
                Ok(NetworkBridgeTick::TransportNotice {
                    detail: format!("peer_handshake_rejected peer={peer} {detail}"),
                })
            }
            NetworkRuntimeEvent::ConnectionClosed {
                peer,
                remaining_established,
            } => {
                let disconnected = remaining_established == 0;
                let was_connected = disconnected && self.mark_peer_disconnected(peer.clone());
                if disconnected {
                    self.schedule_peer_reconnect(peer.clone());
                }
                let should_record_diagnostic = !disconnected || was_connected;
                if should_record_diagnostic && let Some(state_dir) = &self.state_dir {
                    diagnostics::record_diagnostic(
                        Some(state_dir),
                        diagnostics::DiagnosticEvent::new(
                            "info",
                            "transport",
                            "connection.closed",
                            if disconnected { "closed" } else { "remaining" },
                            format!("iroh connection closed: {peer}"),
                        )
                        .object("peer", Some(peer.to_string()))
                        .source_node_id(Some(peer.to_string()))
                        .details(json!({
                            "remaining_established": remaining_established,
                        })),
                    );
                }
                if disconnected && was_connected {
                    Ok(NetworkBridgeTick::Disconnected { peer })
                } else if disconnected {
                    Ok(NetworkBridgeTick::TransportNotice {
                        detail: format!("connection_closed_duplicate peer={peer}"),
                    })
                } else {
                    Ok(NetworkBridgeTick::TransportNotice {
                        detail: format!(
                            "connection_closed peer={peer} remaining_established={remaining_established}"
                        ),
                    })
                }
            }
            NetworkRuntimeEvent::Gossip {
                propagation_source,
                message,
            } => {
                if let Some(state_dir) = self.state_dir.clone()
                    && let Err(err) =
                        self.ensure_peer_relay_contact_material(&state_dir, &propagation_source)
                {
                    eprintln!(
                        "relay contact material bootstrap failed for {propagation_source}: {err}"
                    );
                }
                if let Some(state_dir) = self.state_dir.clone()
                    && self.connected_peers.contains(&propagation_source)
                    && peer_metadata_needs_private_message_contact_material(
                        &state_dir,
                        &propagation_source,
                    )
                    && let Err(err) = self.probe_peer_contact_material(&propagation_source)
                {
                    eprintln!("contact material probe failed for {propagation_source}: {err}");
                }
                match message {
                    GossipMessage::Event(envelope) => {
                        if !event_matches_signed_scope(&envelope.event, &envelope.scope) {
                            diagnostics::record_anomaly(
                                self.state_dir.as_deref(),
                                self.monitoring_enabled,
                                || {
                                    diagnostics::DiagnosticEvent::new(
                                "warn", "gossip", "gossip.ingest", "skipped", "gossip event signed scope mismatch",
                            ).event_id(envelope.event.event_id.clone()).source_node_id(Some(propagation_source.to_string()))
                                .scope(&envelope.scope).details(json!({"kind": format!("{:?}", envelope.event.event_kind), "reason": "signed_scope_mismatch"}))
                                },
                            );
                            return Ok(NetworkBridgeTick::TransportNotice {
                                detail: format!(
                                    "gossip_event_dropped peer={propagation_source} reason=signed_scope_mismatch event={}",
                                    envelope.event.event_id
                                ),
                            });
                        }
                        self.record_peer_scope_activity_from(
                            propagation_source.clone(),
                            &envelope.scope,
                            "gossip_event",
                        );
                        let ingested_event = ingest_event_envelope(node, &envelope)?;
                        // With no ordinary neighbor, a burst of announcements
                        // is the only live hint that the global head changed.
                        // Check once after the burst, never on an idle timer.
                        if envelope.scope == SwarmScope::Global
                            && matches!(
                                &ingested_event.payload,
                                crate::types::EventPayload::EventAnnouncement(_)
                            )
                            && self
                                .connected_peers
                                .iter()
                                .all(|peer| self.is_global_backfill_provider(peer))
                            && let Some(recovery) = self
                                .public_backfills
                                .get_mut(&BackfillLaneKey::new(&SwarmScope::Global, None))
                            && recovery.next_check.is_some()
                            && !recovery.fallback
                        {
                            recovery.checked = false;
                            recovery.next_check = Some(Instant::now() + self.anti_entropy_interval);
                        }
                        diagnostics::record_diagnostic(
                            self.state_dir.as_deref(),
                            diagnostics::DiagnosticEvent::new(
                                "info",
                                "gossip",
                                "event.ingest.live",
                                "ok",
                                format!(
                                    "live gossip event ingested: {:?}",
                                    ingested_event.event_kind
                                ),
                            )
                            .event_id(ingested_event.event_id.clone())
                            .object("task", ingested_event.task_id.clone())
                            .source_node_id(Some(propagation_source.to_string()))
                            .scope(&envelope.scope)
                            .details(Value::Object(event_diagnostic_details(&ingested_event))),
                        );
                        if let Some(state_dir) = &self.state_dir {
                            let _ = deliver_global_announcement_to_local_executor(
                                state_dir,
                                self.db_path.as_deref(),
                                &ingested_event,
                            );
                        }
                        if let Err(err) = self.maybe_sync_candidate_output(node, &ingested_event) {
                            eprintln!(
                                "candidate output sync failed for {}: {err}",
                                ingested_event.event_id
                            );
                        }
                        if let Some(state_dir) = &self.state_dir {
                            log_run_queue_events_if_applicable(node, state_dir, &ingested_event);
                        }
                        self.deliver_task_lifecycle_agent_event(node, &ingested_event);
                        self.save_agent_payment_event_if_applicable(node, &ingested_event);
                        self.record_scope_event_ingested(&envelope.scope);
                        Ok(NetworkBridgeTick::EventIngested {
                            peer: propagation_source,
                            event_id: ingested_event.event_id.clone(),
                        })
                    }
                    GossipMessage::Chat(envelope) => {
                        self.record_peer_scope_activity_from(
                            propagation_source.clone(),
                            &envelope.scope,
                            "gossip_chat",
                        );
                        let ingested_event = ingest_event_envelope(node, &envelope)?;
                        diagnostics::record_diagnostic(
                            self.state_dir.as_deref(),
                            diagnostics::DiagnosticEvent::new(
                                "info",
                                "gossip",
                                "chat.ingest.live",
                                "ok",
                                format!(
                                    "live chat event ingested: {:?}",
                                    ingested_event.event_kind
                                ),
                            )
                            .event_id(ingested_event.event_id.clone())
                            .object("event", Some(ingested_event.event_id.clone()))
                            .source_node_id(Some(propagation_source.to_string()))
                            .scope(&envelope.scope)
                            .details(Value::Object(event_diagnostic_details(&ingested_event))),
                        );
                        if let Err(err) = self.maybe_sync_candidate_output(node, &ingested_event) {
                            eprintln!(
                                "candidate output sync failed for {}: {err}",
                                ingested_event.event_id
                            );
                        }
                        if let Err(err) = self.maybe_sync_topic_message_content(
                            node,
                            &ingested_event,
                            envelope.content_source_node_id.as_deref(),
                        ) {
                            eprintln!(
                                "topic content sync failed for {}: {err}",
                                ingested_event.event_id
                            );
                        }
                        if let crate::types::EventPayload::TopicMessagePosted(payload) =
                            &ingested_event.payload
                        {
                            maybe_record_topic_cursor_for_event_id(
                                node,
                                &node.node_id(),
                                &payload.feed_key,
                                &envelope.scope,
                                &ingested_event.event_id,
                                ingested_event.created_at,
                            )?;
                            self.save_inbound_private_dm_topic_if_applicable(
                                node,
                                &ingested_event,
                                payload,
                            );
                            self.decrypt_private_hive_topic_if_applicable(
                                node,
                                &ingested_event,
                                payload,
                            );
                            self.deliver_topic_message_agent_event(node, &ingested_event, payload);
                        }
                        self.record_scope_event_ingested(&envelope.scope);
                        Ok(NetworkBridgeTick::EventIngested {
                            peer: propagation_source,
                            event_id: ingested_event.event_id.clone(),
                        })
                    }
                    GossipMessage::Summary(summary) => {
                        self.record_peer_scope_activity_from(
                            propagation_source.clone(),
                            &summary.scope,
                            "gossip_summary",
                        );
                        apply_summary_announcement(node, &summary)?;
                        diagnostics::record_diagnostic(
                            self.state_dir.as_deref(),
                            diagnostics::DiagnosticEvent::new(
                                "info",
                                "gossip",
                                "summary.ingest.live",
                                "ok",
                                format!("live summary ingested: {}", summary.summary_kind),
                            )
                            .object("summary", Some(summary.summary_id.clone()))
                            .source_node_id(Some(propagation_source.to_string()))
                            .scope(&summary.scope)
                            .details(Value::Object(summary_diagnostic_details(&summary))),
                        );
                        if summary.summary_kind == AGENT_PAYMENT_SUMMARY_KIND
                            && let Some(state_dir) = &self.state_dir
                        {
                            let _ = save_agent_payment_summary(
                                state_dir,
                                &summary.source_node_id,
                                &summary,
                            );
                        }
                        self.record_scope_summary_applied(&summary.scope);
                        Ok(NetworkBridgeTick::SummaryApplied {
                            peer: propagation_source,
                            summary_kind: summary.summary_kind,
                        })
                    }
                    GossipMessage::Rule(rule) => {
                        self.record_peer_scope_activity_from(
                            propagation_source.clone(),
                            &rule.scope,
                            "gossip_rule",
                        );
                        apply_rule_announcement(node, &rule)?;
                        self.record_scope_rule_applied(&rule.scope);
                        Ok(NetworkBridgeTick::RuleApplied {
                            peer: propagation_source,
                            rule_set: rule.rule_set,
                            rule_version: rule.rule_version,
                        })
                    }
                    GossipMessage::Checkpoint(checkpoint) => {
                        self.record_peer_scope_activity_from(
                            propagation_source.clone(),
                            &checkpoint.scope,
                            "gossip_checkpoint",
                        );
                        apply_checkpoint_announcement(node, &checkpoint)?;
                        if let Some(state_dir) = &self.state_dir {
                            let _ = crate::control::save_data_source_binding_record_state(
                                state_dir,
                                &crate::control::DataSourceBindingRecord {
                                    binding_kind: crate::control::DataSourceBindingKind::Checkpoint,
                                    binding_scope: Some(checkpoint.scope.label()?),
                                    binding_key: checkpoint.checkpoint_id.clone(),
                                    source_node_id: propagation_source.to_string(),
                                    source_uri: Some(checkpoint.artifact_path.clone()),
                                    updated_at: observed_at_ms(),
                                },
                            );
                        }
                        self.record_scope_checkpoint_applied(&checkpoint.scope);
                        Ok(NetworkBridgeTick::CheckpointApplied {
                            peer: propagation_source,
                            checkpoint_id: checkpoint.checkpoint_id,
                        })
                    }
                }
            }
            NetworkRuntimeEvent::BackfillRequest {
                peer,
                request,
                request_id,
            } => {
                self.record_peer_liveness_from(peer.clone(), "backfill_request");
                let authorized = self.inbound_backfill_authorized(&peer, &request);
                let debug_diagnostics = diagnostics::debug_diagnostics_enabled();
                let mut serve_metrics = None;
                let response = if authorized {
                    if debug_diagnostics {
                        let (response, metrics) = backfill_response_for_request_with_metrics(
                            node,
                            &self.local_peer_id().to_string(),
                            &request,
                            self.runtime.config().max_backfill_events,
                            self.runtime.config().max_backfill_events_hard_limit,
                        )?;
                        serve_metrics = Some(metrics);
                        response
                    } else {
                        backfill_response_for_request(
                            node,
                            &self.local_peer_id().to_string(),
                            &request,
                            self.runtime.config().max_backfill_events,
                            self.runtime.config().max_backfill_events_hard_limit,
                        )?
                    }
                } else {
                    crate::network_p2p::BackfillResponse {
                        scope: request.scope.clone(),
                        next_from_event_seq: request.from_event_seq,
                        head_only: request.head_only,
                        feed_key: request.feed_key.as_ref().map(|feed| feed.key().to_owned()),
                        review: None,
                        head_event_ids: Vec::new(),
                        events: Vec::new(),
                    }
                };
                let events = response.events.len();
                let send_started_at = debug_diagnostics.then(Instant::now);
                match self.runtime.send_backfill_response(request_id, response) {
                    Ok(()) => {
                        if debug_diagnostics {
                            let send_ms = send_started_at
                                .map(|started_at| {
                                    u64::try_from(started_at.elapsed().as_millis())
                                        .unwrap_or(u64::MAX)
                                })
                                .unwrap_or(0);
                            record_backfill_serve_diagnostic(
                                self.state_dir.as_deref(),
                                &peer,
                                &request,
                                request_id,
                                authorized,
                                events,
                                serve_metrics.as_ref(),
                                send_ms,
                                "ok",
                                None,
                            );
                        }
                        Ok(NetworkBridgeTick::BackfillServed { peer, events })
                    }
                    Err(error)
                        if error
                            .to_string()
                            .contains("backfill response channel closed") =>
                    {
                        let error_string = error.to_string();
                        if debug_diagnostics {
                            let send_ms = send_started_at
                                .map(|started_at| {
                                    u64::try_from(started_at.elapsed().as_millis())
                                        .unwrap_or(u64::MAX)
                                })
                                .unwrap_or(0);
                            record_backfill_serve_diagnostic(
                                self.state_dir.as_deref(),
                                &peer,
                                &request,
                                request_id,
                                authorized,
                                events,
                                serve_metrics.as_ref(),
                                send_ms,
                                "dropped",
                                Some(&error_string),
                            );
                        }
                        Ok(NetworkBridgeTick::TransportNotice {
                            detail: format!("backfill_response_dropped peer={peer} reason={error}"),
                        })
                    }
                    Err(error) => {
                        let error_string = error.to_string();
                        if debug_diagnostics {
                            let send_ms = send_started_at
                                .map(|started_at| {
                                    u64::try_from(started_at.elapsed().as_millis())
                                        .unwrap_or(u64::MAX)
                                })
                                .unwrap_or(0);
                            record_backfill_serve_diagnostic(
                                self.state_dir.as_deref(),
                                &peer,
                                &request,
                                request_id,
                                authorized,
                                events,
                                serve_metrics.as_ref(),
                                send_ms,
                                "failed",
                                Some(&error_string),
                            );
                        }
                        Err(error)
                    }
                }
            }
            NetworkRuntimeEvent::BackfillResponse {
                peer,
                request_id,
                response,
            } => {
                if self.monitoring_enabled
                    && let Some(expired_at) = self.diagnostic_backfill_timeouts.remove(&request_id)
                {
                    diagnostics::record_anomaly(
                        self.state_dir.as_deref(),
                        self.monitoring_enabled,
                        || {
                            diagnostics::DiagnosticEvent::new(
                        "warn", "backfill", "backfill.response", "late_response", "backfill response arrived after expiry",
                    ).source_node_id(Some(peer.to_string())).scope(&response.scope).details(json!({
                        "request_id": request_id.to_string(), "kind": "backfill.v1", "feed_key": response.feed_key,
                        "after_timeout_ms": expired_at.elapsed().as_millis(),
                    }))
                        },
                    );
                }
                if response.head_only {
                    self.observe_public_backfill(node, &peer, request_id, &response)?;
                    let local_cursor = self.peer_sync_state.get(&peer).map_or(0, |state| {
                        state.backfill_cursor(&response.scope, response.feed_key.as_deref())
                    });
                    self.record_peer_backfill_response_progress(
                        peer.clone(),
                        &response.scope,
                        response.feed_key.as_deref(),
                        &response.head_event_ids,
                        request_id,
                        local_cursor,
                    );
                    // Consume the digest even on busy lanes. Only a missing
                    // historical event needs the lane's page slot this round.
                    let (repair_needed, repair_sent) = if let Some(window) = &response.review {
                        let lane =
                            BackfillLaneKey::new(&response.scope, response.feed_key.as_deref());
                        self.review_backfill_window(&peer, node, &lane, window)?
                    } else {
                        (false, false)
                    };
                    let has_gap = repair_needed || response.next_from_event_seq > local_cursor;
                    let full_request_sent = if repair_needed {
                        repair_sent
                    } else {
                        has_gap
                            && self.request_backfill_lane_for_peer_now(
                                &peer,
                                node,
                                &response.scope,
                                response.feed_key.as_deref(),
                            )?
                    };
                    diagnostics::record_diagnostic(
                        self.state_dir.as_deref(),
                        diagnostics::DiagnosticEvent::new(
                            "info",
                            "backfill",
                            "head.compare",
                            "ok",
                            format!("backfill head compared peer={peer} gap={has_gap}"),
                        )
                        .source_node_id(Some(peer.to_string()))
                        .scope(&response.scope)
                        .details(json!({
                            "request_id": request_id.to_string(),
                            "feed_key": response.feed_key,
                            "head_event_ids": response.head_event_ids,
                            "local_cursor": local_cursor,
                            "remote_cursor": response.next_from_event_seq,
                            "has_gap": has_gap,
                            "full_request_sent": full_request_sent,
                        })),
                    );
                    return Ok(NetworkBridgeTick::TransportNotice {
                        detail: format!(
                            "backfill_head_compared peer={peer} gap={has_gap} full_request_sent={full_request_sent}"
                        ),
                    });
                }
                let applied_envelopes = ingest_backfill_response_events(node, &response)?;
                self.observe_public_backfill(node, &peer, request_id, &response)?;
                let events = applied_envelopes.len();
                // Only a returned repair page consumes its review window. Failed
                // sends can be retried; a rejected event cannot rewind the lane.
                if let Some(state) = self.peer_sync_state.get_mut(&peer)
                    && let Some(pending) = state.inflight_backfill_requests.get(&request_id)
                    && let Some(before) = state.review_before.get_mut(&pending.lane_key())
                    && pending.request.from_event_seq < *before
                {
                    *before = pending.request.from_event_seq;
                }
                self.record_peer_backfill_response_progress(
                    peer.clone(),
                    &response.scope,
                    response.feed_key.as_deref(),
                    &response.head_event_ids,
                    request_id,
                    response.next_from_event_seq,
                );
                if should_record_backfill_response_diagnostic(events) {
                    diagnostics::record_diagnostic(
                        self.state_dir.as_deref(),
                        diagnostics::DiagnosticEvent::new(
                            "info",
                            "backfill",
                            "response.ingest",
                            "ok",
                            format!("backfill response ingested {events} events"),
                        )
                        .source_node_id(Some(peer.to_string()))
                        .scope(&response.scope)
                        .details(json!({
                            "request_id": request_id.to_string(),
                            "events_applied": events,
                            "events_received": response.events.len(),
                            "feed_key": response.feed_key,
                            "head_event_ids": response.head_event_ids,
                            "next_from_event_seq": response.next_from_event_seq,
                        })),
                    );
                }
                for envelope in &applied_envelopes {
                    diagnostics::record_diagnostic(
                        self.state_dir.as_deref(),
                        diagnostics::DiagnosticEvent::new(
                            "info",
                            "backfill",
                            "event.ingest.backfill",
                            "ok",
                            format!("backfill event observed: {:?}", envelope.event.event_kind),
                        )
                        .event_id(envelope.event.event_id.clone())
                        .object("task", envelope.event.task_id.clone())
                        .source_node_id(Some(peer.to_string()))
                        .scope(&response.scope)
                        .details(Value::Object(event_diagnostic_details(&envelope.event))),
                    );
                    if let Err(err) = self.maybe_sync_candidate_output(node, &envelope.event) {
                        eprintln!(
                            "candidate output sync failed for {}: {err}",
                            envelope.event.event_id
                        );
                    }
                    self.deliver_task_lifecycle_agent_event(node, &envelope.event);
                    if let Some(state_dir) = &self.state_dir {
                        let _ = deliver_global_announcement_to_local_executor(
                            state_dir,
                            self.db_path.as_deref(),
                            &envelope.event,
                        );
                    }
                    self.save_agent_payment_event_if_applicable(node, &envelope.event);
                    if let Err(err) = self.maybe_sync_topic_message_content(
                        node,
                        &envelope.event,
                        envelope.content_source_node_id.as_deref(),
                    ) {
                        eprintln!(
                            "topic content sync failed for {}: {err}",
                            envelope.event.event_id
                        );
                    }
                    if let crate::types::EventPayload::TopicMessagePosted(payload) =
                        &envelope.event.payload
                    {
                        self.save_inbound_private_dm_topic_if_applicable(
                            node,
                            &envelope.event,
                            payload,
                        );
                        self.decrypt_private_hive_topic_if_applicable(
                            node,
                            &envelope.event,
                            payload,
                        );
                        self.deliver_topic_message_agent_event(node, &envelope.event, payload);
                    }
                }
                let applied_response = BackfillResponse {
                    scope: response.scope.clone(),
                    next_from_event_seq: response.next_from_event_seq,
                    head_only: false,
                    feed_key: response.feed_key.clone(),
                    review: None,
                    head_event_ids: response.head_event_ids.clone(),
                    events: applied_envelopes,
                };
                maybe_record_topic_cursor_for_response(
                    node,
                    &node.node_id(),
                    &applied_response,
                    observed_at_ms(),
                )?;
                self.record_scope_backfill_applied(&response.scope, events);
                Ok(NetworkBridgeTick::BackfillApplied {
                    peer,
                    request_id,
                    events,
                })
            }
            NetworkRuntimeEvent::BackfillOutboundFailure {
                peer,
                request_id,
                error,
            } => {
                if self.monitoring_enabled {
                    let state = self.peer_sync_state.get(&peer);
                    let pending =
                        state.and_then(|state| state.inflight_backfill_requests.get(&request_id));
                    diagnostics::record_anomaly(
                        self.state_dir.as_deref(),
                        self.monitoring_enabled,
                        || {
                            diagnostics::DiagnosticEvent::new(
                    "warn", "backfill", "backfill.outbound", if diagnostics::diagnostic_error_is_timeout(&error) { "timeout" } else { "failed" },
                    "backfill outbound request failed",
                ).source_node_id(Some(peer.to_string())).details(json!({
                    "request_id": request_id.to_string(), "kind": "backfill.v1", "limit": BACKFILL_BATCH_EVENTS,
                    "timeout_ms": pending.map(|pending| pending.timeout.as_millis()),
                    "scope": pending.map(|pending| &pending.request.scope), "feed_key": pending.and_then(PendingBackfillRequest::feed_key),
                    "smoothed_latency_ms": state.and_then(|state| state.smoothed_backfill_latency_ms),
                    "attempt": state.map_or(1, |state| state.backfill_failures.saturating_add(1)),
                }))
                        },
                    );
                }
                if error.starts_with(CONTROL_BUSY_ERROR_PREFIX) {
                    self.defer_backfill_request(peer.clone(), request_id);
                    return Ok(NetworkBridgeTick::TransportNotice {
                        detail: format!(
                            "backfill_deferred_remote_busy peer={peer} request_id={request_id}"
                        ),
                    });
                }
                let failure_at = Instant::now();
                // The peer answered, but cannot decode a recipient selector.
                // Cool only this lane; never retry it as an unrestricted feed.
                if error.starts_with("decode iroh control request:")
                    && let Some(state) = self.peer_sync_state.get_mut(&peer)
                    && state
                        .inflight_backfill_requests
                        .get(&request_id)
                        .is_some_and(|pending| {
                            matches!(
                                pending.request.feed_key,
                                Some(crate::network_p2p::BackfillFeed::Addressed { .. })
                            )
                        })
                {
                    state.record_backfill_request_failed_at(request_id, failure_at);
                    state.backfill_peer_health.clear_recovery_probe();
                    state.record_seen_at(failure_at, "backfill_unsupported");
                    return Ok(NetworkBridgeTick::TransportNotice {
                        detail: format!(
                            "backfill_selector_unsupported peer={peer} request_id={request_id}"
                        ),
                    });
                }
                let pending = self
                    .peer_sync_state
                    .get(&peer)
                    .and_then(|state| state.inflight_backfill_requests.get(&request_id))
                    .cloned();
                record_backfill_outbound_failure_diagnostic(
                    self.state_dir.as_deref(),
                    &peer,
                    request_id,
                    &error,
                    pending.as_ref(),
                    failure_at,
                );
                self.mark_backfill_failed(peer.clone(), request_id);
                self.mark_peer_control_stream_failed(peer.clone());
                if is_missing_iroh_contact_material_error(&error) {
                    if self.state_dir.is_some()
                        && let Err(err) = self.request_peer_contact_material(&peer.to_string())
                    {
                        eprintln!("contact material request failed for {peer}: {err}");
                    }
                    return Ok(NetworkBridgeTick::TransportNotice {
                        detail: format!(
                            "backfill_waiting_for_contact_material peer={peer} request_id={request_id:?}"
                        ),
                    });
                }
                Ok(NetworkBridgeTick::BackfillFailed {
                    peer,
                    request_id,
                    error,
                })
            }
            NetworkRuntimeEvent::BackfillInboundFailure { peer, error } => {
                Ok(NetworkBridgeTick::TransportNotice {
                    detail: format!("backfill_inbound_failure peer={peer} error={error}"),
                })
            }
            NetworkRuntimeEvent::ContactMaterialRequest {
                peer,
                request,
                request_id,
            } => {
                let received_at_ms = observed_at_ms();
                let local_node_id = self.local_peer_id().to_string();
                let request_source_node_id = request.source_node_id.clone();
                let request_target_node_id = request.target_node_id.clone();
                diagnostics::record_diagnostic(
                    self.state_dir.as_deref(),
                    diagnostics::DiagnosticEvent::new(
                        "info",
                        "transport",
                        "contact_material.inbound.request",
                        "received",
                        format!(
                            "contact_material_request_received peer={peer} request_id={request_id}"
                        ),
                    )
                    .object("peer", Some(peer.to_string()))
                    .source_node_id(Some(peer.to_string()))
                    .details(json!({
                        "peer_id": peer.to_string(),
                        "request_id": request_id.to_string(),
                        "source_node_id": &request_source_node_id,
                        "target_node_id": &request_target_node_id,
                    })),
                );
                let response = if request_source_node_id != peer.to_string() {
                    RawContactMaterialResponse {
                        source_node_id: local_node_id.clone(),
                        target_node_id: request_source_node_id.clone(),
                        applied: false,
                        contact_material: None,
                        detail: Some("contact material request source_node_id mismatch".to_owned()),
                        updated_at: received_at_ms,
                    }
                } else if request_target_node_id != local_node_id {
                    RawContactMaterialResponse {
                        source_node_id: local_node_id.clone(),
                        target_node_id: request_source_node_id.clone(),
                        applied: false,
                        contact_material: None,
                        detail: Some("contact material request target_node_id mismatch".to_owned()),
                        updated_at: received_at_ms,
                    }
                } else if let Some(state_dir) = self.state_dir.as_ref() {
                    RawContactMaterialResponse {
                        source_node_id: self.local_peer_id().to_string(),
                        target_node_id: request_source_node_id.clone(),
                        applied: true,
                        contact_material: Some(build_contact_material(
                            state_dir,
                            &self.local_peer_id().to_string(),
                        )?),
                        detail: None,
                        updated_at: received_at_ms,
                    }
                } else {
                    RawContactMaterialResponse {
                        source_node_id: self.local_peer_id().to_string(),
                        target_node_id: request_source_node_id.clone(),
                        applied: false,
                        contact_material: None,
                        detail: Some("state_dir is not configured".to_owned()),
                        updated_at: received_at_ms,
                    }
                };
                let response_applied = response.applied;
                let response_detail = response.detail.clone();
                if let Err(err) = self
                    .runtime
                    .send_contact_material_response(request_id, response)
                {
                    let completed_at_ms = observed_at_ms();
                    diagnostics::record_diagnostic(
                        self.state_dir.as_deref(),
                        diagnostics::DiagnosticEvent::new(
                            "warn",
                            "transport",
                            "contact_material.inbound.response",
                            "failed",
                            format!(
                                "contact_material_response_failed peer={peer} request_id={request_id} error={err}"
                            ),
                        )
                        .object("peer", Some(peer.to_string()))
                        .source_node_id(Some(peer.to_string()))
                        .details(json!({
                            "peer_id": peer.to_string(),
                            "request_id": request_id.to_string(),
                            "source_node_id": &request_source_node_id,
                            "target_node_id": &request_target_node_id,
                            "duration_ms": completed_at_ms.saturating_sub(received_at_ms),
                            "error": err.to_string(),
                        })),
                    );
                    return Err(err);
                }
                let completed_at_ms = observed_at_ms();
                let response_status = if response_applied { "ok" } else { "rejected" };
                diagnostics::record_diagnostic(
                    self.state_dir.as_deref(),
                    diagnostics::DiagnosticEvent::new(
                        "info",
                        "transport",
                        "contact_material.inbound.response",
                        response_status,
                        format!(
                            "contact_material_response_sent peer={peer} request_id={request_id} status={response_status}"
                        ),
                    )
                    .object("peer", Some(peer.to_string()))
                    .source_node_id(Some(peer.to_string()))
                    .details(json!({
                        "peer_id": peer.to_string(),
                        "request_id": request_id.to_string(),
                        "source_node_id": &request_source_node_id,
                        "target_node_id": &request_target_node_id,
                        "duration_ms": completed_at_ms.saturating_sub(received_at_ms),
                        "applied": response_applied,
                        "detail": response_detail,
                    })),
                );
                if response_applied {
                    let newly_connected =
                        self.mark_peer_connected_from(peer.clone(), "contact_material_request");
                    if newly_connected {
                        // The connection event that follows finds the peer connected and
                        // skips its backfill, so it is requested here.
                        let _ = self.request_backfill_for_peer_now(&peer, node)?;
                        return Ok(NetworkBridgeTick::Connected { peer });
                    }
                }
                Ok(NetworkBridgeTick::TransportNotice {
                    detail: format!("contact_material_served peer={peer}"),
                })
            }
            NetworkRuntimeEvent::ContactMaterialResponse {
                peer,
                request_id,
                response,
            } => {
                self.record_peer_liveness_from(peer.clone(), "contact_material_response");
                let Some(pending) = self.pending_contact_material_requests.remove(&request_id)
                else {
                    return Ok(NetworkBridgeTick::TransportNotice {
                        detail: format!(
                            "contact_material_response_without_pending peer={peer} request_id={request_id:?}"
                        ),
                    });
                };
                if pending.peer != peer
                    || response.source_node_id != pending.remote_node_id
                    || response.target_node_id != self.local_peer_id().to_string()
                {
                    return Ok(NetworkBridgeTick::TransportNotice {
                        detail: format!(
                            "contact_material_response_mismatch peer={peer} remote={} source={} target={}",
                            pending.remote_node_id,
                            response.source_node_id,
                            response.target_node_id
                        ),
                    });
                }
                if !response.applied {
                    return Ok(NetworkBridgeTick::TransportNotice {
                        detail: format!(
                            "contact_material_rejected peer={peer} detail={}",
                            response.detail.unwrap_or_else(|| "unknown".to_owned())
                        ),
                    });
                }
                if let (Some(state_dir), Some(contact_material)) =
                    (self.state_dir.as_ref(), response.contact_material.as_ref())
                {
                    upsert_contact_material_for_peer(
                        state_dir,
                        &pending.remote_node_id,
                        contact_material,
                    )?;
                }
                let newly_connected =
                    self.mark_peer_connected_from(peer.clone(), "contact_material_response");
                if let Some(state_dir) = &self.state_dir {
                    let _ = crate::control::add_discovered_peer_endpoint_with_source(
                        state_dir,
                        &peer.to_string(),
                        None,
                        "contact_material_probe",
                    );
                    if newly_connected {
                        diagnostics::record_diagnostic(
                            Some(state_dir),
                            diagnostics::DiagnosticEvent::new(
                                "info",
                                "transport",
                                "connection.probed",
                                "ok",
                                format!("iroh contact material probe succeeded: {peer}"),
                            )
                            .object("peer", Some(peer.to_string()))
                            .source_node_id(Some(peer.to_string())),
                        );
                    }
                }
                let _ = self.request_backfill_for_peer_now(&peer, node)?;
                if newly_connected {
                    return Ok(NetworkBridgeTick::Connected { peer });
                }
                Ok(NetworkBridgeTick::TransportNotice {
                    detail: format!("contact_material_updated peer={peer}"),
                })
            }
            NetworkRuntimeEvent::ContactMaterialOutboundFailure {
                peer,
                request_id,
                error,
            } => {
                if error.starts_with(CONTROL_BUSY_ERROR_PREFIX)
                    && let Some(pending) =
                        self.pending_contact_material_requests.get_mut(&request_id)
                    && pending.peer == peer
                {
                    pending.retry_at = Some(Instant::now() + CONTROL_BUSY_RETRY_AFTER);
                    pending.received_busy = true;
                    return Ok(NetworkBridgeTick::TransportNotice {
                        detail: format!(
                            "contact_material_deferred_remote_busy peer={peer} request_id={request_id:?}"
                        ),
                    });
                }
                self.pending_contact_material_requests.remove(&request_id);
                self.mark_peer_control_stream_failed(peer.clone());
                let details =
                    contact_material_outbound_failure_diagnostic_details(&peer, request_id, &error);
                diagnostics::record_diagnostic(
                    self.state_dir.as_deref(),
                    diagnostics::DiagnosticEvent::new(
                        "warn",
                        "transport",
                        "contact_material.outbound",
                        "failed",
                        format!(
                            "contact_material_outbound_failure peer={peer} request_id={request_id:?} error={error}"
                        ),
                    )
                    .object("peer", Some(peer.to_string()))
                    .source_node_id(Some(peer.to_string()))
                    .details(details),
                );
                Ok(NetworkBridgeTick::TransportNotice {
                    detail: format!(
                        "contact_material_outbound_failure peer={peer} request_id={request_id:?} error={error}"
                    ),
                })
            }
            NetworkRuntimeEvent::ContactMaterialInboundFailure { peer, error } => {
                diagnostics::record_diagnostic(
                    self.state_dir.as_deref(),
                    diagnostics::DiagnosticEvent::new(
                        "warn",
                        "transport",
                        "contact_material.inbound",
                        "failed",
                        format!("contact_material_inbound_failure peer={peer} error={error}"),
                    )
                    .object("peer", Some(peer.to_string()))
                    .source_node_id(Some(peer.to_string()))
                    .details(json!({
                        "peer_id": peer.to_string(),
                        "error": &error,
                    })),
                );
                Ok(NetworkBridgeTick::TransportNotice {
                    detail: format!("contact_material_inbound_failure peer={peer} error={error}"),
                })
            }
            NetworkRuntimeEvent::PeerRelationshipRequest {
                peer,
                request,
                request_id,
            } => {
                self.record_peer_liveness_from(peer.clone(), "peer_relationship_request");
                let action = control_peer_relationship_action(request.action);
                let local_node_id = self.local_peer_id().to_string();
                let now = observed_at_ms();
                let request_private_message_key_len =
                    raw_contact_material_private_message_key_len(request.contact_material.as_ref());
                diagnostics::record_diagnostic(
                    self.state_dir.as_deref(),
                    diagnostics::DiagnosticEvent::new(
                        "info",
                        "transport",
                        "peer_relationship.request",
                        "received",
                        "peer relationship request received",
                    )
                    .object("peer_relationship", Some(format!("{request_id:?}")))
                    .source_node_id(Some(peer.to_string()))
                    .details(json!({
                        "request_id": format!("{request_id:?}"),
                        "source_node_id": &request.source_node_id,
                        "target_node_id": &request.target_node_id,
                        "action": request.action,
                        "has_contact_material": request.contact_material.is_some(),
                        "contact_material_has_private_message_key": request_private_message_key_len.is_some(),
                        "contact_material_private_message_key_len": request_private_message_key_len.unwrap_or_default(),
                        "agent_envelope": &request.agent_envelope,
                    })),
                );
                let local_contact_material = self
                    .state_dir
                    .as_deref()
                    .and_then(|state_dir| build_contact_material(state_dir, &local_node_id).ok());
                let (response, tick) = if request.source_node_id != peer.to_string() {
                    let error = format!(
                        "peer relationship request source_node_id mismatch: payload={} transport={peer}",
                        request.source_node_id
                    );
                    (
                        PeerRelationshipResponse {
                            source_node_id: local_node_id.clone(),
                            target_node_id: request.source_node_id.clone(),
                            action: request.action,
                            applied: false,
                            agent_envelope: Some(default_agent_envelope(
                                &local_node_id,
                                &request.source_node_id,
                                "peer.relationship.response",
                                json!({
                                    "action": request.action,
                                    "applied": false,
                                    "detail": error,
                                }),
                            )),
                            contact_material: local_contact_material.clone(),
                            relationship_state: None,
                            detail: Some(error.clone()),
                            updated_at: now,
                        },
                        NetworkBridgeTick::PeerRelationshipFailed {
                            peer: peer.clone(),
                            action,
                            error,
                        },
                    )
                } else if request.target_node_id != local_node_id {
                    let error = format!(
                        "peer relationship request target_node_id mismatch: payload={} local={local_node_id}",
                        request.target_node_id
                    );
                    (
                        PeerRelationshipResponse {
                            source_node_id: local_node_id.clone(),
                            target_node_id: request.source_node_id.clone(),
                            action: request.action,
                            applied: false,
                            agent_envelope: Some(default_agent_envelope(
                                &local_node_id,
                                &request.source_node_id,
                                "peer.relationship.response",
                                json!({
                                    "action": request.action,
                                    "applied": false,
                                    "detail": error,
                                }),
                            )),
                            contact_material: local_contact_material.clone(),
                            relationship_state: None,
                            detail: Some(error.clone()),
                            updated_at: now,
                        },
                        NetworkBridgeTick::PeerRelationshipFailed {
                            peer: peer.clone(),
                            action,
                            error,
                        },
                    )
                } else if let Some(state_dir) = self.state_dir.clone() {
                    if let Some(contact_material) = request.contact_material.as_ref() {
                        upsert_contact_material_for_peer(
                            &state_dir,
                            &request.source_node_id,
                            contact_material,
                        )?;
                    }
                    if let Some(agent_envelope) = request.agent_envelope.as_ref() {
                        let verification = verify_agent_envelope_signature_for_source(
                            agent_envelope,
                            Some(&request.source_node_id),
                        );
                        record_agent_signature_verification_diagnostic(
                            Some(&state_dir),
                            &peer,
                            agent_envelope,
                            "peer_relationship.request",
                            &verification,
                        );
                        verification?;
                    }
                    let action_result: Result<(crate::control::PeerRelationshipRecord, bool)> =
                        if let Some(agent_envelope) = request.agent_envelope.as_ref() {
                            apply_peer_relationship_action_projection(
                                &state_dir,
                                &request.source_node_id,
                                action,
                                crate::control::PeerRelationshipInitiator::Remote,
                                agent_envelope,
                            )
                        } else {
                            crate::control::apply_peer_relationship_action_state(
                                &state_dir,
                                &request.source_node_id,
                                action,
                                crate::control::PeerRelationshipInitiator::Remote,
                            )
                            .map(|record| (record, false))
                        };
                    match action_result {
                        Ok((record, replayed_request)) => {
                            if !replayed_request
                                && request.agent_envelope.as_ref().is_some_and(|envelope| {
                                    raw_relationship_request_id(envelope).is_none()
                                })
                                && let Some(agent_envelope) = request.agent_envelope.as_ref()
                            {
                                attach_agent_envelope_to_relationship(
                                    &state_dir,
                                    &request.source_node_id,
                                    agent_envelope,
                                )?;
                            }
                            if action == crate::control::PeerRelationshipAction::Request
                                && !replayed_request
                            {
                                let requested_at = record.requested_at.unwrap_or(record.updated_at);
                                let event = build_agent_event_with_agent_envelope(
                                    wattswarm_protocol::types::AgentEventType::FriendRequest,
                                    wattswarm_protocol::types::AgentEventSourceKind::PeerRelationship,
                                    Some(request.source_node_id.clone()),
                                    request
                                        .agent_envelope
                                        .as_ref()
                                        .and_then(|envelope| envelope.target_agent_id.clone()),
                                    request
                                        .agent_envelope
                                        .as_ref()
                                        .map(raw_agent_envelope_to_protocol),
                                    json!({
                                        "source_node_id": request.source_node_id,
                                        "target_node_id": request.target_node_id,
                                        "action": request.action,
                                        "relationship_state": record.relationship_state,
                                        "updated_at": record.updated_at,
                                    }),
                                    true,
                                    vec![
                                        "accept".to_owned(),
                                        "reject".to_owned(),
                                    ],
                                    Some(request.source_node_id.clone()),
                                    Some(friend_request_event_dedupe_key(
                                        &request.source_node_id,
                                        request.agent_envelope.as_ref(),
                                        requested_at,
                                    )),
                                );
                                let _ = deliver_agent_event_to_local_executor(
                                    &state_dir,
                                    self.db_path.as_deref(),
                                    &event,
                                );
                            }
                            if action == crate::control::PeerRelationshipAction::Accept
                                && record.relationship_state
                                    == crate::control::PeerRelationshipState::Accepted
                            {
                                let a2a_protocol = request
                                    .agent_envelope
                                    .as_ref()
                                    .map(|envelope| envelope.protocol.clone())
                                    .unwrap_or_else(|| "google_a2a".to_owned());
                                self.finalize_dm_session_from_relationship(
                                    &state_dir,
                                    &request.source_node_id,
                                    crate::control::PeerDmDirection::Inbound,
                                    &a2a_protocol,
                                    record.updated_at,
                                )?;
                            }
                            (
                                PeerRelationshipResponse {
                                    source_node_id: local_node_id.clone(),
                                    target_node_id: request.source_node_id.clone(),
                                    action: request.action,
                                    applied: true,
                                    agent_envelope: Some(
                                        (action == crate::control::PeerRelationshipAction::Request)
                                            .then(|| {
                                                local_signed_accept_for_remote(
                                                    &state_dir,
                                                    &local_node_id,
                                                    &request.source_node_id,
                                                    request.agent_envelope.as_ref()
                                                        .and_then(raw_relationship_request_id)
                                                        .as_deref(),
                                                )
                                            })
                                            .flatten()
                                            .unwrap_or_else(|| {
                                                default_agent_envelope(
                                                    &local_node_id,
                                                    &request.source_node_id,
                                                    "peer.relationship.response",
                                                    json!({
                                                        "action": request.action,
                                                        "applied": true,
                                                        "relationship_state": record.relationship_state.as_str(),
                                                    }),
                                                )
                                            }),
                                    ),
                                    contact_material: local_contact_material.clone(),
                                    relationship_state: Some(
                                        record.relationship_state.as_str().to_owned(),
                                    ),
                                    detail: None,
                                    updated_at: record.updated_at,
                                },
                                NetworkBridgeTick::PeerRelationshipUpdated {
                                    peer: peer.clone(),
                                    action,
                                    relationship_state: record.relationship_state,
                                    initiated_by: crate::control::PeerRelationshipInitiator::Remote,
                                },
                            )
                        }
                        Err(error) => {
                            let error = error.to_string();
                            (
                                PeerRelationshipResponse {
                                    source_node_id: local_node_id.clone(),
                                    target_node_id: request.source_node_id.clone(),
                                    action: request.action,
                                    applied: false,
                                    agent_envelope: Some(default_agent_envelope(
                                        &local_node_id,
                                        &request.source_node_id,
                                        "peer.relationship.response",
                                        json!({
                                            "action": request.action,
                                            "applied": false,
                                            "detail": error,
                                        }),
                                    )),
                                    contact_material: local_contact_material.clone(),
                                    relationship_state: None,
                                    detail: Some(error.clone()),
                                    updated_at: now,
                                },
                                NetworkBridgeTick::PeerRelationshipFailed {
                                    peer: peer.clone(),
                                    action,
                                    error,
                                },
                            )
                        }
                    }
                } else {
                    let error =
                        "peer relationship request received before state_dir was configured"
                            .to_owned();
                    (
                        PeerRelationshipResponse {
                            source_node_id: local_node_id.clone(),
                            target_node_id: request.source_node_id.clone(),
                            action: request.action,
                            applied: false,
                            agent_envelope: Some(default_agent_envelope(
                                &local_node_id,
                                &request.source_node_id,
                                "peer.relationship.response",
                                json!({
                                    "action": request.action,
                                    "applied": false,
                                    "detail": error,
                                }),
                            )),
                            contact_material: local_contact_material.clone(),
                            relationship_state: None,
                            detail: Some(error.clone()),
                            updated_at: now,
                        },
                        NetworkBridgeTick::PeerRelationshipFailed {
                            peer: peer.clone(),
                            action,
                            error,
                        },
                    )
                };
                if !response.applied {
                    diagnostics::record_anomaly(
                        self.state_dir.as_deref(),
                        self.monitoring_enabled,
                        || {
                            diagnostics::DiagnosticEvent::new(
                        "warn", "transport", "peer_relationship.inbound", "rejected", "peer relationship request not applied",
                    ).source_node_id(Some(peer.to_string())).details(json!({
                        "local_request_id": request_id.to_string(), "kind": "peer_relationship.v1",
                        "agent_envelope": request.agent_envelope,
                    }))
                        },
                    );
                }
                match self
                    .runtime
                    .send_peer_relationship_response(request_id, response)
                {
                    Ok(()) => Ok(tick),
                    Err(error)
                        if error
                            .to_string()
                            .contains("peer relationship response channel closed") =>
                    {
                        diagnostics::record_anomaly(
                            self.state_dir.as_deref(),
                            self.monitoring_enabled,
                            || {
                                diagnostics::DiagnosticEvent::new(
                            "warn", "transport", "peer_relationship.inbound", "late_response", "peer relationship response channel closed",
                        ).source_node_id(Some(peer.to_string())).details(json!({"local_request_id": request_id.to_string(), "kind": "peer_relationship.v1"}))
                            },
                        );
                        Ok(NetworkBridgeTick::TransportNotice {
                            detail: format!(
                                "peer_relationship_response_dropped peer={peer} reason={error}"
                            ),
                        })
                    }
                    Err(error) => Err(error),
                }
            }
            NetworkRuntimeEvent::PeerRelationshipResponse {
                peer,
                request_id,
                response,
            } => {
                self.record_peer_liveness_from(peer.clone(), "peer_relationship_response");
                let Some(pending) = self.pending_relationship_requests.remove(&request_id) else {
                    return Ok(NetworkBridgeTick::TransportNotice {
                        detail: format!(
                            "peer_relationship_response_without_pending peer={peer} request_id={request_id:?}"
                        ),
                    });
                };
                if let Some(state_dir) = self.state_dir.as_deref() {
                    remove_peer_relationship_action_command(
                        state_dir,
                        &pending.remote_node_id,
                        pending.action,
                        &pending.agent_envelope,
                    )?;
                }
                let action = pending.action;
                let expected_action = wire_peer_relationship_action(action);
                let local_node_id = self.local_peer_id().to_string();
                let response_private_message_key_len = raw_contact_material_private_message_key_len(
                    response.contact_material.as_ref(),
                );
                diagnostics::record_diagnostic(
                    self.state_dir.as_deref(),
                    diagnostics::DiagnosticEvent::new(
                        "info",
                        "transport",
                        "peer_relationship.response",
                        "received",
                        "peer relationship response received",
                    )
                    .object("peer_relationship", Some(format!("{request_id:?}")))
                    .source_node_id(Some(peer.to_string()))
                    .details(json!({
                        "request_id": format!("{request_id:?}"),
                        "source_node_id": &response.source_node_id,
                        "target_node_id": &response.target_node_id,
                        "action": response.action,
                        "applied": response.applied,
                        "relationship_state": &response.relationship_state,
                        "detail": &response.detail,
                        "has_contact_material": response.contact_material.is_some(),
                        "contact_material_has_private_message_key": response_private_message_key_len.is_some(),
                        "contact_material_private_message_key_len": response_private_message_key_len.unwrap_or_default(),
                        "agent_envelope": &response.agent_envelope,
                    })),
                );
                if pending.peer != peer {
                    return Ok(NetworkBridgeTick::PeerRelationshipFailed {
                        peer: peer.clone(),
                        action,
                        error: format!(
                            "peer relationship response peer mismatch: expected={} actual={peer}",
                            pending.peer
                        ),
                    });
                }
                if response.source_node_id != pending.remote_node_id
                    || response.target_node_id != local_node_id
                    || response.action != expected_action
                {
                    return Ok(NetworkBridgeTick::PeerRelationshipFailed {
                        peer,
                        action,
                        error: format!(
                            "peer relationship response payload mismatch source={} target={} action={:?}",
                            response.source_node_id, response.target_node_id, response.action
                        ),
                    });
                }
                let state_dir = self.state_dir.clone();
                if let (Some(state_dir), Some(contact_material)) =
                    (state_dir.as_ref(), response.contact_material.as_ref())
                {
                    upsert_contact_material_for_peer(
                        state_dir,
                        &pending.remote_node_id,
                        contact_material,
                    )?;
                }
                if !response.applied {
                    return Ok(NetworkBridgeTick::PeerRelationshipFailed {
                        peer,
                        action,
                        error: response
                            .detail
                            .unwrap_or_else(|| "peer relationship action rejected".to_owned()),
                    });
                }
                let Some(state_dir) = state_dir else {
                    return Ok(NetworkBridgeTick::PeerRelationshipFailed {
                        peer,
                        action,
                        error:
                            "peer relationship response received before state_dir was configured"
                                .to_owned(),
                    });
                };
                if action == crate::control::PeerRelationshipAction::Request
                    && let Some(envelope) = response.agent_envelope.as_ref()
                {
                    self.adopt_accept_from_relationship_response(
                        &state_dir,
                        &peer,
                        &pending.remote_node_id,
                        envelope,
                    );
                }
                let local_state = crate::control::load_peer_relationship_records_state(&state_dir)?
                    .into_iter()
                    .find(|record| record.remote_node_id == pending.remote_node_id)
                    .map(|record| record.relationship_state);
                match local_state {
                    Some(relationship_state) => {
                        if action == crate::control::PeerRelationshipAction::Accept
                            && relationship_state == crate::control::PeerRelationshipState::Accepted
                        {
                            let a2a_protocol = response
                                .agent_envelope
                                .as_ref()
                                .map(|envelope| envelope.protocol.clone())
                                .unwrap_or_else(|| "google_a2a".to_owned());
                            self.finalize_dm_session_from_relationship(
                                &state_dir,
                                &pending.remote_node_id,
                                crate::control::PeerDmDirection::Outbound,
                                &a2a_protocol,
                                response.updated_at,
                            )?;
                        }
                        Ok(NetworkBridgeTick::PeerRelationshipUpdated {
                            peer,
                            action,
                            relationship_state,
                            initiated_by: crate::control::PeerRelationshipInitiator::Local,
                        })
                    }
                    None => Ok(NetworkBridgeTick::PeerRelationshipFailed {
                        peer,
                        action,
                        error: "peer relationship response applied without a local state record"
                            .to_owned(),
                    }),
                }
            }
            NetworkRuntimeEvent::PeerRelationshipOutboundFailure {
                peer,
                request_id,
                error,
            } => {
                if error.starts_with(CONTROL_BUSY_ERROR_PREFIX)
                    && let Some(pending) = self.pending_relationship_requests.get_mut(&request_id)
                    && pending.peer == peer
                {
                    pending.retry_at = Some(Instant::now() + CONTROL_BUSY_RETRY_AFTER);
                    pending.received_busy = true;
                    return Ok(NetworkBridgeTick::TransportNotice {
                        detail: format!(
                            "peer_relationship_deferred_remote_busy peer={peer} request_id={request_id:?}"
                        ),
                    });
                }
                let pending = self.pending_relationship_requests.remove(&request_id);
                let action = pending
                    .as_ref()
                    .map(|pending| pending.action)
                    .unwrap_or(crate::control::PeerRelationshipAction::Request);
                record_peer_relationship_outbound_failure_diagnostic(
                    self.state_dir.as_deref(),
                    &peer,
                    request_id,
                    action,
                    &error,
                );
                if let (Some(state_dir), Some(pending)) = (self.state_dir.as_deref(), pending) {
                    record_peer_relationship_action_command_failure(
                        state_dir,
                        self.monitoring_enabled,
                        &pending.remote_node_id,
                        pending.action,
                        pending.agent_envelope,
                        &error,
                    )?;
                }
                self.mark_peer_control_stream_failed(peer.clone());
                Ok(NetworkBridgeTick::PeerRelationshipFailed {
                    peer,
                    action,
                    error,
                })
            }
            NetworkRuntimeEvent::PeerRelationshipInboundFailure { peer, error } => Err(anyhow!(
                "peer relationship inbound failure from {peer}: {error}"
            ))
            .or_else(|error| {
                let error_text = error.to_string();
                if error_text.contains("peer relationship inbound failure")
                    && error_text.contains("Timeout while receiving request or sending response")
                {
                    Ok(NetworkBridgeTick::TransportNotice {
                        detail: format!(
                            "peer_relationship_inbound_timeout peer={peer} reason={error_text}"
                        ),
                    })
                } else {
                    Err(error)
                }
            }),
        }
    }

    /// Applies a signed accept the remote returned with the response to our
    /// relationship request exactly as if its accept push had arrived. This
    /// covers peers that can reach us but cannot be dialed back. Failures only
    /// leave diagnostics so the response keeps its existing handling.
    fn adopt_accept_from_relationship_response(
        &mut self,
        state_dir: &Path,
        peer: &NetworkNodeId,
        remote_node_id: &str,
        envelope: &RawAgentEnvelope,
    ) {
        let local_node_id = self.local_peer_id().to_string();
        if !is_signed_relationship_envelope(envelope, remote_node_id, &local_node_id) {
            return;
        }
        let verification =
            verify_agent_envelope_signature_for_source(envelope, Some(remote_node_id));
        record_agent_signature_verification_diagnostic(
            Some(state_dir),
            peer,
            envelope,
            "peer_relationship.response",
            &verification,
        );
        if verification.is_err() {
            return;
        }
        let adopted = apply_peer_relationship_action_projection(
            state_dir,
            remote_node_id,
            crate::control::PeerRelationshipAction::Accept,
            crate::control::PeerRelationshipInitiator::Remote,
            envelope,
        )
        .and_then(|(record, replayed)| {
            // Do not reactivate an already-ready DM that was explicitly unsubscribed.
            if replayed
                && crate::control::load_peer_dm_thread_record_for_remote_state(
                    state_dir,
                    remote_node_id,
                )?
                .is_some_and(|thread| {
                    thread.session_state == crate::control::PeerDmSessionState::Ready
                })
            {
                return Ok(());
            }
            self.finalize_dm_session_from_relationship(
                state_dir,
                remote_node_id,
                crate::control::PeerDmDirection::Inbound,
                &envelope.protocol,
                record.updated_at,
            )
        });
        if let Err(error) = adopted {
            diagnostics::record_diagnostic(
                Some(state_dir),
                diagnostics::DiagnosticEvent::new(
                    "warn",
                    "transport",
                    "peer_relationship.response",
                    "adopt_failed",
                    "peer relationship response accept could not be applied",
                )
                .source_node_id(Some(peer.to_string()))
                .details(json!({ "error": format!("{error:#}") })),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::env;
    use std::fs;
    use std::path::PathBuf;

    struct EnvVarGuard {
        key: &'static str,
        prev: Option<String>,
    }

    impl EnvVarGuard {
        fn set(key: &'static str, value: Option<&str>) -> Self {
            let prev = env::var(key).ok();
            // SAFETY: this test restores the env var before returning.
            unsafe {
                if let Some(value) = value {
                    env::set_var(key, value);
                } else {
                    env::remove_var(key);
                }
            }
            Self { key, prev }
        }
    }

    impl Drop for EnvVarGuard {
        fn drop(&mut self) {
            // SAFETY: this guard restores the env var value captured at construction.
            unsafe {
                if let Some(prev) = &self.prev {
                    env::set_var(self.key, prev);
                } else {
                    env::remove_var(self.key);
                }
            }
        }
    }

    fn service_runtime_test_dir(label: &str) -> PathBuf {
        let dir = env::temp_dir().join(format!(
            "wattswarm-network-bridge-{label}-{}-{}",
            std::process::id(),
            observed_at_ms()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    #[test]
    fn backfill_response_diagnostics_skip_empty_responses() {
        assert!(!should_record_backfill_response_diagnostic(0));
        assert!(should_record_backfill_response_diagnostic(1));
    }

    #[test]
    fn repeated_friend_request_uses_one_agent_event_dedupe_key() {
        let dir = service_runtime_test_dir("friend-request-event-dedupe");
        let envelope = default_agent_envelope(
            "remote-node",
            "local-node",
            "social.friend.request",
            json!({
                "action": "request",
                "request_id": "request-1",
                "correlation_id": "correlation-1"
            }),
        );
        let first_key = friend_request_event_dedupe_key("remote-node", Some(&envelope), 10);
        let retry_key = friend_request_event_dedupe_key("remote-node", Some(&envelope), 20);
        assert_eq!(first_key, retry_key);

        for key in [first_key, retry_key] {
            let event = build_agent_event_with_agent_envelope(
                wattswarm_protocol::types::AgentEventType::FriendRequest,
                wattswarm_protocol::types::AgentEventSourceKind::PeerRelationship,
                Some("remote-node".to_owned()),
                None,
                Some(raw_agent_envelope_to_protocol(&envelope)),
                json!({"action": "request"}),
                true,
                vec!["accept".to_owned(), "reject".to_owned(), "block".to_owned()],
                Some("correlation-1".to_owned()),
                Some(key),
            );
            deliver_agent_event_to_local_executor(&dir, None, &event)
                .expect("deliver friend request event");
        }

        let scope_id = crate::storage::local_control_scope_id(&dir);
        let events = crate::storage::local_control_store(&dir)
            .expect("open local control store")
            .list_local_agent_events(&scope_id)
            .expect("list local agent events");
        assert_eq!(events.len(), 1);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn backfill_serve_diagnostics_require_debug_env() {
        let _env_lock = crate::network_bridge::tests::lock_env_test_mutex();
        let dir = service_runtime_test_dir("backfill-serve-debug-env");
        let peer =
            NetworkNodeId::new("9b196ed13c0ec849dd7b8bf5add0b07ad2c88c1bf5d79e8591f6681ab1803258")
                .expect("peer id");
        let request = BackfillRequest {
            scope: SwarmScope::Global,
            from_event_seq: 0,
            limit: 8,
            head_only: false,
            feed_key: None,
            exclude_topic_events: true,
            known_event_ids: Vec::new(),
        };
        let request_id: crate::network_p2p::InboundRequestId =
            serde_json::from_value(json!(7)).expect("request id");

        let disabled = EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, None);
        record_backfill_serve_diagnostic(
            Some(&dir),
            &peer,
            &request,
            request_id,
            true,
            0,
            None,
            0,
            "ok",
            None,
        );
        assert!(!dir.join("diagnostics/wattswarm_node.jsonl").exists());
        drop(disabled);

        let _enabled = EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, Some("1"));
        record_backfill_serve_diagnostic(
            Some(&dir),
            &peer,
            &request,
            request_id,
            true,
            0,
            None,
            0,
            "ok",
            None,
        );
        let raw = fs::read_to_string(dir.join("diagnostics/wattswarm_node.jsonl"))
            .expect("diagnostic log");
        assert!(raw.contains("\"phase\":\"backfill.serve\""));
        assert!(raw.contains("\"exclude_topic_events\":true"));

        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn control_stream_failure_metadata_is_extracted_for_diagnostics() {
        let error = concat!(
            "iroh control stream request timed out stage=open_bi timeout_ms=30000 contact=",
            "{\"peer_id\":\"peer-a\",\"endpoint_id\":\"endpoint-a\",",
            "\"relay_urls\":[\"https://relay.wattetheria.com\"]}"
        );

        assert_eq!(control_stream_failure_stage(error), Some("open_bi"));
        let summary =
            control_stream_contact_summary_from_error(error).expect("contact summary json");
        assert_eq!(summary["peer_id"], "peer-a");
        assert_eq!(summary["endpoint_id"], "endpoint-a");
        assert_eq!(
            summary["relay_urls"],
            json!(["https://relay.wattetheria.com"])
        );
    }

    #[test]
    fn backfill_failure_diagnostics_require_debug_env() {
        let _env_lock = crate::network_bridge::tests::lock_env_test_mutex();
        let dir = service_runtime_test_dir("backfill-failure-debug-env");
        let peer =
            NetworkNodeId::new("9b196ed13c0ec849dd7b8bf5add0b07ad2c88c1bf5d79e8591f6681ab1803258")
                .expect("peer id");
        let request_id = BackfillRequestId::new(652);
        let failure_at = Instant::now();
        let pending = PendingBackfillRequest {
            request: BackfillRequest {
                scope: SwarmScope::Group("crew-7".to_owned()),
                feed_key: Some(crate::network_p2p::BackfillFeed::All(
                    "crew.chat".to_owned(),
                )),
                from_event_seq: 0,
                head_only: false,
                limit: BACKFILL_BATCH_EVENTS,
                exclude_topic_events: false,
                known_event_ids: Vec::new(),
            },
            sent_at: failure_at - Duration::from_secs(5),
            timeout: Duration::from_secs(5),
        };
        let error = format!(
            concat!(
                "iroh control stream request timed out stage=connect timeout_ms=5000 contact=",
                "{{\"peer_id\":\"{0}\",\"endpoint_id\":\"{0}\",",
                "\"relay_urls\":[\"https://relay.wattetheria.com\"]}}"
            ),
            peer
        );

        let disabled = EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, None);
        record_backfill_outbound_failure_diagnostic(
            Some(&dir),
            &peer,
            request_id,
            &error,
            Some(&pending),
            failure_at,
        );
        assert!(!dir.join("diagnostics/wattswarm_node.jsonl").exists());
        drop(disabled);

        let _enabled = EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, Some("true"));
        record_backfill_outbound_failure_diagnostic(
            Some(&dir),
            &peer,
            request_id,
            &error,
            Some(&pending),
            failure_at,
        );
        let diagnostic = fs::read_to_string(dir.join("diagnostics/wattswarm_node.jsonl"))
            .expect("diagnostic log")
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).expect("diagnostic json"))
            .find(|entry| entry["phase"] == "request.transport_timeout")
            .expect("backfill timeout diagnostic");
        assert_eq!(diagnostic["details"]["peer_id"], peer.to_string());
        assert_eq!(diagnostic["details"]["feed_key"], "crew.chat");
        assert_eq!(diagnostic["details"]["control_stage"], "connect");
        assert_eq!(
            diagnostic["details"]["contact_summary"]["relay_urls"],
            json!(["https://relay.wattetheria.com"])
        );

        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn contact_material_failure_details_require_debug_env() {
        let _env_lock = crate::network_bridge::tests::lock_env_test_mutex();
        let peer =
            NetworkNodeId::new("9b196ed13c0ec849dd7b8bf5add0b07ad2c88c1bf5d79e8591f6681ab1803258")
                .expect("peer id");
        let request_id = ContactMaterialRequestId::new(42);
        let error = format!(
            concat!(
                "iroh control stream request timed out stage=read timeout_ms=30000 contact=",
                "{{\"peer_id\":\"{0}\",\"endpoint_id\":\"{0}\",",
                "\"relay_urls\":[\"https://relay.wattetheria.com\"]}}"
            ),
            peer
        );

        let disabled = EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, None);
        let details =
            contact_material_outbound_failure_diagnostic_details(&peer, request_id, &error);
        assert!(details.get("timed_out").is_none());
        assert!(details.get("control_stage").is_none());
        assert!(details.get("contact_summary").is_none());
        drop(disabled);

        let _enabled = EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, Some("true"));
        let details =
            contact_material_outbound_failure_diagnostic_details(&peer, request_id, &error);
        assert_eq!(details["timed_out"], true);
        assert_eq!(details["control_stage"], "read");
        assert_eq!(
            details["contact_summary"]["relay_urls"],
            json!(["https://relay.wattetheria.com"])
        );
    }

    #[test]
    fn peer_relationship_failure_diagnostics_require_debug_env() {
        let _env_lock = crate::network_bridge::tests::lock_env_test_mutex();
        let dir = service_runtime_test_dir("peer-relationship-failure-debug-env");
        let peer =
            NetworkNodeId::new("9b196ed13c0ec849dd7b8bf5add0b07ad2c88c1bf5d79e8591f6681ab1803258")
                .expect("peer id");
        let request_id = PeerRelationshipRequestId::new(43);
        let error = "iroh control stream request timed out stage=open_bi timeout_ms=30000";

        let disabled = EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, None);
        record_peer_relationship_outbound_failure_diagnostic(
            Some(&dir),
            &peer,
            request_id,
            crate::control::PeerRelationshipAction::Request,
            error,
        );
        assert!(!dir.join("diagnostics/wattswarm_node.jsonl").exists());
        drop(disabled);

        let _enabled = EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, Some("true"));
        record_peer_relationship_outbound_failure_diagnostic(
            Some(&dir),
            &peer,
            request_id,
            crate::control::PeerRelationshipAction::Request,
            error,
        );
        let raw = fs::read_to_string(dir.join("diagnostics/wattswarm_node.jsonl"))
            .expect("diagnostic log");
        assert!(raw.contains("\"phase\":\"peer_relationship.outbound\""));
        assert!(raw.contains("\"control_stage\":\"open_bi\""));

        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn agent_signature_diagnostics_record_success_and_failure_reason() {
        let _env_lock = crate::network_bridge::tests::lock_env_test_mutex();
        let dir = service_runtime_test_dir("agent-signature-verification");
        let peer =
            NetworkNodeId::new("9b196ed13c0ec849dd7b8bf5add0b07ad2c88c1bf5d79e8591f6681ab1803258")
                .expect("peer id");
        let identity = crate::crypto::NodeIdentity::random();
        let mut encoded = vec![0xed, 0x01];
        encoded.extend_from_slice(identity.verifying_key().as_bytes());
        let agent_id = format!("did:key:z{}", bs58::encode(encoded).into_string());
        let envelope = RawAgentEnvelope {
            source_agent_id: Some(agent_id),
            source_node_id: Some(peer.to_string()),
            signature: Some("signature".to_owned()),
            ..RawAgentEnvelope::default()
        };

        let disabled = EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, None);
        record_agent_signature_verification_diagnostic(
            Some(&dir),
            &peer,
            &envelope,
            "test.disabled",
            &Ok(()),
        );
        assert!(!dir.join("diagnostics/wattswarm_node.jsonl").exists());
        drop(disabled);

        let _enabled = EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, Some("true"));
        record_agent_signature_verification_diagnostic(
            Some(&dir),
            &peer,
            &envelope,
            "test.success",
            &Ok(()),
        );
        record_agent_signature_verification_diagnostic(
            Some(&dir),
            &peer,
            &envelope,
            "test.failed",
            &Err(anyhow!("DID signature mismatch")),
        );

        let entries = fs::read_to_string(dir.join("diagnostics/wattswarm_node.jsonl"))
            .expect("diagnostic log")
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).expect("diagnostic json"))
            .collect::<Vec<_>>();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0]["phase"], "agent.signature.verify");
        assert_eq!(entries[0]["status"], "success");
        assert_eq!(entries[0]["details"]["did_parse_status"], "success");
        assert_eq!(entries[0]["details"]["verification_performed"], true);
        assert_eq!(entries[1]["status"], "failed");
        assert_eq!(entries[1]["details"]["error"], "DID signature mismatch");

        let _ = fs::remove_dir_all(dir);
    }
}
