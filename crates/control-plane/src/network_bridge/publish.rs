use super::*;

const AUTO_PUBLISH_BATCH_LIMIT: usize = 64;

pub(super) fn record_publish_outcome(
    service: &NetworkBridgeService,
    event: &crate::types::Event,
    seq: u64,
    scope: Option<&SwarmScope>,
    status: &'static str,
    reason: &'static str,
) {
    if !service.monitoring_enabled {
        return;
    }
    let normal_filter = matches!(
        reason,
        "remote_author"
            | "not_syncable"
            | "not_public_global_control"
            | "no_subscription_scope"
            | "subscription_no_peers"
    );
    let debug = status == "published" || normal_filter;
    let mut details = json!({"seq": seq, "kind": format!("{:?}", event.event_kind),
        "task_id": event.task_id, "reason": reason});
    if let Some(envelope) = event_payload_agent_envelope(&event.payload)
        && let Some(message) = envelope.get("message_json").and_then(Value::as_str)
        && let Ok(message) = serde_json::from_str::<Value>(message)
    {
        for key in ["message_id", "request_id"] {
            if let Some(value) = message.get(key).filter(|value| value.is_string()) {
                details[key] = value.clone();
            }
        }
    }
    if let crate::types::EventPayload::TopicMessagePosted(payload) = &event.payload {
        details["feed_key"] = json!(payload.feed_key);
    }
    let mut observation = diagnostics::DiagnosticEvent::new(
        if debug { "debug" } else { "warn" },
        "gossip",
        "publish.pipeline",
        status,
        "local event publication outcome",
    )
    .event_id(event.event_id.clone())
    .source_node_id(Some(event.author_node_id.clone()))
    .details(details);
    if let Some(scope) = scope {
        observation = observation.scope(scope);
    }
    if debug {
        diagnostics::record_debug(
            service.state_dir.as_deref(),
            service.monitoring_enabled,
            || observation,
        );
    } else {
        diagnostics::record_anomaly(
            service.state_dir.as_deref(),
            service.monitoring_enabled,
            || observation,
        );
    }
}

fn observe_auxiliary_publish(
    service: &NetworkBridgeService,
    event: &crate::types::Event,
    seq: u64,
    scope: &SwarmScope,
    reason: &'static str,
    result: Result<()>,
) {
    if result.is_err() {
        record_publish_outcome(service, event, seq, Some(scope), "failed", reason);
    }
}

fn is_high_frequency_global_event(payload: &crate::types::EventPayload) -> bool {
    payload.dissemination_layer() == crate::types::TaskDisseminationLayer::Process
}

#[derive(Debug, Clone)]
pub(super) struct GlobalPublishRateGuard {
    window_started_at: Instant,
    high_frequency_events_in_window: usize,
}

impl GlobalPublishRateGuard {
    pub(super) fn new(now: Instant) -> Self {
        Self {
            window_started_at: now,
            high_frequency_events_in_window: 0,
        }
    }

    pub(super) fn allow(&mut self, scope: &SwarmScope, event: &crate::types::Event) -> bool {
        if *scope != SwarmScope::Global || !is_high_frequency_global_event(&event.payload) {
            return true;
        }
        let now = Instant::now();
        if now.duration_since(self.window_started_at) >= GLOBAL_HIGH_FREQUENCY_WINDOW {
            self.window_started_at = now;
            self.high_frequency_events_in_window = 0;
        }
        if self.high_frequency_events_in_window >= GLOBAL_HIGH_FREQUENCY_LIMIT {
            return false;
        }
        self.high_frequency_events_in_window += 1;
        true
    }
}

pub fn publish_pending_scoped_updates(
    service: &mut NetworkBridgeService,
    node: &Node,
    local_node_id: &str,
    from_event_seq: u64,
) -> Result<u64> {
    if node.store.is_node_network_banned(local_node_id)? {
        diagnostics::record_anomaly(
            service.state_dir.as_deref(),
            service.monitoring_enabled,
            || {
                diagnostics::DiagnosticEvent::new(
                    "warn",
                    "gossip",
                    "publish.pipeline",
                    "deferred",
                    "local node network banned",
                )
                .source_node_id(Some(local_node_id.to_owned()))
                .details(json!({"reason": "network_banned", "cursor": from_event_seq}))
            },
        );
        return Ok(from_event_seq);
    }
    let rows = node
        .store
        .load_events_page(from_event_seq, AUTO_PUBLISH_BATCH_LIMIT)?;
    let mut last_published_seq = from_event_seq;
    let local_node_penalized = node.store.is_node_penalized(local_node_id)?;
    let publish_summaries = super::should_publish_summaries(node.head_seq()?, from_event_seq);
    for (seq, event) in rows {
        if event.author_node_id != local_node_id {
            record_publish_outcome(service, &event, seq, None, "skipped", "remote_author");
            last_published_seq = seq;
            continue;
        }
        if !super::should_sync_event(node, &event)? {
            record_publish_outcome(service, &event, seq, None, "skipped", "not_syncable");
            last_published_seq = seq;
            continue;
        }
        let Some(route) = super::event_transport_route(node, &event)? else {
            record_publish_outcome(service, &event, seq, None, "skipped", "no_transport_route");
            last_published_seq = seq;
            continue;
        };
        let scope = route.scope.clone();
        if scope == SwarmScope::Global && !route.public_global_control {
            record_publish_outcome(
                service,
                &event,
                seq,
                Some(&scope),
                "skipped",
                "not_public_global_control",
            );
            last_published_seq = seq;
            continue;
        }
        if let crate::types::EventPayload::FeedSubscriptionUpdated(payload) = &event.payload
            && payload.subscriber_node_id == local_node_id
        {
            service.subscriptions_dirty = true;
            let Some(subscription_scope) = super::feed_subscription_target_scope(payload) else {
                record_publish_outcome(
                    service,
                    &event,
                    seq,
                    Some(&scope),
                    "skipped",
                    "no_subscription_scope",
                );
                last_published_seq = seq;
                continue;
            };
            let gossip_kinds = super::feed_subscription_gossip_kinds(&payload.gossip_kinds);
            if payload.active {
                service.subscribe_scope_kinds(&subscription_scope, &gossip_kinds)?;
            } else if !super::node_has_active_subscription_scope_kinds(
                node,
                local_node_id,
                &subscription_scope,
                &gossip_kinds,
            )? {
                service.unsubscribe_scope_kinds(&subscription_scope, &gossip_kinds)?;
            }
        }
        if let crate::types::EventPayload::TopicMessagePosted(payload) = &event.payload {
            super::maybe_record_topic_cursor(
                node,
                local_node_id,
                &payload.feed_key,
                &scope,
                seq,
                event.created_at,
            )?;
        }
        let is_local_subscription_control_event = matches!(
            &event.payload,
            crate::types::EventPayload::FeedSubscriptionUpdated(_)
        );
        let publish_result = if matches!(
            &event.payload,
            crate::types::EventPayload::TopicMessagePosted(_)
        ) {
            service.publish_chat_for_scope(&scope, event.clone())
        } else {
            service.publish_event_for_scope(&scope, event.clone())
        };
        match publish_result {
            Ok(()) => {
                let mut details = event_diagnostic_details(&event);
                details.insert("seq".to_owned(), json!(seq));
                details.insert("route_address".to_owned(), json!(route.address));
                diagnostics::record_diagnostic(
                    service.state_dir.as_deref(),
                    diagnostics::DiagnosticEvent::new(
                        "info",
                        "gossip",
                        "publish.event",
                        "ok",
                        format!("published local event: {:?}", event.event_kind),
                    )
                    .event_id(event.event_id.clone())
                    .object("task", event.task_id.clone())
                    .source_node_id(Some(event.author_node_id.clone()))
                    .scope(&scope)
                    .details(Value::Object(details)),
                );
                record_publish_outcome(service, &event, seq, Some(&scope), "published", "ok");
                service.record_scope_event_published(&scope);
                last_published_seq = seq;
            }
            Err(err)
                if err.to_string().contains("NoPeersSubscribedToTopic")
                    && is_local_subscription_control_event =>
            {
                diagnostics::record_diagnostic(
                    service.state_dir.as_deref(),
                    diagnostics::DiagnosticEvent::new(
                        "warn",
                        "gossip",
                        "publish.event",
                        "skipped",
                        "local subscription control event had no subscribed peers",
                    )
                    .event_id(event.event_id.clone())
                    .object("task", event.task_id.clone())
                    .source_node_id(Some(event.author_node_id.clone()))
                    .scope(&scope)
                    .details(json!({
                        "seq": seq,
                        "event_kind": format!("{:?}", event.event_kind),
                        "error": err.to_string(),
                    })),
                );
                record_publish_outcome(
                    service,
                    &event,
                    seq,
                    Some(&scope),
                    "skipped",
                    "subscription_no_peers",
                );
                last_published_seq = seq;
                continue;
            }
            Err(err) if err.to_string().contains("NoPeersSubscribedToTopic") => {
                diagnostics::record_diagnostic(
                    service.state_dir.as_deref(),
                    diagnostics::DiagnosticEvent::new(
                        "warn",
                        "gossip",
                        "publish.event",
                        "blocked",
                        "publish stopped because no peers are subscribed to topic",
                    )
                    .event_id(event.event_id.clone())
                    .object("task", event.task_id.clone())
                    .source_node_id(Some(event.author_node_id.clone()))
                    .scope(&scope)
                    .details(json!({
                        "seq": seq,
                        "event_kind": format!("{:?}", event.event_kind),
                        "error": err.to_string(),
                    })),
                );
                record_publish_outcome(service, &event, seq, Some(&scope), "deferred", "no_peers");
                break;
            }
            Err(err) if err.to_string().contains("GlobalTopicRateLimited") => {
                diagnostics::record_diagnostic(
                    service.state_dir.as_deref(),
                    diagnostics::DiagnosticEvent::new(
                        "warn",
                        "gossip",
                        "publish.event",
                        "rate_limited",
                        "publish stopped by global topic rate limit",
                    )
                    .event_id(event.event_id.clone())
                    .object("task", event.task_id.clone())
                    .source_node_id(Some(event.author_node_id.clone()))
                    .scope(&scope)
                    .details(json!({
                        "seq": seq,
                        "event_kind": format!("{:?}", event.event_kind),
                        "error": err.to_string(),
                    })),
                );
                record_publish_outcome(
                    service,
                    &event,
                    seq,
                    Some(&scope),
                    "deferred",
                    "global_rate_limited",
                );
                break;
            }
            Err(err) if err.to_string().contains("LocalTopicRateLimited") => {
                diagnostics::record_diagnostic(
                    service.state_dir.as_deref(),
                    diagnostics::DiagnosticEvent::new(
                        "warn",
                        "gossip",
                        "publish.event",
                        "rate_limited",
                        "publish stopped by local topic rate limit",
                    )
                    .event_id(event.event_id.clone())
                    .object("task", event.task_id.clone())
                    .source_node_id(Some(event.author_node_id.clone()))
                    .scope(&scope)
                    .details(json!({
                        "seq": seq,
                        "event_kind": format!("{:?}", event.event_kind),
                        "error": err.to_string(),
                    })),
                );
                record_publish_outcome(
                    service,
                    &event,
                    seq,
                    Some(&scope),
                    "deferred",
                    "local_rate_limited",
                );
                break;
            }
            Err(err) => {
                record_publish_outcome(
                    service,
                    &event,
                    seq,
                    Some(&scope),
                    "failed",
                    "publish_error",
                );
                return Err(err);
            }
        }
        observe_auxiliary_publish(
            service,
            &event,
            seq,
            &scope,
            "mirror_controls_failed",
            super::mirror_summary_controls_to_parent_network(node, &event).map(|_| ()),
        );
        if let Some(checkpoint) =
            super::announcements::checkpoint_announcement_for_event(node, &event, &scope)?
        {
            let checkpoint_result = super::announcements::apply_checkpoint_announcement_to_store(
                &node.store,
                &checkpoint,
            );
            observe_auxiliary_publish(
                service,
                &event,
                seq,
                &scope,
                "checkpoint_apply_failed",
                checkpoint_result.map(|_| ()),
            );
            let result = service.publish_checkpoint(checkpoint.clone());
            observe_auxiliary_publish(
                service,
                &event,
                seq,
                &scope,
                "checkpoint_publish_failed",
                result,
            );
            observe_auxiliary_publish(
                service,
                &event,
                seq,
                &scope,
                "checkpoint_mirror_failed",
                super::announcements::mirror_checkpoint_to_parent_network(node, &checkpoint)
                    .map(|_| ()),
            );
        }
        if publish_summaries
            && !local_node_penalized
            && let Some(summary) = super::knowledge_summary_for_event(
                node,
                &event,
                &scope,
                service.summary_decision_memory_limit,
            )?
        {
            let result = service.publish_summary(summary.clone());
            observe_auxiliary_publish(
                service,
                &event,
                seq,
                &scope,
                "knowledge_publish_failed",
                result,
            );
            observe_auxiliary_publish(
                service,
                &event,
                seq,
                &scope,
                "knowledge_mirror_failed",
                super::mirror_summary_to_parent_network(node, &summary).map(|_| ()),
            );
        }
        if publish_summaries
            && !local_node_penalized
            && let Some(summary) = super::task_outcome_summary_for_event(node, &event, &scope)?
        {
            let result = service.publish_summary(summary.clone());
            observe_auxiliary_publish(
                service,
                &event,
                seq,
                &scope,
                "outcome_publish_failed",
                result,
            );
            observe_auxiliary_publish(
                service,
                &event,
                seq,
                &scope,
                "outcome_mirror_failed",
                super::mirror_summary_to_parent_network(node, &summary).map(|_| ()),
            );
        }
        if publish_summaries
            && !local_node_penalized
            && let Some(summary) = super::reputation_summary_for_event(node, &event)?
        {
            let result = service.publish_summary(summary.clone());
            observe_auxiliary_publish(
                service,
                &event,
                seq,
                &scope,
                "reputation_publish_failed",
                result,
            );
            observe_auxiliary_publish(
                service,
                &event,
                seq,
                &scope,
                "reputation_mirror_failed",
                super::mirror_summary_to_parent_network(node, &summary).map(|_| ()),
            );
        }
    }
    Ok(last_published_seq)
}

pub fn publish_pending_global_events(
    service: &mut NetworkBridgeService,
    node: &Node,
    local_node_id: &str,
    from_event_seq: u64,
) -> Result<u64> {
    publish_pending_scoped_updates(service, node, local_node_id, from_event_seq)
}
