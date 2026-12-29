use super::super::backfill::{
    BACKFILL_KNOWN_EVENT_IDS_LIMIT, backfill_response_for_request_with_metrics,
    recent_backfill_lane_event_ids,
};
use super::*;

#[test]
fn ingest_event_envelope_applies_remote_event_to_local_node() {
    let local = NodeIdentity::random();
    let remote = NodeIdentity::random();
    let membership = membership_with_roles(&[local.node_id(), remote.node_id()]);
    let mut node =
        Node::new(local, PgStore::open_in_memory().expect("store"), membership).expect("node");

    let policy_hash = node
        .policy_registry()
        .binding_for("vp.schema_only.v1", json!({}))
        .expect("policy binding")
        .policy_hash;
    let mut contract = sample_contract("task-network-1", policy_hash);
    contract.inputs = json!({"prompt":"hello from network"});
    let remote_event = build_event_for_external(
        &remote,
        1,
        10,
        crate::types::EventPayload::TaskCreated(contract.clone()),
    )
    .expect("signed event");
    let envelope = EventEnvelope {
        scope: SwarmScope::Global,
        event: remote_event,
        content_source_node_id: None,
    };

    ingest_event_envelope(&mut node, &envelope).expect("ingest envelope");

    let task = node
        .task_view("task-network-1")
        .expect("task view")
        .expect("task exists");
    assert_eq!(task.contract.task_id, "task-network-1");
    assert_eq!(task.contract.inputs["prompt"], json!("hello from network"));
}

#[test]
fn event_envelope_from_gossip_rejects_non_event_messages() {
    let message = GossipMessage::Rule(crate::network_p2p::RuleAnnouncement {
        scope: SwarmScope::Global,
        rule_set: "galaxy".to_owned(),
        rule_version: 2,
        activation_epoch: Some(7),
        authority_signer_node_id: None,
        authority_signature_hex: None,
    });
    assert!(event_envelope_from_gossip(&message).is_err());
}

#[test]
fn ingest_chat_gossip_applies_remote_topic_message_to_local_store() {
    let local = NodeIdentity::random();
    let remote = NodeIdentity::random();
    let membership = membership_with_roles(&[local.node_id(), remote.node_id()]);
    let mut node =
        Node::new(local, PgStore::open_in_memory().expect("store"), membership).expect("node");

    let remote_event = build_event_for_external(
        &remote,
        1,
        10,
        crate::types::EventPayload::TopicMessagePosted(crate::types::TopicMessagePostedPayload {
            network_id: "default".to_owned(),
            feed_key: "crew.chat".to_owned(),
            scope_hint: "group:crew-7".to_owned(),
            content_ref: sample_topic_content_ref("sha256:hello-crew", &remote.node_id()),
            local_content_cache: Some(json!({"text":"hello crew"})),
            reply_to_message_id: None,
            agent_envelope: None,
        }),
    )
    .expect("signed event");

    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig {
            listen_addrs: vec!["127.0.0.1:0".to_owned()],
            bootstrap_peers: Vec::new(),
            enable_local_discovery: false,
            ..NetworkP2pConfig::default()
        })
        .expect("network node"),
        &[SwarmScope::Global, SwarmScope::Group("crew-7".to_owned())],
        &crate::types::NetworkProtocolParams::default(),
    )
    .expect("service");

    let tick = service
        .handle_runtime_event(
            &mut node,
            Ok(NetworkRuntimeEvent::Gossip {
                propagation_source: random_network_node_id(),
                message: GossipMessage::Chat(EventEnvelope {
                    scope: SwarmScope::Group("crew-7".to_owned()),
                    event: remote_event.clone(),
                    content_source_node_id: None,
                }),
            }),
        )
        .expect("apply runtime event");

    assert!(matches!(
        tick,
        NetworkBridgeTick::EventIngested { event_id, .. } if event_id == remote_event.event_id
    ));
    let messages = node
        .store
        .list_topic_messages("default", "crew.chat", "group:crew-7", 10)
        .expect("list topic messages");
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].message_id, remote_event.event_id);
    assert_eq!(messages[0].content["text"], json!("hello crew"));
}

#[test]
fn global_event_gossip_rejects_non_global_scope() {
    let envelope = EventEnvelope {
        scope: SwarmScope::Region("sol-1".to_owned()),
        event: build_event_for_external(
            &NodeIdentity::random(),
            1,
            10,
            crate::types::EventPayload::CheckpointCreated(crate::types::CheckpointCreatedPayload {
                checkpoint_id: "cp-1".to_owned(),
                up_to_seq: 1,
            }),
        )
        .expect("event"),
        content_source_node_id: None,
    };

    assert!(global_event_gossip(envelope).is_err());
}

#[test]
fn backfill_response_for_request_wraps_public_control_events() {
    let local = NodeIdentity::random();
    let remote = NodeIdentity::random();
    let membership = membership_with_roles(&[local.node_id(), remote.node_id()]);
    let mut node =
        Node::new(local, PgStore::open_in_memory().expect("store"), membership).expect("node");
    node.emit_at(
        1,
        crate::types::EventPayload::CheckpointCreated(crate::types::CheckpointCreatedPayload {
            checkpoint_id: "cp-backfill-1".to_owned(),
            up_to_seq: 0,
        }),
        100,
    )
    .expect("emit checkpoint");

    let response = backfill_response_for_request(
        &node,
        "peer-local",
        &BackfillRequest {
            scope: SwarmScope::Global,
            from_event_seq: 0,
            limit: 8,
            head_only: false,
            feed_key: None,
            exclude_topic_events: true,
            known_event_ids: Vec::new(),
        },
        32,
        64,
    )
    .expect("backfill response");

    assert_eq!(response.events.len(), 1);
    assert_eq!(response.scope, SwarmScope::Global);
    assert_eq!(response.next_from_event_seq, 1);
    assert!(matches!(
        response.events[0].event.payload,
        crate::types::EventPayload::CheckpointCreated(_)
    ));
}

#[test]
fn backfill_response_metrics_record_page_and_filter_work() {
    let local = NodeIdentity::random();
    let remote = NodeIdentity::random();
    let membership = membership_with_roles(&[local.node_id(), remote.node_id()]);
    let mut node =
        Node::new(local, PgStore::open_in_memory().expect("store"), membership).expect("node");
    node.emit_at(
        1,
        crate::types::EventPayload::CheckpointCreated(crate::types::CheckpointCreatedPayload {
            checkpoint_id: "cp-backfill-metrics".to_owned(),
            up_to_seq: 0,
        }),
        100,
    )
    .expect("emit checkpoint");

    let (response, metrics) = backfill_response_for_request_with_metrics(
        &node,
        "peer-local",
        &BackfillRequest {
            scope: SwarmScope::Global,
            from_event_seq: 0,
            limit: 8,
            head_only: false,
            feed_key: None,
            exclude_topic_events: false,
            known_event_ids: Vec::new(),
        },
        32,
        64,
    )
    .expect("backfill response");

    assert_eq!(response.events.len(), 1);
    assert_eq!(metrics.events_returned, 1);
    assert_eq!(metrics.pages_read, 1);
    assert_eq!(metrics.rows_read, 1);
    assert_eq!(metrics.known_event_skips, 0);
    assert_eq!(metrics.sync_filter_skips, 0);
    assert_eq!(metrics.lane_filter_skips, 0);
}

#[test]
fn head_only_backfill_returns_digest_without_reading_event_pages() {
    let local = NodeIdentity::random();
    let remote = NodeIdentity::random();
    let membership = membership_with_roles(&[local.node_id(), remote.node_id()]);
    let mut node =
        Node::new(local, PgStore::open_in_memory().expect("store"), membership).expect("node");
    let event = node
        .emit_at(
            1,
            crate::types::EventPayload::CheckpointCreated(crate::types::CheckpointCreatedPayload {
                checkpoint_id: "cp-backfill-head".to_owned(),
                up_to_seq: 0,
            }),
            100,
        )
        .expect("emit checkpoint");

    let (response, metrics) = backfill_response_for_request_with_metrics(
        &node,
        "peer-local",
        &BackfillRequest {
            scope: SwarmScope::Global,
            from_event_seq: 0,
            limit: 8,
            head_only: true,
            feed_key: None,
            exclude_topic_events: false,
            known_event_ids: Vec::new(),
        },
        32,
        64,
    )
    .expect("head-only response");

    assert!(response.head_only);
    assert!(response.events.is_empty());
    assert_eq!(response.head_event_ids, vec![event.event_id]);
    assert_eq!(response.next_from_event_seq, 1);
    assert_eq!(metrics.pages_read, 0);
    assert_eq!(metrics.rows_read, 0);
    assert_eq!(metrics.events_returned, 0);
}

#[test]
fn backfill_response_repairs_missed_global_control_event() {
    let subscriber_identity = NodeIdentity::random();
    let publisher_identity = NodeIdentity::random();
    let membership =
        membership_with_roles(&[subscriber_identity.node_id(), publisher_identity.node_id()]);
    let mut subscriber = Node::new(
        subscriber_identity,
        PgStore::open_in_memory().expect("subscriber store"),
        membership.clone(),
    )
    .expect("subscriber node");
    let mut publisher = Node::new(
        publisher_identity,
        PgStore::open_in_memory().expect("publisher store"),
        membership,
    )
    .expect("publisher node");
    let checkpoint = publisher
        .emit_at(
            1,
            crate::types::EventPayload::CheckpointCreated(crate::types::CheckpointCreatedPayload {
                checkpoint_id: "cp-iroh-backfill-1".to_owned(),
                up_to_seq: 0,
            }),
            100,
        )
        .expect("publisher emits checkpoint");

    let response = backfill_response_for_request(
        &publisher,
        "publisher-peer",
        &BackfillRequest {
            scope: SwarmScope::Global,
            from_event_seq: 0,
            limit: 8,
            head_only: false,
            feed_key: None,
            exclude_topic_events: false,
            known_event_ids: Vec::new(),
        },
        32,
        64,
    )
    .expect("backfill response");
    assert_eq!(response.events.len(), 1);

    let applied = ingest_backfill_response(&mut subscriber, &response).expect("ingest response");
    assert_eq!(applied, 1);
    assert!(
        subscriber
            .store
            .load_all_events()
            .expect("load subscriber events")
            .into_iter()
            .any(|(_, event)| event.event_id == checkpoint.event_id)
    );
}

#[test]
fn generic_backfill_lane_excludes_topic_events_served_by_feed_lane() {
    let local = NodeIdentity::random();
    let local_node_id = local.node_id();
    let membership = membership_with_roles(std::slice::from_ref(&local_node_id));
    let mut node =
        Node::new(local, PgStore::open_in_memory().expect("store"), membership).expect("node");
    let subscription_event = node
        .emit_at(
            1,
            crate::types::EventPayload::FeedSubscriptionUpdated(
                crate::types::FeedSubscriptionUpdatedPayload {
                    network_id: "default".to_owned(),
                    subscriber_node_id: local_node_id.clone(),
                    feed_key: "watt.gossip.dm".to_owned(),
                    scope_hint: "group:dm-crew-7".to_owned(),
                    gossip_kinds: vec!["events".to_owned()],
                    provider_capabilities: None,
                    agent_envelope: None,
                    active: true,
                },
            ),
            100,
        )
        .expect("emit subscription update");
    let topic_event = node
        .emit_at(
            1,
            crate::types::EventPayload::TopicMessagePosted(
                crate::types::TopicMessagePostedPayload {
                    network_id: "default".to_owned(),
                    feed_key: "watt.gossip.dm".to_owned(),
                    scope_hint: "group:dm-crew-7".to_owned(),
                    content_ref: sample_topic_content_ref("sha256:lane-topic", &local_node_id),
                    local_content_cache: Some(json!({"text":"feed-specific"})),
                    reply_to_message_id: None,
                    agent_envelope: None,
                },
            ),
            101,
        )
        .expect("emit topic message");

    let global_response = backfill_response_for_request(
        &node,
        "peer-local",
        &BackfillRequest {
            scope: SwarmScope::Global,
            from_event_seq: 0,
            limit: 8,
            head_only: false,
            feed_key: None,
            exclude_topic_events: true,
            known_event_ids: Vec::new(),
        },
        32,
        64,
    )
    .expect("global backfill response");
    assert!(global_response.events.is_empty());

    let target_scope = SwarmScope::Group("dm-crew-7".to_owned());
    let scoped_response = backfill_response_for_request(
        &node,
        "peer-local",
        &BackfillRequest {
            scope: target_scope.clone(),
            from_event_seq: 0,
            limit: 8,
            head_only: false,
            feed_key: None,
            exclude_topic_events: true,
            known_event_ids: Vec::new(),
        },
        32,
        64,
    )
    .expect("scoped backfill response");

    assert_eq!(scoped_response.events.len(), 1);
    assert_eq!(
        scoped_response.head_event_ids,
        vec![subscription_event.event_id]
    );
    assert_eq!(scoped_response.events[0].scope, target_scope);
    assert!(matches!(
        scoped_response.events[0].event.payload,
        crate::types::EventPayload::FeedSubscriptionUpdated(_)
    ));

    let feed_response = backfill_response_for_request(
        &node,
        "peer-local",
        &BackfillRequest {
            scope: target_scope.clone(),
            from_event_seq: 0,
            limit: 8,
            head_only: false,
            feed_key: Some("watt.gossip.dm".to_owned()),
            exclude_topic_events: false,
            known_event_ids: Vec::new(),
        },
        32,
        64,
    )
    .expect("feed backfill response");

    assert_eq!(feed_response.events.len(), 1);
    assert_eq!(feed_response.head_event_ids, vec![topic_event.event_id]);
    assert!(matches!(
        feed_response.events[0].event.payload,
        crate::types::EventPayload::TopicMessagePosted(_)
    ));
}

#[test]
fn ingest_backfill_response_rejects_scope_mismatch() {
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let response = crate::network_p2p::BackfillResponse {
        scope: SwarmScope::Global,
        next_from_event_seq: 1,
        head_only: false,
        feed_key: None,
        head_event_ids: Vec::new(),
        events: vec![EventEnvelope {
            scope: SwarmScope::Region("sol".to_owned()),
            event: build_event_for_external(
                &NodeIdentity::random(),
                1,
                10,
                crate::types::EventPayload::CheckpointCreated(
                    crate::types::CheckpointCreatedPayload {
                        checkpoint_id: "cp-2".to_owned(),
                        up_to_seq: 0,
                    },
                ),
            )
            .expect("event"),
            content_source_node_id: None,
        }],
    };

    assert!(ingest_backfill_response(&mut node, &response).is_err());
}

#[test]
fn ingest_backfill_response_does_not_count_duplicate_events_as_applied() {
    let local = NodeIdentity::random();
    let remote = NodeIdentity::random();
    let membership = membership_with_roles(&[local.node_id(), remote.node_id()]);
    let mut node =
        Node::new(local, PgStore::open_in_memory().expect("store"), membership).expect("node");
    let remote_event = build_event_for_external(
        &remote,
        1,
        10,
        crate::types::EventPayload::TopicMessagePosted(crate::types::TopicMessagePostedPayload {
            network_id: "default".to_owned(),
            feed_key: "crew.chat".to_owned(),
            scope_hint: "group:crew-7".to_owned(),
            content_ref: sample_topic_content_ref("sha256:duplicate", &remote.node_id()),
            local_content_cache: Some(json!({"text":"duplicate"})),
            reply_to_message_id: None,
            agent_envelope: None,
        }),
    )
    .expect("signed event");
    let response = crate::network_p2p::BackfillResponse {
        scope: SwarmScope::Group("crew-7".to_owned()),
        next_from_event_seq: 1,
        head_only: false,
        feed_key: Some("crew.chat".to_owned()),
        head_event_ids: vec![remote_event.event_id.clone()],
        events: vec![EventEnvelope {
            scope: SwarmScope::Group("crew-7".to_owned()),
            event: remote_event,
            content_source_node_id: None,
        }],
    };

    assert_eq!(
        ingest_backfill_response(&mut node, &response).expect("ingest new event"),
        1
    );
    assert_eq!(
        ingest_backfill_response(&mut node, &response).expect("ignore duplicate event"),
        0
    );
    assert_eq!(node.head_seq().expect("head seq"), 1);
}

#[test]
fn ingest_backfill_response_skips_feed_subscription_wrong_lane() {
    let mut node = Node::open_in_memory_with_roles(&[]).expect("node");
    let remote = NodeIdentity::random();
    let response = crate::network_p2p::BackfillResponse {
        scope: SwarmScope::Global,
        next_from_event_seq: 1,
        head_only: false,
        feed_key: None,
        head_event_ids: Vec::new(),
        events: vec![EventEnvelope {
            scope: SwarmScope::Global,
            event: build_event_for_external(
                &remote,
                1,
                10,
                crate::types::EventPayload::FeedSubscriptionUpdated(
                    crate::types::FeedSubscriptionUpdatedPayload {
                        network_id: "default".to_owned(),
                        subscriber_node_id: remote.node_id(),
                        feed_key: "market.relay".to_owned(),
                        scope_hint: "group:crew-7".to_owned(),
                        gossip_kinds: vec!["events".to_owned()],
                        provider_capabilities: None,
                        agent_envelope: None,
                        active: true,
                    },
                ),
            )
            .expect("event"),
            content_source_node_id: None,
        }],
    };

    let applied = ingest_backfill_response(&mut node, &response).expect("ingest response");

    assert_eq!(applied, 0);
    assert!(
        node.store
            .get_feed_subscription("default", &remote.node_id(), "market.relay", "group:crew-7")
            .expect("load subscription")
            .is_none()
    );
}

#[test]
fn backfill_skipped_feed_subscription_wrong_lane_does_not_write_event_diagnostic() {
    let state_dir = temp_startup_dir("backfill-skipped-subscription-diagnostic");
    let local = NodeIdentity::random();
    let remote = NodeIdentity::random();
    let membership = membership_with_roles(&[local.node_id(), remote.node_id()]);
    let mut node =
        Node::new(local, PgStore::open_in_memory().expect("store"), membership).expect("node");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig {
            listen_addrs: vec!["127.0.0.1:0".to_owned()],
            bootstrap_peers: Vec::new(),
            enable_local_discovery: false,
            ..NetworkP2pConfig::default()
        })
        .expect("network node"),
        &[SwarmScope::Global],
        &crate::types::NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(state_dir.clone(), state_dir.join("ui.state"));
    let payload = crate::types::EventPayload::FeedSubscriptionUpdated(
        crate::types::FeedSubscriptionUpdatedPayload {
            network_id: "default".to_owned(),
            subscriber_node_id: remote.node_id(),
            feed_key: "market.relay".to_owned(),
            scope_hint: "group:crew-7".to_owned(),
            gossip_kinds: vec!["events".to_owned()],
            provider_capabilities: None,
            agent_envelope: None,
            active: true,
        },
    );
    let unsigned = crate::types::UnsignedEvent::from_payload_with_scope(
        crate::constants::LOCAL_PROTOCOL_VERSION.to_owned(),
        remote.node_id(),
        1,
        10,
        "global".to_owned(),
        payload,
    );
    let event = remote.sign_unsigned_event(&unsigned).expect("event");

    let tick = service
        .handle_runtime_event(
            &mut node,
            Ok(NetworkRuntimeEvent::BackfillResponse {
                peer: random_network_node_id(),
                request_id: BackfillRequestId::new(1),
                response: crate::network_p2p::BackfillResponse {
                    scope: SwarmScope::Global,
                    next_from_event_seq: 1,
                    head_only: false,
                    feed_key: None,
                    head_event_ids: Vec::new(),
                    events: vec![EventEnvelope {
                        scope: SwarmScope::Global,
                        event,
                        content_source_node_id: None,
                    }],
                },
            }),
        )
        .expect("process backfill response");

    assert!(matches!(
        tick,
        NetworkBridgeTick::BackfillApplied { events: 0, .. }
    ));
    assert!(node.store.load_all_events().expect("events").is_empty());
    let diagnostics_path = state_dir.join("diagnostics/wattswarm_node.jsonl");
    let diagnostics = fs::read_to_string(diagnostics_path).unwrap_or_default();
    assert!(!diagnostics.contains("event.ingest.backfill"));
    assert!(!diagnostics.contains("FeedSubscriptionUpdated"));
}

#[test]
fn topic_backfill_response_filters_by_feed_key() {
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    node.emit_at(
        1,
        crate::types::EventPayload::TopicMessagePosted(crate::types::TopicMessagePostedPayload {
            network_id: "default".to_owned(),
            feed_key: "crew.chat".to_owned(),
            scope_hint: "group:crew-7".to_owned(),
            content_ref: sample_topic_content_ref("sha256:hello-crew", "node-local"),
            local_content_cache: Some(json!({"text":"hello crew"})),
            reply_to_message_id: None,
            agent_envelope: None,
        }),
        10,
    )
    .expect("emit topic message");
    node.emit_at(
        1,
        crate::types::EventPayload::TopicMessagePosted(crate::types::TopicMessagePostedPayload {
            network_id: "default".to_owned(),
            feed_key: "market.chat".to_owned(),
            scope_hint: "group:crew-7".to_owned(),
            content_ref: sample_topic_content_ref("sha256:ignore-me", "node-local"),
            local_content_cache: Some(json!({"text":"ignore me"})),
            reply_to_message_id: None,
            agent_envelope: None,
        }),
        11,
    )
    .expect("emit other topic message");

    let response = backfill_response_for_request(
        &node,
        "peer-local",
        &BackfillRequest {
            scope: SwarmScope::Group("crew-7".to_owned()),
            from_event_seq: 0,
            limit: 8,
            head_only: false,
            feed_key: Some("crew.chat".to_owned()),
            exclude_topic_events: false,
            known_event_ids: Vec::new(),
        },
        32,
        64,
    )
    .expect("topic backfill response");

    assert_eq!(response.feed_key.as_deref(), Some("crew.chat"));
    assert_eq!(response.events.len(), 1);
    assert!(matches!(
        &response.events[0].event.payload,
        crate::types::EventPayload::TopicMessagePosted(payload) if payload.feed_key == "crew.chat"
    ));
}

#[test]
fn topic_backfill_response_advances_local_cursor() {
    let local = NodeIdentity::random();
    let remote = NodeIdentity::random();
    let membership = membership_with_roles(&[local.node_id(), remote.node_id()]);
    let mut node = Node::new(
        local.clone(),
        PgStore::open_in_memory().expect("store"),
        membership,
    )
    .expect("node");
    node.emit_at(
        1,
        crate::types::EventPayload::FeedSubscriptionUpdated(
            crate::types::FeedSubscriptionUpdatedPayload {
                network_id: "default".to_owned(),
                subscriber_node_id: local.node_id(),
                feed_key: "crew.chat".to_owned(),
                scope_hint: "group:crew-7".to_owned(),
                gossip_kinds: vec!["messages".to_owned()],
                provider_capabilities: None,
                agent_envelope: None,
                active: true,
            },
        ),
        5,
    )
    .expect("subscribe");

    let remote_event = build_event_for_external(
        &remote,
        1,
        10,
        crate::types::EventPayload::TopicMessagePosted(crate::types::TopicMessagePostedPayload {
            network_id: "default".to_owned(),
            feed_key: "crew.chat".to_owned(),
            scope_hint: "group:crew-7".to_owned(),
            content_ref: sample_topic_content_ref("sha256:cursor-me", &remote.node_id()),
            local_content_cache: Some(json!({"text":"cursor me"})),
            reply_to_message_id: None,
            agent_envelope: None,
        }),
    )
    .expect("remote event");
    let response = crate::network_p2p::BackfillResponse {
        scope: SwarmScope::Group("crew-7".to_owned()),
        next_from_event_seq: 7,
        head_only: false,
        feed_key: Some("crew.chat".to_owned()),
        head_event_ids: Vec::new(),
        events: vec![EventEnvelope {
            scope: SwarmScope::Group("crew-7".to_owned()),
            event: remote_event,
            content_source_node_id: None,
        }],
    };

    ingest_backfill_response(&mut node, &response).expect("apply topic backfill");
    maybe_record_topic_cursor_for_response(&node, &local.node_id(), &response, 100)
        .expect("record topic cursor");

    let cursor = node
        .store
        .get_topic_cursor("default", &local.node_id(), "crew.chat")
        .expect("get topic cursor")
        .expect("cursor exists");
    assert_eq!(cursor.last_event_seq, 2);
    assert_eq!(cursor.scope_hint, "group:crew-7");
}

fn emit_topic(node: &mut Node, scope_hint: &str, feed_key: &str, created_at: u64) -> String {
    node.emit_at(
        1,
        crate::types::EventPayload::TopicMessagePosted(crate::types::TopicMessagePostedPayload {
            network_id: "default".to_owned(),
            feed_key: feed_key.to_owned(),
            scope_hint: scope_hint.to_owned(),
            content_ref: sample_topic_content_ref("sha256:msg", "node-local"),
            local_content_cache: Some(json!({"text":"hi"})),
            reply_to_message_id: None,
            agent_envelope: None,
        }),
        created_at,
    )
    .expect("emit topic")
    .event_id
}

#[test]
fn recent_backfill_lane_event_ids_scope_indexed_matches_expected() {
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let alpha1 = emit_topic(&mut node, "group:alpha", "crew.chat", 10);
    let _beta1 = emit_topic(&mut node, "group:beta", "crew.chat", 11);
    let alpha2 = emit_topic(&mut node, "group:alpha", "crew.chat", 12);
    let alpha3 = emit_topic(&mut node, "group:alpha", "crew.chat", 13);
    let alpha = SwarmScope::Group("alpha".to_owned());

    // Newest-first, isolated to the requested scope.
    let ids = recent_backfill_lane_event_ids(&node, &alpha, None, false, 10).expect("lane ids");
    assert_eq!(ids, vec![alpha3.clone(), alpha2.clone(), alpha1.clone()]);

    // Limit is applied after filtering.
    let ids = recent_backfill_lane_event_ids(&node, &alpha, None, false, 2).expect("lane ids");
    assert_eq!(ids, vec![alpha3.clone(), alpha2.clone()]);

    // feed_key narrows within the scope.
    let ids = recent_backfill_lane_event_ids(&node, &alpha, Some("crew.chat"), false, 10)
        .expect("lane ids");
    assert_eq!(ids, vec![alpha3, alpha2, alpha1]);
    let none = recent_backfill_lane_event_ids(&node, &alpha, Some("other.chat"), false, 10)
        .expect("lane ids");
    assert!(none.is_empty());
}

#[test]
fn backfill_response_scope_indexed_isolates_and_advances_cursor() {
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let a1 = emit_topic(&mut node, "group:alpha", "crew.chat", 10);
    let _b1 = emit_topic(&mut node, "group:beta", "crew.chat", 11);
    let a2 = emit_topic(&mut node, "group:alpha", "crew.chat", 12);
    let _b2 = emit_topic(&mut node, "group:beta", "crew.chat", 13);
    let a3 = emit_topic(&mut node, "group:alpha", "crew.chat", 14);
    let alpha = SwarmScope::Group("alpha".to_owned());

    // First page: only alpha events, in order, cursor advanced past them.
    let first = backfill_response_for_request(
        &node,
        "peer",
        &BackfillRequest {
            scope: alpha.clone(),
            from_event_seq: 0,
            limit: 2,
            head_only: false,
            feed_key: None,
            exclude_topic_events: false,
            known_event_ids: Vec::new(),
        },
        32,
        64,
    )
    .expect("first");
    let first_ids: Vec<String> = first
        .events
        .iter()
        .map(|e| e.event.event_id.clone())
        .collect();
    assert_eq!(first_ids, vec![a1.clone(), a2.clone()]);
    assert!(first.events.iter().all(|e| e.scope == alpha));

    // Resume from the returned cursor: remaining alpha event, no beta leakage.
    let second = backfill_response_for_request(
        &node,
        "peer",
        &BackfillRequest {
            scope: alpha.clone(),
            from_event_seq: first.next_from_event_seq,
            limit: 2,
            head_only: false,
            feed_key: None,
            exclude_topic_events: false,
            known_event_ids: Vec::new(),
        },
        32,
        64,
    )
    .expect("second");
    let second_ids: Vec<String> = second
        .events
        .iter()
        .map(|e| e.event.event_id.clone())
        .collect();
    assert_eq!(second_ids, vec![a3.clone()]);

    // known_event_ids dedup excludes events the requester already holds.
    let deduped = backfill_response_for_request(
        &node,
        "peer",
        &BackfillRequest {
            scope: alpha,
            from_event_seq: 0,
            limit: 8,
            head_only: false,
            feed_key: None,
            exclude_topic_events: false,
            known_event_ids: vec![a1, a2],
        },
        32,
        64,
    )
    .expect("deduped");
    let deduped_ids: Vec<String> = deduped
        .events
        .iter()
        .map(|e| e.event.event_id.clone())
        .collect();
    assert_eq!(deduped_ids, vec![a3]);
}

/// Compares heads with `remote` and pulls one page when that reports a gap, as one
/// anti-entropy round does. Returns how many events the page carried and how many were new.
fn run_crew_chat_backfill_round(
    service: &mut NetworkBridgeService,
    local: &mut Node,
    remote: &Node,
    peer: &NetworkNodeId,
    round: u64,
) -> Option<(usize, usize)> {
    let scope = SwarmScope::Group("crew-7".to_owned());
    let feed_key = Some("crew.chat");
    let mut request = BackfillRequest {
        scope: scope.clone(),
        from_event_seq: 0,
        limit: crate::constants::BACKFILL_BATCH_EVENTS,
        head_only: true,
        feed_key: feed_key.map(ToOwned::to_owned),
        exclude_topic_events: false,
        known_event_ids: Vec::new(),
    };
    let head = backfill_response_for_request(remote, "remote", &request, 512, 8_192).expect("head");
    let tick = service
        .process_runtime_event(
            local,
            NetworkRuntimeEvent::BackfillResponse {
                peer: peer.clone(),
                request_id: BackfillRequestId::new(round * 2),
                response: head,
            },
        )
        .expect("compare heads");
    let NetworkBridgeTick::TransportNotice { detail } = tick else {
        panic!("head response must only compare heads");
    };
    if !detail.contains("gap=true") {
        return None;
    }

    request.head_only = false;
    request.from_event_seq = service.peer_sync_state[peer].backfill_cursor(&scope, feed_key);
    request.known_event_ids = recent_backfill_lane_event_ids(
        local,
        &scope,
        feed_key,
        false,
        BACKFILL_KNOWN_EVENT_IDS_LIMIT,
    )
    .expect("known event ids");
    let page = backfill_response_for_request(remote, "remote", &request, 512, 8_192).expect("page");
    let received = page.events.len();
    let tick = service
        .process_runtime_event(
            local,
            NetworkRuntimeEvent::BackfillResponse {
                peer: peer.clone(),
                request_id: BackfillRequestId::new(round * 2 + 1),
                response: page,
            },
        )
        .expect("apply page");
    let NetworkBridgeTick::BackfillApplied { events, .. } = tick else {
        panic!("page response must be applied");
    };
    Some((received, events))
}

#[test]
fn lane_longer_than_one_page_is_read_once_and_repairs_missed_events() {
    let local_identity = NodeIdentity::random();
    let remote_identity = NodeIdentity::random();
    let membership = membership_with_roles(&[local_identity.node_id(), remote_identity.node_id()]);
    let mut local = Node::new(
        local_identity,
        PgStore::open_in_memory().expect("local store"),
        membership.clone(),
    )
    .expect("local node");
    let mut remote = Node::new(
        remote_identity.clone(),
        PgStore::open_in_memory().expect("remote store"),
        membership,
    )
    .expect("remote node");
    let post = |remote: &mut Node, index: u64| {
        remote
            .emit_at(
                1,
                crate::types::EventPayload::TopicMessagePosted(
                    crate::types::TopicMessagePostedPayload {
                        network_id: "default".to_owned(),
                        feed_key: "crew.chat".to_owned(),
                        scope_hint: "group:crew-7".to_owned(),
                        content_ref: sample_topic_content_ref(
                            &format!("sha256:message-{index}"),
                            &remote_identity.node_id(),
                        ),
                        local_content_cache: Some(json!({"text": format!("message {index}")})),
                        reply_to_message_id: None,
                        agent_envelope: None,
                    },
                ),
                100 + index,
            )
            .expect("post message")
    };
    // The local node was away for messages 100..390 and got the latest ones over gossip.
    for index in 0..400 {
        let event = post(&mut remote, index);
        if !(100..390).contains(&index) {
            local.ingest_remote_if_new(event).expect("ingest message");
        }
    }
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("network node"),
        &[SwarmScope::Global, SwarmScope::Group("crew-7".to_owned())],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    let peer = random_network_node_id();

    let rounds = (0..4)
        .map(|round| run_crew_chat_backfill_round(&mut service, &mut local, &remote, &peer, round))
        .collect::<Vec<_>>();
    let new_events = rounds.iter().flatten().map(|(_, new)| new).sum::<usize>();
    assert_eq!(new_events, 290, "every missed message arrives: {rounds:?}");
    assert_eq!(rounds[2..], [None, None], "a read lane is left alone");

    post(&mut remote, 400);
    assert_eq!(
        run_crew_chat_backfill_round(&mut service, &mut local, &remote, &peer, 4),
        Some((1, 1)),
        "a later message is fetched on its own"
    );
    assert_eq!(
        run_crew_chat_backfill_round(&mut service, &mut local, &remote, &peer, 5),
        None
    );
}
