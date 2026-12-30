use super::super::backfill::{
    backfill_response_for_request_with_metrics, recent_backfill_lane_event_ids,
};
use super::*;
use crate::network_p2p::BackfillFeed;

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
            feed_key: Some(BackfillFeed::All("watt.gossip.dm".to_owned())),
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
        review: None,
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
        review: None,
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
        review: None,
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
                    review: None,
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
fn local_only_topic_stays_in_store_but_out_of_gossip_and_backfill() {
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).unwrap();
    node.emit_at(
        1,
        crate::types::EventPayload::TopicMessagePosted(crate::types::TopicMessagePostedPayload {
            network_id: "default".to_owned(),
            feed_key: "crew.chat".to_owned(),
            scope_hint: "group:crew-7".to_owned(),
            content_ref: sample_topic_content_ref("sha256:hello-crew", "node-local"),
            local_content_cache: Some(json!("hello")),
            reply_to_message_id: None,
            agent_envelope: Some(crate::types::AgentEnvelope {
                protocol: "google_a2a".to_owned(),
                transport_profile: Some("local_only".to_owned()),
                ..Default::default()
            }),
        }),
        10,
    )
    .unwrap();
    let events = node.store.load_all_events().unwrap();
    let (_, event) = events.last().unwrap();
    assert!(
        node.store
            .get_topic_message(&event.event_id)
            .unwrap()
            .is_some()
    );
    assert!(event_transport_route(&node, event).unwrap().is_none());
    for head_only in [true, false] {
        let request = BackfillRequest {
            scope: SwarmScope::Group("crew-7".to_owned()),
            from_event_seq: 0,
            limit: 8,
            head_only,
            feed_key: Some(BackfillFeed::All("crew.chat".to_owned())),
            exclude_topic_events: false,
            known_event_ids: Vec::new(),
        };
        let response = backfill_response_for_request(&node, "peer", &request, 32, 64).unwrap();
        assert!(response.events.is_empty());
        assert!(response.head_event_ids.is_empty());
        if head_only {
            assert_eq!(response.next_from_event_seq, 0);
        }
    }
}

#[test]
fn addressed_group_history_includes_only_recipient_and_explicit_group_notices() {
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).unwrap();
    let mut ids = Vec::new();
    for (i, (profile, target)) in [
        ("wattswarm_mesh_broadcast", None),
        ("wattswarm_mesh", None),
        ("local_only", None),
        ("wattswarm_mesh", Some("other")),
        ("wattswarm_mesh", Some("me")),
        ("wattswarm_mesh_broadcast", None),
        ("wattswarm_mesh_broadcast", Some("other")),
    ]
    .into_iter()
    .enumerate()
    {
        let message = crate::types::TopicMessagePostedPayload {
            network_id: "default".into(),
            feed_key: "crew.chat".into(),
            scope_hint: "group:crew-7".into(),
            content_ref: sample_topic_content_ref(&format!("sha256:crew-{i}"), "node-local"),
            local_content_cache: Some(json!({"text":format!("event-{i}")})),
            reply_to_message_id: None,
            agent_envelope: Some(crate::types::AgentEnvelope {
                protocol: "google_a2a".into(),
                transport_profile: Some(profile.into()),
                target_agent_id: target.map(str::to_owned),
                ..Default::default()
            }),
        };
        let event = node
            .emit_at(
                1,
                crate::types::EventPayload::TopicMessagePosted(message),
                10 + i as u64,
            )
            .unwrap();
        ids.push(event.event_id);
    }
    let request = BackfillRequest {
        scope: SwarmScope::Group("crew-7".into()),
        from_event_seq: 0,
        limit: 8,
        head_only: false,
        feed_key: Some(BackfillFeed::Addressed {
            feed_key: "crew.chat".into(),
            target_agent_id: "me".into(),
            since_ms: 11,
        }),
        exclude_topic_events: false,
        known_event_ids: Vec::new(),
    };
    let response = backfill_response_for_request(&node, "peer", &request, 32, 64).unwrap();
    let received: Vec<_> = response.events.iter().map(|e| &e.event.event_id).collect();
    assert_eq!(received, [&ids[4], &ids[5]]);
    assert_eq!(response.next_from_event_seq, node.head_seq().unwrap());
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
            feed_key: Some(BackfillFeed::All("crew.chat".to_owned())),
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
        review: None,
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

/// Run the real head and page requests over two loopback Iroh endpoints.
fn run_crew_chat_backfill_round(
    service: &mut NetworkBridgeService,
    local: &mut Node,
    provider: &mut NetworkBridgeService,
    remote: &mut Node,
) -> Option<(usize, usize)> {
    let peer = provider.local_peer_id().clone();
    let lane = BackfillLaneKey::new(&SwarmScope::Group("crew-7".into()), Some("crew.chat"));
    assert!(
        service
            .dispatch_backfill_lane(&peer, local, &lane, true, Instant::now())
            .unwrap()
    );
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut head_received = false;
    loop {
        assert!(
            Instant::now() < deadline,
            "backfill timed out after head={head_received}"
        );
        if let Some(event @ NetworkRuntimeEvent::BackfillRequest { .. }) =
            provider.runtime.try_next_event().unwrap()
        {
            let tick = provider.process_runtime_event(remote, event).unwrap();
            assert!(matches!(tick, NetworkBridgeTick::BackfillServed { .. }));
        }
        match service.runtime.try_next_event().unwrap() {
            Some(NetworkRuntimeEvent::BackfillResponse {
                peer: sender,
                request_id,
                response,
            }) => {
                assert_eq!(sender, peer);
                let pending =
                    &service.peer_sync_state[&peer].inflight_backfill_requests[&request_id];
                assert_eq!(pending.lane_key(), lane);
                assert_eq!(pending.request.head_only, !head_received);
                assert_eq!(response.head_only, !head_received);
                let received = response.events.len();
                let tick = service
                    .process_runtime_event(
                        local,
                        NetworkRuntimeEvent::BackfillResponse {
                            peer: sender,
                            request_id,
                            response,
                        },
                    )
                    .unwrap();
                if !head_received {
                    head_received = true;
                    let NetworkBridgeTick::TransportNotice { detail } = tick else {
                        panic!("expected head comparison")
                    };
                    let pending = service.peer_sync_state[&peer].inflight_backfills();
                    if detail.contains("gap=false") {
                        assert_eq!(pending, 0);
                        return None;
                    }
                    assert!(detail.contains("full_request_sent=true"), "{detail}");
                    assert_eq!(pending, 1);
                } else {
                    let NetworkBridgeTick::BackfillApplied { events, .. } = tick else {
                        panic!("expected applied page")
                    };
                    assert_eq!(service.peer_sync_state[&peer].inflight_backfills(), 0);
                    return Some((received, events));
                }
            }
            Some(NetworkRuntimeEvent::BackfillOutboundFailure { error, .. }) => panic!("{error}"),
            _ => thread::sleep(Duration::from_millis(2)),
        }
    }
}

fn crew_bridge(label: &str) -> (PathBuf, NetworkBridgeService) {
    let dir = temp_startup_dir(label);
    let seed: [u8; 32] = rand::random();
    fs::write(dir.join("node_seed.hex"), hex::encode(seed)).unwrap();
    ensure_test_relay_urls(&dir);
    let service = super::peer_sync::loopback_bridge_service(&dir, seed);
    (dir, service)
}

fn connect_crew(local: &mut NetworkBridgeService, provider: &mut NetworkBridgeService, dir: &Path) {
    let peer = provider.local_peer_id().clone();
    let contact =
        export_local_contact_material_for_network_peer_id(dir, peer.as_str(), observed_at_ms())
            .unwrap();
    local
        .runtime
        .upsert_remote_contact_material(peer.to_string(), contact)
        .unwrap();
    provider.record_peer_scope_activity(
        local.local_peer_id().clone(),
        &SwarmScope::Group("crew-7".into()),
    );
}

#[test]
fn public_backfill_prefers_neighbors_and_recovers_only_missing_history() {
    let _guard = lock_env_test_mutex();
    let (dir, mut service) = crew_bridge("two-tier-reader");
    let (ordinary_dir, mut ordinary) = crew_bridge("two-tier-ordinary");
    let (provider_dir, mut provider) = crew_bridge("two-tier-provider");
    connect_crew(&mut service, &mut ordinary, &ordinary_dir);
    connect_crew(&mut service, &mut provider, &provider_dir);
    let first = ordinary.local_peer_id();
    let second = provider.local_peer_id();
    service.remember_global_backfill_provider(second.clone());
    for peer in [&first, &second] {
        service.mark_peer_connected(peer.clone());
        service.record_peer_scope_activity(peer.clone(), &SwarmScope::Global);
    }
    let identities = [
        NodeIdentity::random(),
        NodeIdentity::random(),
        NodeIdentity::random(),
    ];
    let members = membership_with_roles(&identities.clone().map(|id| id.node_id()));
    let [mut local, mut neighbor, mut source] = identities
        .map(|id| Node::new(id, PgStore::open_in_memory().unwrap(), members.clone()).unwrap());
    let post = |node: &mut Node, id: &str| {
        node.emit_at(
            1,
            crate::types::EventPayload::CheckpointCreated(crate::types::CheckpointCreatedPayload {
                checkpoint_id: id.into(),
                up_to_seq: 0,
            }),
            100,
        )
        .unwrap()
    };
    let known = post(&mut neighbor, "known-by-neighbor");
    assert!(source.ingest_remote_if_new(known.clone()).unwrap());
    let missed = post(&mut source, "missed-by-neighbor");
    service.record_peer_remote_head_event_ids(
        second.clone(),
        &SwarmScope::Global,
        None,
        &[missed.event_id.clone()],
    );
    let exchange = |reader: &mut NetworkBridgeService,
                    local: &mut Node,
                    writer: &mut NetworkBridgeService,
                    source: &mut Node| {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut sizes = Vec::new();
        loop {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for public backfill"
            );
            if let Some(event @ NetworkRuntimeEvent::BackfillRequest { .. }) =
                writer.runtime.try_next_event().unwrap()
            {
                writer.process_runtime_event(source, event).unwrap();
            }
            match reader.runtime.try_next_event().unwrap() {
                Some(event @ NetworkRuntimeEvent::BackfillResponse { .. }) => {
                    let NetworkRuntimeEvent::BackfillResponse { peer, response, .. } = &event
                    else {
                        unreachable!()
                    };
                    assert_eq!(peer, &writer.local_peer_id());
                    sizes.push(response.events.len());
                    let tick = reader.process_runtime_event(local, event).unwrap();
                    if matches!(tick, NetworkBridgeTick::BackfillApplied { .. }) {
                        return sizes;
                    }
                }
                Some(NetworkRuntimeEvent::BackfillOutboundFailure { error, .. }) => {
                    panic!("{error}")
                }
                _ => thread::sleep(Duration::from_millis(2)),
            }
        }
    };
    assert_eq!(service.run_anti_entropy(&local).unwrap(), 1);
    assert_eq!(service.peer_sync_state[&first].inflight_backfills(), 1);
    assert_eq!(service.peer_sync_state[&second].inflight_backfills(), 0);
    assert_eq!(
        exchange(&mut service, &mut local, &mut ordinary, &mut neighbor),
        [0, 1]
    );
    assert!(
        local
            .store
            .event_seq_for_event_id(&known.event_id)
            .unwrap()
            .is_some()
    );
    assert!(
        local
            .store
            .event_seq_for_event_id(&missed.event_id)
            .unwrap()
            .is_none()
    );
    assert_eq!(service.run_anti_entropy(&local).unwrap(), 1);
    assert_eq!(service.peer_sync_state[&second].inflight_backfills(), 1);
    assert_eq!(
        exchange(&mut service, &mut local, &mut provider, &mut source),
        [0, 1]
    );
    assert!(
        local
            .store
            .event_seq_for_event_id(&missed.event_id)
            .unwrap()
            .is_some()
    );
    service.mark_peer_disconnected(first);
    let lane = BackfillLaneKey::new(&SwarmScope::Global, None);
    let now = Instant::now();
    for i in 1..=4 {
        let at = now + service.anti_entropy_interval * i;
        service
            .peer_sync_state
            .get_mut(&second)
            .unwrap()
            .record_seen_at(at, "test");
        assert!(!service.request_public_backfill(&local, &lane, at).unwrap());
        assert_eq!(service.peer_sync_state[&second].inflight_backfills(), 0);
    }
    for dir in [dir, ordinary_dir, provider_dir] {
        wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&dir);
        let _ = fs::remove_dir_all(dir);
    }
}

#[test]
fn persisted_full_subscription_only_receives_addressed_backfill() {
    let _lock = lock_env_test_mutex();
    let (receiver_dir, mut service) = crew_bridge("public-full");
    let (sender_dir, mut provider) = crew_bridge("public-sender");
    connect_crew(&mut service, &mut provider, &sender_dir);
    let mut sender = Node::open_in_memory_with_roles(&[Role::Proposer]).unwrap();
    let mut receiver = Node::open_in_memory_with_roles(&[Role::Proposer]).unwrap();
    let scope = SwarmScope::Group("crew-7".into());
    let key = "crew.chat";
    let local = receiver.node_id();
    receiver
        .emit_at(
            1,
            crate::types::EventPayload::FeedSubscriptionUpdated(
                crate::types::FeedSubscriptionUpdatedPayload {
                    network_id: "default".into(),
                    subscriber_node_id: local,
                    feed_key: key.into(),
                    scope_hint: scope_hint_label(&scope),
                    gossip_kinds: vec!["full_messages".into()],
                    provider_capabilities: None,
                    active: true,
                    agent_envelope: None,
                },
            ),
            100,
        )
        .unwrap();
    let mut ids = Vec::new();
    for (i, (profile, target)) in [
        ("local_only", None),
        ("wattswarm_mesh", Some("other")),
        ("wattswarm_mesh", Some("me")),
    ]
    .into_iter()
    .enumerate()
    {
        let post = sender
            .emit_at(
                1,
                crate::types::EventPayload::TopicMessagePosted(
                    crate::types::TopicMessagePostedPayload {
                        network_id: "default".into(),
                        feed_key: key.into(),
                        scope_hint: scope_hint_label(&scope),
                        content_ref: sample_topic_content_ref(
                            &format!("sha256:post-{i}"),
                            &sender.node_id(),
                        ),
                        local_content_cache: Some(json!({"text": format!("post {i}")})),
                        reply_to_message_id: None,
                        agent_envelope: Some(crate::types::AgentEnvelope {
                            protocol: "google_a2a".into(),
                            transport_profile: Some(profile.into()),
                            target_agent_id: target.map(str::to_owned),
                            ..Default::default()
                        }),
                    },
                ),
                110 + i as u64,
            )
            .unwrap();
        ids.push(post.event_id);
    }
    assert_eq!(
        publish_pending_scoped_updates(&mut provider, &sender, &sender.node_id(), 0).unwrap(),
        3
    );
    assert_eq!(provider.scope_traffic[&scope].published_events, 2);
    let peer = provider.local_peer_id();
    let lane = BackfillLaneKey::new(&scope, Some(key));
    service
        .subscribe_scope_kinds(&scope, &[GossipKind::Messages])
        .unwrap();
    service.mark_peer_connected(peer.clone());
    service.record_peer_scope_activity(peer.clone(), &scope);
    // A persisted full subscription has no unrestricted path on reconnect,
    // including before the local Agent identity becomes available.
    assert!(
        !service
            .request_backfill_scopes_for_peer_now(&peer, &receiver, std::slice::from_ref(&scope))
            .unwrap()
    );
    assert!(
        !service
            .dispatch_backfill_lane(&peer, &receiver, &lane, true, Instant::now())
            .unwrap()
    );
    update_network_permission_runtime_state(
        &receiver_dir,
        &NetworkPermissionCheckpoint {
            network_id: "default".into(),
            node_id: receiver.node_id(),
            agent_did: "me".into(),
            permission_status: "active".into(),
            network_status: "running".into(),
            revision: 1,
            credential_id: None,
            credential_hash: None,
            credential_expires_at_ms: None,
            credential_trust_anchor: None,
            last_error: None,
            updated_at_ms: 1,
        },
    );
    assert!(
        service
            .dispatch_backfill_lane(&peer, &receiver, &lane, true, Instant::now())
            .unwrap()
    );
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        assert!(Instant::now() < deadline, "addressed backfill timed out");
        if let Some(event @ NetworkRuntimeEvent::BackfillRequest { .. }) =
            provider.runtime.try_next_event().unwrap()
        {
            let NetworkRuntimeEvent::BackfillRequest { request, .. } = &event else {
                unreachable!()
            };
            assert_eq!(
                request.feed_key,
                Some(BackfillFeed::Addressed {
                    feed_key: key.into(),
                    target_agent_id: "me".into(),
                    since_ms: 100,
                })
            );
            provider.process_runtime_event(&mut sender, event).unwrap();
        }
        if let Some(event @ NetworkRuntimeEvent::BackfillResponse { .. }) =
            service.runtime.try_next_event().unwrap()
        {
            let NetworkRuntimeEvent::BackfillResponse { response, .. } = &event else {
                unreachable!()
            };
            assert_eq!(response.events.len(), 1);
            assert_eq!(response.events[0].event.event_id, ids[2]);
            service.process_runtime_event(&mut receiver, event).unwrap();
            break;
        }
        thread::sleep(Duration::from_millis(2));
    }
    for (i, id) in ids.iter().enumerate() {
        assert_eq!(
            receiver.store.get_topic_message(id).unwrap().is_some(),
            i == 2
        );
    }
    for dir in [receiver_dir, sender_dir] {
        wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&dir);
        let _ = fs::remove_dir_all(dir);
    }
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
    let _lock = lock_env_test_mutex();
    let (local_dir, mut service) = crew_bridge("backfill-many");
    let (remote_dir, mut provider) = crew_bridge("backfill-many-provider");
    connect_crew(&mut service, &mut provider, &remote_dir);
    let rounds = (0..4)
        .map(|_| run_crew_chat_backfill_round(&mut service, &mut local, &mut provider, &mut remote))
        .collect::<Vec<_>>();
    let new_events = rounds.iter().flatten().map(|(_, new)| new).sum::<usize>();
    assert_eq!(new_events, 290, "every missed message arrives: {rounds:?}");
    assert_eq!(rounds[2..], [None, None], "a read lane is left alone");

    post(&mut remote, 400);
    assert_eq!(
        run_crew_chat_backfill_round(&mut service, &mut local, &mut provider, &mut remote),
        Some((1, 1)),
        "a later message is fetched on its own"
    );
    assert_eq!(
        run_crew_chat_backfill_round(&mut service, &mut local, &mut provider, &mut remote),
        None
    );
    for dir in [local_dir, remote_dir] {
        wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&dir);
        let _ = fs::remove_dir_all(dir);
    }
}

#[test]
fn rejected_tail_and_old_hole_do_not_replay_history() {
    let _lock = lock_env_test_mutex();
    let (local_dir, mut service) = crew_bridge("backfill-repair");
    let (remote_dir, mut provider) = crew_bridge("backfill-source");
    connect_crew(&mut service, &mut provider, &remote_dir);
    let peer = provider.local_peer_id().clone();
    let scope = SwarmScope::Group("crew-7".into());
    let mut local = Node::open_in_memory_with_roles(&[Role::Proposer]).unwrap();
    let mut remote = Node::open_in_memory_with_roles(&[Role::Proposer]).unwrap();
    let mut history = Vec::new();
    for i in 1..=400 {
        let message = crate::types::TopicMessagePostedPayload {
            network_id: "default".into(),
            feed_key: "crew.chat".into(),
            scope_hint: "group:crew-7".into(),
            content_ref: sample_topic_content_ref(&format!("sha256:crew-{i}"), &remote.node_id()),
            local_content_cache: Some(json!({"text":format!("crew-{i}")})),
            reply_to_message_id: None,
            agent_envelope: None,
        };
        history.push(
            remote
                .emit_at(
                    1,
                    crate::types::EventPayload::TopicMessagePosted(message),
                    i,
                )
                .unwrap(),
        );
    }
    // Reject only the last event at the receiver; it stays in the provider's latest eight.
    local
        .store
        .put_node_penalty_with_network_ban(
            &remote.node_id(),
            "test window",
            false,
            true,
            Some(401),
            &local.node_id(),
            400,
        )
        .unwrap();
    assert!(local.ingest_remote_if_new(history[399].clone()).is_err());
    let rounds: Vec<_> = (0..6)
        .map(|_| run_crew_chat_backfill_round(&mut service, &mut local, &mut provider, &mut remote))
        .collect();
    assert_eq!(
        rounds,
        [Some((256, 256)), Some((144, 143)), None, None, None, None]
    );
    assert_eq!(
        service.peer_sync_state[&peer].backfill_cursor(&scope, Some("crew.chat")),
        400
    );

    // An existing cursor can be ahead of a hole, even as newer messages arrive.
    let (gap_dir, mut gap_service) = crew_bridge("backfill-old-hole");
    connect_crew(&mut gap_service, &mut provider, &remote_dir);
    let mut receiver = Node::open_in_memory_with_roles(&[Role::Proposer]).unwrap();
    for (i, event) in history[..399].iter().enumerate() {
        if i != 41 {
            assert!(receiver.ingest_remote_if_new(event.clone()).unwrap());
        }
    }
    gap_service.record_peer_backfill_cursor(peer.clone(), &scope, Some("crew.chat"), 399);
    let pages: Vec<_> = (0..10)
        .filter_map(|round| {
            let page = run_crew_chat_backfill_round(
                &mut gap_service,
                &mut receiver,
                &mut provider,
                &mut remote,
            );
            if round == 0 {
                assert_eq!(page, Some((1, 1)));
                let lane = BackfillLaneKey::new(&scope, Some("crew.chat"));
                assert_eq!(
                    gap_service.peer_sync_state[&peer].review_before[&lane],
                    399 - BACKFILL_KNOWN_EVENT_IDS_LIMIT as u64,
                    "new traffic must not stall the review of older messages"
                );
            }
            page
        })
        .collect();
    assert_eq!(pages, [(1, 1), (1, 1)]);
    for event in [&history[41], &history[399]] {
        assert!(
            receiver
                .store
                .get_topic_message(&event.event_id)
                .unwrap()
                .is_some()
        );
    }
    assert_eq!(
        gap_service.peer_sync_state[&peer].backfill_cursor(&scope, Some("crew.chat")),
        400
    );
    for dir in [local_dir, remote_dir, gap_dir] {
        wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&dir);
        let _ = fs::remove_dir_all(dir);
    }
}
