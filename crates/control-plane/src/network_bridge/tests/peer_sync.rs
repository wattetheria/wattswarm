use super::*;

#[test]
fn busy_contact_material_retries_without_disconnecting_peer() {
    exercise_busy_control_retry(false, false);
}

#[test]
fn busy_peer_relationship_retries_without_consuming_command_attempts() {
    exercise_busy_control_retry(true, false);
}

#[test]
fn busy_contact_material_expires_without_disconnecting_peer() {
    exercise_busy_control_retry(false, true);
}

#[test]
fn busy_peer_relationship_expires_without_disconnecting_peer() {
    exercise_busy_control_retry(true, true);
}

/// A bridge service that listens on loopback and publishes that address in its contact
/// material. The caller holds the env test mutex.
pub(super) fn loopback_bridge_service(dir: &Path, seed: [u8; 32]) -> NetworkBridgeService {
    let _bind = EnvVarGuard::set("WATTSWARM_IROH_BIND_ADDR", Some("127.0.0.1:0"));
    let _direct = EnvVarGuard::set("WATTSWARM_IROH_PUBLISH_DIRECT_ADDRS", Some("true"));
    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig {
                enable_local_discovery: false,
                ..NetworkP2pConfig::default()
            },
            dir.to_path_buf(),
            seed,
        )
        .unwrap(),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .unwrap();
    service.set_state_dir(dir.to_path_buf(), dir.join("ui.state"));
    service
}

fn exercise_busy_control_retry(relationship: bool, expire: bool) {
    use wattswarm_network_transport_iroh::{
        IrohControlStreamRequest, send_control_stream_request_for_network_peer_id_with_timeout,
        shutdown_local_iroh_data_plane,
    };

    let _env_lock = lock_env_test_mutex();
    let _debug = EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, Some("true"));
    let local_dir = temp_startup_dir("busy-control-local");
    let remote_dir = temp_startup_dir("busy-control-remote");
    let seeds = [[201_u8; 32], [202_u8; 32]];
    for (dir, seed) in [(&local_dir, seeds[0]), (&remote_dir, seeds[1])] {
        fs::write(dir.join("node_seed.hex"), hex::encode(seed)).unwrap();
        ensure_test_relay_urls(dir);
    }
    let mut local = loopback_bridge_service(&local_dir, seeds[0]);
    let mut remote = loopback_bridge_service(&remote_dir, seeds[1]);
    let mut local_node =
        crate::control::open_node(&local_dir, &local_dir.join("ui.state")).unwrap();
    let mut remote_node =
        crate::control::open_node(&remote_dir, &remote_dir.join("ui.state")).unwrap();
    let local_peer = local.local_peer_id().clone();
    let remote_peer = remote.local_peer_id().clone();
    let contact = export_local_contact_material_for_network_peer_id(
        &remote_dir,
        remote_peer.as_str(),
        observed_at_ms(),
    )
    .unwrap();
    assert!(
        contact.metadata.listen_addrs.iter().any(|address| {
            address
                .parse::<std::net::SocketAddr>()
                .is_ok_and(|address| address.ip().is_loopback() && address.port() != 0)
        }),
        "the exported contact must contain the actual ephemeral loopback port"
    );
    local
        .runtime
        .upsert_remote_contact_material(remote_peer.to_string(), contact.clone())
        .unwrap();
    remote
        .runtime
        .upsert_remote_contact_material(
            local_peer.to_string(),
            export_local_contact_material_for_network_peer_id(
                &local_dir,
                local_peer.as_str(),
                observed_at_ms(),
            )
            .unwrap(),
        )
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !(local.connected_peers.contains(&remote_peer)
        && remote.connected_peers.contains(&local_peer))
        && Instant::now() < deadline
    {
        local.try_tick(&mut local_node).unwrap();
        remote.try_tick(&mut remote_node).unwrap();
        thread::sleep(Duration::from_millis(5));
    }
    assert!(
        local.connected_peers.contains(&remote_peer),
        "the sender must be connected before testing busy"
    );
    assert!(
        remote.connected_peers.contains(&local_peer),
        "the receiver must be connected before testing busy"
    );
    let quiet_until = Instant::now() + Duration::from_secs(1);
    while Instant::now() < quiet_until {
        local.try_tick(&mut local_node).unwrap();
        remote.try_tick(&mut remote_node).unwrap();
        thread::sleep(Duration::from_millis(5));
    }
    remote.drain_runtime_diagnostics();
    let before_received = diagnostics::list_diagnostics(
        &remote_dir,
        &DiagnosticFilter {
            limit: Some(1000),
            ..DiagnosticFilter::default()
        },
    )
    .unwrap()
    .iter()
    .filter(|row| {
        row.phase == "control.inbound.received"
            && row.details["kind"]
                == if relationship {
                    "peer_relationship.v1"
                } else {
                    "contact_material.v1"
                }
    })
    .count();
    let kind = if relationship {
        "peer_relationship.v1"
    } else {
        "contact_material.v1"
    };
    let mut pressure = Vec::new();
    for index in 0..4 {
        let payload = if relationship {
            serde_json::to_vec(&PeerRelationshipRequest {
                source_node_id: local_peer.to_string(),
                target_node_id: remote_peer.to_string(),
                action: wire_peer_relationship_action(
                    crate::control::PeerRelationshipAction::Request,
                ),
                agent_envelope: Some(default_agent_envelope(
                    local_peer.as_str(),
                    remote_peer.as_str(),
                    "social.friend.request",
                    json!({"action": "request", "request_id": format!("pressure-{index}")}),
                )),
                contact_material: Some(
                    build_contact_material(&local_dir, local_peer.as_str()).unwrap(),
                ),
            })
            .unwrap()
        } else {
            serde_json::to_vec(&RawContactMaterialRequest {
                source_node_id: local_peer.to_string(),
                target_node_id: remote_peer.to_string(),
            })
            .unwrap()
        };
        let dir = local_dir.clone();
        let peer = local_peer.clone();
        let contact = contact.clone();
        pressure.push(thread::spawn(move || {
            send_control_stream_request_for_network_peer_id_with_timeout(
                &dir,
                peer.as_str(),
                &contact,
                &IrohControlStreamRequest {
                    kind: kind.to_owned(),
                    payload,
                },
                Duration::from_secs(15),
            )
        }));
    }
    // Hold real inbound requests without servicing the remote bridge loop.
    let mut held = Vec::new();
    let mut entered = 0;
    let deadline = Instant::now() + Duration::from_secs(5);
    while entered < 4 && Instant::now() < deadline {
        if let Some(event) = remote.runtime.try_next_event().unwrap() {
            if matches!(&event, NetworkRuntimeEvent::ContactMaterialRequest { .. }) && !relationship
                || matches!(&event, NetworkRuntimeEvent::PeerRelationshipRequest { .. })
                    && relationship
            {
                entered += 1;
                held.push(event);
            } else {
                remote
                    .process_runtime_event(&mut remote_node, event)
                    .unwrap();
            }
        }
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(
        entered, 4,
        "the real inbound admission slots must be occupied"
    );
    let envelope = default_agent_envelope(
        local_peer.as_str(),
        remote_peer.as_str(),
        "social.friend.request",
        json!({"action": "request", "request_id": "busy-business-request", "correlation_id": "busy-correlation"}),
    );
    if relationship {
        enqueue_peer_relationship_action_command(
            &local_dir,
            remote_peer.as_str(),
            crate::control::PeerRelationshipAction::Request,
            envelope.clone(),
        )
        .unwrap();
        assert_eq!(
            process_pending_network_commands(&mut local_node, &mut local, &local_dir).unwrap(),
            1
        );
    } else {
        local
            .request_peer_contact_material(remote_peer.as_str())
            .unwrap();
    }
    let first_contact_started_at = local
        .pending_contact_material_requests
        .values()
        .next()
        .map(|pending| pending.started_at);
    let first_relationship_started_at = local
        .pending_relationship_requests
        .values()
        .next()
        .map(|pending| pending.started_at_ms);
    let required_busy_count = if relationship && !expire { 6 } else { 2 };
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut busy_count = 0;
    let mut busy_received_at = None;
    let mut connected_after_busy = true;
    let mut reconnect_after_busy = false;
    while busy_count < required_busy_count && Instant::now() < deadline {
        let busy_seen = match local.try_tick(&mut local_node).unwrap() {
            Some(NetworkBridgeTick::TransportNotice { detail }) => detail.contains("busy"),
            Some(NetworkBridgeTick::PeerRelationshipFailed { error, .. }) => {
                error.starts_with("control_busy")
            }
            _ => false,
        };
        if busy_seen {
            if let Some(previous) = busy_received_at {
                assert!(
                    Instant::now().duration_since(previous) >= Duration::from_millis(950),
                    "each busy retry must wait one second"
                );
            }
            busy_count += 1;
            busy_received_at = Some(Instant::now());
            connected_after_busy &= local.connected_peers.contains(&remote_peer);
            reconnect_after_busy |= local.peer_reconnect_state.contains_key(&remote_peer);
        }
        if relationship {
            assert_eq!(
                process_pending_network_commands(&mut local_node, &mut local, &local_dir).unwrap(),
                0
            );
        }
        thread::sleep(Duration::from_millis(5));
    }
    // Keep the sender's real interactive slots occupied when the busy retry becomes due.
    for index in 0..4 {
        if relationship {
            local
                .runtime
                .send_contact_material_request(
                    &remote_peer,
                    RawContactMaterialRequest {
                        source_node_id: local_peer.to_string(),
                        target_node_id: remote_peer.to_string(),
                    },
                )
                .unwrap();
        } else {
            local
                .runtime
                .send_peer_relationship_request(
                    &remote_peer,
                    PeerRelationshipRequest {
                        source_node_id: local_peer.to_string(),
                        target_node_id: remote_peer.to_string(),
                        action: wire_peer_relationship_action(
                            crate::control::PeerRelationshipAction::Request,
                        ),
                        agent_envelope: Some(default_agent_envelope(
                            local_peer.as_str(),
                            remote_peer.as_str(),
                            "social.friend.request",
                            json!({"action": "request", "request_id": format!("occupier-{index}")}),
                        )),
                        contact_material: Some(
                            build_contact_material(&local_dir, local_peer.as_str()).unwrap(),
                        ),
                    },
                )
                .unwrap();
        }
    }
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut occupying = 0;
    while occupying < 4 && Instant::now() < deadline {
        if let Some(event) = remote.runtime.try_next_event().unwrap() {
            if matches!(&event, NetworkRuntimeEvent::ContactMaterialRequest { .. }) && relationship
                || matches!(&event, NetworkRuntimeEvent::PeerRelationshipRequest { .. })
                    && !relationship
            {
                occupying += 1;
            }
            held.push(event);
        }
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(
        occupying, 4,
        "real outbound interactive slots must be occupied"
    );
    let hold_until = Instant::now() + Duration::from_millis(1200);
    while Instant::now() < hold_until {
        local.try_tick(&mut local_node).unwrap();
        thread::sleep(Duration::from_millis(5));
    }
    let retained_while_local_slots_full = if relationship {
        local.pending_relationship_requests.len() == 1
    } else {
        local.pending_contact_material_requests.len() == 1
    } && local.connected_peers.contains(&remote_peer);
    let original_start_preserved = if relationship {
        local
            .pending_relationship_requests
            .values()
            .next()
            .map(|pending| pending.started_at_ms)
            == first_relationship_started_at
    } else {
        local
            .pending_contact_material_requests
            .values()
            .next()
            .map(|pending| pending.started_at)
            == first_contact_started_at
    };
    if expire {
        if relationship {
            for pending in local.pending_relationship_requests.values_mut() {
                pending.started_at_ms = (observed_at_ms() as i64) - 40_000;
                pending.retry_at = Some(Instant::now() + Duration::from_secs(1));
            }
        } else {
            for pending in local.pending_contact_material_requests.values_mut() {
                pending.started_at = Instant::now() - PENDING_CONTACT_MATERIAL_REQUEST_TTL;
                pending.retry_at = Some(Instant::now() + Duration::from_secs(1));
            }
        }
        local.try_tick(&mut local_node).unwrap();
    }
    for event in held {
        remote
            .process_runtime_event(&mut remote_node, event)
            .unwrap();
    }
    for request in pressure {
        let response = request.join().unwrap().unwrap();
        assert!(response.ok, "pressure response: {response:?}");
    }
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        assert_eq!(
            busy_count, required_busy_count,
            "the fifth real request must retry while admission remains busy"
        );
        assert!(
            connected_after_busy,
            "busy must not disconnect a healthy peer"
        );
        assert!(
            !reconnect_after_busy,
            "busy must not schedule peer reconnection"
        );
        assert!(
            retained_while_local_slots_full,
            "a busy retry must wait for local capacity without losing the original operation"
        );
        assert!(
            original_start_preserved,
            "busy retries must preserve the first send time"
        );
        if !expire && relationship {
            assert!(
                !local.release_stale_peer_relationship_action(
                    remote_peer.as_str(),
                    crate::control::PeerRelationshipAction::Request,
                    &envelope,
                    (observed_at_ms() as i64) + 60_000
                ),
                "deferred busy work is not an in-flight timeout"
            );
        } else if !expire {
            assert_eq!(
                local.expire_stale_contact_material_requests(
                    Instant::now() + PENDING_CONTACT_MATERIAL_REQUEST_TTL + Duration::from_secs(1)
                ),
                0,
                "deferred busy work is not an in-flight timeout"
            );
        }
        remote.drain_runtime_diagnostics();
        let observations = diagnostics::list_diagnostics(
            &remote_dir,
            &DiagnosticFilter {
                limit: Some(1000),
                ..DiagnosticFilter::default()
            },
        )
        .unwrap();
        assert_eq!(observations.iter().filter(|row| row.phase == "control.inbound.received" && row.details["kind"] == kind).count(), before_received + 4 + required_busy_count);
        // Anomalies keep their existing throttle; received observations retain every rejection.
        assert_eq!(
            observations
                .iter()
                .filter(|row| row.phase == "control.inbound"
                    && row.status == "busy"
                    && row.details["kind"] == kind)
                .count(),
            1
        );
        let busy = observations
            .iter()
            .find(|row| {
                row.phase == "control.inbound"
                    && row.status == "busy"
                    && row.details["kind"] == kind
            })
            .expect("rejected traffic must have a receiver diagnostic");
        assert_eq!(busy.source_node_id.as_deref(), Some(local_peer.as_str()));
        assert_eq!(busy.details["retry_after_ms"], 1000);
        if expire {
            assert!(local.connected_peers.contains(&remote_peer));
            assert!(!local.peer_reconnect_state.contains_key(&remote_peer));
            if relationship {
                assert!(
                    local.pending_relationship_requests.is_empty(),
                    "an expired busy relationship must stop even while local capacity is full"
                );
                let commands =
                    fs::read_to_string(local_dir.join("pending_network_commands.jsonl")).unwrap();
                let commands = commands
                    .lines()
                    .map(|line| serde_json::from_str::<Value>(line).unwrap())
                    .collect::<Vec<_>>();
                assert_eq!(commands.len(), 1);
                let command = &commands[0];
                assert!(command["next_retry_at"].as_i64().unwrap() > observed_at_ms() as i64);
                assert_eq!(
                    command["last_error"],
                    "peer relationship request timed out while remote busy"
                );
                assert_eq!(
                    command["agent_envelope"]["message_json"],
                    envelope.message_json
                );
            } else {
                assert!(
                    local.pending_contact_material_requests.is_empty(),
                    "an expired busy contact request must stop even while local capacity is full"
                );
                let expired = diagnostics::list_diagnostics(
                    &local_dir,
                    &DiagnosticFilter {
                        limit: Some(1000),
                        ..DiagnosticFilter::default()
                    },
                )
                .unwrap();
                assert!(
                    expired
                        .iter()
                        .any(|row| row.phase == "contact_material.pending.expired"
                            && row.details["reason"] == "remote_busy")
                );
            }
            return;
        }
        if relationship {
            let commands =
                fs::read_to_string(local_dir.join("pending_network_commands.jsonl")).unwrap();
            let command: Value = serde_json::from_str(
                commands
                    .lines()
                    .next()
                    .expect("command must remain queued while busy"),
            )
            .unwrap();
            assert_eq!(
                command["attempts"], 1,
                "busy must not consume queued command attempts"
            );
            assert!(command.get("last_error").is_none());
        }
        let deadline = Instant::now() + Duration::from_secs(3);
        let in_flight_retry = loop {
            local.try_tick(&mut local_node).unwrap();
            if let Some(event) = remote.runtime.try_next_event().unwrap() {
                if matches!(&event, NetworkRuntimeEvent::PeerRelationshipRequest { .. })
                    && relationship
                    || matches!(&event, NetworkRuntimeEvent::ContactMaterialRequest { .. })
                        && !relationship
                {
                    break event;
                }
                remote
                    .process_runtime_event(&mut remote_node, event)
                    .unwrap();
            }
            assert!(
                Instant::now() < deadline,
                "the real retry must be in flight"
            );
            thread::sleep(Duration::from_millis(5));
        };
        if relationship {
            let pending = local
                .pending_relationship_requests
                .values_mut()
                .next()
                .unwrap();
            assert!(pending.retry_at.is_none());
            pending.started_at_ms = (observed_at_ms() as i64) - 40_000;
        } else {
            let pending = local
                .pending_contact_material_requests
                .values_mut()
                .next()
                .unwrap();
            assert!(pending.retry_at.is_none());
            pending.started_at = Instant::now() - PENDING_CONTACT_MATERIAL_REQUEST_TTL;
        }
        local.try_tick(&mut local_node).unwrap();
        assert_eq!(
            if relationship {
                local.pending_relationship_requests.len()
            } else {
                local.pending_contact_material_requests.len()
            },
            1,
            "an already in-flight retry must retain its real transport result rather than create an orphaned late failure"
        );
        remote
            .process_runtime_event(&mut remote_node, in_flight_retry)
            .unwrap();
        let stop = std::sync::atomic::AtomicBool::new(false);
        thread::scope(|scope| {
            let remote_worker = scope.spawn(|| {
                while !stop.load(std::sync::atomic::Ordering::Acquire) {
                    remote.try_tick(&mut remote_node).unwrap();
                    thread::sleep(Duration::from_millis(5));
                }
            });
            let completion = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let deadline = Instant::now() + Duration::from_secs(5);
                loop {
                    if relationship {
                        local.try_tick(&mut local_node).unwrap();
                    } else {
                        local.tick(&mut local_node).unwrap();
                    }
                    let pending = if relationship {
                        local.pending_relationship_requests.len()
                    } else {
                        local.pending_contact_material_requests.len()
                    };
                    if pending == 0 {
                        break;
                    }
                    assert!(
                        Instant::now() < deadline,
                        "the original request must retry and complete after capacity is released"
                    );
                    thread::sleep(Duration::from_millis(5));
                }
            }));
            stop.store(true, std::sync::atomic::Ordering::Release);
            remote_worker.join().unwrap();
            if let Err(panic) = completion {
                std::panic::resume_unwind(panic);
            }
        });
        assert!(local.connected_peers.contains(&remote_peer));
        if relationship {
            let commands =
                fs::read_to_string(local_dir.join("pending_network_commands.jsonl")).unwrap();
            assert!(
                commands.trim().is_empty(),
                "only a successful response may remove the queued command"
            );
            let records =
                crate::control::load_peer_relationship_request_records_state(&remote_dir).unwrap();
            let matching = records
                .iter()
                .filter(|row| row.request_id == "busy-business-request")
                .collect::<Vec<_>>();
            assert_eq!(matching.len(), 1);
            assert_eq!(
                matching[0].agent_envelope.message,
                serde_json::from_str::<Value>(&envelope.message_json).unwrap()
            );
            assert_eq!(
                process_pending_network_commands(&mut local_node, &mut local, &local_dir).unwrap(),
                0
            );
        } else {
            assert!(local.runtime.allows_outbound_backfill_to(&remote_peer));
            let metadata = crate::control::load_peer_metadata_records_state(&local_dir).unwrap();
            let peer = metadata
                .iter()
                .find(|peer| peer.node_id == remote_peer.as_str())
                .expect("retried contact material must be persisted");
            assert!(peer.contact_material_signature.is_some());
            assert!(peer.contact_material.as_ref().unwrap()["encryption"]["private_message"]["public_key_b64"].as_str().is_some_and(|key| !key.is_empty()));
        }
    }));
    shutdown_local_iroh_data_plane(&local_dir);
    shutdown_local_iroh_data_plane(&remote_dir);
    fs::remove_dir_all(local_dir).unwrap();
    fs::remove_dir_all(remote_dir).unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[test]
fn monitoring_backfill_timeout_and_late_response_are_visible_with_debug() {
    let _env_lock = lock_env_test_mutex();
    let _debug = EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, Some("1"));
    let state_dir = temp_startup_dir("monitoring-backfill");
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).unwrap();
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).unwrap(),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .unwrap();
    service.set_state_dir(state_dir.clone(), state_dir.join("control.sqlite"));
    let peer = random_network_node_id();
    let request_id = BackfillRequestId::new(771);
    let mut state = PeerSyncState::new(Instant::now());
    state.smoothed_backfill_latency_ms = Some(125);
    state.record_pending_backfill_with_timeout(
        request_id,
        SwarmScope::Global,
        None,
        Instant::now() - Duration::from_secs(60),
        Duration::from_secs(7),
    );
    service.peer_sync_state.insert(peer.clone(), state);
    assert_eq!(service.expire_stale_backfill_requests(Instant::now()), 1);
    let entries = diagnostics::list_diagnostics(&state_dir, &DiagnosticFilter::default()).unwrap();
    let timeout = entries
        .iter()
        .find(|entry| entry.phase == "backfill.timeout")
        .unwrap();
    assert_eq!(timeout.source_node_id.as_deref(), Some(peer.as_str()));
    assert_eq!(timeout.object_id.as_deref(), Some("771"));
    assert_eq!(timeout.details["smoothed_latency_ms"], 125);
    assert_eq!(timeout.details["timeout_ms"], 7000);
    assert_eq!(timeout.details["limit"], BACKFILL_BATCH_EVENTS);
    assert_eq!(timeout.details["attempt"], 1);
    service
        .process_runtime_event(
            &mut node,
            NetworkRuntimeEvent::BackfillResponse {
                peer: peer.clone(),
                request_id,
                response: BackfillResponse {
                    scope: SwarmScope::Global,
                    next_from_event_seq: 0,
                    head_only: true,
                    feed_key: None,
                    review: None,
                    head_event_ids: Vec::new(),
                    events: Vec::new(),
                },
            },
        )
        .unwrap();
    assert_eq!(service.peer_sync_state[&peer].inflight_backfills(), 0);
    let entries = diagnostics::list_diagnostics(&state_dir, &DiagnosticFilter::default()).unwrap();
    let late = entries
        .iter()
        .find(|entry| entry.phase == "backfill.response" && entry.status == "late_response")
        .unwrap();
    assert_eq!(late.source_node_id.as_deref(), Some(peer.as_str()));
    assert_eq!(late.details["request_id"], "771");
    fs::remove_dir_all(state_dir).unwrap();
}

fn register_contacted_peer(
    service: &mut NetworkBridgeService,
    label: &str,
    seed: [u8; 32],
) -> (PathBuf, NetworkNodeId) {
    let dir = temp_startup_dir(label);
    std::fs::write(dir.join("node_seed.hex"), hex::encode(seed)).expect("write seed");
    ensure_test_relay_urls(&dir);
    let peer = NetworkNodeId::new(
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&dir)
            .expect("peer endpoint")
            .to_string(),
    )
    .expect("peer id");
    let contact =
        export_local_contact_material_for_network_peer_id(&dir, peer.as_str(), observed_at_ms())
            .expect("contact");
    service
        .runtime
        .upsert_remote_contact_material(peer.to_string(), contact)
        .expect("upsert contact");
    service.mark_peer_connected(peer.clone());
    (dir, peer)
}

#[test]
fn probe_peer_contact_material_sends_for_disconnected_peer_with_contact_material() {
    let dir = temp_startup_dir("contact-material-disconnected-peer");
    std::fs::write(dir.join("node_seed.hex"), hex::encode([121_u8; 32])).expect("write seed");
    ensure_test_relay_urls(&dir);
    let peer = NetworkNodeId::new(
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&dir)
            .expect("peer endpoint")
            .to_string(),
    )
    .expect("peer id");
    let contact =
        export_local_contact_material_for_network_peer_id(&dir, peer.as_str(), observed_at_ms())
            .expect("contact");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service
        .runtime
        .upsert_remote_contact_material(peer.to_string(), contact)
        .expect("upsert contact");

    let request_id = service
        .probe_peer_contact_material(&peer)
        .expect("probe disconnected peer");

    assert!(request_id.is_some());
    assert_eq!(
        service.pending_contact_material_request_count_for_peer(&peer),
        1
    );

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&dir);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn successful_contact_probe_emits_connected_only_on_first_liveness_transition() {
    let local_dir = temp_startup_dir("contact-material-connected-tick-local");
    let remote_dir = temp_startup_dir("contact-material-connected-tick-remote");
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode([122_u8; 32]))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode([123_u8; 32]))
        .expect("write remote seed");
    ensure_test_relay_urls(&local_dir);
    ensure_test_relay_urls(&remote_dir);
    let remote_peer = NetworkNodeId::new(
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string(),
    )
    .expect("remote peer id");
    let remote_contact = export_local_contact_material_for_network_peer_id(
        &remote_dir,
        remote_peer.as_str(),
        observed_at_ms(),
    )
    .expect("remote contact");
    let raw_remote_contact =
        build_contact_material(&remote_dir, remote_peer.as_str()).expect("raw remote contact");
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            [122_u8; 32],
        )
        .expect("iroh node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(local_dir.clone(), local_dir.join("ui.state"));
    service
        .upsert_remote_contact_material(remote_peer.to_string(), remote_contact.clone())
        .expect("upsert remote contact");

    let response_for = |target_node_id: String| RawContactMaterialResponse {
        source_node_id: remote_peer.to_string(),
        target_node_id,
        applied: true,
        contact_material: Some(raw_remote_contact.clone()),
        detail: None,
        updated_at: observed_at_ms(),
    };
    let first_request_id = service
        .probe_peer_contact_material(&remote_peer)
        .expect("first contact probe")
        .expect("first request id");
    let first = service
        .process_runtime_event(
            &mut node,
            NetworkRuntimeEvent::ContactMaterialResponse {
                peer: remote_peer.clone(),
                request_id: first_request_id,
                response: response_for(service.local_peer_id().to_string()),
            },
        )
        .expect("first contact response");
    assert!(matches!(
        first,
        NetworkBridgeTick::Connected { peer } if peer == remote_peer
    ));

    let repeated_request_id = service
        .probe_peer_contact_material(&remote_peer)
        .expect("repeated contact probe")
        .expect("repeated request id");
    let repeated = service
        .process_runtime_event(
            &mut node,
            NetworkRuntimeEvent::ContactMaterialResponse {
                peer: remote_peer.clone(),
                request_id: repeated_request_id,
                response: response_for(service.local_peer_id().to_string()),
            },
        )
        .expect("repeated contact response");
    assert!(matches!(
        repeated,
        NetworkBridgeTick::TransportNotice { detail }
            if detail == format!("contact_material_updated peer={remote_peer}")
    ));

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    std::fs::remove_dir_all(local_dir).expect("cleanup local");
    std::fs::remove_dir_all(remote_dir).expect("cleanup remote");
}

#[test]
fn inbound_contact_request_that_connects_a_peer_requests_backfill() {
    use wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane;

    let _env_lock = lock_env_test_mutex();
    let local_dir = temp_startup_dir("contact-request-backfill-local");
    let remote_dir = temp_startup_dir("contact-request-backfill-remote");
    let seeds = [[211_u8; 32], [212_u8; 32]];
    for (dir, seed) in [(&local_dir, seeds[0]), (&remote_dir, seeds[1])] {
        fs::write(dir.join("node_seed.hex"), hex::encode(seed)).unwrap();
        ensure_test_relay_urls(dir);
    }
    let mut local = loopback_bridge_service(&local_dir, seeds[0]);
    let mut remote = loopback_bridge_service(&remote_dir, seeds[1]);
    let mut remote_node =
        crate::control::open_node(&remote_dir, &remote_dir.join("ui.state")).unwrap();
    let local_peer = local.local_peer_id().clone();
    let remote_peer = remote.local_peer_id().clone();
    for (service, peer, dir) in [
        (&mut local, &remote_peer, &remote_dir),
        (&mut remote, &local_peer, &local_dir),
    ] {
        let contact =
            export_local_contact_material_for_network_peer_id(dir, peer.as_str(), observed_at_ms())
                .unwrap();
        service
            .runtime
            .upsert_remote_contact_material(peer.to_string(), contact)
            .unwrap();
    }
    remote.remember_global_backfill_provider(local_peer.clone());

    local
        .probe_peer_contact_material(&remote_peer)
        .expect("send contact request")
        .expect("contact request id");
    // The request must reach the bridge before any connection event of the same peer.
    let deadline = Instant::now() + Duration::from_secs(10);
    let request = loop {
        assert!(
            Instant::now() < deadline,
            "the contact request did not arrive"
        );
        match remote.runtime.try_next_event().unwrap() {
            Some(event @ NetworkRuntimeEvent::ContactMaterialRequest { .. }) => break event,
            _ => thread::sleep(Duration::from_millis(5)),
        }
    };
    assert!(!remote.connected_peers.contains(&local_peer));

    let tick = remote
        .process_runtime_event(&mut remote_node, request)
        .expect("serve contact request");

    assert!(matches!(
        tick,
        NetworkBridgeTick::Connected { peer } if peer == local_peer
    ));
    assert_eq!(
        remote
            .peer_sync_state
            .get(&local_peer)
            .expect("peer sync state")
            .inflight_backfills(),
        1,
        "the peer connected through its contact request, so backfill starts here"
    );

    shutdown_local_iroh_data_plane(&local_dir);
    shutdown_local_iroh_data_plane(&remote_dir);
    let _ = fs::remove_dir_all(local_dir);
    let _ = fs::remove_dir_all(remote_dir);
}

#[test]
fn smarter_backfill_prefers_peer_with_known_scope_activity() {
    let dir_a = temp_startup_dir("backfill-peer-a");
    let dir_b = temp_startup_dir("backfill-peer-b");
    std::fs::write(dir_a.join("node_seed.hex"), hex::encode([41_u8; 32])).expect("write seed a");
    std::fs::write(dir_b.join("node_seed.hex"), hex::encode([42_u8; 32])).expect("write seed b");
    ensure_test_relay_urls(&dir_a);
    ensure_test_relay_urls(&dir_b);
    let node_a = NetworkNodeId::new(
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&dir_a)
            .expect("node a endpoint")
            .to_string(),
    )
    .expect("node a id");
    let node_b = NetworkNodeId::new(
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&dir_b)
            .expect("node b endpoint")
            .to_string(),
    )
    .expect("node b id");
    let target_scope = SwarmScope::Region("sol-1".to_owned());
    let other_scope = SwarmScope::Node("lab-2".to_owned());
    let now = Instant::now();

    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global, target_scope.clone()],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    let contact_a = export_local_contact_material_for_network_peer_id(
        &dir_a,
        node_a.as_str(),
        observed_at_ms(),
    )
    .expect("contact a");
    let contact_b = export_local_contact_material_for_network_peer_id(
        &dir_b,
        node_b.as_str(),
        observed_at_ms(),
    )
    .expect("contact b");
    service
        .runtime
        .upsert_remote_contact_material(node_a.to_string(), contact_a)
        .expect("upsert contact a");
    service
        .runtime
        .upsert_remote_contact_material(node_b.to_string(), contact_b)
        .expect("upsert contact b");
    service.connected_peers.insert(node_a.clone());
    service.connected_peers.insert(node_b.clone());

    let mut state_a = PeerSyncState::new(now - Duration::from_secs(30));
    state_a.known_scopes.insert(other_scope);
    let mut state_b = PeerSyncState::new(now - Duration::from_secs(30));
    state_b.known_scopes.insert(target_scope.clone());
    service.peer_sync_state.insert(node_a, state_a);
    service.peer_sync_state.insert(node_b.clone(), state_b);

    assert_eq!(
        service.preferred_backfill_peer_for_scope(&target_scope, now),
        Some(node_b)
    );
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&dir_a);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&dir_b);
    let _ = std::fs::remove_dir_all(dir_a);
    let _ = std::fs::remove_dir_all(dir_b);
}

#[test]
fn public_backfill_spreads_load_and_fails_over_one_provider_at_a_time() {
    let providers = [
        random_network_node_id(),
        random_network_node_id(),
        random_network_node_id(),
    ];
    let lane = BackfillLaneKey::new(&SwarmScope::Global, None);
    let mut counts = [0u32; 3];
    for _ in 0..600 {
        let reader = random_network_node_id();
        let first = providers
            .iter()
            .enumerate()
            .max_by_key(|(_, p)| NetworkBridgeService::provider_rank(&reader, &lane, p))
            .unwrap()
            .0;
        counts[first] += 1;
    }
    assert!(counts.iter().all(|n| (100..300).contains(n)), "{counts:?}");

    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).unwrap(),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .unwrap();
    let node = Node::open_in_memory_with_roles(&[Role::Proposer]).unwrap();
    let ordinary = random_network_node_id();
    for peer in providers.iter().chain([&ordinary]) {
        let (_, contact) = super::super::bootstrap_contact::relay_contact_material_for_peer(
            peer,
            &["https://127.0.0.1:1".into()],
        )
        .unwrap();
        service
            .runtime
            .upsert_remote_contact_material(peer.to_string(), contact)
            .unwrap();
        service.mark_peer_connected(peer.clone());
        if peer != &ordinary {
            service.remember_global_backfill_provider(peer.clone());
        }
    }
    service.record_peer_scope_activity(ordinary.clone(), &SwarmScope::Global);
    for peer in &providers {
        assert!(!service.request_backfill_for_peer_now(peer, &node).unwrap());
    }
    let mut expected = providers.to_vec();
    expected.sort_by_key(|p| {
        std::cmp::Reverse(NetworkBridgeService::provider_rank(
            &service.local_peer_id(),
            &lane,
            p,
        ))
    });
    for peer in std::iter::once(&ordinary).chain(expected.iter()) {
        assert_eq!(service.run_anti_entropy(&node).unwrap(), 1);
        assert_eq!(service.peer_sync_state[peer].inflight_backfills(), 1);
        assert_eq!(service.run_anti_entropy(&node).unwrap(), 0);
        let pending = service
            .peer_sync_state
            .get_mut(peer)
            .unwrap()
            .inflight_backfill_requests
            .values_mut()
            .next()
            .unwrap();
        assert!(pending.request.head_only);
        pending.sent_at = Instant::now() - pending.timeout;
        assert_eq!(service.expire_stale_backfill_requests(Instant::now()), 1);
    }
    assert_eq!(service.run_anti_entropy(&node).unwrap(), 0);
}

#[test]
fn global_backfill_rechecks_a_provider_on_a_live_hint_not_on_a_timer() {
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).unwrap(),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .unwrap();
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).unwrap();
    let source = Node::open_in_memory_with_roles(&[Role::Proposer]).unwrap();
    let provider = random_network_node_id();
    let ordinary = random_network_node_id();
    for peer in [&provider, &ordinary] {
        let (_, contact) = super::super::bootstrap_contact::relay_contact_material_for_peer(
            peer,
            &["https://127.0.0.1:1".into()],
        )
        .unwrap();
        service
            .runtime
            .upsert_remote_contact_material(peer.to_string(), contact)
            .unwrap();
    }
    service.mark_peer_connected(provider.clone());
    service.remember_global_backfill_provider(provider.clone());
    let lane = BackfillLaneKey::new(&SwarmScope::Global, None);
    let due = |service: &mut NetworkBridgeService| {
        service.public_backfills.get_mut(&lane).unwrap().next_check = Some(Instant::now());
    };
    for hinted in [false, true] {
        assert_eq!(service.run_anti_entropy(&node).unwrap(), 1);
        let (&request_id, pending) = service.peer_sync_state[&provider]
            .inflight_backfill_requests
            .iter()
            .next()
            .unwrap();
        assert!(pending.request.head_only);
        let response =
            backfill_response_for_request(&source, "source", &pending.request, 256, 256).unwrap();
        service
            .process_runtime_event(
                &mut node,
                NetworkRuntimeEvent::BackfillResponse {
                    peer: provider.clone(),
                    request_id,
                    response,
                },
            )
            .unwrap();
        // The interval alone never sends a second request to the provider.
        due(&mut service);
        assert_eq!(service.run_anti_entropy(&node).unwrap(), 0);
        if hinted {
            break;
        }
        // A neighbor compares heads on its own, so the hint changes nothing.
        service.mark_peer_connected(ordinary.clone());
        service.recheck_global_backfill();
        assert!(service.public_backfills[&lane].checked);
        service.mark_peer_disconnected(ordinary.clone());
        // The provider compares heads with this node, as it does after a restart.
        // The test has no stream to answer on, so only the reply fails.
        let unanswered = service
            .process_runtime_event(
                &mut node,
                NetworkRuntimeEvent::BackfillRequest {
                    peer: provider.clone(),
                    request: BackfillRequest {
                        scope: SwarmScope::Global,
                        from_event_seq: 0,
                        limit: 8,
                        head_only: true,
                        feed_key: None,
                        exclude_topic_events: true,
                        known_event_ids: Vec::new(),
                    },
                    request_id: serde_json::from_value(serde_json::json!(7)).unwrap(),
                },
            )
            .unwrap_err();
        assert!(
            unanswered
                .to_string()
                .contains("unknown backfill response request id")
        );
        assert!(!service.public_backfills[&lane].checked);
        // A hint is not repeated while its check is still waiting.
        let scheduled = service.public_backfills[&lane].next_check;
        service.recheck_global_backfill();
        assert_eq!(service.public_backfills[&lane].next_check, scheduled);
        due(&mut service);
    }
}

#[test]
fn global_backfill_prefers_connected_neighbors_but_group_requires_known_scope() {
    let dir = temp_startup_dir("backfill-peer-unknown-scope");
    std::fs::write(dir.join("node_seed.hex"), hex::encode([44_u8; 32])).expect("write seed");
    ensure_test_relay_urls(&dir);
    let peer = NetworkNodeId::new(
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&dir)
            .expect("peer endpoint")
            .to_string(),
    )
    .expect("peer id");
    let contact =
        export_local_contact_material_for_network_peer_id(&dir, peer.as_str(), observed_at_ms())
            .expect("contact");
    let target_scope = SwarmScope::Group("crew-7".to_owned());
    let now = Instant::now();
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");

    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global, target_scope.clone()],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service
        .runtime
        .upsert_remote_contact_material(peer.to_string(), contact)
        .expect("upsert contact");
    service.connected_peers.insert(peer.clone());
    service.peer_sync_state.insert(
        peer.clone(),
        PeerSyncState::new(now - Duration::from_secs(30)),
    );

    assert_eq!(
        service.preferred_backfill_peer_for_scope(&SwarmScope::Global, now),
        Some(peer.clone())
    );
    assert_eq!(
        service.scopes_to_request_for_peer(&peer),
        Vec::<SwarmScope>::new()
    );
    assert!(
        !service
            .request_backfill_scopes_for_peer_now(&peer, &node, &[SwarmScope::Global])
            .expect("skip non-provider global backfill")
    );

    service.remember_global_backfill_provider(peer.clone());
    assert_eq!(
        service.preferred_backfill_peer_for_scope(&SwarmScope::Global, now),
        Some(peer.clone())
    );
    assert_eq!(
        service.scopes_to_request_for_peer(&peer),
        vec![SwarmScope::Global]
    );
    assert_eq!(
        service.preferred_backfill_peer_for_scope(&target_scope, now),
        None
    );

    service
        .handle_runtime_event(
            &mut node,
            Ok(NetworkRuntimeEvent::GossipNeighborUp {
                peer: peer.clone(),
                scope: target_scope.clone(),
                kind: GossipKind::Events,
            }),
        )
        .expect("gossip neighbor up");
    assert_eq!(
        service.preferred_backfill_peer_for_scope(&target_scope, now),
        Some(peer.clone())
    );

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&dir);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn outbound_backfill_request_does_not_record_peer_liveness() {
    let dir = temp_startup_dir("outbound-backfill-no-liveness");
    std::fs::write(dir.join("node_seed.hex"), hex::encode([45_u8; 32])).expect("write seed");
    ensure_test_relay_urls(&dir);
    let peer = NetworkNodeId::new(
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&dir)
            .expect("peer endpoint")
            .to_string(),
    )
    .expect("peer id");
    let contact =
        export_local_contact_material_for_network_peer_id(&dir, peer.as_str(), observed_at_ms())
            .expect("contact");
    let node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("service node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service
        .runtime
        .upsert_remote_contact_material(peer.to_string(), contact)
        .expect("upsert contact");
    service.remember_global_backfill_provider(peer.clone());

    assert!(
        service
            .request_backfill_scopes_for_peer_now(&peer, &node, &[SwarmScope::Global])
            .expect("send outbound backfill request")
    );
    let state = service
        .peer_sync_state
        .get(&peer)
        .expect("outbound peer sync state");
    assert!(!state.recently_seen_at(Instant::now()));
    assert_eq!(state.last_seen_age_ms_at(observed_at_ms()), None);

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&dir);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn stale_connected_peer_is_not_backfill_eligible_until_liveness_refresh() {
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    let (dir, peer) =
        register_contacted_peer(&mut service, "stale-connected-peer-backfill", [47_u8; 32]);
    let now = Instant::now();
    let mut state = PeerSyncState::new(now - PEER_LAST_SEEN_TTL - Duration::from_secs(1));
    state.known_scopes.insert(SwarmScope::Global);
    service.peer_sync_state.insert(peer.clone(), state);
    service.remember_global_backfill_provider(peer.clone());

    assert_eq!(
        service.preferred_backfill_peer_for_scope(&SwarmScope::Global, now),
        None
    );

    service.record_peer_liveness(peer.clone());

    assert_eq!(
        service.preferred_backfill_peer_for_scope(&SwarmScope::Global, Instant::now()),
        Some(peer.clone())
    );

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&dir);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn peer_liveness_refresh_does_not_persist_peer_sync_state() {
    let dir = temp_startup_dir("peer-liveness-memory-only");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(dir.clone(), dir.join("ui.state"));
    let peer = random_network_node_id();

    service.record_peer_liveness(peer.clone());

    assert!(service.peer_recently_seen_at(&peer, Instant::now()));
    let persisted = crate::control::load_network_peer_sync_state_records_state(&dir)
        .expect("load peer sync rows");
    assert!(persisted.is_empty());

    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn persisted_last_seen_survives_reload_without_restoring_liveness() {
    let dir = temp_startup_dir("peer-last-seen-reload");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(dir.clone(), dir.join("ui.state"));
    let peer = random_network_node_id();
    let observed_after = observed_at_ms();

    assert!(service.mark_peer_connected(peer.clone()));
    service.record_peer_liveness(peer.clone());
    assert!(service.mark_peer_disconnected(peer.clone()));

    let persisted = crate::control::load_network_peer_sync_state_records_state(&dir)
        .expect("load peer sync rows");
    let last_observed_at = persisted[0]
        .last_observed_at
        .expect("persisted last observed timestamp");
    assert!(last_observed_at >= observed_after);

    let mut reloaded = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("reloaded node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("reloaded service");
    reloaded.set_state_dir(dir.clone(), dir.join("ui.state"));
    let state = reloaded
        .peer_sync_state
        .get(&peer)
        .expect("reloaded peer sync state");
    assert!(!state.recently_seen_at(Instant::now()));
    assert!(state.last_seen_age_ms_at(observed_at_ms()).is_some());

    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn stale_connected_peer_expires_and_becomes_reconnect_candidate() {
    let _env_lock = lock_env_test_mutex();
    let _debug_diagnostics =
        EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, Some("true"));
    let service_dir = temp_startup_dir("stale-connected-peer-diagnostic");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(service_dir.clone(), service_dir.join("ui.state"));
    let (dir, peer) =
        register_contacted_peer(&mut service, "stale-connected-peer-expire", [48_u8; 32]);
    service.record_peer_liveness_from(peer.clone(), "backfill_request");
    let now = Instant::now();
    service
        .peer_sync_state
        .get_mut(&peer)
        .expect("peer state")
        .last_seen_at = now - PEER_LAST_SEEN_TTL - Duration::from_secs(1);

    assert_eq!(service.expire_stale_connected_peers(now), 1);
    assert!(!service.connected_peers.contains(&peer));
    assert_eq!(service.reconnect_attempts_for_peer(&peer), Some(0));
    let raw = fs::read_to_string(service_dir.join("diagnostics/wattswarm_node.jsonl"))
        .expect("diagnostic log");
    let diagnostic = raw
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("diagnostic json"))
        .find(|entry| entry["phase"] == "connection.expired_stale")
        .expect("stale connection diagnostic");
    assert_eq!(diagnostic["status"], "disconnected");
    assert_eq!(diagnostic["object_kind"], "peer");
    assert_eq!(diagnostic["object_id"], peer.to_string());
    assert_eq!(diagnostic["source_node_id"], peer.to_string());
    assert_eq!(
        diagnostic["details"]["reason"],
        "peer_last_seen_ttl_expired"
    );
    assert_eq!(diagnostic["details"]["peer_id"], peer.to_string());
    assert_eq!(diagnostic["details"]["last_seen_observed"], true);
    assert_eq!(
        diagnostic["details"]["last_seen_source"],
        "backfill_request"
    );
    assert!(diagnostic["details"]["last_observed_at_ms"].is_number());
    assert_eq!(
        diagnostic["details"]["stale_after_ms"],
        u64::try_from(PEER_LAST_SEEN_TTL.as_millis()).expect("stale ttl fits u64")
    );
    assert_eq!(diagnostic["details"]["inflight_backfills"], 0);
    assert_eq!(diagnostic["details"]["known_scope_count"], 0);

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&dir);
    let _ = std::fs::remove_dir_all(dir);
    let _ = std::fs::remove_dir_all(service_dir);
}

#[test]
fn peer_relationship_action_allows_recently_seen_peer_without_live_connection() {
    let local_dir = temp_startup_dir("relationship-action-contact-local");
    let remote_dir = temp_startup_dir("relationship-action-contact-remote");
    let local_seed = [113u8; 32];
    let remote_seed = [114u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode(remote_seed))
        .expect("write remote seed");
    ensure_test_relay_urls(&local_dir);
    ensure_test_relay_urls(&remote_dir);

    let remote_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string();
    let peer = NetworkNodeId::new(remote_endpoint.clone()).expect("remote peer id");
    let remote_contact = export_local_contact_material_for_network_peer_id(
        &remote_dir,
        &remote_endpoint,
        observed_at_ms(),
    )
    .expect("remote contact");

    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("local node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(local_dir.clone(), local_dir.join("ui.state"));
    service
        .runtime
        .upsert_remote_contact_material(peer.to_string(), remote_contact)
        .expect("upsert contact");
    assert!(!service.connected_peers.contains(&peer));
    service.record_peer_liveness(peer.clone());

    let request_id = service
        .send_peer_relationship_action(
            &remote_endpoint,
            crate::control::PeerRelationshipAction::Request,
            None,
        )
        .expect("relationship request should be queued through runtime contact material");

    assert!(
        service
            .pending_relationship_requests
            .contains_key(&request_id)
    );
    assert!(service.reconnect_attempts_for_peer(&peer).is_some());

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    let _ = std::fs::remove_dir_all(local_dir);
    let _ = std::fs::remove_dir_all(remote_dir);
}

#[test]
fn peer_relationship_action_records_outbound_contact_material_diagnostic() {
    let _env_lock = lock_env_test_mutex();
    let _debug = EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, None);
    let local_dir = temp_startup_dir("relationship-action-diagnostic-local");
    let remote_dir = temp_startup_dir("relationship-action-diagnostic-remote");
    let local_seed = [117u8; 32];
    let remote_seed = [118u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode(remote_seed))
        .expect("write remote seed");
    ensure_test_relay_urls(&local_dir);
    ensure_test_relay_urls(&remote_dir);

    let remote_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string();
    let peer = NetworkNodeId::new(remote_endpoint.clone()).expect("remote peer id");
    let remote_contact = export_local_contact_material_for_network_peer_id(
        &remote_dir,
        &remote_endpoint,
        observed_at_ms(),
    )
    .expect("remote contact");

    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("local node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(local_dir.clone(), local_dir.join("ui.state"));
    service
        .runtime
        .upsert_remote_contact_material(peer.to_string(), remote_contact)
        .expect("upsert contact");
    assert!(!service.connected_peers.contains(&peer));
    assert!(!service.peer_recently_seen_at(&peer, Instant::now()));

    service
        .send_peer_relationship_action(
            &remote_endpoint,
            crate::control::PeerRelationshipAction::Request,
            None,
        )
        .expect("send relationship request");

    let raw = std::fs::read_to_string(local_dir.join("diagnostics/wattswarm_node.jsonl"))
        .expect("diagnostics");
    assert!(raw.contains("\"phase\":\"peer_relationship.request\""));
    assert!(raw.contains("\"status\":\"sent\""));
    assert!(raw.contains("\"has_contact_material\":true"));
    assert!(raw.contains("\"contact_material_has_private_message_key\":true"));
    assert!(raw.contains("\"contact_material_private_message_key_len\":44"));
    assert!(!raw.contains("\"contact_material\":"));
    assert!(!raw.contains("\"public_key_b64\""));

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    let _ = std::fs::remove_dir_all(local_dir);
    let _ = std::fs::remove_dir_all(remote_dir);
}

#[test]
fn peer_relationship_action_loads_persisted_contact_for_never_seen_peer() {
    let local_dir = temp_startup_dir("relationship-first-contact-local");
    let remote_dir = temp_startup_dir("relationship-first-contact-remote");
    let local_seed = [115u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode([116u8; 32]))
        .expect("write remote seed");
    ensure_test_relay_urls(&local_dir);
    ensure_test_relay_urls(&remote_dir);
    let remote_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string();
    let peer = NetworkNodeId::new(remote_endpoint.clone()).expect("remote peer id");
    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("local node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(local_dir.clone(), local_dir.join("ui.state"));
    let contact = build_contact_material(&remote_dir, &remote_endpoint).expect("remote contact");
    upsert_contact_material_for_peer(&local_dir, &remote_endpoint, &contact)
        .expect("persist contact after startup");
    assert!(!service.runtime.allows_outbound_backfill_to(&peer));
    assert!(!service.connected_peers.contains(&peer));
    assert!(!service.peer_recently_seen_at(&peer, Instant::now()));

    let request_id = service
        .send_peer_relationship_action(
            &remote_endpoint,
            crate::control::PeerRelationshipAction::Request,
            None,
        )
        .expect("first relationship request uses persisted contact");
    assert!(service.runtime.allows_outbound_backfill_to(&peer));
    assert!(
        service
            .pending_relationship_requests
            .contains_key(&request_id)
    );
    assert!(service.reconnect_attempts_for_peer(&peer).is_some());

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    let _ = std::fs::remove_dir_all(local_dir);
    let _ = std::fs::remove_dir_all(remote_dir);
}

#[test]
fn peer_relationship_action_still_requires_contact_material() {
    let dir = temp_startup_dir("relationship-missing-contact");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(dir.clone(), dir.join("ui.state"));
    let peer = random_network_node_id();
    let error = service
        .send_peer_relationship_action(
            peer.as_str(),
            crate::control::PeerRelationshipAction::Request,
            None,
        )
        .expect_err("missing contact must still be rejected");
    assert_eq!(
        error.to_string(),
        "peer relationship actions require peer contact material"
    );
    assert!(service.pending_relationship_requests.is_empty());

    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn contact_material_failures_record_peer_diagnostics() {
    let _env_lock = lock_env_test_mutex();
    let _debug_diagnostics =
        EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, Some("true"));
    let dir = temp_startup_dir("contact-material-failure-diagnostic");
    let peer = random_network_node_id();
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(dir.clone(), dir.join("ui.state"));

    service
        .handle_runtime_event(
            &mut node,
            Ok(NetworkRuntimeEvent::ContactMaterialOutboundFailure {
                peer: peer.clone(),
                request_id: crate::network_p2p::ContactMaterialRequestId::new(42),
                error: format!(
                    concat!(
                        "iroh control stream request timed out stage=read timeout_ms=30000 contact=",
                        "{{\"peer_id\":\"{0}\",\"endpoint_id\":\"{0}\",",
                        "\"relay_urls\":[\"https://relay.wattetheria.com\"]}}"
                    ),
                    peer
                ),
            }),
        )
        .expect("outbound failure");
    service
        .handle_runtime_event(
            &mut node,
            Ok(NetworkRuntimeEvent::ContactMaterialInboundFailure {
                peer: peer.clone(),
                error: "malformed contact material".to_owned(),
            }),
        )
        .expect("inbound failure");

    let raw =
        fs::read_to_string(dir.join("diagnostics/wattswarm_node.jsonl")).expect("diagnostic log");
    assert!(raw.contains("\"phase\":\"contact_material.outbound\""));
    assert!(raw.contains("\"phase\":\"contact_material.inbound\""));
    assert!(raw.contains("\"status\":\"failed\""));
    assert!(raw.contains(&format!("\"object_id\":\"{}\"", peer)));
    assert!(raw.contains(&format!("\"source_node_id\":\"{}\"", peer)));
    assert!(raw.contains("\"request_id\":\"ContactMaterialRequestId(42)\""));
    assert!(raw.contains("\"timed_out\":true"));
    assert!(raw.contains("\"control_stage\":\"read\""));
    assert!(raw.contains("\"relay_urls\":[\"https://relay.wattetheria.com\"]"));
    assert!(raw.contains("\"error\":\"malformed contact material\""));

    let rows = diagnostics::list_diagnostics(
        &dir,
        &diagnostics::DiagnosticFilter {
            source_node_id: Some(peer.to_string()),
            limit: Some(10),
            ..diagnostics::DiagnosticFilter::default()
        },
    )
    .expect("list diagnostics");
    assert_eq!(rows.len(), 2);

    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn contact_material_inbound_request_records_handler_diagnostics() {
    let _env_lock = lock_env_test_mutex();
    let _debug = EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, None);
    let dir = temp_startup_dir("contact-material-inbound-diagnostic");
    let local_seed = [119u8; 32];
    std::fs::write(dir.join("node_seed.hex"), hex::encode(local_seed)).expect("write local seed");
    ensure_test_relay_urls(&dir);
    let peer = random_network_node_id();
    let request_id: crate::network_p2p::InboundRequestId =
        serde_json::from_value(json!(7)).expect("request id");
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(NetworkP2pConfig::default(), dir.clone(), local_seed)
            .expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(dir.clone(), dir.join("ui.state"));

    let err = service
        .handle_runtime_event(
            &mut node,
            Ok(NetworkRuntimeEvent::ContactMaterialRequest {
                peer: peer.clone(),
                request: crate::network_p2p::ContactMaterialRequest {
                    source_node_id: peer.to_string(),
                    target_node_id: service.local_peer_id().to_string(),
                },
                request_id,
            }),
        )
        .expect_err("missing response channel");
    assert!(
        err.to_string()
            .contains("unknown contact material response request id 7")
    );

    let raw =
        fs::read_to_string(dir.join("diagnostics/wattswarm_node.jsonl")).expect("diagnostic log");
    assert!(raw.contains("\"phase\":\"contact_material.inbound.request\""));
    assert!(raw.contains("\"status\":\"received\""));
    assert!(raw.contains("\"phase\":\"contact_material.inbound.response\""));
    assert!(raw.contains("\"status\":\"failed\""));
    assert!(raw.contains(&format!("\"object_id\":\"{}\"", peer)));
    assert!(raw.contains(&format!("\"source_node_id\":\"{}\"", peer)));
    assert!(raw.contains("\"request_id\":\"7\""));
    assert!(raw.contains("\"error\":\"unknown contact material response request id 7\""));
    assert!(raw.contains("\"duration_ms\""));
    assert!(!raw.contains("\"contact_material\":"));
    assert!(!raw.contains("\"public_key_b64\""));

    let rows = diagnostics::list_diagnostics(
        &dir,
        &diagnostics::DiagnosticFilter {
            source_node_id: Some(peer.to_string()),
            limit: Some(10),
            ..diagnostics::DiagnosticFilter::default()
        },
    )
    .expect("list diagnostics");
    assert_eq!(rows.len(), 2);

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&dir);
    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn queued_peer_relationship_command_remains_pending_until_runtime_ack() {
    let local_dir = temp_startup_dir("relationship-command-pending-local");
    let remote_dir = temp_startup_dir("relationship-command-pending-remote");
    let local_seed = [115u8; 32];
    let remote_seed = [116u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode(remote_seed))
        .expect("write remote seed");
    ensure_test_relay_urls(&local_dir);
    ensure_test_relay_urls(&remote_dir);

    let local_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&local_dir)
            .expect("local endpoint")
            .to_string();
    let remote_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string();
    let peer = NetworkNodeId::new(remote_endpoint.clone()).expect("remote peer id");
    let remote_contact = export_local_contact_material_for_network_peer_id(
        &remote_dir,
        &remote_endpoint,
        observed_at_ms(),
    )
    .expect("remote contact");
    let local = NodeIdentity::random();
    let membership = membership_with_roles(&[local.node_id()]);
    let mut node =
        Node::new(local, PgStore::open_in_memory().expect("store"), membership).expect("node");
    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("local node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(local_dir.clone(), local_dir.join("ui.state"));
    service
        .runtime
        .upsert_remote_contact_material(peer.to_string(), remote_contact)
        .expect("upsert contact");
    service.record_peer_liveness(peer);
    let envelope = default_agent_envelope(
        &local_endpoint,
        &remote_endpoint,
        "social.friend.request",
        json!({
            "action": "request",
            "correlation_id": "correlation-1",
            "request_id": "request-1"
        }),
    );
    enqueue_peer_relationship_action_command(
        &local_dir,
        &remote_endpoint,
        crate::control::PeerRelationshipAction::Request,
        envelope,
    )
    .expect("enqueue relationship command");

    let processed = process_pending_network_commands(&mut node, &mut service, &local_dir)
        .expect("process pending commands");

    assert_eq!(processed, 1);
    assert_eq!(service.pending_relationship_requests.len(), 1);
    let pending = std::fs::read_to_string(local_dir.join("pending_network_commands.jsonl"))
        .expect("read pending commands");
    assert_eq!(
        pending
            .lines()
            .filter(|line| !line.trim().is_empty())
            .count(),
        1
    );
    for pending in service.pending_relationship_requests.values_mut() {
        pending.started_at_ms = (observed_at_ms() as i64).saturating_sub(40_000);
    }
    let pending_path = local_dir.join("pending_network_commands.jsonl");
    let mut pending_command: serde_json::Value =
        serde_json::from_str(pending.lines().next().expect("pending command line"))
            .expect("pending command json");
    pending_command["next_retry_at"] = json!(0);
    std::fs::write(&pending_path, format!("{pending_command}\n"))
        .expect("force pending command due");

    let processed = process_pending_network_commands(&mut node, &mut service, &local_dir)
        .expect("process stale in-flight pending command");

    assert_eq!(processed, 0);
    assert!(service.pending_relationship_requests.is_empty());
    let pending = std::fs::read_to_string(&pending_path).expect("read pending commands");
    let pending_command: serde_json::Value =
        serde_json::from_str(pending.lines().next().expect("pending command line"))
            .expect("pending command json");
    assert_eq!(pending_command["attempts"], json!(1));
    assert_eq!(
        pending_command["last_error"],
        json!("peer relationship request timed out without runtime result")
    );

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    let _ = std::fs::remove_dir_all(local_dir);
    let _ = std::fs::remove_dir_all(remote_dir);
}

#[test]
fn queued_peer_relationship_command_retries_synchronous_dispatch_failure() {
    let local_dir = temp_startup_dir("relationship-command-sync-failure");
    let local_seed = [117u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    ensure_test_relay_urls(&local_dir);

    let local_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&local_dir)
            .expect("local endpoint")
            .to_string();
    let local = NodeIdentity::random();
    let membership = membership_with_roles(&[local.node_id()]);
    let mut node =
        Node::new(local, PgStore::open_in_memory().expect("store"), membership).expect("node");
    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("local node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(local_dir.clone(), local_dir.join("ui.state"));
    let envelope = default_agent_envelope(
        &local_endpoint,
        "missing-peer",
        "social.friend.accept",
        json!({
            "action": "accept",
            "correlation_id": "correlation-sync-failure",
            "request_id": "request-sync-failure"
        }),
    );
    enqueue_peer_relationship_action_command(
        &local_dir,
        "missing-peer",
        crate::control::PeerRelationshipAction::Accept,
        envelope,
    )
    .expect("enqueue relationship command");

    let processed = process_pending_network_commands(&mut node, &mut service, &local_dir)
        .expect("retain failed pending command");

    assert_eq!(processed, 0);
    let pending = std::fs::read_to_string(local_dir.join("pending_network_commands.jsonl"))
        .expect("read pending commands");
    let pending_command: serde_json::Value =
        serde_json::from_str(pending.lines().next().expect("pending command line"))
            .expect("pending command json");
    assert_eq!(pending_command["attempts"], json!(1));
    assert!(
        pending_command["last_error"]
            .as_str()
            .is_some_and(|error| !error.is_empty())
    );

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    let _ = std::fs::remove_dir_all(local_dir);
}

#[test]
fn exhausted_queued_accept_is_parked_while_other_actions_are_dropped() {
    let local_dir = temp_startup_dir("relationship-command-park");
    let local_seed = [118u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    ensure_test_relay_urls(&local_dir);
    let local_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&local_dir)
            .expect("local endpoint")
            .to_string();
    let local = NodeIdentity::random();
    let membership = membership_with_roles(&[local.node_id()]);
    let mut node =
        Node::new(local, PgStore::open_in_memory().expect("store"), membership).expect("node");
    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("local node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(local_dir.clone(), local_dir.join("ui.state"));
    let exhausted_line = |action: &str| {
        let envelope = default_agent_envelope(
            &local_endpoint,
            "missing-peer",
            &format!("social.friend.{action}"),
            json!({"action": action, "request_id": format!("request-{action}")}),
        );
        json!({
            "kind": "peer_relationship",
            "remote_node_id": "missing-peer",
            "action": action,
            "agent_envelope": envelope,
            "attempts": 10,
        })
        .to_string()
    };
    std::fs::write(
        local_dir.join("pending_network_commands.jsonl"),
        format!(
            "{}\n{}\n",
            exhausted_line("accept"),
            exhausted_line("request")
        ),
    )
    .expect("write pending commands");

    process_pending_network_commands(&mut node, &mut service, &local_dir)
        .expect("process pending commands");

    let pending = std::fs::read_to_string(local_dir.join("pending_network_commands.jsonl"))
        .expect("read pending commands");
    let commands = pending
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("command json"))
        .collect::<Vec<_>>();
    assert_eq!(commands.len(), 1, "{pending}");
    assert_eq!(commands[0]["action"], json!("accept"));
    let parked_at = commands[0]["parked_at"].as_i64().expect("parked_at");
    assert!(
        commands[0]["next_retry_at"]
            .as_i64()
            .expect("next_retry_at")
            > parked_at
    );

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    let _ = std::fs::remove_dir_all(local_dir);
}

#[test]
fn gossip_source_does_not_mark_peer_connected_for_backfill() {
    let dir = temp_startup_dir("gossip-source-not-connected");
    std::fs::write(dir.join("node_seed.hex"), hex::encode([43_u8; 32])).expect("write seed");
    ensure_test_relay_urls(&dir);
    let peer = NetworkNodeId::new(
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&dir)
            .expect("peer endpoint")
            .to_string(),
    )
    .expect("peer id");
    let contact =
        export_local_contact_material_for_network_peer_id(&dir, peer.as_str(), observed_at_ms())
            .expect("contact");
    let target_scope = SwarmScope::Group("crew-7".to_owned());
    let remote = NodeIdentity::random();
    let remote_event = build_event_for_external(
        &remote,
        1,
        10,
        crate::types::EventPayload::FeedSubscriptionUpdated(
            crate::types::FeedSubscriptionUpdatedPayload {
                network_id: "default".to_owned(),
                subscriber_node_id: remote.node_id(),
                feed_key: "crew.chat".to_owned(),
                scope_hint: "group:crew-7".to_owned(),
                gossip_kinds: vec!["events".to_owned()],
                provider_capabilities: None,
                agent_envelope: None,
                active: true,
            },
        ),
    )
    .expect("signed event");
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global, target_scope.clone()],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service
        .runtime
        .upsert_remote_contact_material(peer.to_string(), contact)
        .expect("upsert contact");

    service
        .handle_runtime_event(
            &mut node,
            Ok(NetworkRuntimeEvent::Gossip {
                propagation_source: peer.clone(),
                message: GossipMessage::Event(EventEnvelope {
                    scope: target_scope.clone(),
                    event: remote_event,
                    content_source_node_id: None,
                }),
            }),
        )
        .expect("gossip event");

    assert!(service.peer_has_scope_activity(&peer, &target_scope));
    assert!(!service.connected_peers.contains(&peer));
    assert_eq!(service.run_anti_entropy(&node).expect("anti entropy"), 0);

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&dir);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn peer_backfill_cursor_is_tracked_per_scope_and_feed() {
    let scope = SwarmScope::Group("crew-7".to_owned());
    let mut state = PeerSyncState::new(Instant::now());

    assert_eq!(state.backfill_cursor(&scope, None), 0);
    assert_eq!(state.backfill_cursor(&scope, Some("crew.chat")), 0);

    state.record_backfill_cursor(&scope, None, 5);
    state.record_backfill_cursor(&scope, Some("crew.chat"), 9);
    state.record_backfill_cursor(&scope, None, 3);
    state.record_backfill_cursor(&scope, Some("market.chat"), 0);

    assert_eq!(state.backfill_cursor(&scope, None), 5);
    assert_eq!(state.backfill_cursor(&scope, Some("crew.chat")), 9);
    assert_eq!(state.backfill_cursor(&scope, Some("market.chat")), 0);
}

#[test]
fn inbound_backfill_authorization_keeps_global_open_and_requires_scoped_activity() {
    let peer = random_network_node_id();
    let served_scope = SwarmScope::Group("crew-7".to_owned());
    let unserved_scope = SwarmScope::Group("private-7".to_owned());
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global, served_scope.clone()],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    let global_request = BackfillRequest {
        scope: SwarmScope::Global,
        from_event_seq: 0,
        limit: 8,
        head_only: false,
        feed_key: None,
        exclude_topic_events: false,
        known_event_ids: Vec::new(),
    };
    let served_request = BackfillRequest {
        scope: served_scope.clone(),
        from_event_seq: 0,
        limit: 8,
        head_only: false,
        feed_key: None,
        exclude_topic_events: false,
        known_event_ids: Vec::new(),
    };
    let unserved_request = BackfillRequest {
        scope: unserved_scope.clone(),
        from_event_seq: 0,
        limit: 8,
        head_only: false,
        feed_key: None,
        exclude_topic_events: false,
        known_event_ids: Vec::new(),
    };

    assert!(service.inbound_backfill_authorized(&peer, &global_request));
    assert!(service.inbound_backfill_authorized(&peer, &served_request));
    assert!(!service.inbound_backfill_authorized(&peer, &unserved_request));

    service.record_peer_scope_activity(peer.clone(), &unserved_scope);
    assert!(service.inbound_backfill_authorized(&peer, &unserved_request));
}

#[test]
fn peer_sync_state_persists_scope_cursor_and_remote_heads() {
    let dir = temp_startup_dir("peer-sync-state-persist");
    let peer = random_network_node_id();
    let scope = SwarmScope::Group("crew-7".to_owned());
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(dir.clone(), dir.join("store.state"));

    service.record_peer_scope_activity(peer.clone(), &scope);
    service.record_peer_backfill_cursor(peer.clone(), &scope, None, 24);
    service.record_peer_backfill_cursor(peer.clone(), &scope, Some("crew.chat"), 42);
    let lane = BackfillLaneKey::new(&scope, Some("crew.chat"));
    service
        .peer_sync_state
        .get_mut(&peer)
        .unwrap()
        .review_before
        .insert(lane.clone(), 13);
    service.record_peer_remote_head_event_ids(
        peer.clone(),
        &scope,
        Some("crew.chat"),
        &["evt-head".to_owned()],
    );

    let mut reloaded = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    reloaded.set_state_dir(dir.clone(), dir.join("store.state"));
    let state = reloaded
        .peer_sync_state
        .get(&peer)
        .expect("reloaded peer sync state");

    assert!(state.known_scopes.contains(&scope));
    assert_eq!(state.backfill_cursor(&scope, None), 24);
    assert_eq!(state.backfill_cursor(&scope, Some("crew.chat")), 42);
    assert_eq!(state.review_before.get(&lane), Some(&13));
    assert_eq!(
        state
            .remote_head_event_ids
            .get(&BackfillLaneKey::new(&scope, Some("crew.chat"))),
        Some(&vec!["evt-head".to_owned()])
    );
    assert!(!state.recently_seen_at(Instant::now()));
    assert!(state.last_seen_age_ms_at(observed_at_ms()).is_some());
    assert!(!dir.join("network_peer_sync_state.json").exists());
    let persisted = crate::control::load_network_peer_sync_state_records_state(&dir)
        .expect("load peer sync DB rows");
    assert_eq!(persisted.len(), 1);
    assert_eq!(persisted[0].network_peer_id, peer.to_string());
    assert_eq!(
        serde_json::from_str::<Vec<SwarmScope>>(&persisted[0].known_scopes_json)
            .expect("known scopes JSON"),
        vec![scope]
    );
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn peer_scope_activity_persists_only_changed_peer() {
    let dir = temp_startup_dir("peer-sync-state-single-peer-persist");
    let changed_peer = random_network_node_id();
    let unchanged_peer = random_network_node_id();
    let scope = SwarmScope::Group("crew-7".to_owned());
    for (peer, updated_at) in [(&changed_peer, 10), (&unchanged_peer, 20)] {
        crate::control::save_network_peer_sync_state_record_state(
            &dir,
            &crate::control::NetworkPeerSyncStateRecord {
                network_peer_id: peer.to_string(),
                known_scopes_json: "[]".to_owned(),
                backfill_cursors_json: "[]".to_owned(),
                remote_heads_json: "[]".to_owned(),
                backfill_successes: 0,
                backfill_failures: 0,
                last_observed_at: None,
                updated_at,
            },
        )
        .expect("save peer sync row");
    }
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(dir.clone(), dir.join("store.state"));

    service.record_peer_scope_activity(changed_peer.clone(), &scope);

    let records =
        crate::control::load_network_peer_sync_state_records_state(&dir).expect("load rows");
    let changed = records
        .iter()
        .find(|record| record.network_peer_id == changed_peer.to_string())
        .expect("changed peer row");
    let unchanged = records
        .iter()
        .find(|record| record.network_peer_id == unchanged_peer.to_string())
        .expect("unchanged peer row");
    assert!(changed.updated_at > 10);
    assert_eq!(unchanged.updated_at, 20);
    assert_eq!(
        serde_json::from_str::<Vec<SwarmScope>>(&changed.known_scopes_json)
            .expect("known scopes JSON"),
        vec![scope]
    );
    assert_eq!(unchanged.known_scopes_json, "[]");

    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn backfill_response_progress_persists_generic_lane_cursor() {
    let dir = temp_startup_dir("peer-sync-backfill-response-progress");
    let peer = random_network_node_id();
    let scope = SwarmScope::Group("crew-7".to_owned());
    let request_id = BackfillRequestId::new(77);
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global, scope.clone()],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(dir.clone(), dir.join("store.state"));
    let mut state = PeerSyncState::new(Instant::now());
    state.record_pending_backfill(request_id, scope.clone(), None, Instant::now());
    service.peer_sync_state.insert(peer.clone(), state);

    let tick = service
        .process_runtime_event(
            &mut node,
            NetworkRuntimeEvent::BackfillResponse {
                peer: peer.clone(),
                request_id,
                response: BackfillResponse {
                    scope: scope.clone(),
                    next_from_event_seq: 42,
                    head_only: false,
                    feed_key: None,
                    review: None,
                    head_event_ids: Vec::new(),
                    events: Vec::new(),
                },
            },
        )
        .expect("backfill response");

    assert!(matches!(
        tick,
        NetworkBridgeTick::BackfillApplied {
            peer: seen,
            request_id: seen_request_id,
            events: 0,
        } if seen == peer && seen_request_id == request_id
    ));
    let state = service
        .peer_sync_state
        .get(&peer)
        .expect("updated peer state");
    assert!(state.known_scopes.contains(&scope));
    assert_eq!(state.inflight_backfills(), 0);
    assert_eq!(state.backfill_successes, 1);
    assert_eq!(state.backfill_failures, 0);
    assert_eq!(state.backfill_cursor(&scope, None), 42);

    let mut reloaded = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    reloaded.set_state_dir(dir.clone(), dir.join("store.state"));
    let reloaded_state = reloaded
        .peer_sync_state
        .get(&peer)
        .expect("reloaded peer sync state");
    assert!(reloaded_state.known_scopes.contains(&scope));
    assert_eq!(reloaded_state.inflight_backfills(), 0);
    assert_eq!(reloaded_state.backfill_successes, 1);
    assert_eq!(reloaded_state.backfill_failures, 0);
    assert_eq!(reloaded_state.backfill_cursor(&scope, None), 42);

    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn head_only_response_without_gap_does_not_schedule_event_page() {
    let peer = random_network_node_id();
    let scope = SwarmScope::Global;
    let request_id = BackfillRequestId::new(78);
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let local_event = node
        .emit_at(
            1,
            crate::types::EventPayload::CheckpointCreated(crate::types::CheckpointCreatedPayload {
                checkpoint_id: "cp-local-head".to_owned(),
                up_to_seq: 0,
            }),
            100,
        )
        .expect("local event");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("network node"),
        std::slice::from_ref(&scope),
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    let mut state = PeerSyncState::new(Instant::now());
    state.record_backfill_cursor(&scope, None, 1);
    state.record_pending_backfill(request_id, scope.clone(), None, Instant::now());
    service.peer_sync_state.insert(peer.clone(), state);

    let tick = service
        .process_runtime_event(
            &mut node,
            NetworkRuntimeEvent::BackfillResponse {
                peer: peer.clone(),
                request_id,
                response: BackfillResponse {
                    scope: scope.clone(),
                    next_from_event_seq: 1,
                    head_only: true,
                    feed_key: None,
                    review: None,
                    head_event_ids: vec![local_event.event_id],
                    events: Vec::new(),
                },
            },
        )
        .expect("head response");

    assert!(matches!(
        tick,
        NetworkBridgeTick::TransportNotice { detail }
            if detail.contains("gap=false") && detail.contains("full_request_sent=false")
    ));
    assert_eq!(service.peer_sync_state[&peer].inflight_backfills(), 0);
}

#[test]
fn head_only_response_with_unknown_head_schedules_one_event_page() {
    let peer = random_network_node_id();
    let scope = SwarmScope::Global;
    let request_id = BackfillRequestId::new(79);
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("network node"),
        std::slice::from_ref(&scope),
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    let mut state = PeerSyncState::new(Instant::now());
    state.record_backfill_cursor(&scope, None, 42);
    state.record_pending_backfill(request_id, scope.clone(), None, Instant::now());
    service.peer_sync_state.insert(peer.clone(), state);

    let tick = service
        .process_runtime_event(
            &mut node,
            NetworkRuntimeEvent::BackfillResponse {
                peer: peer.clone(),
                request_id,
                response: BackfillResponse {
                    scope: scope.clone(),
                    next_from_event_seq: 42,
                    head_only: true,
                    feed_key: None,
                    review: Some(crate::network_p2p::BackfillWindow {
                        after: 41,
                        event_ids: vec!["missing-event".to_owned()],
                    }),
                    head_event_ids: vec!["missing-event".to_owned()],
                    events: Vec::new(),
                },
            },
        )
        .expect("head response");

    assert!(matches!(
        tick,
        NetworkBridgeTick::TransportNotice { detail }
            if detail.contains("gap=true") && detail.contains("full_request_sent=true")
    ));
    let state = &service.peer_sync_state[&peer];
    assert_eq!(state.inflight_backfills(), 1);
    assert_eq!(state.backfill_cursor(&scope, None), 42);
    let request = &state
        .inflight_backfill_requests
        .values()
        .next()
        .unwrap()
        .request;
    assert_eq!(request.from_event_seq, 41);
    assert_eq!(request.limit, 1);
    assert!(!request.head_only);
}

#[test]
fn peer_sync_state_migrates_legacy_json_to_db() {
    let dir = temp_startup_dir("peer-sync-state-legacy-migrate");
    let peer = random_network_node_id();
    let scope = SwarmScope::Group("crew-7".to_owned());
    std::fs::write(
        legacy_peer_sync_state_path(&dir),
        serde_json::to_vec_pretty(&vec![LegacyPeerSyncStateRecord {
            peer_id: peer.to_string(),
            known_scopes: vec![scope.clone()],
            backfill_cursors: vec![PersistedBackfillCursorRecord {
                lane: BackfillLaneKey::new(&scope, Some("crew.chat")),
                cursor: 51,
                review_before: None,
            }],
            remote_heads: vec![PersistedBackfillRemoteHeadRecord {
                lane: BackfillLaneKey::new(&scope, Some("crew.chat")),
                head_event_ids: vec!["evt-head".to_owned()],
            }],
            backfill_successes: 2,
            backfill_failures: 1,
        }])
        .expect("legacy peer sync JSON"),
    )
    .expect("write legacy peer sync JSON");

    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(dir.clone(), dir.join("store.state"));

    assert!(!legacy_peer_sync_state_path(&dir).exists());
    let state = service
        .peer_sync_state
        .get(&peer)
        .expect("migrated peer sync state");
    assert!(state.known_scopes.contains(&scope));
    assert_eq!(state.backfill_cursor(&scope, Some("crew.chat")), 51);
    assert_eq!(state.backfill_successes, 2);
    assert_eq!(state.backfill_failures, 1);
    let persisted = crate::control::load_network_peer_sync_state_records_state(&dir)
        .expect("load migrated peer sync DB rows");
    assert_eq!(persisted.len(), 1);
    assert_eq!(persisted[0].network_peer_id, peer.to_string());
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn connection_closed_with_remaining_established_keeps_peer_state() {
    let peer = random_network_node_id();
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.connected_peers.insert(peer.clone());
    service
        .peer_sync_state
        .insert(peer.clone(), PeerSyncState::new(Instant::now()));

    let tick = service
        .process_runtime_event(
            &mut node,
            NetworkRuntimeEvent::ConnectionClosed {
                peer: peer.clone(),
                remaining_established: 1,
            },
        )
        .expect("process event");

    assert!(matches!(tick, NetworkBridgeTick::TransportNotice { .. }));
    assert!(service.connected_peers.contains(&peer));
    assert!(service.peer_sync_state.contains_key(&peer));
}

#[test]
fn connection_closed_with_zero_remaining_preserves_peer_sync_state() {
    let peer = random_network_node_id();
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.connected_peers.insert(peer.clone());
    service
        .peer_sync_state
        .insert(peer.clone(), PeerSyncState::new(Instant::now()));

    let tick = service
        .process_runtime_event(
            &mut node,
            NetworkRuntimeEvent::ConnectionClosed {
                peer: peer.clone(),
                remaining_established: 0,
            },
        )
        .expect("process event");

    assert!(matches!(tick, NetworkBridgeTick::Disconnected { peer: seen } if seen == peer));
    assert!(!service.connected_peers.contains(&peer));
    assert!(service.peer_sync_state.contains_key(&peer));
    assert_eq!(service.peer_sync_state[&peer].inflight_backfills(), 0);
}

#[test]
fn stale_backfill_requests_expire_and_release_peer_slot() {
    let _env_lock = lock_env_test_mutex();
    let _debug_diagnostics =
        EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, Some("true"));
    let state_dir = temp_startup_dir("backfill-timeout-release");
    let peer = random_network_node_id();
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(state_dir.clone(), state_dir.join("control.sqlite"));
    let mut state = PeerSyncState::new(Instant::now());
    state.record_pending_backfill(
        BackfillRequestId::new(99),
        SwarmScope::Global,
        None,
        Instant::now() - Duration::from_secs(60),
    );
    service.peer_sync_state.insert(peer.clone(), state);

    let expired = service.expire_stale_backfill_requests(Instant::now());

    assert_eq!(expired, 1);
    let state = service.peer_sync_state.get(&peer).expect("peer state");
    assert_eq!(state.inflight_backfills(), 0);
    assert_eq!(state.backfill_failures, 1);
    let lane = BackfillLaneKey::new(&SwarmScope::Global, None);
    let health = state
        .backfill_lane_health
        .get(&lane)
        .expect("global lane health");
    assert_eq!(health.cooldown, BACKFILL_LANE_COOLDOWN_INITIAL);
    assert!(health.cooldown_until.is_some());
    let raw = fs::read_to_string(state_dir.join("diagnostics/wattswarm_node.jsonl"))
        .expect("diagnostics");
    assert!(raw.contains("\"phase\":\"request.timeout\""));
    assert!(raw.contains("\"cooldown_ms\":30000"));
    assert!(raw.contains(&format!("\"peer_id\":\"{peer}\"")));
    assert!(raw.contains(&format!("\"endpoint_id\":\"{peer}\"")));
    assert!(raw.contains("\"feed_key\":null"));
    assert!(raw.contains("\"timeout_reason\":\"deadline_exceeded_without_runtime_response\""));
}

#[test]
fn backfill_timeout_cools_lane_and_removes_peer_from_selection_until_probe_window() {
    let now = Instant::now();
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    let (dir, peer) =
        register_contacted_peer(&mut service, "backfill-timeout-cools-peer", [45_u8; 32]);
    service.remember_global_backfill_provider(peer.clone());
    let mut state = PeerSyncState::new(now - Duration::from_secs(60));
    state.record_pending_backfill(
        BackfillRequestId::new(100),
        SwarmScope::Global,
        None,
        now - BACKFILL_TIMEOUT_FALLBACK,
    );
    service.peer_sync_state.insert(peer.clone(), state);

    assert_eq!(
        service.preferred_backfill_peer_for_scope(&SwarmScope::Global, now),
        Some(peer.clone())
    );
    assert_eq!(service.expire_stale_backfill_requests(now), 1);
    assert_eq!(
        service.preferred_backfill_peer_for_scope(&SwarmScope::Global, now),
        None
    );

    let probe_at = now + BACKFILL_LANE_COOLDOWN_INITIAL + Duration::from_millis(1);
    assert_eq!(
        service.preferred_backfill_peer_for_scope(&SwarmScope::Global, probe_at),
        Some(peer.clone())
    );
    service
        .peer_sync_state
        .get_mut(&peer)
        .expect("peer state")
        .record_pending_backfill(
            BackfillRequestId::new(101),
            SwarmScope::Global,
            None,
            probe_at,
        );
    assert_eq!(
        service.preferred_backfill_peer_for_scope(&SwarmScope::Global, probe_at),
        None
    );

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&dir);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn multi_lane_backfill_timeouts_cool_peer_once_and_allow_single_probe() {
    let now = Instant::now() - BACKFILL_PEER_COOLDOWN_INITIAL - Duration::from_secs(1);
    let global = SwarmScope::Global;
    let crew_a = SwarmScope::Group("crew-a".to_owned());
    let crew_b = SwarmScope::Group("crew-b".to_owned());
    let node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[global.clone(), crew_a.clone(), crew_b.clone()],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    let (dir, peer) = register_contacted_peer(
        &mut service,
        "backfill-timeout-cools-peer-once",
        [46_u8; 32],
    );
    service.remember_global_backfill_provider(peer.clone());
    let mut state = PeerSyncState::new(now - Duration::from_secs(60));
    for (offset, scope) in [global.clone(), crew_a.clone(), crew_b.clone()]
        .into_iter()
        .enumerate()
    {
        state.record_pending_backfill(
            BackfillRequestId::new(400 + offset as u64),
            scope,
            None,
            now - BACKFILL_TIMEOUT_FALLBACK,
        );
    }
    service.peer_sync_state.insert(peer.clone(), state);

    assert_eq!(service.expire_stale_backfill_requests(now), 3);
    let state = service.peer_sync_state.get(&peer).expect("peer state");
    assert_eq!(
        state.backfill_peer_health.cooldown,
        BACKFILL_PEER_COOLDOWN_INITIAL
    );
    assert!(state.backfill_peer_health.cooldown_until.is_some());
    assert_eq!(
        service.preferred_backfill_peer_for_scope(&global, now),
        None
    );

    let probe_at = now + BACKFILL_PEER_COOLDOWN_INITIAL + Duration::from_millis(1);
    assert_eq!(
        service.preferred_backfill_peer_for_scope(&global, probe_at),
        Some(peer.clone())
    );
    assert!(
        service
            .request_backfill_scopes_for_peer_now(
                &peer,
                &node,
                &[global.clone(), crew_a.clone(), crew_b.clone()],
            )
            .expect("request probe")
    );
    let state = service.peer_sync_state.get(&peer).expect("peer state");
    assert_eq!(state.inflight_backfills(), 1);
    assert!(!state.backfill_peer_available_at(probe_at));

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&dir);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn failed_recovery_probe_extends_backfill_lane_cooldown() {
    let now = Instant::now();
    let mut state = PeerSyncState::new(now);
    state.record_pending_backfill(
        BackfillRequestId::new(200),
        SwarmScope::Global,
        None,
        now - BACKFILL_TIMEOUT_FALLBACK,
    );
    let first = state
        .record_backfill_request_failed_at(BackfillRequestId::new(200), now)
        .expect("first timeout");
    assert_eq!(first.cooldown, BACKFILL_LANE_COOLDOWN_INITIAL);
    assert!(!first.was_recovery_probe);

    let probe_at = now + BACKFILL_LANE_COOLDOWN_INITIAL + Duration::from_millis(1);
    state.record_pending_backfill(
        BackfillRequestId::new(201),
        SwarmScope::Global,
        None,
        probe_at,
    );
    let second = state
        .record_backfill_request_failed_at(BackfillRequestId::new(201), probe_at)
        .expect("probe timeout");
    assert_eq!(second.cooldown, BACKFILL_LANE_COOLDOWN_INITIAL * 2);
    assert!(second.was_recovery_probe);
}

#[test]
fn successful_recovery_probe_clears_backfill_lane_cooldown() {
    let now = Instant::now();
    let mut state = PeerSyncState::new(now);
    state.record_pending_backfill(
        BackfillRequestId::new(300),
        SwarmScope::Global,
        None,
        now - BACKFILL_TIMEOUT_FALLBACK,
    );
    state
        .record_backfill_request_failed_at(BackfillRequestId::new(300), now)
        .expect("first timeout");
    state.record_peer_backfill_timeout_at(now);

    let probe_at = now + BACKFILL_LANE_COOLDOWN_INITIAL + Duration::from_millis(1);
    state.record_pending_backfill(
        BackfillRequestId::new(301),
        SwarmScope::Global,
        None,
        probe_at,
    );
    assert!(
        state
            .backfill_lane_health
            .contains_key(&BackfillLaneKey::new(&SwarmScope::Global, None))
    );
    assert!(state.record_backfill_request_completed(BackfillRequestId::new(301), probe_at));
    assert!(state.backfill_peer_available_at(probe_at));
    assert_eq!(state.backfill_peer_health.cooldown, Duration::ZERO);
    assert!(
        !state
            .backfill_lane_health
            .contains_key(&BackfillLaneKey::new(&SwarmScope::Global, None))
    );
}

#[test]
fn backfill_attempt_timeout_scales_and_clamps_for_batch_requests() {
    // No sample yet → conservative fallback (matches the prior fixed window).
    assert_eq!(backfill_attempt_timeout(None), BACKFILL_TIMEOUT_FALLBACK);
    assert_eq!(backfill_attempt_timeout(Some(0)), BACKFILL_TIMEOUT_FALLBACK);
    // Fast peer: 500ms * 4 = 2s, floored to the minimum.
    assert_eq!(backfill_attempt_timeout(Some(500)), BACKFILL_TIMEOUT_MIN);
    // Mid-range scales linearly: 3s * 4 = 12s.
    assert_eq!(
        backfill_attempt_timeout(Some(3_000)),
        Duration::from_secs(12)
    );
    // Slow relay peer clamped to the ceiling: 100s * 4 → 90s.
    assert_eq!(
        backfill_attempt_timeout(Some(100_000)),
        BACKFILL_TIMEOUT_MAX
    );
}

#[test]
fn backfill_retry_jitter_is_bounded() {
    let base = Duration::from_secs(20);
    for _ in 0..32 {
        let delay = backfill_retry_delay_with_jitter(base);
        assert!(delay >= base);
        assert!(delay <= base + BACKFILL_RETRY_JITTER_MAX);
    }
}

#[test]
fn peer_sync_allows_only_one_inflight_request_per_lane() {
    let now = Instant::now();
    let scope = SwarmScope::Group("crew-lane".to_owned());
    let mut state = PeerSyncState::new(now);
    state.record_pending_backfill(
        BackfillRequestId::new(650),
        scope.clone(),
        Some("crew.chat".to_owned()),
        now,
    );

    assert!(state.has_inflight_backfill_lane(&scope, Some("crew.chat")));
    assert!(!state.has_inflight_backfill_lane(&scope, Some("crew.tasks")));
}

#[test]
fn unsupported_addressed_request_does_not_interrupt_private_backfill() {
    use crate::network_p2p::BackfillFeed;
    #[derive(Debug, Deserialize)]
    struct StringKeyRequest {
        #[serde(rename = "feed_key")]
        _key: Option<String>,
    }

    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).unwrap();
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).unwrap(),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .unwrap();
    let peer = random_network_node_id();
    service.mark_peer_connected(peer.clone());
    let now = Instant::now();
    let scope = SwarmScope::Group("public".into());
    let request = BackfillRequest {
        scope: scope.clone(),
        from_event_seq: 0,
        limit: BACKFILL_BATCH_EVENTS,
        head_only: false,
        feed_key: Some(BackfillFeed::Addressed {
            feed_key: "crew.chat".into(),
            target_agent_id: "did:key:me".into(),
            since_ms: 1,
        }),
        exclude_topic_events: false,
        known_event_ids: vec![],
    };
    let decode_error =
        serde_json::from_slice::<StringKeyRequest>(&serde_json::to_vec(&request).unwrap())
            .unwrap_err();
    let request_id = BackfillRequestId::new(981);
    let dm_id = BackfillRequestId::new(982);
    let state = service.peer_sync_state.get_mut(&peer).unwrap();
    state.record_sent_backfill(request_id, request, now, BACKFILL_TIMEOUT_FALLBACK);
    state.record_pending_backfill(
        dm_id,
        SwarmScope::Group("dm-one".into()),
        Some(crate::control::PRIVATE_DM_FEED_KEY.into()),
        now,
    );
    let tick = service
        .process_runtime_event(
            &mut node,
            NetworkRuntimeEvent::BackfillOutboundFailure {
                peer: peer.clone(),
                request_id,
                error: format!("decode iroh control request: {decode_error}"),
            },
        )
        .unwrap();
    assert!(
        matches!(tick, NetworkBridgeTick::TransportNotice {detail} if detail.contains("selector_unsupported"))
    );
    let state = &service.peer_sync_state[&peer];
    assert!(service.connected_peers.contains(&peer));
    assert!(!service.peer_reconnect_state.contains_key(&peer));
    assert!(state.inflight_backfill_requests.contains_key(&dm_id));
    assert_eq!(state.backfill_failures, 0);
    assert!(state.backfill_peer_available_at(now));
    assert!(!state.backfill_lane_available_at(&scope, Some("crew.chat"), now));
    let private = BackfillLaneKey::new(&SwarmScope::Group("dm-room".into()), Some("private.chat"));
    assert!(
        service
            .dispatch_backfill_lane(&peer, &node, &private, true, Instant::now())
            .unwrap()
    );
    let pending = service.peer_sync_state[&peer]
        .inflight_backfill_requests
        .values()
        .find(|pending| pending.lane_key() == private)
        .unwrap();
    assert!(matches!(
        pending.request.feed_key,
        Some(BackfillFeed::All(_))
    ));
    serde_json::from_slice::<StringKeyRequest>(&serde_json::to_vec(&pending.request).unwrap())
        .unwrap();
}

#[test]
fn remote_busy_defers_without_marking_peer_failed() {
    let peer = random_network_node_id();
    let request_id = BackfillRequestId::new(651);
    let now = Instant::now();
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("network node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    let mut state = PeerSyncState::new(now);
    state.record_pending_backfill(request_id, SwarmScope::Global, None, now);
    service.peer_sync_state.insert(peer.clone(), state);

    let tick = service
        .process_runtime_event(
            &mut node,
            NetworkRuntimeEvent::BackfillOutboundFailure {
                peer: peer.clone(),
                request_id,
                error: "control_busy retry_after_ms=1000".to_owned(),
            },
        )
        .expect("busy response");

    assert!(matches!(
        tick,
        NetworkBridgeTick::TransportNotice { detail }
            if detail.contains("backfill_deferred_remote_busy")
    ));
    let state = &service.peer_sync_state[&peer];
    assert_eq!(state.inflight_backfills(), 0);
    assert_eq!(state.backfill_failures, 0);
    assert_eq!(state.backfill_peer_health.cooldown, Duration::ZERO);
    assert!(state.next_retry_at >= now + service.backfill_retry_after);
}

#[test]
fn backfill_transport_timeout_records_peer_lane_stage_and_contact() {
    let _env_lock = lock_env_test_mutex();
    let _debug_diagnostics =
        EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, Some("true"));
    let state_dir = temp_startup_dir("backfill-transport-timeout-diagnostic");
    let peer = random_network_node_id();
    let request_id = BackfillRequestId::new(652);
    let scope = SwarmScope::Group("crew-7".to_owned());
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("network node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(state_dir.clone(), state_dir.join("control.sqlite"));
    let mut state = PeerSyncState::new(Instant::now());
    state.record_pending_backfill_with_timeout(
        request_id,
        scope.clone(),
        Some("crew.chat".to_owned()),
        Instant::now() - Duration::from_secs(5),
        Duration::from_secs(5),
    );
    service.peer_sync_state.insert(peer.clone(), state);
    let error = format!(
        concat!(
            "iroh control stream request timed out stage=connect timeout_ms=5000 contact=",
            "{{\"peer_id\":\"{0}\",\"endpoint_id\":\"{0}\",",
            "\"relay_urls\":[\"https://relay.wattetheria.com\"]}}"
        ),
        peer
    );

    let tick = service
        .process_runtime_event(
            &mut node,
            NetworkRuntimeEvent::BackfillOutboundFailure {
                peer: peer.clone(),
                request_id,
                error,
            },
        )
        .expect("process timeout");
    assert!(matches!(
        tick,
        NetworkBridgeTick::BackfillFailed {
            peer: failed_peer,
            request_id: failed_request,
            ..
        } if failed_peer == peer && failed_request == request_id
    ));

    let diagnostic = fs::read_to_string(state_dir.join("diagnostics/wattswarm_node.jsonl"))
        .expect("diagnostic log")
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("diagnostic json"))
        .find(|entry| entry["phase"] == "request.transport_timeout")
        .expect("backfill transport timeout diagnostic");
    assert_eq!(diagnostic["details"]["peer_id"], peer.to_string());
    assert_eq!(diagnostic["details"]["endpoint_id"], peer.to_string());
    assert_eq!(diagnostic["details"]["feed_key"], "crew.chat");
    assert_eq!(diagnostic["details"]["scope"], "group:crew-7");
    assert_eq!(diagnostic["details"]["timeout_ms"], 5_000);
    assert_eq!(diagnostic["details"]["timed_out"], true);
    assert_eq!(diagnostic["details"]["control_stage"], "connect");
    assert_eq!(
        diagnostic["details"]["contact_summary"]["relay_urls"],
        json!(["https://relay.wattetheria.com"])
    );

    let _ = fs::remove_dir_all(state_dir);
}

#[test]
fn backfill_latency_ewma_smooths_round_trip_samples() {
    let mut state = PeerSyncState::new(Instant::now());
    assert_eq!(state.smoothed_backfill_latency_ms, None);
    assert_eq!(state.backfill_request_timeout(), BACKFILL_TIMEOUT_FALLBACK);

    // First sample seeds the EWMA directly.
    state.record_backfill_latency(Duration::from_millis(4_000));
    assert_eq!(state.smoothed_backfill_latency_ms, Some(4_000));

    // Subsequent samples blend: (4000*3 + 8000)/4 = 5000.
    state.record_backfill_latency(Duration::from_millis(8_000));
    assert_eq!(state.smoothed_backfill_latency_ms, Some(5_000));

    // Adaptive timeout follows the smoothed latency: 5s * 4 = 20s.
    assert_eq!(state.backfill_request_timeout(), Duration::from_secs(20));

    // A pathologically large sample saturates without overflow and clamps to the ceiling.
    state.record_backfill_latency(Duration::from_secs(u64::MAX / 1000));
    assert_eq!(state.backfill_request_timeout(), BACKFILL_TIMEOUT_MAX);
}

#[test]
fn expire_stale_backfill_requests_uses_per_peer_adaptive_timeout() {
    let now = Instant::now();
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");

    // Fast peer: 1s smoothed latency → adaptive timeout floored to MIN (5s).
    let fast_peer = random_network_node_id();
    let mut fast_state = PeerSyncState::new(now);
    fast_state.record_backfill_latency(Duration::from_secs(1));
    fast_state.record_pending_backfill(
        BackfillRequestId::new(700),
        SwarmScope::Global,
        None,
        now - Duration::from_secs(6),
    );
    service
        .peer_sync_state
        .insert(fast_peer.clone(), fast_state);

    // Cold peer: no sample → 30s fallback; the same 6s-old request must survive.
    let cold_peer = random_network_node_id();
    let mut cold_state = PeerSyncState::new(now);
    cold_state.record_pending_backfill(
        BackfillRequestId::new(701),
        SwarmScope::Global,
        None,
        now - Duration::from_secs(6),
    );
    service
        .peer_sync_state
        .insert(cold_peer.clone(), cold_state);

    // Only the fast peer's request exceeds its (5s) adaptive timeout.
    assert_eq!(service.expire_stale_backfill_requests(now), 1);
    assert_eq!(service.peer_sync_state[&fast_peer].inflight_backfills(), 0);
    assert_eq!(service.peer_sync_state[&cold_peer].inflight_backfills(), 1);
}

#[test]
fn pending_backfill_request_keeps_timeout_chosen_at_send_time() {
    let now = Instant::now();
    let peer = random_network_node_id();
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    let mut state = PeerSyncState::new(now);

    state.record_backfill_latency(Duration::from_secs(1));
    assert_eq!(state.backfill_request_timeout(), BACKFILL_TIMEOUT_MIN);
    state.record_pending_backfill(
        BackfillRequestId::new(702),
        SwarmScope::Global,
        None,
        now - BACKFILL_TIMEOUT_MIN - Duration::from_millis(1),
    );

    state.record_backfill_latency(Duration::from_secs(100));
    assert!(state.backfill_request_timeout() > BACKFILL_TIMEOUT_MIN);
    service.peer_sync_state.insert(peer.clone(), state);

    assert_eq!(service.expire_stale_backfill_requests(now), 1);
    assert_eq!(service.peer_sync_state[&peer].inflight_backfills(), 0);
}

#[test]
fn backfill_requests_respect_remaining_peer_slots() {
    let peer = random_network_node_id();
    let node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global, SwarmScope::Group("crew-a".to_owned())],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    let mut state = PeerSyncState::new(Instant::now());
    for index in 0..(MAX_INFLIGHT_BACKFILLS_PER_PEER - 1) {
        state.record_pending_backfill(
            BackfillRequestId::new(1_000 + index as u64),
            SwarmScope::Global,
            None,
            Instant::now(),
        );
    }
    service.peer_sync_state.insert(peer.clone(), state);

    assert!(
        service
            .request_backfill_scopes_for_peer_now(
                &peer,
                &node,
                &[SwarmScope::Global, SwarmScope::Group("crew-a".to_owned())],
            )
            .expect("request backfill")
    );

    assert_eq!(
        service
            .peer_sync_state
            .get(&peer)
            .expect("peer state")
            .inflight_backfills(),
        MAX_INFLIGHT_BACKFILLS_PER_PEER
    );
}

#[test]
fn bounded_backfill_scheduler_rotates_across_lanes() {
    let peer = random_network_node_id();
    let node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let scopes = vec![
        SwarmScope::Group("crew-a".to_owned()),
        SwarmScope::Group("crew-b".to_owned()),
        SwarmScope::Group("crew-c".to_owned()),
    ];
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("network node"),
        &scopes,
        &NetworkProtocolParams::default(),
    )
    .expect("service");

    assert!(
        service
            .request_backfill_scopes_for_peer_now(&peer, &node, &scopes)
            .expect("first scheduling pass")
    );
    let first_lanes = service.peer_sync_state[&peer]
        .inflight_backfill_requests
        .values()
        .map(PendingBackfillRequest::lane_key)
        .collect::<HashSet<_>>();
    assert_eq!(first_lanes.len(), MAX_INFLIGHT_BACKFILLS_PER_PEER);
    let completed = service.peer_sync_state[&peer]
        .inflight_backfill_requests
        .keys()
        .copied()
        .collect::<Vec<_>>();
    for request_id in completed {
        assert!(
            service
                .peer_sync_state
                .get_mut(&peer)
                .expect("peer state")
                .record_backfill_request_completed(request_id, Instant::now())
        );
    }
    service
        .peer_sync_state
        .get_mut(&peer)
        .expect("peer state")
        .next_retry_at = Instant::now();

    assert!(
        service
            .request_backfill_scopes_for_peer_now(&peer, &node, &scopes)
            .expect("second scheduling pass")
    );
    let all_lanes = service.peer_sync_state[&peer]
        .inflight_backfill_requests
        .values()
        .map(PendingBackfillRequest::lane_key)
        .chain(first_lanes)
        .collect::<HashSet<_>>();
    assert_eq!(all_lanes.len(), scopes.len());
}

#[test]
fn connection_established_diagnostics_skip_duplicate_peer_events() {
    let _env_lock = lock_env_test_mutex();
    let _debug = EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, None);
    let dir = temp_startup_dir("connection-established-diagnostics-dedupe");
    let peer = random_network_node_id();
    let address = "203.0.113.10:4001".parse::<NetworkAddress>().expect("addr");
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(dir.clone(), dir.join("ui.state"));

    service
        .process_runtime_event(
            &mut node,
            NetworkRuntimeEvent::ConnectionEstablished {
                peer: peer.clone(),
                remote_addr: address.clone(),
            },
        )
        .expect("first connection event");
    service
        .process_runtime_event(
            &mut node,
            NetworkRuntimeEvent::ConnectionEstablished {
                peer: peer.clone(),
                remote_addr: address,
            },
        )
        .expect("duplicate connection event");

    let raw =
        fs::read_to_string(dir.join("diagnostics/wattswarm_node.jsonl")).expect("diagnostic log");
    assert_eq!(
        raw.matches("\"phase\":\"connection.established\"").count(),
        1
    );
    let rows = crate::control::load_discovered_peer_records_state(&dir).expect("load rows");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].node_id, peer.to_string());
    assert_eq!(rows[0].source_kind, "connected");

    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn connection_established_persists_relay_contact_material_from_configured_relay() {
    let _env_lock = lock_env_test_mutex();
    let _relay_urls = EnvVarGuard::set(
        wattswarm_network_transport_iroh::ENV_IROH_RELAY_URLS,
        Some("https://relay.wattetheria.com/"),
    );
    let dir = temp_startup_dir("connection-established-relay-contact");
    let peer = random_network_node_id();
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(dir.clone(), dir.join("ui.state"));

    service
        .process_runtime_event(
            &mut node,
            NetworkRuntimeEvent::ConnectionEstablished {
                peer: peer.clone(),
                remote_addr: NetworkAddress::new(peer.to_string()).expect("peer address"),
            },
        )
        .expect("connection event");

    assert_eq!(service.known_remote_contact_count(), 1);
    let rows = crate::control::load_peer_metadata_records_state(&dir).expect("peer metadata rows");
    let row = rows
        .iter()
        .find(|row| row.node_id == peer.to_string())
        .expect("peer metadata row");
    let material = row
        .contact_material
        .as_ref()
        .expect("persisted contact material");
    assert_eq!(
        material["transports"][0]["metadata"]["endpoint_id"],
        peer.to_string()
    );
    assert_eq!(
        material["transports"][0]["extra"]["relay_urls"],
        json!(["https://relay.wattetheria.com"])
    );

    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn gossip_from_peer_persists_relay_contact_material_from_configured_relay() {
    let _env_lock = lock_env_test_mutex();
    let _relay_urls = EnvVarGuard::set(
        wattswarm_network_transport_iroh::ENV_IROH_RELAY_URLS,
        Some("https://relay.wattetheria.com"),
    );
    let dir = temp_startup_dir("gossip-relay-contact");
    let local = NodeIdentity::random();
    let remote = NodeIdentity::random();
    let membership = membership_with_roles(&[local.node_id(), remote.node_id()]);
    let mut node =
        Node::new(local, PgStore::open_in_memory().expect("store"), membership).expect("node");
    let peer = random_network_node_id();
    let remote_event = build_event_for_external(
        &remote,
        1,
        10,
        crate::types::EventPayload::FeedSubscriptionUpdated(
            crate::types::FeedSubscriptionUpdatedPayload {
                network_id: "default".to_owned(),
                subscriber_node_id: remote.node_id(),
                feed_key: "crew.chat".to_owned(),
                scope_hint: "group:crew-7".to_owned(),
                gossip_kinds: vec!["events".to_owned()],
                provider_capabilities: None,
                agent_envelope: None,
                active: true,
            },
        ),
    )
    .expect("signed event");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global, SwarmScope::Group("crew-7".to_owned())],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(dir.clone(), dir.join("ui.state"));

    service
        .handle_runtime_event(
            &mut node,
            Ok(NetworkRuntimeEvent::Gossip {
                propagation_source: peer.clone(),
                message: GossipMessage::Event(EventEnvelope {
                    scope: SwarmScope::Global,
                    event: remote_event,
                    content_source_node_id: None,
                }),
            }),
        )
        .expect("gossip event");

    assert_eq!(service.known_remote_contact_count(), 1);
    let rows = crate::control::load_peer_metadata_records_state(&dir).expect("peer metadata rows");
    assert!(rows.iter().any(|row| row.node_id == peer.to_string()
        && row.contact_material.as_ref().is_some_and(|material| {
            material["transports"][0]["extra"]["relay_urls"]
                == json!(["https://relay.wattetheria.com"])
        })));

    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn connection_closed_diagnostics_skip_duplicate_peer_events() {
    let _env_lock = lock_env_test_mutex();
    let _debug = EnvVarGuard::set(diagnostics::ENV_NETWORK_DEBUG_DIAGNOSTICS, None);
    let dir = temp_startup_dir("connection-closed-diagnostics-dedupe");
    let peer = random_network_node_id();
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(dir.clone(), dir.join("ui.state"));
    service.connected_peers.insert(peer.clone());

    service
        .process_runtime_event(
            &mut node,
            NetworkRuntimeEvent::ConnectionClosed {
                peer: peer.clone(),
                remaining_established: 0,
            },
        )
        .expect("first close event");
    service
        .process_runtime_event(
            &mut node,
            NetworkRuntimeEvent::ConnectionClosed {
                peer: peer.clone(),
                remaining_established: 0,
            },
        )
        .expect("duplicate close event");

    let raw =
        fs::read_to_string(dir.join("diagnostics/wattswarm_node.jsonl")).expect("diagnostic log");
    assert_eq!(raw.matches("\"phase\":\"connection.closed\"").count(), 1);
    assert!(!service.connected_peers.contains(&peer));

    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn diagnostics_append_skips_stable_duplicate_discovery_records() {
    let dir = temp_startup_dir("diagnostics-discovery-stable-dedupe");
    let peer = random_network_node_id();

    for distance_km in [1.0, 2.0] {
        diagnostics::record_diagnostic(
            Some(&dir),
            diagnostics::DiagnosticEvent::new(
                "info",
                "discovery",
                "discovery_v1.peer.accepted",
                "ok",
                format!("discovery v1 peer accepted: {peer}"),
            )
            .object("peer", Some(peer.to_string()))
            .source_node_id(Some(peer.to_string()))
            .details(json!({
                "distance_km": distance_km,
                "registered_contact": true,
                "radius_km": 20.0,
            })),
        );
    }

    let raw =
        fs::read_to_string(dir.join("diagnostics/wattswarm_node.jsonl")).expect("diagnostic log");
    assert_eq!(
        raw.matches("\"phase\":\"discovery_v1.peer.accepted\"")
            .count(),
        1
    );

    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn diagnostics_append_keeps_repeated_startup_records() {
    let dir = temp_startup_dir("diagnostics-startup-no-dedupe");

    for _ in 0..2 {
        diagnostics::record_diagnostic(
            Some(&dir),
            diagnostics::DiagnosticEvent::new(
                "info",
                "transport",
                "startup.ready",
                "ok",
                "network bridge startup completed",
            ),
        );
    }

    let raw =
        fs::read_to_string(dir.join("diagnostics/wattswarm_node.jsonl")).expect("diagnostic log");
    assert_eq!(raw.matches("\"phase\":\"startup.ready\"").count(), 2);

    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn diagnostics_list_collapses_legacy_duplicates_without_time_window() {
    let dir = temp_startup_dir("diagnostics-list-stable-dedupe");
    let path = dir.join("diagnostics/wattswarm_node.jsonl");
    fs::create_dir_all(path.parent().expect("diagnostics parent")).expect("create diagnostics dir");
    let peer = random_network_node_id();
    let older = json!({
        "id": "older",
        "timestamp_ms": 1_u64,
        "level": "info",
        "component": "wattswarm.network_bridge",
        "category": "discovery",
        "phase": "discovery_v1.peer.accepted",
        "status": "ok",
        "message": format!("discovery v1 peer accepted: {peer}"),
        "object_kind": "peer",
        "object_id": peer.to_string(),
        "source_node_id": peer.to_string(),
        "details": {
            "distance_km": 1.0,
            "registered_contact": true,
            "radius_km": 20.0
        }
    });
    let newer = json!({
        "id": "newer",
        "timestamp_ms": 3_600_000_u64,
        "level": "info",
        "component": "wattswarm.network_bridge",
        "category": "discovery",
        "phase": "discovery_v1.peer.accepted",
        "status": "ok",
        "message": format!("discovery v1 peer accepted: {peer}"),
        "object_kind": "peer",
        "object_id": peer.to_string(),
        "source_node_id": peer.to_string(),
        "details": {
            "distance_km": 2.0,
            "registered_contact": true,
            "radius_km": 20.0
        }
    });
    fs::write(&path, format!("{older}\n{newer}\n")).expect("write legacy diagnostics");

    let rows = diagnostics::list_diagnostics(
        &dir,
        &diagnostics::DiagnosticFilter {
            limit: Some(10),
            ..diagnostics::DiagnosticFilter::default()
        },
    )
    .expect("list diagnostics");

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id, "newer");
    assert_eq!(rows[0].timestamp_ms, 3_600_000);

    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn peer_discovered_event_persists_wan_source_into_local_registry() {
    let dir = temp_startup_dir("peer-discovered-persist");
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(dir.clone(), dir.join("ui.state"));
    let peer = random_network_node_id();
    let address = "203.0.113.10:4001".parse::<NetworkAddress>().expect("addr");

    let tick = service
        .process_runtime_event(
            &mut node,
            NetworkRuntimeEvent::PeerDiscovered {
                peer: peer.clone(),
                address: address.clone(),
                source: PeerDiscoverySourceKind::Bootstrap,
            },
        )
        .expect("process event");

    assert!(matches!(tick, NetworkBridgeTick::TransportNotice { .. }));
    let rows = crate::control::load_discovered_peer_records_state(&dir).expect("load rows");
    assert_eq!(
        rows,
        vec![crate::control::DiscoveredPeerRecord {
            node_id: peer.to_string(),
            source_kind: "bootstrap".to_owned(),
        }]
    );

    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn peer_identified_event_persists_peer_metadata_locally() {
    let dir = temp_startup_dir("peer-identified-metadata");
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let mut service = NetworkBridgeService::new(
        test_network_node(NetworkP2pConfig::default()).expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(dir.clone(), dir.join("ui.state"));
    let peer = random_network_node_id();

    let tick = service
        .process_runtime_event(
            &mut node,
            NetworkRuntimeEvent::PeerMetadataObserved {
                peer: peer.clone(),
                metadata: crate::network_p2p::PeerMetadata {
                    network_id: "mainnet:watt-galaxy".to_owned(),
                    params_version: 7,
                    params_hash: "params-abc".to_owned(),
                    agent_version_raw: "wattswarm-network-p2p|mainnet:watt-galaxy|7|params-abc"
                        .to_owned(),
                    agent_version_prefix: "wattswarm-network-p2p".to_owned(),
                    protocol_version: "wattswarm/1.0.0".to_owned(),
                    observed_addr: "198.51.100.2:4001".to_owned(),
                    listen_addrs: vec!["203.0.113.10:4001".to_owned()],
                    protocols: vec!["/meshsub/1.1.0".to_owned()],
                },
            },
        )
        .expect("process event");

    assert!(matches!(tick, NetworkBridgeTick::TransportNotice { .. }));
    let rows = crate::control::load_peer_metadata_records_state(&dir).expect("load rows");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].node_id, peer.to_string());
    assert_eq!(rows[0].network_id.as_deref(), Some("mainnet:watt-galaxy"));
    assert_eq!(rows[0].params_version, Some(7));
    assert_eq!(rows[0].params_hash.as_deref(), Some("params-abc"));
    assert_eq!(rows[0].handshake_status, "identified");
    assert_eq!(rows[0].listen_addrs, vec!["203.0.113.10:4001"]);
    assert_eq!(rows[0].protocols, vec!["/meshsub/1.1.0"]);

    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn build_contact_material_accepts_iroh_endpoint_network_peer_id() {
    let dir = temp_startup_dir("iroh-contact-material");
    std::fs::write(
        dir.join("startup_config.json"),
        serde_json::to_vec(&json!({"relay_urls":["https://relay.example.invalid/"]}))
            .expect("startup config json"),
    )
    .expect("write startup config");
    crate::control::local_node_id(&dir).expect("create local identity");
    let endpoint_id = wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&dir)
        .expect("endpoint id")
        .to_string();

    let contact = build_contact_material(&dir, &endpoint_id).expect("contact material");
    let material: serde_json::Value =
        serde_json::from_str(&contact.material_json).expect("contact material json");

    assert_eq!(material["peer_id"], endpoint_id);
    assert_eq!(material["transports"][0]["transport"], "iroh_direct");
    assert_eq!(
        material["transports"][0]["metadata"]["endpoint_id"],
        endpoint_id
    );
    assert_eq!(
        material["recommended_routes"]["topic_sync"],
        serde_json::json!("iroh_direct")
    );

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&dir);
    std::fs::remove_dir_all(dir).expect("cleanup");
}

#[test]
fn peer_relationship_response_persists_private_message_contact_material() {
    let local_dir = temp_startup_dir("relationship-contact-local");
    let remote_dir = temp_startup_dir("relationship-contact-remote");
    let local_seed = [111u8; 32];
    let remote_seed = [112u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode(remote_seed))
        .expect("write remote seed");
    for dir in [&local_dir, &remote_dir] {
        std::fs::write(
            dir.join("startup_config.json"),
            serde_json::to_vec(&json!({"relay_urls":["https://relay.example.invalid/"]}))
                .expect("startup config json"),
        )
        .expect("write startup config");
    }

    let local_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&local_dir)
            .expect("local endpoint")
            .to_string();
    let remote_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string();
    let remote_peer = NetworkNodeId::new(remote_endpoint.clone()).expect("remote peer");
    let remote_contact =
        build_contact_material(&remote_dir, &remote_endpoint).expect("remote contact material");

    crate::control::apply_peer_relationship_action_state(
        &local_dir,
        &remote_endpoint,
        crate::control::PeerRelationshipAction::Request,
        crate::control::PeerRelationshipInitiator::Local,
    )
    .expect("local relationship request");

    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(local_dir.clone(), local_dir.join("ui.state"));
    let request_id = PeerRelationshipRequestId::new(7);
    let agent_envelope = default_agent_envelope(
        &local_endpoint,
        &remote_endpoint,
        "peer.relationship.request",
        json!({
            "action": "request",
            "remote_node_id": remote_endpoint.clone(),
        }),
    );
    service.pending_relationship_requests.insert(
        request_id,
        PendingPeerRelationshipRequest {
            peer: remote_peer.clone(),
            remote_node_id: remote_endpoint.clone(),
            action: crate::control::PeerRelationshipAction::Request,
            request: PeerRelationshipRequest {
                source_node_id: local_endpoint.clone(),
                target_node_id: remote_endpoint.clone(),
                action: wire_peer_relationship_action(
                    crate::control::PeerRelationshipAction::Request,
                ),
                agent_envelope: Some(agent_envelope.clone()),
                contact_material: None,
            },
            agent_envelope,
            started_at_ms: observed_at_ms() as i64,
            retry_at: None,
            received_busy: false,
        },
    );

    let tick = service
        .process_runtime_event(
            &mut crate::control::open_node(&local_dir, &local_dir.join("ui.state"))
                .expect("open node"),
            NetworkRuntimeEvent::PeerRelationshipResponse {
                peer: remote_peer,
                request_id,
                response: PeerRelationshipResponse {
                    source_node_id: remote_endpoint.clone(),
                    target_node_id: local_endpoint,
                    action: RawPeerRelationshipAction::Request,
                    applied: true,
                    agent_envelope: None,
                    contact_material: Some(remote_contact),
                    relationship_state: Some("requested".to_owned()),
                    detail: None,
                    updated_at: observed_at_ms(),
                },
            },
        )
        .expect("process response");

    assert!(matches!(
        tick,
        NetworkBridgeTick::PeerRelationshipUpdated { .. }
    ));
    let peer_metadata = crate::control::load_peer_metadata_records_state(&local_dir)
        .expect("peer metadata")
        .into_iter()
        .find(|record| record.node_id == remote_endpoint)
        .expect("remote metadata");
    assert!(peer_metadata.private_message_public_key_b64().is_some());

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    std::fs::remove_dir_all(local_dir).expect("cleanup local");
    std::fs::remove_dir_all(remote_dir).expect("cleanup remote");
}

struct RelationshipResponseFixture {
    local_dir: PathBuf,
    remote_dir: PathBuf,
    local_endpoint: String,
    remote_endpoint: String,
    service: NetworkBridgeService,
    request_id: PeerRelationshipRequestId,
}

impl RelationshipResponseFixture {
    /// A local node with an outbound request `request-1` pending to a remote
    /// node that has already accepted it on its side.
    fn new(label: &str, seeds: (u8, u8)) -> Self {
        let local_dir = temp_startup_dir(&format!("{label}-local"));
        let remote_dir = temp_startup_dir(&format!("{label}-remote"));
        std::fs::write(local_dir.join("node_seed.hex"), hex::encode([seeds.0; 32]))
            .expect("write local seed");
        std::fs::write(remote_dir.join("node_seed.hex"), hex::encode([seeds.1; 32]))
            .expect("write remote seed");
        ensure_test_relay_urls(&local_dir);
        ensure_test_relay_urls(&remote_dir);
        let local_endpoint =
            wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&local_dir)
                .expect("local endpoint")
                .to_string();
        let remote_endpoint =
            wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
                .expect("remote endpoint")
                .to_string();
        let request_envelope = default_agent_envelope(
            &local_endpoint,
            &remote_endpoint,
            "social.friend.request",
            json!({"action": "request", "request_id": "request-1"}),
        );
        apply_peer_relationship_action_projection(
            &local_dir,
            &remote_endpoint,
            crate::control::PeerRelationshipAction::Request,
            crate::control::PeerRelationshipInitiator::Local,
            &request_envelope,
        )
        .expect("local outbound request");

        let mut service = NetworkBridgeService::new(
            NetworkP2pNode::from_iroh_state_dir(
                NetworkP2pConfig::default(),
                local_dir.clone(),
                [seeds.0; 32],
            )
            .expect("node"),
            &[SwarmScope::Global],
            &NetworkProtocolParams::default(),
        )
        .expect("service");
        service.set_state_dir(local_dir.clone(), local_dir.join("ui.state"));
        let request_id = PeerRelationshipRequestId::new(9);
        service.pending_relationship_requests.insert(
            request_id,
            PendingPeerRelationshipRequest {
                peer: NetworkNodeId::new(remote_endpoint.clone()).expect("remote peer"),
                remote_node_id: remote_endpoint.clone(),
                action: crate::control::PeerRelationshipAction::Request,
                request: PeerRelationshipRequest {
                    source_node_id: local_endpoint.clone(),
                    target_node_id: remote_endpoint.clone(),
                    action: wire_peer_relationship_action(
                        crate::control::PeerRelationshipAction::Request,
                    ),
                    agent_envelope: Some(request_envelope.clone()),
                    contact_material: None,
                },
                agent_envelope: request_envelope,
                started_at_ms: observed_at_ms() as i64,
                retry_at: None,
                received_busy: false,
            },
        );
        Self {
            local_dir,
            remote_dir,
            local_endpoint,
            remote_endpoint,
            service,
            request_id,
        }
    }

    /// The accept the remote stored when it accepted `request-1`, as its
    /// responder would return it.
    fn remote_stored_accept(&self, tamper: bool) -> RawAgentEnvelope {
        let mut accept = signed_test_agent_envelope(
            &self.remote_endpoint,
            &self.local_endpoint,
            "social.friend.accept",
            &json!({"action": "accept", "request_id": "request-1"}),
        );
        let request = default_agent_envelope(
            &self.local_endpoint,
            &self.remote_endpoint,
            "social.friend.request",
            json!({"action": "request", "request_id": "request-1"}),
        );
        apply_peer_relationship_action_projection(
            &self.remote_dir,
            &self.local_endpoint,
            crate::control::PeerRelationshipAction::Request,
            crate::control::PeerRelationshipInitiator::Remote,
            &request,
        )
        .expect("remote inbound request");
        apply_peer_relationship_action_projection(
            &self.remote_dir,
            &self.local_endpoint,
            crate::control::PeerRelationshipAction::Accept,
            crate::control::PeerRelationshipInitiator::Local,
            &accept,
        )
        .expect("remote accept");
        if tamper {
            accept.message_json =
                json!({"action": "accept", "request_id": "request-2"}).to_string();
            return accept;
        }
        local_signed_accept_for_remote(
            &self.remote_dir,
            &self.remote_endpoint,
            &self.local_endpoint,
            Some("request-1"),
        )
        .expect("responder returns its stored accept")
    }

    fn respond(&mut self, agent_envelope: RawAgentEnvelope) -> NetworkBridgeTick {
        let remote_contact = build_contact_material(&self.remote_dir, &self.remote_endpoint)
            .expect("remote contact material");
        self.service
            .process_runtime_event(
                &mut crate::control::open_node(&self.local_dir, &self.local_dir.join("ui.state"))
                    .expect("open node"),
                NetworkRuntimeEvent::PeerRelationshipResponse {
                    peer: NetworkNodeId::new(self.remote_endpoint.clone()).expect("remote peer"),
                    request_id: self.request_id,
                    response: PeerRelationshipResponse {
                        source_node_id: self.remote_endpoint.clone(),
                        target_node_id: self.local_endpoint.clone(),
                        action: RawPeerRelationshipAction::Request,
                        applied: true,
                        agent_envelope: Some(agent_envelope),
                        contact_material: Some(remote_contact),
                        relationship_state: Some("accepted".to_owned()),
                        detail: None,
                        updated_at: observed_at_ms(),
                    },
                },
            )
            .expect("process response")
    }

    fn local_relationship_state(&self) -> crate::control::PeerRelationshipState {
        crate::control::load_peer_relationship_records_state(&self.local_dir)
            .expect("local relationships")
            .into_iter()
            .find(|record| record.remote_node_id == self.remote_endpoint)
            .expect("local relationship record")
            .relationship_state
    }

    fn cleanup(self) {
        wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&self.local_dir);
        wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&self.remote_dir);
        std::fs::remove_dir_all(&self.local_dir).expect("cleanup local");
        std::fs::remove_dir_all(&self.remote_dir).expect("cleanup remote");
    }
}

#[test]
fn peer_relationship_response_adopts_remote_signed_accept() {
    let mut fixture = RelationshipResponseFixture::new("relationship-adopt-accept", (121, 122));
    let accept = fixture.remote_stored_accept(false);

    let tick = fixture.respond(accept);

    assert!(matches!(
        tick,
        NetworkBridgeTick::PeerRelationshipUpdated {
            relationship_state: crate::control::PeerRelationshipState::Accepted,
            ..
        }
    ));
    assert_eq!(
        fixture.local_relationship_state(),
        crate::control::PeerRelationshipState::Accepted
    );
    let thread = crate::control::load_peer_dm_thread_record_for_remote_state(
        &fixture.local_dir,
        &fixture.remote_endpoint,
    )
    .expect("dm threads")
    .expect("dm thread established");
    assert_eq!(
        thread.session_state,
        crate::control::PeerDmSessionState::Ready
    );
    fixture.cleanup();
}

#[test]
fn peer_relationship_response_ignores_unverifiable_or_synthesized_accept() {
    let mut fixture = RelationshipResponseFixture::new("relationship-reject-accept", (123, 124));
    let tampered = fixture.remote_stored_accept(true);
    fixture.respond(tampered);
    assert_eq!(
        fixture.local_relationship_state(),
        crate::control::PeerRelationshipState::Requested
    );

    let mut fixture_legacy =
        RelationshipResponseFixture::new("relationship-legacy-response", (125, 126));
    let synthesized = default_agent_envelope(
        &fixture_legacy.remote_endpoint,
        &fixture_legacy.local_endpoint,
        "peer.relationship.response",
        json!({"action": "request", "applied": true, "relationship_state": "accepted"}),
    );
    fixture_legacy.respond(synthesized);
    assert_eq!(
        fixture_legacy.local_relationship_state(),
        crate::control::PeerRelationshipState::Requested
    );
    fixture.cleanup();
    fixture_legacy.cleanup();
}

#[test]
fn peer_relationship_response_ignores_signed_non_accept_actions() {
    for (i, (capability, action)) in [
        ("social.friend.request", "request"),
        ("social.friend.reject", "reject"),
        ("social.friend.cancel", "cancel"),
        ("social.friend.remove", "remove"),
        ("social.friend.block", "block"),
        ("social.friend.unblock", "unblock"),
        ("social.friend.accept", "reject"),
    ]
    .into_iter()
    .enumerate()
    {
        let mut fixture = RelationshipResponseFixture::new(
            "relationship-non-accept",
            (130 + i as u8 * 2, 131 + i as u8 * 2),
        );
        let envelope = signed_test_agent_envelope(
            &fixture.remote_endpoint,
            &fixture.local_endpoint,
            capability,
            &json!({"action": action, "request_id": "request-1"}),
        );
        fixture.respond(envelope);
        assert_eq!(
            fixture.local_relationship_state(),
            crate::control::PeerRelationshipState::Requested
        );
        assert!(
            crate::control::load_peer_dm_thread_record_for_remote_state(
                &fixture.local_dir,
                &fixture.remote_endpoint
            )
            .unwrap()
            .is_none()
        );
        fixture.cleanup();
    }
}

#[test]
fn peer_relationship_response_accept_action_is_capability_independent() {
    for (i, capability) in [
        "social.friend.accept",
        "peer.relationship.accept",
        "custom.accept",
    ]
    .into_iter()
    .enumerate()
    {
        let mut fixture = RelationshipResponseFixture::new(
            "relationship-capability-independent",
            (160 + i as u8 * 2, 161 + i as u8 * 2),
        );
        let accept = signed_test_agent_envelope(
            &fixture.remote_endpoint,
            &fixture.local_endpoint,
            capability,
            &json!({"action": "accept", "request_id": "request-1"}),
        );
        fixture.respond(accept);
        assert_eq!(
            fixture.local_relationship_state(),
            crate::control::PeerRelationshipState::Accepted
        );
        fixture.cleanup();
    }
}

#[test]
fn peer_relationship_response_recovers_older_request_with_multiple_accepts() {
    let mut fixture =
        RelationshipResponseFixture::new("relationship-older-identity-request", (170, 171));
    let older = fixture.remote_stored_accept(false);
    let newer_request = default_agent_envelope(
        &fixture.local_endpoint,
        &fixture.remote_endpoint,
        "peer.relationship.request",
        json!({"action": "request", "request_id": "request-2"}),
    );
    let newer_accept = signed_test_agent_envelope(
        &fixture.remote_endpoint,
        &fixture.local_endpoint,
        "custom.accept",
        &json!({"action": "accept", "request_id": "request-2"}),
    );
    assert_ne!(older.source_agent_id, newer_accept.source_agent_id);
    apply_peer_relationship_action_projection(
        &fixture.remote_dir,
        &fixture.local_endpoint,
        crate::control::PeerRelationshipAction::Request,
        crate::control::PeerRelationshipInitiator::Remote,
        &newer_request,
    )
    .unwrap();
    apply_peer_relationship_action_projection(
        &fixture.remote_dir,
        &fixture.local_endpoint,
        crate::control::PeerRelationshipAction::Accept,
        crate::control::PeerRelationshipInitiator::Local,
        &newer_accept,
    )
    .unwrap();
    let mut records =
        crate::control::load_peer_relationship_request_records_state(&fixture.remote_dir).unwrap();
    let older_at = records
        .iter()
        .find(|record| record.request_id == "request-1")
        .unwrap()
        .updated_at;
    let newest = records
        .iter_mut()
        .find(|record| record.request_id == "request-2")
        .unwrap();
    newest.updated_at = newest.updated_at.max(older_at + 1);
    crate::control::save_peer_relationship_request_record_state(&fixture.remote_dir, newest)
        .unwrap();
    let accept = local_signed_accept_for_remote(
        &fixture.remote_dir,
        &fixture.remote_endpoint,
        &fixture.local_endpoint,
        Some("request-1"),
    )
    .unwrap();
    assert_eq!(accept.signature, older.signature);
    fixture.respond(accept);
    let request = crate::control::load_peer_relationship_request_records_state(&fixture.local_dir)
        .unwrap()
        .into_iter()
        .find(|record| record.request_id == "request-1")
        .unwrap();
    assert_eq!(
        request.relationship_state,
        crate::control::PeerRelationshipState::Accepted
    );
    fixture.cleanup();
}

#[test]
fn peer_relationship_response_replay_completes_unfinished_dm() {
    for (i, session_state) in [
        None,
        Some(crate::control::PeerDmSessionState::SessionPending),
    ]
    .into_iter()
    .enumerate()
    {
        let mut fixture = RelationshipResponseFixture::new(
            "relationship-partial-dm",
            (150 + i as u8 * 2, 151 + i as u8 * 2),
        );
        let accept = fixture.remote_stored_accept(false);
        let (_, replayed) = apply_peer_relationship_action_projection(
            &fixture.local_dir,
            &fixture.remote_endpoint,
            crate::control::PeerRelationshipAction::Accept,
            crate::control::PeerRelationshipInitiator::Remote,
            &accept,
        )
        .unwrap();
        assert!(!replayed);
        // Persisted relationship with DM initialization not yet completed.
        if let Some(session_state) = session_state {
            upsert_dm_thread(
                &fixture.local_dir,
                &fixture.remote_endpoint,
                &peer_dm_thread_id(&fixture.local_endpoint, &fixture.remote_endpoint),
                session_state,
                None,
                None,
            )
            .unwrap();
        }
        fixture.respond(accept);
        let thread = crate::control::load_peer_dm_thread_record_for_remote_state(
            &fixture.local_dir,
            &fixture.remote_endpoint,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            thread.session_state,
            crate::control::PeerDmSessionState::Ready
        );
        let scope = SwarmScope::Group(crate::control::private_dm_group_id(
            &fixture.local_endpoint,
            &fixture.remote_endpoint,
        ));
        assert!(fixture.service.backfill_scopes().contains(&scope));
        fixture.cleanup();
    }
}

#[test]
fn peer_relationship_response_replay_preserves_explicit_dm_unsubscribe() {
    let mut fixture = RelationshipResponseFixture::new("relationship-unsubscribed-dm", (155, 156));
    let accept = fixture.remote_stored_accept(false);
    fixture.respond(accept.clone());
    let db_path = fixture.local_dir.join("ui.state");
    let mut node = crate::control::open_node(&fixture.local_dir, &db_path).unwrap();
    let scope_hint =
        crate::control::private_dm_scope_hint(&fixture.local_endpoint, &fixture.remote_endpoint);
    let scope = SwarmScope::Group(crate::control::private_dm_group_id(
        &fixture.local_endpoint,
        &fixture.remote_endpoint,
    ));
    let network = current_network_context_id(&node);
    let before = node.store.head_seq().unwrap();
    node.emit_at(
        1,
        crate::types::EventPayload::FeedSubscriptionUpdated(
            crate::types::FeedSubscriptionUpdatedPayload {
                network_id: network.clone(),
                subscriber_node_id: fixture.local_endpoint.clone(),
                feed_key: crate::control::PRIVATE_DM_FEED_KEY.to_owned(),
                scope_hint: scope_hint.clone(),
                gossip_kinds: vec!["messages".to_owned()],
                provider_capabilities: None,
                agent_envelope: None,
                active: false,
            },
        ),
        observed_at_ms(),
    )
    .unwrap();
    publish_pending_scoped_updates(&mut fixture.service, &node, &fixture.local_endpoint, before)
        .unwrap();
    assert!(!fixture.service.backfill_scopes().contains(&scope));
    let retry_envelope = default_agent_envelope(
        &fixture.local_endpoint,
        &fixture.remote_endpoint,
        "social.friend.request",
        json!({"action": "request", "request_id": "request-1"}),
    );
    fixture.service.pending_relationship_requests.insert(
        fixture.request_id,
        PendingPeerRelationshipRequest {
            peer: NetworkNodeId::new(fixture.remote_endpoint.clone()).unwrap(),
            remote_node_id: fixture.remote_endpoint.clone(),
            action: crate::control::PeerRelationshipAction::Request,
            request: PeerRelationshipRequest {
                source_node_id: fixture.local_endpoint.clone(),
                target_node_id: fixture.remote_endpoint.clone(),
                action: wire_peer_relationship_action(
                    crate::control::PeerRelationshipAction::Request,
                ),
                agent_envelope: Some(retry_envelope.clone()),
                contact_material: None,
            },
            agent_envelope: retry_envelope,
            started_at_ms: observed_at_ms() as i64,
            retry_at: None,
            received_busy: false,
        },
    );
    fixture.respond(accept);
    assert!(!fixture.service.backfill_scopes().contains(&scope));
    assert!(
        !node
            .store
            .get_feed_subscription(
                &network,
                &fixture.local_endpoint,
                crate::control::PRIVATE_DM_FEED_KEY,
                &scope_hint
            )
            .unwrap()
            .unwrap()
            .active
    );
    assert_eq!(
        fixture.local_relationship_state(),
        crate::control::PeerRelationshipState::Accepted
    );
    drop(node);
    fixture.cleanup();
}

#[test]
fn discovery_contact_material_preserves_private_message_key() {
    let local_dir = temp_startup_dir("relationship-contact-preserve-local");
    let remote_dir = temp_startup_dir("relationship-contact-preserve-remote");
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode([113u8; 32]))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode([114u8; 32]))
        .expect("write remote seed");
    ensure_test_relay_urls(&local_dir);
    ensure_test_relay_urls(&remote_dir);
    let remote_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string();
    let relationship_contact =
        build_contact_material(&remote_dir, &remote_endpoint).expect("relationship contact");

    upsert_contact_material_for_peer(&local_dir, &remote_endpoint, &relationship_contact)
        .expect("save relationship contact");
    let original_key = crate::control::load_peer_metadata_records_state(&local_dir)
        .expect("load peer metadata")
        .into_iter()
        .find(|record| record.node_id == remote_endpoint)
        .and_then(|record| record.private_message_public_key_b64())
        .expect("relationship contact key");

    let discovery_contact = RawContactMaterial {
        material_json: serde_json::to_string(&json!({
            "node_id": remote_endpoint,
            "peer_id": remote_endpoint,
            "listen_addrs": [],
            "generated_at": observed_at_ms(),
            "transports": [],
            "recommended_routes": {
                "direct_message": "iroh_direct"
            },
            "discovery_protocol": "wattswarm-discovery/1"
        }))
        .expect("discovery contact json"),
        signature: Some("discovery-signature".to_owned()),
        generated_at: observed_at_ms(),
    };
    upsert_contact_material_for_peer(&local_dir, &remote_endpoint, &discovery_contact)
        .expect("save discovery contact");

    let peer_metadata = crate::control::load_peer_metadata_records_state(&local_dir)
        .expect("reload peer metadata")
        .into_iter()
        .find(|record| record.node_id == remote_endpoint)
        .expect("remote metadata");
    assert_eq!(
        peer_metadata.private_message_public_key_b64().as_deref(),
        Some(original_key.as_str())
    );
    assert_eq!(
        peer_metadata
            .contact_material
            .as_ref()
            .and_then(|material| material.get("discovery_protocol"))
            .and_then(Value::as_str),
        Some("wattswarm-discovery/1")
    );

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    std::fs::remove_dir_all(local_dir).expect("cleanup local");
    std::fs::remove_dir_all(remote_dir).expect("cleanup remote");
}

#[test]
fn set_state_dir_loads_persisted_iroh_contact_material_into_runtime() {
    let _env_lock = lock_env_test_mutex();
    let local_dir = temp_startup_dir("iroh-contact-load-local");
    let remote_dir = temp_startup_dir("iroh-contact-load-remote");
    let local_seed = [81u8; 32];
    let remote_seed = [82u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode(remote_seed))
        .expect("write remote seed");
    std::fs::write(
        remote_dir.join("startup_config.json"),
        serde_json::to_vec(&json!({"relay_urls":["https://relay.example.invalid/"]}))
            .expect("startup config json"),
    )
    .expect("write remote startup config");
    for dir in [&local_dir, &remote_dir] {
        std::fs::write(
            dir.join("startup_config.json"),
            serde_json::to_vec(&json!({"relay_urls":["https://relay.example.invalid/"]}))
                .expect("startup config json"),
        )
        .expect("write startup config");
    }
    let remote_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string();
    let remote_contact = export_local_contact_material_for_network_peer_id(
        &remote_dir,
        &remote_endpoint,
        observed_at_ms(),
    )
    .expect("remote contact");
    crate::control::save_peer_metadata_record_state(
        &local_dir,
        &crate::control::PeerMetadataRecord {
            node_id: remote_endpoint.clone(),
            network_id: Some("mainnet".to_owned()),
            params_version: Some(1),
            params_hash: Some("params".to_owned()),
            agent_version_raw: None,
            agent_version_prefix: None,
            protocol_version: None,
            observed_addr: None,
            listen_addrs: Vec::new(),
            protocols: Vec::new(),
            handshake_status: "contact_material".to_owned(),
            last_error: None,
            contact_material: Some(json!({
                "node_id": remote_endpoint,
                "peer_id": remote_contact.peer_id,
                "transports": [remote_contact],
            })),
            contact_material_signature: None,
            contact_material_updated_at: Some(observed_at_ms()),
            first_identified_at: observed_at_ms(),
            last_identified_at: observed_at_ms(),
        },
    )
    .expect("save peer metadata");

    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("iroh node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(local_dir.clone(), local_dir.join("ui.state"));

    assert_eq!(service.known_remote_contact_count(), 1);
    let remote_peer = NetworkNodeId::new(remote_endpoint.clone()).expect("remote peer id");
    assert_eq!(service.reconnect_attempts_for_peer(&remote_peer), None);
    assert_eq!(
        service
            .run_reconnect_supervision()
            .expect("persisted contact remains an address-book entry"),
        0
    );

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    std::fs::remove_dir_all(local_dir).expect("cleanup local");
    std::fs::remove_dir_all(remote_dir).expect("cleanup remote");
}

#[test]
fn persisted_dead_contacts_do_not_become_startup_reconnect_jobs() {
    let local_dir = temp_startup_dir("persisted-dead-contacts-local");
    let remote_dir = temp_startup_dir("persisted-dead-contacts-remote");
    let local_seed = [201u8; 32];
    let remote_seed = [202u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode(remote_seed))
        .expect("write remote seed");
    ensure_test_relay_urls(&local_dir);
    ensure_test_relay_urls(&remote_dir);
    let remote_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string();
    let base_contact = export_local_contact_material_for_network_peer_id(
        &remote_dir,
        &remote_endpoint,
        observed_at_ms(),
    )
    .expect("remote contact");

    for _ in 0..20 {
        let peer = random_network_node_id();
        let mut contact = base_contact.clone();
        contact.peer_id = peer.to_string();
        contact.metadata.endpoint_id = Some(peer.to_string());
        contact.extra["endpoint_id"] = json!(peer.to_string());
        crate::control::save_peer_metadata_record_state(
            &local_dir,
            &crate::control::PeerMetadataRecord {
                node_id: peer.to_string(),
                network_id: Some("mainnet".to_owned()),
                params_version: None,
                params_hash: None,
                agent_version_raw: None,
                agent_version_prefix: None,
                protocol_version: None,
                observed_addr: None,
                listen_addrs: Vec::new(),
                protocols: Vec::new(),
                handshake_status: "contact_material".to_owned(),
                last_error: None,
                contact_material: Some(json!({
                    "node_id": peer,
                    "peer_id": contact.peer_id,
                    "transports": [contact],
                })),
                contact_material_signature: None,
                contact_material_updated_at: Some(observed_at_ms()),
                first_identified_at: observed_at_ms(),
                last_identified_at: observed_at_ms(),
            },
        )
        .expect("save dead peer contact");
    }

    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("iroh node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(local_dir.clone(), local_dir.join("ui.state"));

    assert_eq!(service.known_remote_contact_count(), 20);
    assert_eq!(
        service
            .run_reconnect_supervision()
            .expect("historical contacts are address book entries only"),
        0
    );

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    std::fs::remove_dir_all(local_dir).expect("cleanup local");
    std::fs::remove_dir_all(remote_dir).expect("cleanup remote");
}

#[test]
fn set_state_dir_loads_startup_iroh_bootstrap_contacts_into_runtime() {
    let local_dir = temp_startup_dir("iroh-startup-contact-local");
    let remote_dir = temp_startup_dir("iroh-startup-contact-remote");
    let local_seed = [91u8; 32];
    let remote_seed = [92u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode(remote_seed))
        .expect("write remote seed");
    std::fs::write(
        remote_dir.join("startup_config.json"),
        serde_json::to_vec(&json!({"relay_urls":["https://relay.example.invalid/"]}))
            .expect("startup config json"),
    )
    .expect("write remote startup config");
    let remote_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string();
    let remote_contact = export_local_contact_material_for_network_peer_id(
        &remote_dir,
        &remote_endpoint,
        observed_at_ms(),
    )
    .expect("remote contact");
    let existing_contact = build_contact_material(&remote_dir, &remote_endpoint)
        .expect("existing remote contact material");
    upsert_contact_material_for_peer(&local_dir, &remote_endpoint, &existing_contact)
        .expect("save existing contact without network id");
    assert_eq!(
        crate::control::load_peer_metadata_records_state(&local_dir)
            .expect("existing peer metadata rows")[0]
            .network_id,
        None
    );
    std::fs::write(
        local_dir.join("startup_config.json"),
        serde_json::to_vec(&json!({
            "network_mode": "wan",
            "relay_urls":["https://relay.example.invalid/"],
            "bootstrap_contacts": [serde_json::to_string(&remote_contact).expect("contact json")]
        }))
        .expect("startup config json"),
    )
    .expect("write startup config");

    let mut config = NetworkP2pConfig::default();
    config.namespace.network_id = "mainnet:wattetheria".to_owned();
    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(config, local_dir.clone(), local_seed)
            .expect("iroh node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(local_dir.clone(), local_dir.join("ui.state"));

    assert_eq!(service.known_remote_contact_count(), 1);
    let remote_peer = NetworkNodeId::new(remote_endpoint.clone()).expect("remote peer id");
    assert_eq!(service.reconnect_attempts_for_peer(&remote_peer), Some(0));
    assert!(service.is_global_backfill_provider(&remote_peer));
    assert_eq!(
        service
            .run_reconnect_supervision()
            .expect("startup contact reconnect supervision"),
        1
    );
    assert_eq!(service.reconnect_attempts_for_peer(&remote_peer), Some(1));
    let rows =
        crate::control::load_peer_metadata_records_state(&local_dir).expect("peer metadata rows");
    assert!(rows.iter().any(|row| {
        row.node_id == remote_endpoint
            && row.network_id.as_deref() == Some("mainnet:wattetheria")
            && row.handshake_status == "startup_contact"
    }));

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    std::fs::remove_dir_all(local_dir).expect("cleanup local");
    std::fs::remove_dir_all(remote_dir).expect("cleanup remote");
}

#[test]
fn network_config_bootstrap_peers_are_global_backfill_providers() {
    let local_dir = temp_startup_dir("iroh-config-bootstrap-local");
    let remote_dir = temp_startup_dir("iroh-config-bootstrap-remote");
    let local_seed = [191u8; 32];
    let remote_seed = [192u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode(remote_seed))
        .expect("write remote seed");
    ensure_test_relay_urls(&local_dir);
    ensure_test_relay_urls(&remote_dir);
    let remote_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string();
    let remote_peer = NetworkNodeId::new(remote_endpoint.clone()).expect("remote peer id");
    let service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig {
                listen_addrs: vec!["127.0.0.1:0".to_owned()],
                enable_local_discovery: false,
                bootstrap_peers: vec![format!("{remote_endpoint}@127.0.0.1:4002")],
                ..NetworkP2pConfig::default()
            },
            local_dir.clone(),
            local_seed,
        )
        .expect("iroh node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");

    assert!(service.is_global_backfill_provider(&remote_peer));

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    std::fs::remove_dir_all(local_dir).expect("cleanup local");
    std::fs::remove_dir_all(remote_dir).expect("cleanup remote");
}

#[test]
fn reconnect_supervision_requires_registered_iroh_contact() {
    let local_dir = temp_startup_dir("reconnect-local");
    let remote_dir = temp_startup_dir("reconnect-remote");
    let local_seed = [93u8; 32];
    let remote_seed = [94u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode(remote_seed))
        .expect("write remote seed");
    ensure_test_relay_urls(&local_dir);
    std::fs::write(
        remote_dir.join("startup_config.json"),
        serde_json::to_vec(&json!({"relay_urls":["https://relay.example.invalid/"]}))
            .expect("startup config json"),
    )
    .expect("write remote startup config");
    let remote_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string();
    let peer = NetworkNodeId::new(remote_endpoint).expect("remote peer id");
    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("iroh node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");

    service.remember_peer_address(
        peer.clone(),
        NetworkAddress::new("127.0.0.1:4002".to_owned()).expect("address"),
    );
    let attempts = service
        .run_reconnect_supervision()
        .expect("run reconnect supervision");

    assert_eq!(attempts, 0);
    assert_eq!(service.known_remote_contact_count(), 0);
    assert_eq!(service.reconnect_attempts_for_peer(&peer), Some(0));

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    std::fs::remove_dir_all(local_dir).expect("cleanup local");
    std::fs::remove_dir_all(remote_dir).expect("cleanup remote");
}

#[test]
fn reconnect_supervision_uses_iroh_contact_with_direct_and_relay_candidates() {
    let local_dir = temp_startup_dir("reconnect-full-contact-local");
    let remote_dir = temp_startup_dir("reconnect-full-contact-remote");
    let local_seed = [103u8; 32];
    let remote_seed = [104u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode(remote_seed))
        .expect("write remote seed");
    ensure_test_relay_urls(&local_dir);
    ensure_test_relay_urls(&remote_dir);
    let remote_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string();
    let mut remote_contact = export_local_contact_material_for_network_peer_id(
        &remote_dir,
        &remote_endpoint,
        observed_at_ms(),
    )
    .expect("remote contact");
    remote_contact.metadata.listen_addrs = vec!["127.0.0.1:4002".to_owned()];
    remote_contact.extra["direct_addrs"] = json!(["127.0.0.1:4002"]);
    remote_contact.extra["relay_urls"] = json!(["https://relay.wattetheria.com"]);
    let peer = NetworkNodeId::new(remote_endpoint).expect("remote peer id");
    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("iroh node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(local_dir.clone(), local_dir.join("ui.state"));
    service
        .upsert_remote_contact_material(peer.to_string(), remote_contact)
        .expect("upsert full remote contact");

    let attempts = service
        .run_reconnect_supervision()
        .expect("run reconnect supervision");

    assert_eq!(attempts, 1);
    assert_eq!(
        service.pending_contact_material_request_count_for_peer(&peer),
        1,
        "one Iroh control probe must receive all direct and relay candidates"
    );
    let diagnostics = std::fs::read_to_string(local_dir.join("diagnostics/wattswarm_node.jsonl"))
        .expect("reconnect diagnostics");
    assert!(diagnostics.contains("\"phase\":\"reconnect.bootstrap\""));
    assert!(diagnostics.contains("\"route\":\"iroh_contact\""));
    assert!(!diagnostics.contains("\"route\":\"direct_addr\""));

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    std::fs::remove_dir_all(local_dir).expect("cleanup local");
    std::fs::remove_dir_all(remote_dir).expect("cleanup remote");
}

#[test]
fn remote_contact_uses_extra_direct_address_when_metadata_listen_addrs_are_empty() {
    let local_dir = temp_startup_dir("reconnect-extra-direct-local");
    let remote_dir = temp_startup_dir("reconnect-extra-direct-remote");
    let local_seed = [124u8; 32];
    let remote_seed = [125u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode(remote_seed))
        .expect("write remote seed");
    ensure_test_relay_urls(&local_dir);
    ensure_test_relay_urls(&remote_dir);
    let remote_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string();
    let peer = NetworkNodeId::new(remote_endpoint.clone()).expect("remote peer id");
    let mut contact = export_local_contact_material_for_network_peer_id(
        &remote_dir,
        &remote_endpoint,
        observed_at_ms(),
    )
    .expect("remote contact");
    contact.metadata.listen_addrs.clear();
    contact.extra["direct_addrs"] = json!(["18.206.214.6:4002"]);
    contact.extra["relay_urls"] = json!(["https://relay.wattetheria.com"]);
    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("iroh node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");

    service
        .upsert_remote_contact_material(peer.to_string(), contact)
        .expect("upsert contact");

    assert_eq!(
        service
            .known_peer_addrs
            .get(&peer)
            .map(NetworkAddress::as_str),
        Some("18.206.214.6:4002")
    );

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    std::fs::remove_dir_all(local_dir).expect("cleanup local");
    std::fs::remove_dir_all(remote_dir).expect("cleanup remote");
}

#[test]
fn reconnect_supervision_fairly_rotates_serialized_contact_probes() {
    let local_dir = temp_startup_dir("reconnect-fair-local");
    let remote_dir = temp_startup_dir("reconnect-fair-remote");
    let local_seed = [105u8; 32];
    let remote_seed = [106u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode(remote_seed))
        .expect("write remote seed");
    ensure_test_relay_urls(&local_dir);
    ensure_test_relay_urls(&remote_dir);
    let remote_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string();
    let mut base_contact = export_local_contact_material_for_network_peer_id(
        &remote_dir,
        &remote_endpoint,
        observed_at_ms(),
    )
    .expect("remote contact");
    base_contact.metadata.listen_addrs.clear();
    base_contact.extra["direct_addrs"] = json!([]);
    base_contact.extra["relay_urls"] = json!(["https://relay.wattetheria.com"]);
    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("iroh node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(local_dir.clone(), local_dir.join("ui.state"));

    let mut peers = (0..3).map(|_| random_network_node_id()).collect::<Vec<_>>();
    peers.sort_by_key(ToString::to_string);
    for peer in &peers {
        let mut contact = base_contact.clone();
        contact.peer_id = peer.to_string();
        contact.metadata.endpoint_id = Some(peer.to_string());
        contact.extra["endpoint_id"] = json!(peer.to_string());
        assert!(
            service
                .upsert_remote_contact_material(peer.to_string(), contact)
                .expect("upsert relay-only contact")
        );
    }

    let mut selected = Vec::new();
    for _ in 0..peers.len() {
        if let Some(previous) = selected.last() {
            service.force_pending_contact_material_request_stale_for_peer(previous);
        }
        for peer in &peers {
            service.force_reconnect_due_for_peer(peer);
        }
        assert_eq!(
            service
                .run_reconnect_supervision()
                .expect("run fair reconnect supervision"),
            1
        );
        let current = peers
            .iter()
            .find(|peer| service.pending_contact_material_request_count_for_peer(peer) == 1)
            .expect("one pending contact probe")
            .clone();
        assert!(
            !selected.contains(&current),
            "a peer must not receive a second probe before every due peer receives one"
        );
        selected.push(current);
    }
    assert_eq!(selected.len(), peers.len());

    let previous = selected.last().expect("last selected peer").clone();
    service.force_pending_contact_material_request_stale_for_peer(&previous);
    for peer in &peers {
        service.force_reconnect_due_for_peer(peer);
    }
    assert_eq!(
        service
            .run_reconnect_supervision()
            .expect("same activity continues the bounded retry cycle"),
        1
    );
    assert_eq!(
        service.pending_contact_material_request_count_for_peer(&selected[0]),
        1,
        "the oldest attempted peer starts the next fair retry round"
    );

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    std::fs::remove_dir_all(local_dir).expect("cleanup local");
    std::fs::remove_dir_all(remote_dir).expect("cleanup remote");
}

#[test]
fn reconnect_supervision_skips_expired_contact_candidates() {
    let local_dir = temp_startup_dir("reconnect-active-retention-local");
    let remote_dir = temp_startup_dir("reconnect-active-retention-remote");
    let local_seed = [126u8; 32];
    let remote_seed = [127u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode(remote_seed))
        .expect("write remote seed");
    ensure_test_relay_urls(&local_dir);
    ensure_test_relay_urls(&remote_dir);
    let remote_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string();
    let mut base_contact = export_local_contact_material_for_network_peer_id(
        &remote_dir,
        &remote_endpoint,
        observed_at_ms(),
    )
    .expect("remote contact");
    base_contact.metadata.listen_addrs.clear();
    base_contact.extra["direct_addrs"] = json!([]);
    base_contact.extra["relay_urls"] = json!(["https://relay.wattetheria.com"]);
    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("iroh node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(local_dir.clone(), local_dir.join("ui.state"));

    let expired_activity = Instant::now() - RECONNECT_CANDIDATE_RETENTION - Duration::from_secs(1);
    let mut expired_peers = Vec::new();
    for _ in 0..20 {
        let peer = random_network_node_id();
        let mut contact = base_contact.clone();
        contact.peer_id = peer.to_string();
        contact.metadata.endpoint_id = Some(peer.to_string());
        contact.extra["endpoint_id"] = json!(peer.to_string());
        service
            .upsert_remote_contact_material(peer.to_string(), contact)
            .expect("upsert expired contact");
        service
            .reconnect_candidate_activity
            .insert(peer.clone(), expired_activity);
        expired_peers.push(peer);
    }
    let fresh_peer = random_network_node_id();
    let mut fresh_contact = base_contact;
    fresh_contact.peer_id = fresh_peer.to_string();
    fresh_contact.metadata.endpoint_id = Some(fresh_peer.to_string());
    fresh_contact.extra["endpoint_id"] = json!(fresh_peer.to_string());
    service
        .upsert_remote_contact_material(fresh_peer.to_string(), fresh_contact)
        .expect("upsert fresh contact");

    assert_eq!(
        service
            .run_reconnect_supervision()
            .expect("run active reconnect supervision"),
        1
    );
    assert_eq!(
        service.pending_contact_material_request_count_for_peer(&fresh_peer),
        1
    );
    assert!(expired_peers.iter().all(|peer| {
        service.pending_contact_material_request_count_for_peer(peer) == 0
            && service.reconnect_attempts_for_peer(peer) == Some(0)
    }));

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    std::fs::remove_dir_all(local_dir).expect("cleanup local");
    std::fs::remove_dir_all(remote_dir).expect("cleanup remote");
}

#[test]
fn reconnect_supervision_abandons_stale_peer_until_rediscovered() {
    let local_dir = temp_startup_dir("reconnect-abandon-local");
    let remote_dir = temp_startup_dir("reconnect-abandon-remote");
    let local_seed = [107u8; 32];
    let remote_seed = [108u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode(remote_seed))
        .expect("write remote seed");
    ensure_test_relay_urls(&local_dir);
    ensure_test_relay_urls(&remote_dir);
    let remote_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string();
    let peer = NetworkNodeId::new(remote_endpoint.clone()).expect("remote peer id");
    let remote_contact = export_local_contact_material_for_network_peer_id(
        &remote_dir,
        &remote_endpoint,
        observed_at_ms(),
    )
    .expect("remote contact");
    let address = NetworkAddress::new("127.0.0.1:4002".to_owned()).expect("address");
    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("iroh node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");

    service
        .upsert_remote_contact_material(peer.to_string(), remote_contact)
        .expect("upsert remote contact");
    service.remember_peer_address(peer.clone(), address.clone());
    for _ in 0..PEER_RECONNECT_MAX_ATTEMPTS {
        service.force_pending_contact_material_request_stale_for_peer(&peer);
        service.force_reconnect_due_for_peer(&peer);
        let attempts = service
            .run_reconnect_supervision()
            .expect("run reconnect supervision");
        assert_eq!(attempts, 1);
    }

    assert!(service.reconnect_abandoned_for_peer(&peer));
    assert_eq!(service.reconnect_attempts_for_peer(&peer), None);
    assert_eq!(
        service
            .run_reconnect_supervision()
            .expect("abandoned peer is not retried"),
        0
    );

    service.remember_peer_address(peer.clone(), address);
    service.record_peer_liveness(peer.clone());
    assert!(!service.reconnect_abandoned_for_peer(&peer));
    assert_eq!(
        service
            .run_reconnect_supervision()
            .expect("rediscovered peer is retried"),
        1
    );

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    std::fs::remove_dir_all(local_dir).expect("cleanup local");
    std::fs::remove_dir_all(remote_dir).expect("cleanup remote");
}

#[test]
fn reconnect_supervision_never_abandons_bootstrap_peers() {
    let local_dir = temp_startup_dir("reconnect-bootstrap-local");
    let local_seed = [113u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    ensure_test_relay_urls(&local_dir);
    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("iroh node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");

    let remotes = [114u8, 115u8].map(|seed| {
        let remote_dir = temp_startup_dir(&format!("reconnect-bootstrap-remote-{seed}"));
        std::fs::write(remote_dir.join("node_seed.hex"), hex::encode([seed; 32]))
            .expect("write remote seed");
        ensure_test_relay_urls(&remote_dir);
        let remote_endpoint =
            wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
                .expect("remote endpoint")
                .to_string();
        let peer = NetworkNodeId::new(remote_endpoint.clone()).expect("remote peer id");
        let remote_contact = export_local_contact_material_for_network_peer_id(
            &remote_dir,
            &remote_endpoint,
            observed_at_ms(),
        )
        .expect("remote contact");
        service
            .upsert_remote_contact_material(peer.to_string(), remote_contact)
            .expect("upsert remote contact");
        service.remember_global_backfill_provider(peer.clone());
        (peer, remote_dir)
    });

    for _ in 0..(PEER_RECONNECT_MAX_ATTEMPTS + 2) * 2 {
        for (peer, _) in &remotes {
            service.force_pending_contact_material_request_stale_for_peer(peer);
            service.force_reconnect_due_for_peer(peer);
        }
        service
            .run_reconnect_supervision()
            .expect("run reconnect supervision");
    }

    for (peer, _) in &remotes {
        assert!(!service.reconnect_abandoned_for_peer(peer));
        assert!(
            service
                .reconnect_attempts_for_peer(peer)
                .is_some_and(|attempts| attempts > PEER_RECONNECT_MAX_ATTEMPTS),
            "bootstrap peer keeps being retried past the attempt limit"
        );
    }

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    std::fs::remove_dir_all(local_dir).expect("cleanup local");
    for (_, remote_dir) in remotes {
        wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
        std::fs::remove_dir_all(remote_dir).expect("cleanup remote");
    }
}

#[test]
fn repeated_contact_generation_does_not_reactivate_abandoned_peer() {
    let local_dir = temp_startup_dir("reconnect-generation-local");
    let remote_dir = temp_startup_dir("reconnect-generation-remote");
    let local_seed = [111u8; 32];
    let remote_seed = [112u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode(remote_seed))
        .expect("write remote seed");
    ensure_test_relay_urls(&local_dir);
    ensure_test_relay_urls(&remote_dir);
    let peer = NetworkNodeId::new(
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string(),
    )
    .expect("remote peer id");
    let mut contact = export_local_contact_material_for_network_peer_id(
        &remote_dir,
        peer.as_str(),
        observed_at_ms(),
    )
    .expect("remote contact");
    contact.metadata.listen_addrs.clear();
    contact.extra["direct_addrs"] = json!([]);
    contact.extra["relay_urls"] = json!(["https://relay.wattetheria.com"]);
    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("iroh node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");

    assert!(
        service
            .upsert_remote_contact_material(peer.to_string(), contact.clone())
            .expect("insert contact")
    );
    service.abandon_peer_reconnect(
        peer.clone(),
        PEER_RECONNECT_MAX_ATTEMPTS,
        "iroh_contact",
        None,
    );
    assert!(service.reconnect_abandoned_for_peer(&peer));

    let repeated = service
        .upsert_remote_contact_material(peer.to_string(), contact.clone())
        .expect("repeat contact generation");
    assert!(!repeated);
    service.reactivate_discovered_peer_reconnect(peer.clone(), repeated);
    assert!(service.reconnect_abandoned_for_peer(&peer));

    contact.metadata.generated_at = contact.metadata.generated_at.saturating_add(1);
    let updated = service
        .upsert_remote_contact_material(peer.to_string(), contact)
        .expect("update contact generation");
    assert!(updated);
    service.reactivate_discovered_peer_reconnect(peer.clone(), updated);
    assert!(!service.reconnect_abandoned_for_peer(&peer));
    assert_eq!(service.reconnect_attempts_for_peer(&peer), Some(0));

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    std::fs::remove_dir_all(local_dir).expect("cleanup local");
    std::fs::remove_dir_all(remote_dir).expect("cleanup remote");
}

#[test]
fn fresh_discovery_allows_one_abandoned_recovery_probe_until_success() {
    let local_dir = temp_startup_dir("reconnect-abandoned-recovery-local");
    let remote_dir = temp_startup_dir("reconnect-abandoned-recovery-remote");
    let local_seed = [128u8; 32];
    let remote_seed = [129u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode(remote_seed))
        .expect("write remote seed");
    ensure_test_relay_urls(&local_dir);
    ensure_test_relay_urls(&remote_dir);
    let remote_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string();
    let peer = NetworkNodeId::new(remote_endpoint.clone()).expect("remote peer id");
    let mut contact = export_local_contact_material_for_network_peer_id(
        &remote_dir,
        &remote_endpoint,
        observed_at_ms(),
    )
    .expect("remote contact");
    contact.metadata.listen_addrs.clear();
    contact.extra["direct_addrs"] = json!([]);
    contact.extra["relay_urls"] = json!(["https://relay.wattetheria.com"]);
    let raw_contact =
        build_contact_material(&remote_dir, &remote_endpoint).expect("raw remote contact");
    let mut node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("iroh node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(local_dir.clone(), local_dir.join("ui.state"));
    assert!(
        service
            .upsert_remote_contact_material(peer.to_string(), contact.clone())
            .expect("insert contact")
    );
    service.abandon_peer_reconnect(
        peer.clone(),
        PEER_RECONNECT_MAX_ATTEMPTS,
        "iroh_contact",
        None,
    );

    assert!(service.reconnect_abandoned_for_peer(&peer));
    assert!(
        !service
            .upsert_remote_contact_material(peer.to_string(), contact.clone())
            .expect("repeat contact generation")
    );
    assert_eq!(
        service
            .run_reconnect_supervision()
            .expect("equal contact alone does not recover"),
        0
    );

    contact.metadata.generated_at = contact.metadata.generated_at.saturating_add(1);
    assert!(
        service
            .upsert_remote_contact_material(peer.to_string(), contact)
            .expect("updated contact generation")
    );
    service.reactivate_discovered_peer_reconnect(peer.clone(), true);
    assert_eq!(
        service
            .run_reconnect_supervision()
            .expect("fresh discovery recovery probe"),
        1
    );
    assert!(!service.reconnect_abandoned_for_peer(&peer));
    let request_id = *service
        .pending_contact_material_requests
        .keys()
        .next()
        .expect("pending recovery probe");
    let tick = service
        .process_runtime_event(
            &mut node,
            NetworkRuntimeEvent::ContactMaterialResponse {
                peer: peer.clone(),
                request_id,
                response: RawContactMaterialResponse {
                    source_node_id: peer.to_string(),
                    target_node_id: service.local_peer_id().to_string(),
                    applied: true,
                    contact_material: Some(raw_contact),
                    detail: None,
                    updated_at: observed_at_ms(),
                },
            },
        )
        .expect("successful recovery response");
    assert!(matches!(
        tick,
        NetworkBridgeTick::Connected { peer: connected } if connected == peer
    ));
    assert!(!service.reconnect_abandoned_for_peer(&peer));

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    std::fs::remove_dir_all(local_dir).expect("cleanup local");
    std::fs::remove_dir_all(remote_dir).expect("cleanup remote");
}

#[test]
fn reconnect_supervision_probes_contact_material_for_disconnected_peer() {
    let local_dir = temp_startup_dir("reconnect-relay-only-local");
    let remote_dir = temp_startup_dir("reconnect-relay-only-remote");
    let local_seed = [109u8; 32];
    let remote_seed = [110u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode(remote_seed))
        .expect("write remote seed");
    ensure_test_relay_urls(&local_dir);
    std::fs::write(
        remote_dir.join("startup_config.json"),
        serde_json::to_vec(&json!({"relay_urls":["https://relay.example.invalid/"]}))
            .expect("startup config json"),
    )
    .expect("write remote startup config");
    let remote_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string();
    let mut remote_contact = export_local_contact_material_for_network_peer_id(
        &remote_dir,
        &remote_endpoint,
        observed_at_ms(),
    )
    .expect("remote contact");
    remote_contact.metadata.listen_addrs.clear();
    remote_contact.extra["direct_addrs"] = json!([]);
    remote_contact.extra["relay_urls"] = json!(["https://relay.wattetheria.com"]);
    let peer = NetworkNodeId::new(remote_endpoint).expect("remote peer id");
    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("iroh node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service.set_state_dir(local_dir.clone(), local_dir.join("ui.state"));
    service
        .upsert_remote_contact_material(peer.to_string(), remote_contact.clone())
        .expect("upsert relay-only remote contact");

    assert_eq!(service.known_remote_contact_count(), 1);
    assert_eq!(service.reconnect_attempts_for_peer(&peer), Some(0));
    let attempts = service
        .run_reconnect_supervision()
        .expect("run reconnect supervision");

    assert_eq!(attempts, 1);
    assert_eq!(service.reconnect_attempts_for_peer(&peer), Some(1));
    assert_eq!(
        service.pending_contact_material_request_count_for_peer(&peer),
        1
    );
    service.force_reconnect_due_for_peer(&peer);
    let attempts = service
        .run_reconnect_supervision()
        .expect("pending contact material request blocks duplicate reconnect probe");
    assert_eq!(attempts, 0);
    assert_eq!(
        service.pending_contact_material_request_count_for_peer(&peer),
        1
    );
    service.force_pending_contact_material_request_stale_for_peer(&peer);
    service.force_reconnect_due_for_peer(&peer);
    let attempts = service
        .run_reconnect_supervision()
        .expect("stale pending request advances the bounded retry cycle");
    assert_eq!(attempts, 1);
    assert_eq!(service.reconnect_attempts_for_peer(&peer), Some(2));
    assert_eq!(
        service.pending_contact_material_request_count_for_peer(&peer),
        1,
        "the retry creates a replacement contact probe"
    );

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    std::fs::remove_dir_all(local_dir).expect("cleanup local");
    std::fs::remove_dir_all(remote_dir).expect("cleanup remote");
}

#[test]
fn urgent_backfill_request_bypasses_retry_delay_for_local_scope() {
    let node = Node::open_in_memory_with_roles(&[Role::Proposer]).expect("node");
    let local_dir = temp_startup_dir("urgent-backfill-local");
    let remote_dir = temp_startup_dir("urgent-backfill-remote");
    let local_seed = [95u8; 32];
    let remote_seed = [96u8; 32];
    std::fs::write(local_dir.join("node_seed.hex"), hex::encode(local_seed))
        .expect("write local seed");
    std::fs::write(remote_dir.join("node_seed.hex"), hex::encode(remote_seed))
        .expect("write remote seed");
    ensure_test_relay_urls(&local_dir);
    let remote_endpoint =
        wattswarm_network_transport_iroh::local_endpoint_id_from_state_dir(&remote_dir)
            .expect("remote endpoint")
            .to_string();
    let peer = NetworkNodeId::new(remote_endpoint).expect("remote peer id");
    let mut service = NetworkBridgeService::new(
        NetworkP2pNode::from_iroh_state_dir(
            NetworkP2pConfig::default(),
            local_dir.clone(),
            local_seed,
        )
        .expect("iroh node"),
        &[SwarmScope::Global],
        &NetworkProtocolParams::default(),
    )
    .expect("service");
    service
        .runtime
        .dial(NetworkAddress::new(format!("{peer}@127.0.0.1:4003")).expect("dial target"))
        .expect("dial peer");
    service.connected_peers.insert(peer.clone());
    let scope = SwarmScope::Group("crew-urgent".to_owned());
    service.subscribe_scope(&scope).expect("subscribe scope");
    let mut state = PeerSyncState::new(Instant::now());
    state.next_retry_at = Instant::now() + Duration::from_secs(60);
    state.known_scopes.insert(scope.clone());
    service.peer_sync_state.insert(peer.clone(), state);

    assert!(
        !service
            .request_backfill_scopes_for_peer(&peer, &node, std::slice::from_ref(&scope))
            .expect("retry-gated backfill")
    );
    assert!(
        service
            .request_backfill_scopes_for_peer_now(&peer, &node, &[scope])
            .expect("urgent backfill")
    );
    assert_eq!(
        service
            .peer_sync_state
            .get(&peer)
            .expect("peer sync state")
            .inflight_backfills(),
        1
    );

    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&local_dir);
    wattswarm_network_transport_iroh::shutdown_local_iroh_data_plane(&remote_dir);
    std::fs::remove_dir_all(local_dir).expect("cleanup local");
    std::fs::remove_dir_all(remote_dir).expect("cleanup remote");
}
