use super::bootstrap_contact::transport_contact_direct_network_addrs;
use super::*;
use crate::network_p2p::BackfillFeed;

// Persisted full subscriptions must not trigger a history download while
// the application is replacing them with addressed subscriptions on startup.
fn recipient_only(kinds: &[String]) -> bool {
    kinds
        .iter()
        .any(|kind| matches!(kind.as_str(), "addressed_messages" | "full_messages"))
}

impl NetworkBridgeService {
    pub fn observability_snapshot(
        &self,
        node: &Node,
    ) -> Result<NetworkBridgeObservabilitySnapshot> {
        let runtime = self.runtime.observability_snapshot();
        let topology = node
            .store
            .load_network_topology_for_org(node.store.org_id())?;
        let parent_uplink = parent_uplink_store(node)?;
        let parent_imported_task_outcome_rows = parent_uplink
            .as_ref()
            .map(|store| store.count_imported_task_outcomes())
            .transpose()?;
        let parent_checkpoint_rows = parent_uplink
            .as_ref()
            .map(|store| store.count_checkpoint_announcements())
            .transpose()?;

        let traffic_scores = runtime
            .peer_health
            .iter()
            .map(|entry| (entry.peer.clone(), entry))
            .collect::<HashMap<_, _>>();
        let mut peer_ids = self
            .peer_sync_state
            .keys()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        for entry in &runtime.peer_health {
            if !peer_ids.iter().any(|peer| peer == &entry.peer) {
                peer_ids.push(entry.peer.clone());
            }
        }
        peer_ids.sort();
        peer_ids.dedup();

        let now = Instant::now();
        let now_ms = observed_at_ms();
        let connected_peer_count = self
            .connected_peers
            .iter()
            .filter(|peer| self.peer_recently_seen_at(peer, now))
            .count();
        let mut peer_health = Vec::with_capacity(peer_ids.len());
        for peer in peer_ids {
            let traffic = traffic_scores.get(&peer);
            let sync = self
                .peer_sync_state
                .iter()
                .find(|(peer_id, _)| peer_id.to_string() == peer)
                .map(|(_, state)| state);
            let mut known_scopes = sync
                .map(|state| {
                    let mut scopes = state
                        .known_scopes
                        .iter()
                        .map(scope_hint_label)
                        .collect::<Vec<_>>();
                    scopes.sort();
                    scopes
                })
                .unwrap_or_default();
            known_scopes.sort();
            let peer_id = peer.parse::<NetworkNodeId>().ok();
            let mesh_connected = peer_id
                .as_ref()
                .is_some_and(|peer_id| self.connected_peers.contains(peer_id));
            let recently_seen = peer_id
                .as_ref()
                .is_some_and(|peer_id| self.peer_recently_seen_at(peer_id, now));
            let last_seen_age_ms = sync.and_then(|state| state.last_seen_age_ms_at(now_ms));
            peer_health.push(NetworkBridgePeerHealth {
                network_peer_id: peer.clone(),
                connected: mesh_connected && recently_seen,
                recently_seen,
                stale: mesh_connected && !recently_seen,
                last_seen_age_ms,
                score: traffic.map_or(0, |entry| entry.score),
                blacklisted: traffic.is_some_and(|entry| entry.blacklisted),
                reputation_tier: traffic
                    .map(|entry| entry.reputation_tier.clone())
                    .unwrap_or_else(|| "healthy".to_owned()),
                quarantined: traffic.is_some_and(|entry| entry.quarantined),
                quarantine_remaining_ms: traffic.map_or(0, |entry| entry.quarantine_remaining_ms),
                ban_remaining_ms: traffic.map_or(0, |entry| entry.ban_remaining_ms),
                throttle_factor_percent: traffic.map_or(100, |entry| entry.throttle_factor_percent),
                known_scopes,
                inflight_backfills: sync.map_or(0, PeerSyncState::inflight_backfills),
                next_retry_in_ms: sync.map_or(0, |state| {
                    state
                        .next_retry_at
                        .saturating_duration_since(now)
                        .as_millis() as u64
                }),
            });
        }

        let mut scope_traffic = self
            .scope_traffic
            .iter()
            .map(|(scope, stats)| NetworkBridgeScopeTraffic {
                scope: scope_hint_label(scope),
                stats: stats.clone(),
            })
            .collect::<Vec<_>>();
        scope_traffic.sort_by(|left, right| left.scope.cmp(&right.scope));

        Ok(NetworkBridgeObservabilitySnapshot {
            local_network_peer_id: self.local_peer_id().to_string(),
            local_endpoint_addrs: self
                .listen_addrs()
                .iter()
                .map(ToString::to_string)
                .collect(),
            p2p_foundation: runtime.p2p_foundation,
            local_iroh_endpoint_id: runtime.local_iroh_endpoint_id,
            subscribed_iroh_gossip_topics: runtime.subscribed_iroh_gossip_topics,
            known_iroh_contacts: runtime.known_iroh_contacts,
            legacy_transport_active: runtime.legacy_transport_active,
            subscribed_scopes: self
                .subscribed_scopes
                .iter()
                .map(scope_hint_label)
                .collect(),
            connected_peer_count,
            nat_status: runtime.nat_status,
            nat_public_address: runtime.nat_public_address,
            nat_confidence: runtime.nat_confidence,
            relay_reservations: runtime.relay_reservations,
            peer_health,
            scope_traffic,
            dropped_malformed_gossip: runtime.dropped_malformed_gossip,
            invalid_control_payloads: runtime.invalid_control_payloads,
            dial_failures: runtime.dial_failures,
            response_validation_failures: runtime.response_validation_failures,
            retry_suppressed_dials: runtime.retry_suppressed_dials,
            summary_health: NetworkBridgeSummaryHealth {
                imported_decision_memory_rows: node.store.count_imported_decision_memory()?,
                imported_reputation_rows: node.store.count_imported_reputation_snapshots()?,
                imported_task_outcome_rows: node.store.count_imported_task_outcomes()?,
                checkpoint_rows: node.store.count_checkpoint_announcements()?,
            },
            subnet_sync_health: NetworkBridgeSubnetSyncHealth {
                network_id: topology.network.network_id,
                network_kind: topology.network.network_kind.as_str().to_owned(),
                parent_network_id: topology.network.parent_network_id,
                parent_uplink_available: parent_uplink.is_some(),
                parent_imported_task_outcome_rows,
                parent_checkpoint_rows,
            },
            execution_set_health: NetworkBridgeExecutionSetHealth {
                execution_set_count: node.store.count_distinct_execution_sets()?,
                execution_set_member_count: node.store.count_execution_set_members()?,
            },
        })
    }

    pub fn request_global_backfill(
        &mut self,
        peer: &NetworkNodeId,
        from_event_seq: u64,
        limit: usize,
    ) -> Result<BackfillRequestId> {
        self.runtime
            .send_backfill_request(
                peer,
                BackfillRequest {
                    scope: SwarmScope::Global,
                    from_event_seq,
                    limit,
                    head_only: false,
                    feed_key: None,
                    exclude_topic_events: true,
                    known_event_ids: Vec::new(),
                },
                BACKFILL_TIMEOUT_FALLBACK,
            )?
            .ok_or_else(|| anyhow!("local backfill capacity exhausted"))
    }

    pub fn tick(&mut self, node: &mut Node) -> Result<NetworkBridgeTick> {
        loop {
            if let Some(tick) = self.try_tick(node)? {
                return Ok(tick);
            }
            self.tokio_runtime.block_on(async {
                tokio::time::sleep(Duration::from_millis(25)).await;
            });
        }
    }

    pub(crate) fn request_backfill_for_peer_now(
        &mut self,
        peer: &NetworkNodeId,
        node: &Node,
    ) -> Result<bool> {
        let mut scopes = self.scopes_to_request_for_peer(peer);
        // A contact refresh isn't a new recovery. Let the scheduler choose
        // among multiple providers instead of racing every connection.
        scopes.retain(|scope| {
            *scope != SwarmScope::Global
                || (self.global_backfill_providers.len() == 1
                    && self.connected_peers.len() == 1
                    && !self
                        .public_backfills
                        .contains_key(&BackfillLaneKey::new(scope, None))
                    && self
                        .peer_sync_state
                        .get(peer)
                        .is_none_or(|s| s.last_backfill_request_at.is_none()))
        });
        if scopes.contains(&SwarmScope::Global) {
            self.refresh_public_backfills(node)?;
        }
        self.request_backfill_scopes_for_peer_now(peer, node, &scopes)
    }

    #[cfg(test)]
    pub(crate) fn request_backfill_scopes_for_peer(
        &mut self,
        peer: &NetworkNodeId,
        node: &Node,
        scopes: &[SwarmScope],
    ) -> Result<bool> {
        self.request_backfill_scopes_for_peer_inner(peer, node, scopes, false, false)
    }

    pub(crate) fn request_backfill_scopes_for_peer_now(
        &mut self,
        peer: &NetworkNodeId,
        node: &Node,
        scopes: &[SwarmScope],
    ) -> Result<bool> {
        self.request_backfill_scopes_for_peer_inner(peer, node, scopes, true, false)
    }

    fn request_backfill_digests_for_peer(
        &mut self,
        peer: &NetworkNodeId,
        node: &Node,
        scopes: &[SwarmScope],
    ) -> Result<bool> {
        self.request_backfill_scopes_for_peer_inner(peer, node, scopes, false, true)
    }

    fn request_backfill_scopes_for_peer_inner(
        &mut self,
        peer: &NetworkNodeId,
        node: &Node,
        scopes: &[SwarmScope],
        ignore_retry_delay: bool,
        head_only: bool,
    ) -> Result<bool> {
        let now = Instant::now();
        let inflight = {
            let state = self
                .peer_sync_state
                .entry(peer.clone())
                .or_insert_with(|| PeerSyncState::new_unobserved(now));
            if state.inflight_backfills() >= MAX_INFLIGHT_BACKFILLS_PER_PEER
                || (!ignore_retry_delay && state.next_retry_at > now)
                || !state.backfill_peer_available_at(now)
            {
                return Ok(false);
            }
            state.inflight_backfills()
        };
        let scopes = scopes
            .iter()
            .filter(|scope| {
                **scope != SwarmScope::Global
                    || self.is_global_backfill_provider(peer)
                    || self.peer_has_scope_activity(peer, scope)
            })
            .cloned()
            .collect::<Vec<_>>();
        if scopes.is_empty() {
            return Ok(false);
        }
        let available_slots = MAX_INFLIGHT_BACKFILLS_PER_PEER.saturating_sub(inflight);
        if available_slots == 0 {
            return Ok(false);
        }
        let local_node_id = node.node_id();
        let network_id = current_network_context_id(node);
        let active_subscriptions = node
            .store
            .list_active_feed_subscriptions(&network_id, &local_node_id)?;
        let mut lanes = Vec::new();
        for scope in &scopes {
            let scope_hint = scope_hint_label(scope);
            let mut subscriptions = active_subscriptions
                .iter()
                .filter(|subscription| subscription.scope_hint == scope_hint)
                .peekable();
            let request_scope_history = *scope == SwarmScope::Global
                || (self.subscribed_scope_kinds.contains_key(scope)
                    && (subscriptions.peek().is_none()
                        || subscriptions
                            .clone()
                            .any(|sub| !recipient_only(&sub.gossip_kinds))));
            if request_scope_history {
                lanes.push(BackfillLaneKey::new(scope, None));
            }
            for subscription in subscriptions {
                if recipient_only(&subscription.gossip_kinds) {
                    continue;
                }
                let lane = BackfillLaneKey::new(scope, Some(&subscription.feed_key));
                if !lanes.contains(&lane) {
                    lanes.push(lane);
                }
            }
        }
        if lanes.is_empty() {
            return Ok(false);
        }
        let lane_count = lanes.len();
        let start = self
            .peer_sync_state
            .get(peer)
            .map_or(0, |state| state.next_backfill_lane_index % lane_count);
        lanes.rotate_left(start);
        let mut requests_sent = 0usize;
        let mut lanes_examined = 0usize;
        let selected_route = self
            .state_dir
            .as_ref()
            .map(|state_dir| recommended_backfill_route_for_peer(state_dir, peer))
            .transpose()?
            .unwrap_or(DataTransportRoute::IrohControl);
        if let Some(state_dir) = &self.state_dir {
            append_jsonl(
                state_dir,
                "transport_decisions.jsonl",
                &json!({
                    "kind": TransferKind::BackfillChunk.as_str(),
                    "peer_id": peer.to_string(),
                    "route": selected_route.as_str(),
                    "scopes": scopes.iter().map(scope_hint_label).collect::<Vec<_>>(),
                    "decided_at": observed_at_ms(),
                }),
            );
        }
        for lane in lanes {
            if requests_sent >= available_slots {
                break;
            }
            lanes_examined = lanes_examined.saturating_add(1);
            if !self.peer_backfill_available(peer, now)
                || !self.peer_backfill_lane_available(
                    peer,
                    &lane.scope,
                    lane.feed_key.as_deref(),
                    now,
                )
            {
                continue;
            }
            if !self.dispatch_backfill_lane(peer, node, &lane, head_only, now)? {
                break;
            }
            requests_sent += 1;
        }
        if let Some(state) = self.peer_sync_state.get_mut(peer) {
            state.next_backfill_lane_index = (start + lanes_examined.max(1)) % lane_count;
            if requests_sent > 0 {
                state.last_backfill_request_at = Some(now);
                state.next_retry_at = now + self.backfill_retry_after;
            }
        }
        if requests_sent > 0 {
            self.persist_peer_sync_state_for_peer(peer);
        }
        Ok(requests_sent > 0)
    }

    pub(super) fn backfill_feed(
        &self,
        node: &Node,
        scope: &SwarmScope,
        key: &str,
    ) -> Result<Option<BackfillFeed>> {
        let network = current_network_context_id(node);
        let local = node.node_id();
        let subscription =
            node.store
                .get_feed_subscription(&network, &local, key, &scope_hint_label(scope))?;
        let Some(subscription) = subscription.filter(|sub| recipient_only(&sub.gossip_kinds))
        else {
            return Ok(Some(BackfillFeed::All(key.to_owned())));
        };
        let Some(dir) = self.state_dir.as_deref().filter(|_| subscription.active) else {
            return Ok(None);
        };
        let checkpoint = load_network_permission_checkpoint(dir)?;
        Ok(checkpoint
            .filter(|checkpoint| checkpoint.node_id == local && checkpoint.network_id == network)
            .map(|checkpoint| BackfillFeed::Addressed {
                feed_key: key.to_owned(),
                target_agent_id: checkpoint.agent_did,
                since_ms: subscription.updated_at,
            }))
    }

    pub(super) fn dispatch_backfill_lane(
        &mut self,
        peer: &NetworkNodeId,
        node: &Node,
        lane: &BackfillLaneKey,
        head_only: bool,
        now: Instant,
    ) -> Result<bool> {
        if !self.peer_backfill_available(peer, now)
            || !self.peer_backfill_lane_available(peer, &lane.scope, lane.feed_key.as_deref(), now)
        {
            return Ok(false);
        }
        let state = self
            .peer_sync_state
            .entry(peer.clone())
            .or_insert_with(|| PeerSyncState::new_unobserved(now));
        let cursor = state.backfill_cursor(&lane.scope, lane.feed_key.as_deref());
        let review_before = *state.review_before.entry(lane.clone()).or_insert(cursor);
        let feed_key = if let Some(key) = &lane.feed_key {
            let Some(feed) = self.backfill_feed(node, &lane.scope, key)? else {
                return Ok(false);
            };
            Some(feed)
        } else {
            None
        };
        // A recipient-specific page advances past unrelated events even when
        // empty. A shared head or known-ID list would compare different histories.
        let addressed = matches!(feed_key, Some(BackfillFeed::Addressed { .. }));
        if lane.feed_key.is_some() && self.public_backfills.contains_key(lane) && !addressed {
            // A subscription changed while waiting for a fallback. Never
            // replace a recipient request with an unrestricted history page.
            return Ok(false);
        }
        let head_only = head_only && !addressed;
        let from_event_seq = if head_only { review_before } else { cursor };
        let known_event_ids = if head_only || addressed {
            Vec::new()
        } else {
            recent_backfill_lane_event_ids(
                node,
                &lane.scope,
                lane.feed_key.as_deref(),
                lane.feed_key.is_none(),
                BACKFILL_KNOWN_EVENT_IDS_LIMIT,
            )?
        };
        self.send_backfill_page(
            peer,
            BackfillRequest {
                scope: lane.scope.clone(),
                from_event_seq,
                limit: BACKFILL_BATCH_EVENTS,
                head_only,
                feed_key,
                exclude_topic_events: lane.feed_key.is_none(),
                known_event_ids,
            },
            now,
        )
    }

    fn send_backfill_page(
        &mut self,
        peer: &NetworkNodeId,
        request: BackfillRequest,
        now: Instant,
    ) -> Result<bool> {
        let timeout = self.peer_sync_state.get(peer).map_or(
            BACKFILL_TIMEOUT_FALLBACK,
            PeerSyncState::backfill_request_timeout,
        );
        let Some(request_id) =
            self.runtime
                .send_backfill_request(peer, request.clone(), timeout)?
        else {
            return Ok(false);
        };
        self.peer_sync_state
            .entry(peer.clone())
            .or_insert_with(|| PeerSyncState::new_unobserved(now))
            .record_sent_backfill(request_id, request, now, timeout);
        Ok(true)
    }

    pub(super) fn review_backfill_window(
        &mut self,
        peer: &NetworkNodeId,
        node: &Node,
        lane: &BackfillLaneKey,
        window: &crate::network_p2p::BackfillWindow,
    ) -> Result<(bool, bool)> {
        let Some(state) = self.peer_sync_state.get_mut(peer) else {
            return Ok((false, false));
        };
        let cursor = state.backfill_cursor(&lane.scope, lane.feed_key.as_deref());
        let before = state.review_before.entry(lane.clone()).or_insert(cursor);
        if window.after >= *before {
            return Ok((false, false));
        }
        let mut known = Vec::new();
        for id in &window.event_ids {
            if node.store.event_seq_for_event_id(id)?.is_some() {
                known.push(id.clone());
            }
        }
        let missing = window.event_ids.len() - known.len();
        if missing == 0 {
            *before = window.after;
            return Ok((false, false));
        }
        let now = Instant::now();
        if !self.peer_backfill_available(peer, now)
            || !self.peer_backfill_lane_available(peer, &lane.scope, lane.feed_key.as_deref(), now)
        {
            return Ok((true, false));
        }
        let feed_key = if let Some(key) = &lane.feed_key {
            // A subscription can change while its digest is in flight.
            let Some(feed @ BackfillFeed::All(_)) = self.backfill_feed(node, &lane.scope, key)?
            else {
                return Ok((false, false));
            };
            Some(feed)
        } else {
            None
        };
        let sent = self.send_backfill_page(
            peer,
            BackfillRequest {
                scope: lane.scope.clone(),
                from_event_seq: window.after,
                limit: missing,
                head_only: false,
                feed_key,
                exclude_topic_events: lane.feed_key.is_none(),
                known_event_ids: known,
            },
            now,
        )?;
        Ok((true, sent))
    }

    pub(crate) fn request_backfill_lane_for_peer_now(
        &mut self,
        peer: &NetworkNodeId,
        node: &Node,
        scope: &SwarmScope,
        feed_key: Option<&str>,
    ) -> Result<bool> {
        self.dispatch_backfill_lane(
            peer,
            node,
            &BackfillLaneKey::new(scope, feed_key),
            false,
            Instant::now(),
        )
    }

    fn refresh_public_backfills(&mut self, node: &Node) -> Result<()> {
        let mut lanes = HashSet::new();
        if self.subscribed_scopes.contains(&SwarmScope::Global) {
            lanes.insert(BackfillLaneKey::new(&SwarmScope::Global, None));
        }
        let mut addressed = HashSet::new();
        let mut other = HashSet::new();
        for sub in node
            .store
            .list_active_feed_subscriptions(&current_network_context_id(node), &node.node_id())?
        {
            let Some(scope) = scope::parse_scope_hint_string(&sub.scope_hint) else {
                continue;
            };
            if recipient_only(&sub.gossip_kinds) {
                lanes.insert(BackfillLaneKey::new(&scope, Some(&sub.feed_key)));
                addressed.insert(scope);
            } else {
                other.insert(scope);
            }
        }
        self.addressed_only_scopes = addressed.difference(&other).cloned().collect();
        self.public_backfills.retain(|lane, _| lanes.contains(lane));
        for lane in lanes {
            if !self.public_backfills.contains_key(&lane) {
                let mut recovery = PublicBackfill::default();
                if lane.scope == SwarmScope::Global {
                    // A previous provider may have advertised an event before
                    // going offline. Its IDs are useful even when its cursor isn't.
                    for id in self
                        .peer_sync_state
                        .values()
                        .filter_map(|state| state.remote_head_event_ids.get(&lane))
                        .flatten()
                        .take(BACKFILL_KNOWN_EVENT_IDS_LIMIT)
                    {
                        if node.store.event_seq_for_event_id(id)?.is_none() {
                            recovery.missing.insert(id.clone());
                        }
                    }
                }
                self.public_backfills.insert(lane, recovery);
            }
        }
        self.subscriptions_dirty = false;
        Ok(())
    }

    pub(super) fn provider_rank(
        local: &NetworkNodeId,
        lane: &BackfillLaneKey,
        peer: &NetworkNodeId,
    ) -> u64 {
        use std::hash::{DefaultHasher, Hash, Hasher};
        let mut hash = DefaultHasher::new();
        (local, lane, peer).hash(&mut hash);
        hash.finish()
    }

    fn fallback_peer(
        &self,
        lane: &BackfillLaneKey,
        now: Instant,
        tried: &HashSet<NetworkNodeId>,
    ) -> Option<NetworkNodeId> {
        let local = self.local_peer_id();
        self.global_backfill_providers
            .iter()
            .filter(|p| {
                self.connected_peers.contains(*p)
                    && !tried.contains(*p)
                    && self.peer_is_eligible_for_scope(p, &lane.scope, now, false)
                    && self.peer_sync_state[*p].backfill_lane_available_at(
                        &lane.scope,
                        lane.feed_key.as_deref(),
                        now,
                    )
            })
            .max_by_key(|p| Self::provider_rank(&local, lane, p))
            .cloned()
    }

    pub(super) fn request_public_backfill(
        &mut self,
        node: &Node,
        lane: &BackfillLaneKey,
        now: Instant,
    ) -> Result<bool> {
        let recovery = &self.public_backfills[lane];
        let key = lane.feed_key.as_deref();
        let ordinary_due = recovery.next_check.is_none_or(|due| due <= now);
        if (!ordinary_due && !recovery.fallback)
            || !self.subscribed_scopes.contains(&lane.scope)
            || self.connected_peers.iter().any(|p| {
                self.peer_sync_state
                    .get(p)
                    .is_some_and(|s| s.has_inflight_backfill_lane(&lane.scope, key))
            })
        {
            return Ok(false);
        }
        // Global is served by every connected peer. A group still requires
        // observed activity in that exact scope.
        let scoped = lane.scope != SwarmScope::Global;
        let ordinary = self.connected_peers.iter().filter(|p| {
            !self.is_global_backfill_provider(p)
                && (!scoped || self.peer_has_scope_activity(p, &lane.scope))
                && self.runtime.allows_outbound_backfill_to(p)
                && self.peer_recently_seen_at(p, now)
                && self.peer_backfill_lane_available(p, &lane.scope, key, now)
        });
        let has_source = ordinary.clone().next().is_some();
        let preferred = || self.best_peer_for_scope(ordinary.cloned(), &lane.scope, now, scoped);
        let backup = || self.fallback_peer(lane, now, &recovery.tried);
        let candidate = if let Some(peer) = &recovery.resume
            && self.connected_peers.contains(peer)
            && self.peer_backfill_available(peer, now)
            && self.peer_backfill_lane_available(peer, &lane.scope, key, now)
        {
            self.peer_is_eligible_for_scope(peer, &lane.scope, now, false)
                .then(|| peer.clone())
        } else if recovery.fallback {
            // A busy or absent fallback must not turn an unresolved gap
            // into a tight loop against the same ordinary peer.
            backup().or_else(|| if ordinary_due { preferred() } else { None })
        } else if has_source {
            // A busy peer, or the end of a successful round, isn't a gap.
            preferred()
        } else if recovery.checked {
            return Ok(false);
        } else {
            backup()
        };
        let Some(peer) = candidate else {
            return Ok(false);
        };
        // Keep a slot for the normal DM/group batch on the same connection.
        if self.peer_sync_state[&peer]
            .inflight_backfill_requests
            .values()
            .any(|pending| self.public_backfills.contains_key(&pending.lane_key()))
        {
            return Ok(false);
        }
        if !self.dispatch_backfill_lane(&peer, node, lane, true, now)? {
            return Ok(false);
        }
        self.persist_peer_sync_state_for_peer(&peer);
        let recovery = self.public_backfills.get_mut(lane).unwrap();
        // A successful reply clears this. A timeout, disconnect or refusal
        // releases the existing in-flight slot and can try the next provider.
        recovery.resume = None;
        recovery.fallback = true;
        Ok(true)
    }

    /// With only providers connected the global feed has no idle timer.
    /// A live sign that a provider's head moved allows one more check.
    pub(super) fn recheck_global_backfill(&mut self) {
        if self
            .connected_peers
            .iter()
            .all(|peer| self.is_global_backfill_provider(peer))
            && let Some(recovery) = self
                .public_backfills
                .get_mut(&BackfillLaneKey::new(&SwarmScope::Global, None))
            && recovery.checked
            && !recovery.fallback
        {
            recovery.checked = false;
            recovery.next_check = Some(Instant::now() + self.anti_entropy_interval);
        }
    }

    pub(super) fn observe_public_backfill(
        &mut self,
        node: &Node,
        peer: &NetworkNodeId,
        request_id: BackfillRequestId,
        response: &BackfillResponse,
    ) -> Result<()> {
        let Some(state) = self.peer_sync_state.get(peer) else {
            return Ok(());
        };
        let Some(pending) = state.inflight_backfill_requests.get(&request_id) else {
            return Ok(());
        };
        let lane = pending.lane_key();
        let provider = self.is_global_backfill_provider(peer);
        let Some(recovery) = self.public_backfills.get_mut(&lane) else {
            return Ok(());
        };
        let cursor = state.backfill_cursor(&lane.scope, lane.feed_key.as_deref());
        // Compare identities, never sequence numbers from different peers.
        // An explicitly rejected event was delivered; don't re-request it.
        for id in &response.head_event_ids {
            if recovery.missing.len() < BACKFILL_KNOWN_EVENT_IDS_LIMIT
                && !state
                    .remote_head_event_ids
                    .get(&lane)
                    .is_some_and(|ids| ids.contains(id))
                && node.store.event_seq_for_event_id(id)?.is_none()
            {
                recovery.missing.insert(id.clone());
            }
        }
        for envelope in &response.events {
            recovery.missing.remove(&envelope.event.event_id);
        }
        let more = if response.head_only {
            response.next_from_event_seq > cursor || response.review.is_some()
        } else {
            let full_page = response.events.len() == pending.request.limit
                && response.next_from_event_seq > pending.request.from_event_seq;
            // An addressed feed never receives review windows, even if a
            // nonzero review bookmark remains from a previous full feed.
            full_page
                || (!matches!(
                    pending.request.feed_key,
                    Some(BackfillFeed::Addressed { .. })
                ) && state
                    .review_before
                    .get(&lane)
                    .is_some_and(|before| *before > 0))
        };
        recovery.next_check = None;
        if more {
            recovery.resume = Some(peer.clone());
            return Ok(());
        }
        // Another source (including live gossip) may have filled the gap.
        for id in recovery.missing.clone() {
            if node.store.event_seq_for_event_id(&id)?.is_some() {
                recovery.missing.remove(&id);
            }
        }
        // Addressed replies intentionally have no shared head. Verify the
        // offline interval once, not every time a normal peer returns no rows.
        let incomplete = !recovery.missing.is_empty()
            || (!provider && !recovery.checked && response.head_event_ids.is_empty());
        recovery.checked |= provider || !response.head_event_ids.is_empty();
        recovery.resume = None;
        recovery.fallback = incomplete;
        recovery.next_check = Some(Instant::now() + self.anti_entropy_interval);
        if !incomplete {
            recovery.tried.clear();
        } else if provider {
            // Only a completed check rules this provider out. Timeouts
            // and busy responses use the existing peer retry cooldown.
            recovery.tried.insert(peer.clone());
        }
        Ok(())
    }

    pub fn run_anti_entropy(&mut self, node: &Node) -> Result<usize> {
        let now = Instant::now();
        let mut requested = 0usize;
        if self.subscriptions_dirty {
            self.refresh_public_backfills(node)?;
        }
        let mut scopes = self.backfill_scopes();
        scopes.sort_by_key(|scope| matches!(scope, SwarmScope::Global));
        let mut requests_by_peer: HashMap<NetworkNodeId, Vec<SwarmScope>> = HashMap::new();
        for scope in scopes {
            if scope == SwarmScope::Global || self.addressed_only_scopes.contains(&scope) {
                continue;
            }
            let Some(peer) = self.preferred_backfill_peer_for_scope(&scope, now) else {
                continue;
            };
            requests_by_peer.entry(peer).or_default().push(scope);
        }
        let mut requests_by_peer = requests_by_peer.into_iter().collect::<Vec<_>>();
        requests_by_peer.sort_by(|(left, _), (right, _)| {
            let left_last = self
                .peer_sync_state
                .get(left)
                .and_then(|state| state.last_backfill_request_at);
            let right_last = self
                .peer_sync_state
                .get(right)
                .and_then(|state| state.last_backfill_request_at);
            left_last
                .cmp(&right_last)
                .then_with(|| left.as_str().cmp(right.as_str()))
        });
        let mut public_lanes = self.public_backfills.keys().cloned().collect::<Vec<_>>();
        public_lanes.sort_by_key(|lane| self.public_backfills[lane].next_check);
        for lane in public_lanes {
            if self.request_public_backfill(node, &lane, now)? {
                requested += 1;
            }
        }
        for (peer, scopes) in requests_by_peer {
            if self.request_backfill_digests_for_peer(&peer, node, &scopes)? {
                requested += 1;
            }
        }
        Ok(requested)
    }

    pub(crate) fn scopes_to_request_for_peer(&self, peer: &NetworkNodeId) -> Vec<SwarmScope> {
        let scopes = self.backfill_scopes();
        let global_scope = scopes
            .iter()
            .any(|scope| {
                *scope == SwarmScope::Global
                    && (self.is_global_backfill_provider(peer)
                        || self.peer_has_scope_activity(peer, scope))
            })
            .then_some(SwarmScope::Global);
        let Some(state) = self.peer_sync_state.get(peer) else {
            return global_scope.into_iter().collect();
        };
        if state.known_scopes.is_empty() {
            return global_scope.into_iter().collect();
        }
        let mut requested = scopes
            .into_iter()
            .filter(|scope| *scope != SwarmScope::Global && state.known_scopes.contains(scope))
            .collect::<Vec<_>>();
        requested.extend(global_scope);
        requested
    }

    pub(crate) fn backfill_scopes(&self) -> Vec<SwarmScope> {
        self.subscribed_scopes.clone()
    }

    pub(crate) fn preferred_backfill_peer_for_scope(
        &self,
        scope: &SwarmScope,
        now: Instant,
    ) -> Option<NetworkNodeId> {
        let peers = self.connected_peers.iter().cloned().collect::<Vec<_>>();
        if *scope == SwarmScope::Global {
            return self
                .best_peer_for_scope(
                    peers
                        .into_iter()
                        .filter(|peer| !self.is_global_backfill_provider(peer)),
                    scope,
                    now,
                    false,
                )
                .or_else(|| {
                    self.fallback_peer(&BackfillLaneKey::new(scope, None), now, &HashSet::new())
                });
        }
        self.best_peer_for_scope(peers.into_iter(), scope, now, true)
    }

    fn peer_backfill_available(&self, peer: &NetworkNodeId, now: Instant) -> bool {
        self.peer_sync_state
            .get(peer)
            .is_none_or(|state| state.backfill_peer_available_at(now))
    }

    fn peer_backfill_lane_available(
        &self,
        peer: &NetworkNodeId,
        scope: &SwarmScope,
        feed_key: Option<&str>,
        now: Instant,
    ) -> bool {
        self.peer_sync_state.get(peer).is_none_or(|state| {
            !state.has_inflight_backfill_lane(scope, feed_key)
                && state.backfill_lane_available_at(scope, feed_key, now)
        })
    }

    pub(crate) fn best_peer_for_scope<I>(
        &self,
        peers: I,
        scope: &SwarmScope,
        now: Instant,
        require_known_scope: bool,
    ) -> Option<NetworkNodeId>
    where
        I: Iterator<Item = NetworkNodeId>,
    {
        let runtime = self.runtime.observability_snapshot();
        let peer_scores = runtime
            .peer_health
            .into_iter()
            .map(|entry| (entry.peer.clone(), entry))
            .collect::<HashMap<_, _>>();
        peers
            .filter(|peer| self.peer_is_eligible_for_scope(peer, scope, now, require_known_scope))
            .max_by(|left, right| {
                let left_sync = self.peer_sync_state.get(left);
                let right_sync = self.peer_sync_state.get(right);
                let left_key = peer_scores
                    .get(&left.to_string())
                    .map_or((0_i64, 100_u32), |entry| {
                        (entry.score, entry.throttle_factor_percent)
                    });
                let right_key = peer_scores
                    .get(&right.to_string())
                    .map_or((0_i64, 100_u32), |entry| {
                        (entry.score, entry.throttle_factor_percent)
                    });
                let left_quality =
                    left_sync.map_or((0_u64, std::cmp::Reverse(u64::MAX)), |state| {
                        (
                            state.backfill_successes,
                            std::cmp::Reverse(state.backfill_failures),
                        )
                    });
                let right_quality =
                    right_sync.map_or((0_u64, std::cmp::Reverse(u64::MAX)), |state| {
                        (
                            state.backfill_successes,
                            std::cmp::Reverse(state.backfill_failures),
                        )
                    });
                left_key
                    .cmp(&right_key)
                    .then_with(|| left_quality.cmp(&right_quality))
                    .then_with(|| left.to_string().cmp(&right.to_string()))
            })
    }

    pub(crate) fn peer_is_eligible_for_scope(
        &self,
        peer: &NetworkNodeId,
        scope: &SwarmScope,
        now: Instant,
        require_known_scope: bool,
    ) -> bool {
        if !self.runtime.allows_outbound_backfill_to(peer) {
            return false;
        }
        match self.peer_sync_state.get(peer) {
            Some(state) => {
                if require_known_scope && !state.known_scopes.contains(scope) {
                    return false;
                }
                if !state.recently_seen_at(now) {
                    return false;
                }
                state.inflight_backfills() < MAX_INFLIGHT_BACKFILLS_PER_PEER
                    && state.next_retry_at <= now
                    && state.backfill_peer_available_at(now)
                    && state.backfill_lane_available_at(scope, None, now)
                    && state.last_backfill_request_at.map_or(true, |last| {
                        now.duration_since(last) >= self.anti_entropy_interval
                    })
            }
            None => false,
        }
    }

    pub(crate) fn peer_recently_seen_at(&self, peer: &NetworkNodeId, now: Instant) -> bool {
        self.peer_sync_state
            .get(peer)
            .is_some_and(|state| state.recently_seen_at(now))
    }

    #[cfg(test)]
    pub(crate) fn record_peer_liveness(&mut self, peer: NetworkNodeId) {
        self.record_peer_liveness_from(peer, "liveness");
    }

    pub(crate) fn record_peer_liveness_from(&mut self, peer: NetworkNodeId, source: &'static str) {
        let now = Instant::now();
        self.peer_sync_state
            .entry(peer.clone())
            .or_insert_with(|| PeerSyncState::new(now))
            .record_seen_at(now, source);
        self.record_reconnect_candidate_activity(peer, now);
    }

    #[cfg(test)]
    pub(crate) fn record_peer_scope_activity(&mut self, peer: NetworkNodeId, scope: &SwarmScope) {
        self.record_peer_scope_activity_from(peer, scope, "scope_activity");
    }

    pub(crate) fn record_peer_scope_activity_from(
        &mut self,
        peer: NetworkNodeId,
        scope: &SwarmScope,
        source: &'static str,
    ) {
        let now = Instant::now();
        let state = self
            .peer_sync_state
            .entry(peer.clone())
            .or_insert_with(|| PeerSyncState::new(now));
        state.record_seen_at(now, source);
        state.known_scopes.insert(scope.clone());
        self.persist_peer_sync_state_for_peer(&peer);
    }

    pub(crate) fn remember_global_backfill_provider(&mut self, peer: NetworkNodeId) {
        self.global_backfill_providers.insert(peer);
    }

    pub(crate) fn is_global_backfill_provider(&self, peer: &NetworkNodeId) -> bool {
        self.global_backfill_providers.contains(peer)
    }

    pub(crate) fn peer_has_scope_activity(&self, peer: &NetworkNodeId, scope: &SwarmScope) -> bool {
        self.peer_sync_state
            .get(peer)
            .is_some_and(|state| state.known_scopes.contains(scope))
    }

    pub(crate) fn serves_backfill_scope(&self, scope: &SwarmScope) -> bool {
        *scope == SwarmScope::Global || self.subscribed_scope_kinds.contains_key(scope)
    }

    pub(crate) fn inbound_backfill_authorized(
        &self,
        peer: &NetworkNodeId,
        request: &BackfillRequest,
    ) -> bool {
        if request.scope == SwarmScope::Global {
            return true;
        }
        if self.serves_backfill_scope(&request.scope) {
            return true;
        }
        if self.peer_has_scope_activity(peer, &request.scope) {
            return true;
        }
        false
    }

    pub(crate) fn scope_traffic_mut(&mut self, scope: &SwarmScope) -> &mut ScopeTrafficStats {
        self.scope_traffic.entry(scope.clone()).or_default()
    }

    pub(crate) fn record_scope_event_published(&mut self, scope: &SwarmScope) {
        self.scope_traffic_mut(scope).published_events += 1;
    }

    pub(crate) fn record_scope_event_ingested(&mut self, scope: &SwarmScope) {
        self.scope_traffic_mut(scope).ingested_events += 1;
    }

    pub(crate) fn record_scope_summary_applied(&mut self, scope: &SwarmScope) {
        self.scope_traffic_mut(scope).summaries_applied += 1;
    }

    pub(crate) fn record_scope_rule_applied(&mut self, scope: &SwarmScope) {
        self.scope_traffic_mut(scope).rules_applied += 1;
    }

    pub(crate) fn record_scope_checkpoint_applied(&mut self, scope: &SwarmScope) {
        self.scope_traffic_mut(scope).checkpoints_applied += 1;
    }

    pub(crate) fn record_scope_backfill_applied(&mut self, scope: &SwarmScope, events: usize) {
        let stats = self.scope_traffic_mut(scope);
        stats.backfills_applied += 1;
        stats.backfill_events_applied += events as u64;
    }

    #[cfg(test)]
    pub(crate) fn mark_peer_connected(&mut self, peer: NetworkNodeId) -> bool {
        self.mark_peer_connected_from(peer, "connected")
    }

    pub(crate) fn mark_peer_connected_from(
        &mut self,
        peer: NetworkNodeId,
        source: &'static str,
    ) -> bool {
        let now = Instant::now();
        let inserted = self.connected_peers.insert(peer.clone());
        self.peer_sync_state
            .entry(peer.clone())
            .or_insert_with(|| PeerSyncState::new(now))
            .record_seen_at(now, source);
        self.peer_reconnect_state.remove(&peer);
        self.abandoned_reconnect_peers.remove(&peer);
        self.abandoned_recovery_probe_activity.remove(&peer);
        self.record_reconnect_candidate_activity(peer.clone(), now);
        self.persist_peer_sync_state_for_peer(&peer);
        inserted
    }

    pub(crate) fn expire_stale_connected_peers(&mut self, now: Instant) -> usize {
        let debug_diagnostics = diagnostics::debug_diagnostics_enabled();
        let stale_peers = self
            .connected_peers
            .iter()
            .filter(|peer| !self.peer_recently_seen_at(peer, now))
            .cloned()
            .collect::<Vec<_>>();
        let mut expired = 0usize;
        for peer in stale_peers {
            let (
                last_seen_age_ms,
                last_seen_observed,
                last_seen_source,
                last_observed_at_ms,
                inflight_backfills,
                known_scope_count,
                next_retry_in_ms,
                backfill_successes,
                backfill_failures,
            ) = self
                .peer_sync_state
                .get(&peer)
                .map(|state| {
                    (
                        now.saturating_duration_since(state.last_seen_at)
                            .as_millis(),
                        state.last_seen_observed,
                        state.last_seen_source,
                        state.last_observed_at_ms,
                        state.inflight_backfills(),
                        state.known_scopes.len(),
                        state
                            .next_retry_at
                            .saturating_duration_since(now)
                            .as_millis(),
                        state.backfill_successes,
                        state.backfill_failures,
                    )
                })
                .unwrap_or((0, false, None, None, 0, 0, 0, 0, 0));
            let had_known_addr = self.known_peer_addrs.contains_key(&peer);
            let is_global_backfill_provider = self.is_global_backfill_provider(&peer);
            let allows_outbound_backfill = self.runtime.allows_outbound_backfill_to(&peer);
            if self.mark_peer_disconnected(peer.clone()) {
                let mut details = json!({
                    "peer_id": peer.to_string(),
                    "last_seen_age_ms": last_seen_age_ms,
                    "inflight_backfills": inflight_backfills,
                    "known_scope_count": known_scope_count,
                    "next_retry_in_ms": next_retry_in_ms,
                });
                if debug_diagnostics && let Some(object) = details.as_object_mut() {
                    object.insert("reason".to_owned(), json!("peer_last_seen_ttl_expired"));
                    object.insert("last_seen_observed".to_owned(), json!(last_seen_observed));
                    object.insert("last_seen_source".to_owned(), json!(last_seen_source));
                    object.insert("last_observed_at_ms".to_owned(), json!(last_observed_at_ms));
                    object.insert(
                        "stale_after_ms".to_owned(),
                        json!(PEER_LAST_SEEN_TTL.as_millis()),
                    );
                    object.insert("backfill_successes".to_owned(), json!(backfill_successes));
                    object.insert("backfill_failures".to_owned(), json!(backfill_failures));
                    object.insert("had_known_direct_addr".to_owned(), json!(had_known_addr));
                    object.insert(
                        "is_global_backfill_provider".to_owned(),
                        json!(is_global_backfill_provider),
                    );
                    object.insert(
                        "allows_outbound_backfill".to_owned(),
                        json!(allows_outbound_backfill),
                    );
                    object.insert(
                        "reconnect_scheduled".to_owned(),
                        json!(had_known_addr || allows_outbound_backfill),
                    );
                }
                diagnostics::record_diagnostic(
                    self.state_dir.as_deref(),
                    diagnostics::DiagnosticEvent::new(
                        "warn",
                        "transport",
                        "connection.expired_stale",
                        "disconnected",
                        format!("stale connected peer expired: {peer}"),
                    )
                    .event_id(format!(
                        "stale-connected-peer-expired:{peer}:{}",
                        observed_at_ms()
                    ))
                    .object("peer", Some(peer.to_string()))
                    .source_node_id(Some(peer.to_string()))
                    .details(details),
                );
                self.schedule_peer_reconnect(peer);
                expired += 1;
            }
        }
        expired
    }

    pub(crate) fn mark_peer_disconnected(&mut self, peer: NetworkNodeId) -> bool {
        let removed = self.connected_peers.remove(&peer);
        if removed && self.connected_peers.is_empty() {
            self.public_backfills.clear();
            self.subscriptions_dirty = true;
        } else if removed {
            for recovery in self.public_backfills.values_mut() {
                recovery.tried.remove(&peer);
            }
        }
        if let Some(state) = self.peer_sync_state.get_mut(&peer) {
            state.inflight_backfill_requests.clear();
            state.clear_backfill_recovery_probes();
        }
        self.pending_relationship_requests
            .retain(|_, pending| pending.peer != peer);
        self.persist_peer_sync_state_for_peer(&peer);
        removed
    }

    pub(crate) fn mark_peer_control_stream_failed(&mut self, peer: NetworkNodeId) {
        self.mark_peer_disconnected(peer.clone());
        self.schedule_peer_reconnect(peer);
    }

    pub(crate) fn expire_stale_contact_material_requests(&mut self, now: Instant) -> usize {
        let stale_requests = self
            .pending_contact_material_requests
            .iter()
            .filter_map(|(request_id, pending)| {
                let age = now.saturating_duration_since(pending.started_at);
                (!pending.received_busy && age >= PENDING_CONTACT_MATERIAL_REQUEST_TTL).then(|| {
                    (
                        *request_id,
                        pending.peer.clone(),
                        pending.remote_node_id.clone(),
                        age,
                    )
                })
            })
            .collect::<Vec<_>>();
        for (request_id, peer, remote_node_id, age) in &stale_requests {
            self.pending_contact_material_requests.remove(request_id);
            diagnostics::record_diagnostic(
                self.state_dir.as_deref(),
                diagnostics::DiagnosticEvent::new(
                    "warn",
                    "transport",
                    "contact_material.pending.expired",
                    "expired",
                    format!("stale contact material request expired: {peer}"),
                )
                .object("peer", Some(peer.to_string()))
                .source_node_id(Some(peer.to_string()))
                .details(json!({
                    "peer_id": peer.to_string(),
                    "remote_node_id": remote_node_id,
                    "request_id": format!("{request_id:?}"),
                    "age_ms": age.as_millis(),
                    "ttl_ms": PENDING_CONTACT_MATERIAL_REQUEST_TTL.as_millis(),
                })),
            );
            self.schedule_peer_reconnect(peer.clone());
        }
        stale_requests.len()
    }

    pub(crate) fn remember_peer_address(&mut self, peer: NetworkNodeId, address: NetworkAddress) {
        self.abandoned_reconnect_peers.remove(&peer);
        self.known_peer_addrs.insert(peer.clone(), address);
        self.peer_reconnect_state
            .entry(peer)
            .or_insert_with(PeerReconnectState::ready_now);
    }

    pub(crate) fn remember_peer_address_from_contact(
        &mut self,
        peer: &str,
        contact: &TransportContactMaterial,
    ) {
        let Some(address) = transport_contact_direct_network_addrs(contact)
            .into_iter()
            .next()
        else {
            return;
        };
        let Ok(peer) = NetworkNodeId::new(peer.to_owned()) else {
            return;
        };
        let Ok(address) = NetworkAddress::new(address) else {
            return;
        };
        self.remember_peer_address(peer, address);
    }

    pub(crate) fn record_reconnect_candidate_activity(
        &mut self,
        peer: NetworkNodeId,
        observed_at: Instant,
    ) {
        self.reconnect_candidate_activity.insert(peer, observed_at);
    }

    fn recent_reconnect_candidate_activity(
        &self,
        peer: &NetworkNodeId,
        now: Instant,
    ) -> Option<Instant> {
        self.reconnect_candidate_activity
            .get(peer)
            .copied()
            .filter(|observed_at| {
                now.saturating_duration_since(*observed_at) <= RECONNECT_CANDIDATE_RETENTION
            })
    }

    fn reconnect_candidate_is_active(&self, peer: &NetworkNodeId, now: Instant) -> bool {
        if self
            .peer_reconnect_state
            .get(peer)
            .is_some_and(|state| state.attempts > 0 && !state.should_abandon())
        {
            return true;
        }
        let Some(activity_at) = self.recent_reconnect_candidate_activity(peer, now) else {
            return false;
        };
        self.reconnect_probe_activity
            .get(peer)
            .is_none_or(|last_probe_activity| *last_probe_activity < activity_at)
    }

    fn abandoned_recovery_probe_is_due(&self, peer: &NetworkNodeId, now: Instant) -> bool {
        let Some(activity_at) = self.recent_reconnect_candidate_activity(peer, now) else {
            return false;
        };
        self.abandoned_recovery_probe_activity
            .get(peer)
            .is_none_or(|last_probe_activity| *last_probe_activity < activity_at)
    }

    pub(crate) fn schedule_peer_reconnect(&mut self, peer: NetworkNodeId) {
        if self.abandoned_reconnect_peers.contains(&peer) {
            return;
        }
        if self.known_peer_addrs.contains_key(&peer)
            || self.runtime.allows_outbound_backfill_to(&peer)
        {
            self.peer_reconnect_state
                .entry(peer)
                .or_insert_with(PeerReconnectState::ready_now);
        }
    }

    pub(crate) fn reactivate_discovered_peer_reconnect(
        &mut self,
        peer: NetworkNodeId,
        contact_updated: bool,
    ) {
        if !contact_updated {
            return;
        }
        if self.abandoned_reconnect_peers.remove(&peer) {
            self.abandoned_recovery_probe_activity.remove(&peer);
            self.peer_reconnect_state
                .insert(peer, PeerReconnectState::ready_now());
        } else {
            self.schedule_peer_reconnect(peer);
        }
    }

    pub fn run_reconnect_supervision(&mut self) -> Result<usize> {
        let now = Instant::now();
        self.expire_stale_contact_material_requests(now);
        let reconnect_candidates = self
            .runtime
            .remote_contact_peer_ids()
            .into_iter()
            .collect::<HashSet<_>>();
        let mut peers = reconnect_candidates
            .into_iter()
            .filter(|peer| !self.connected_peers.contains(peer))
            .filter(|peer| {
                !self
                    .pending_contact_material_requests
                    .values()
                    .any(|pending| &pending.peer == peer)
            })
            .filter(|peer| {
                self.peer_reconnect_state
                    .get(peer)
                    .is_none_or(|state| state.next_attempt_at <= now)
            })
            .filter(|peer| {
                // Bootstrap peers are the only Global backfill providers, so
                // losing one for good cuts the node off from Global events.
                if self.is_global_backfill_provider(peer) {
                    return true;
                }
                if self.abandoned_reconnect_peers.contains(peer) {
                    return self.abandoned_recovery_probe_is_due(peer, now);
                }
                self.reconnect_candidate_is_active(peer, now)
            })
            .collect::<Vec<_>>();
        peers.sort_by_key(|peer| {
            (
                self.peer_reconnect_state
                    .get(peer)
                    .and_then(|state| state.last_attempt_at),
                peer.to_string(),
            )
        });
        let mut attempts = 0usize;
        let mut contact_probe_pending = !self.pending_contact_material_requests.is_empty();
        for peer in peers {
            let reconnect_address = self.known_peer_addrs.get(&peer).cloned();
            if contact_probe_pending {
                continue;
            }
            let reconnect_route = "iroh_contact";
            let reconnect_phase = "reconnect.bootstrap";
            if let Some(activity_at) = self.recent_reconnect_candidate_activity(&peer, now) {
                self.reconnect_probe_activity
                    .insert(peer.clone(), activity_at);
                if self.abandoned_reconnect_peers.contains(&peer) {
                    self.abandoned_recovery_probe_activity
                        .insert(peer.clone(), activity_at);
                }
            }
            let result = match self.runtime.rejoin_gossip_with_remote_contact(&peer) {
                Ok(true) => self.probe_peer_contact_material(&peer).map(|_| ()),
                Ok(false) => Err(anyhow!("missing iroh contact material for {peer}")),
                Err(err) => Err(err),
            };
            // Iroh control requests are serialized by the data plane.
            contact_probe_pending = !self.pending_contact_material_requests.is_empty();
            let reconnect_attempts = {
                let state = self
                    .peer_reconnect_state
                    .entry(peer.clone())
                    .or_insert_with(PeerReconnectState::ready_now);
                state.schedule_next_attempt(now);
                state.attempts
            };
            attempts += 1;
            match result {
                Ok(()) => {
                    diagnostics::record_diagnostic(
                        self.state_dir.as_deref(),
                        diagnostics::DiagnosticEvent::new(
                            "info",
                            "transport",
                            reconnect_phase,
                            "ok",
                            format!("peer reconnect scheduled: {peer}"),
                        )
                        .object("peer", Some(peer.to_string()))
                        .source_node_id(Some(peer.to_string()))
                        .details(json!({
                            "address": reconnect_address.as_ref().map(ToString::to_string),
                            "route": reconnect_route,
                            "attempts": reconnect_attempts,
                        })),
                    );
                }
                Err(err) => {
                    diagnostics::record_diagnostic(
                        self.state_dir.as_deref(),
                        diagnostics::DiagnosticEvent::new(
                            "warn",
                            "transport",
                            reconnect_phase,
                            "failed",
                            format!("peer reconnect failed: {peer}"),
                        )
                        .object("peer", Some(peer.to_string()))
                        .source_node_id(Some(peer.to_string()))
                        .details(json!({
                            "address": reconnect_address.as_ref().map(ToString::to_string),
                            "route": reconnect_route,
                            "attempts": reconnect_attempts,
                            "error": err.to_string(),
                        })),
                    );
                }
            }
            if !self.is_global_backfill_provider(&peer)
                && self
                    .peer_reconnect_state
                    .get(&peer)
                    .is_some_and(PeerReconnectState::should_abandon)
            {
                self.abandon_peer_reconnect(
                    peer,
                    reconnect_attempts,
                    reconnect_route,
                    reconnect_address,
                );
            }
        }
        Ok(attempts)
    }

    pub(super) fn abandon_peer_reconnect(
        &mut self,
        peer: NetworkNodeId,
        attempts: u32,
        route: &str,
        address: Option<NetworkAddress>,
    ) {
        if let Some(activity_at) = self.recent_reconnect_candidate_activity(&peer, Instant::now()) {
            self.abandoned_recovery_probe_activity
                .insert(peer.clone(), activity_at);
        }
        self.pending_contact_material_requests
            .retain(|_, pending| pending.peer != peer);
        self.peer_reconnect_state.remove(&peer);
        self.known_peer_addrs.remove(&peer);
        self.abandoned_reconnect_peers.insert(peer.clone());
        diagnostics::record_diagnostic(
            self.state_dir.as_deref(),
            diagnostics::DiagnosticEvent::new(
                "warn",
                "transport",
                "reconnect.abandoned",
                "abandoned",
                format!("peer reconnect abandoned: {peer}"),
            )
            .object("peer", Some(peer.to_string()))
            .source_node_id(Some(peer.to_string()))
            .details(json!({
                "address": address.as_ref().map(ToString::to_string),
                "route": route,
                "attempts": attempts,
            })),
        );
    }

    pub(crate) fn record_peer_backfill_response_progress(
        &mut self,
        peer: NetworkNodeId,
        scope: &SwarmScope,
        feed_key: Option<&str>,
        head_event_ids: &[String],
        request_id: BackfillRequestId,
        next_from_event_seq: u64,
    ) {
        let now = Instant::now();
        let next_retry_at = now + self.anti_entropy_interval;
        let state = self
            .peer_sync_state
            .entry(peer.clone())
            .or_insert_with(|| PeerSyncState::new(now));
        state.record_seen_at(now, "backfill_response");
        state.known_scopes.insert(scope.clone());
        state.record_remote_head_event_ids(scope, feed_key, head_event_ids);
        let was_pending = state.record_backfill_request_completed(request_id, now);
        // Public lanes have their own interval, independent of private traffic.
        if !self
            .public_backfills
            .contains_key(&BackfillLaneKey::new(scope, feed_key))
        {
            state.next_retry_at = next_retry_at;
        }
        if was_pending {
            state.backfill_successes = state.backfill_successes.saturating_add(1);
            state.backfill_failures = 0;
        }
        state.record_backfill_cursor(scope, feed_key, next_from_event_seq);
        self.persist_peer_sync_state_for_peer(&peer);
    }

    #[cfg(test)]
    pub(crate) fn record_peer_remote_head_event_ids(
        &mut self,
        peer: NetworkNodeId,
        scope: &SwarmScope,
        feed_key: Option<&str>,
        head_event_ids: &[String],
    ) {
        self.peer_sync_state
            .entry(peer.clone())
            .or_insert_with(|| PeerSyncState::new_unobserved(Instant::now()))
            .record_remote_head_event_ids(scope, feed_key, head_event_ids);
        self.persist_peer_sync_state_for_peer(&peer);
    }

    #[cfg(test)]
    pub(crate) fn record_peer_backfill_cursor(
        &mut self,
        peer: NetworkNodeId,
        scope: &SwarmScope,
        feed_key: Option<&str>,
        next_from_event_seq: u64,
    ) {
        self.peer_sync_state
            .entry(peer.clone())
            .or_insert_with(|| PeerSyncState::new_unobserved(Instant::now()))
            .record_backfill_cursor(scope, feed_key, next_from_event_seq);
        self.persist_peer_sync_state_for_peer(&peer);
    }

    pub(crate) fn mark_backfill_failed(
        &mut self,
        peer: NetworkNodeId,
        request_id: BackfillRequestId,
    ) {
        let now = Instant::now();
        if let Some(state) = self.peer_sync_state.get_mut(&peer) {
            let was_pending = state
                .record_backfill_request_failed_at(request_id, now)
                .is_some();
            if was_pending {
                state.record_peer_backfill_timeout_at(now);
                state.next_retry_at =
                    now + backfill_retry_delay_with_jitter(self.backfill_retry_after);
                state.backfill_failures = state.backfill_failures.saturating_add(1);
            }
        }
        self.persist_peer_sync_state_for_peer(&peer);
    }

    pub(crate) fn defer_backfill_request(
        &mut self,
        peer: NetworkNodeId,
        request_id: BackfillRequestId,
    ) {
        let now = Instant::now();
        if let Some(state) = self.peer_sync_state.get_mut(&peer)
            && state.record_backfill_request_deferred(request_id)
        {
            state.next_retry_at = now + backfill_retry_delay_with_jitter(self.backfill_retry_after);
        }
        self.persist_peer_sync_state_for_peer(&peer);
    }

    pub(crate) fn expire_stale_backfill_requests(&mut self, now: Instant) -> usize {
        if self.monitoring_enabled {
            self.diagnostic_backfill_timeouts.retain(|_, expired_at| {
                now.saturating_duration_since(*expired_at) < Duration::from_secs(300)
            });
        }
        let debug_diagnostics = diagnostics::debug_diagnostics_enabled();
        let mut expired = Vec::new();
        for (peer, state) in &self.peer_sync_state {
            for (request_id, pending) in &state.inflight_backfill_requests {
                if now.duration_since(pending.sent_at) >= pending.timeout {
                    expired.push((
                        peer.clone(),
                        *request_id,
                        pending.request.scope.clone(),
                        pending.feed_key().map(str::to_owned),
                        pending.timeout,
                    ));
                }
            }
        }
        if expired.is_empty() {
            return 0;
        }
        let mut peer_cooldowns = HashMap::new();
        for (peer, request_id, scope, feed_key, timeout) in &expired {
            if self.monitoring_enabled && self.diagnostic_backfill_timeouts.len() < 4096 {
                self.diagnostic_backfill_timeouts.insert(*request_id, now);
            }
            let mut cooldown_event = None;
            if let Some(state) = self.peer_sync_state.get_mut(peer)
                && let Some(event) = state.record_backfill_request_failed_at(*request_id, now)
            {
                peer_cooldowns
                    .entry(peer.clone())
                    .or_insert_with(|| state.record_peer_backfill_timeout_at(now));
                state.next_retry_at =
                    now + backfill_retry_delay_with_jitter(self.backfill_retry_after);
                state.backfill_failures = state.backfill_failures.saturating_add(1);
                cooldown_event = Some(event);
            }
            let mut details = json!({
                "request_id": request_id.to_string(),
                "feed_key": feed_key,
                "timeout_ms": timeout.as_millis(),
                "cooldown_ms": cooldown_event.map(|event| {
                    u64::try_from(event.cooldown.as_millis()).unwrap_or(u64::MAX)
                }),
                "recovery_probe": cooldown_event.is_some_and(|event| event.was_recovery_probe),
                "peer_cooldown_ms": peer_cooldowns.get(peer).map(|event| {
                    u64::try_from(event.cooldown.as_millis()).unwrap_or(u64::MAX)
                }),
                "peer_recovery_probe": peer_cooldowns
                    .get(peer)
                    .is_some_and(|event| event.was_recovery_probe),
            });
            if debug_diagnostics && let Some(object) = details.as_object_mut() {
                object.insert("peer_id".to_owned(), json!(peer.to_string()));
                object.insert("endpoint_id".to_owned(), json!(peer.to_string()));
                object.insert("scope".to_owned(), json!(scope_hint_label(scope)));
                object.insert(
                    "timeout_reason".to_owned(),
                    json!("deadline_exceeded_without_runtime_response"),
                );
                object.insert(
                    "last_seen_source".to_owned(),
                    json!(
                        self.peer_sync_state
                            .get(peer)
                            .and_then(|state| state.last_seen_source)
                    ),
                );
                object.insert(
                    "last_observed_at_ms".to_owned(),
                    json!(
                        self.peer_sync_state
                            .get(peer)
                            .and_then(|state| state.last_observed_at_ms)
                    ),
                );
                object.insert(
                    "allows_outbound_backfill".to_owned(),
                    json!(self.runtime.allows_outbound_backfill_to(peer)),
                );
            }
            diagnostics::record_anomaly(self.state_dir.as_deref(), self.monitoring_enabled, || {
                let mut details = details.clone();
                details["kind"] = json!("backfill.v1");
                details["peer_id"] = json!(peer.to_string());
                details["limit"] = json!(BACKFILL_BATCH_EVENTS);
                details["smoothed_latency_ms"] = json!(
                    self.peer_sync_state
                        .get(peer)
                        .and_then(|state| state.smoothed_backfill_latency_ms)
                );
                details["attempt"] = json!(
                    self.peer_sync_state
                        .get(peer)
                        .map_or(1, |state| state.backfill_failures)
                );
                diagnostics::DiagnosticEvent::new(
                    "warn",
                    "backfill",
                    "backfill.timeout",
                    "timeout",
                    "backfill request timed out",
                )
                .object("backfill", Some(request_id.to_string()))
                .source_node_id(Some(peer.to_string()))
                .scope(scope)
                .details(details)
            });
            diagnostics::record_diagnostic(
                self.state_dir.as_deref(),
                diagnostics::DiagnosticEvent::new(
                    "warn",
                    "backfill",
                    "request.timeout",
                    "failed",
                    "backfill request timed out",
                )
                .object("backfill", Some(request_id.to_string()))
                .source_node_id(Some(peer.to_string()))
                .scope(scope)
                .details(details),
            );
        }
        self.persist_peer_sync_state();
        expired.len()
    }

    pub fn try_tick(&mut self, node: &mut Node) -> Result<Option<NetworkBridgeTick>> {
        self.retry_busy_control_requests()?;
        if self.monitoring_enabled {
            self.drain_runtime_diagnostics();
        }
        let event = self.runtime.try_next_event()?;
        let Some(event) = event else {
            return Ok(None);
        };
        Ok(Some(self.handle_runtime_event(node, Ok(event))?))
    }

    pub(crate) fn handle_runtime_event(
        &mut self,
        node: &mut Node,
        event: Result<NetworkRuntimeEvent>,
    ) -> Result<NetworkBridgeTick> {
        self.process_runtime_event(node, event?)
    }
}
