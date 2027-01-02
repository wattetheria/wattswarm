use anyhow::Result;
#[cfg(not(test))]
use anyhow::anyhow;
use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use clap::Parser;
use serde_json::{Value, json};
use std::sync::Arc;
#[cfg(not(test))]
use std::time::Duration;
use wattswarm::crypto::sha256_hex;
use wattswarm::policy::PolicyRegistry;
use wattswarm::runtime::{
    ExecuteRequest, ExecuteResponse, RuntimeCapabilities, VerifyRequest, VerifyResponse,
};
use wattswarm::types::{AgentEventCallbackRequest, AgentEventCallbackResponse};
use wattswarm::types::{ArtifactRef, InlineEvidence, VerificationStatus};

const BRAIN_PROVIDER_KIND_ENV: &str = "WATTETHERIA_BRAIN_PROVIDER_KIND";
const BRAIN_BASE_URL_ENV: &str = "WATTETHERIA_BRAIN_BASE_URL";
const BRAIN_MODEL_ENV: &str = "WATTETHERIA_BRAIN_MODEL";
const BRAIN_API_KEY_ENV_NAME_ENV: &str = "WATTETHERIA_BRAIN_API_KEY_ENV";
const DEFAULT_BRAIN_API_KEY_ENV: &str = "WATTETHERIA_BRAIN_API_KEY";

#[derive(Parser, Debug)]
#[command(name = "wattswarm-runtime")]
#[command(about = "Reference HTTP runtime for WattSwarm real-flow runs")]
struct Args {
    #[arg(long, default_value = "127.0.0.1:8787")]
    listen: String,
    #[arg(long, default_value = "swarm-runtime")]
    provider_family: String,
    #[arg(long, default_value = "swarm-model-v1")]
    model_id: String,
    #[arg(long, default_value = "default")]
    profiles: String,
    #[arg(long, default_value = "swarm")]
    task_types: String,
    #[arg(long, default_value_t = 30_000)]
    brain_agent_timeout_ms: u64,
}

#[derive(Clone)]
struct AppState {
    capabilities: RuntimeCapabilities,
    policies: Arc<PolicyRegistry>,
    completion_agent: Option<CompletionAgentConfig>,
    completion_client: reqwest::Client,
}

#[derive(Clone, Debug)]
struct CompletionAgentConfig {
    endpoint_url: String,
    model: String,
    api_key: String,
    system_prompt: String,
}

#[cfg(not(test))]
#[tokio::main]
async fn main() -> Result<()> {
    use anyhow::Context;
    use axum::Router;
    use axum::routing::{get, post};

    let args = Args::parse();
    let capabilities = RuntimeCapabilities {
        task_types: split_csv(&args.task_types),
        profiles: split_csv(&args.profiles),
        provider_family: args.provider_family.clone(),
        model_id: args.model_id.clone(),
    };
    let state = AppState {
        capabilities,
        policies: Arc::new(PolicyRegistry::with_builtin()),
        completion_agent: completion_config_from_env().map_err(|(_, message)| anyhow!(message))?,
        completion_client: reqwest::Client::builder()
            .timeout(Duration::from_millis(args.brain_agent_timeout_ms.max(1)))
            .build()
            .context("build completion agent client")?,
    };

    let app = Router::new()
        .route("/health", get(health))
        .route("/capabilities", get(capabilities_endpoint))
        .route("/agent-events", post(agent_events))
        .route("/execute", post(execute))
        .route("/verify", post(verify))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&args.listen)
        .await
        .with_context(|| format!("bind {}", args.listen))?;
    println!("wattswarm-runtime listening on {}", args.listen);
    axum::serve(listener, app).await.context("serve runtime")
}

#[cfg(test)]
fn main() {}

fn split_csv(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

#[allow(dead_code)]
async fn health() -> impl IntoResponse {
    Json(json!({ "status": "ok" }))
}

#[allow(dead_code)]
async fn capabilities_endpoint(State(state): State<AppState>) -> impl IntoResponse {
    Json(state.capabilities)
}

async fn agent_events(Json(req): Json<AgentEventCallbackRequest>) -> impl IntoResponse {
    let now = chrono::Utc::now().timestamp_millis().max(0) as u64;
    Json(AgentEventCallbackResponse {
        ok: true,
        acked_at: Some(now),
        detail: Some(format!(
            "received {}",
            serde_json::to_value(&req.event.event_type)
                .ok()
                .and_then(|value| value.as_str().map(ToOwned::to_owned))
                .unwrap_or_else(|| "agent_event".to_owned())
        )),
        decision: None,
    })
}

async fn execute(
    State(state): State<AppState>,
    Json(req): Json<ExecuteRequest>,
) -> Result<Json<ExecuteResponse>, (StatusCode, String)> {
    if req.task_type == "topic_interpretation" {
        return execute_topic_interpretation(state, req);
    }

    let prompt = req
        .inputs
        .get("prompt")
        .and_then(|v| v.as_str())
        .unwrap_or("no-prompt");
    let answer = if let Some(config) = state.completion_agent.as_ref() {
        call_completion_agent(&state, config, &req).await?
    } else {
        format!("{}::{}", req.profile, prompt)
    };
    let evidence_payload = format!("{}|{}|{}", req.task_id, req.execution_id, answer);
    let evidence_digest = format!("sha256:{}", sha256_hex(evidence_payload.as_bytes()));
    let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;

    let response = ExecuteResponse {
        candidate_output: json!({
            "answer": answer,
            "confidence": 0.93,
            "check_summary": format!("stage={} attempt={}", req.stage, req.attempt_id),
        }),
        evidence_inline: vec![InlineEvidence {
            mime: "text/plain".to_owned(),
            content: format!("trace:{}", req.attempt_id),
        }],
        evidence_refs: vec![ArtifactRef {
            uri: format!("https://runtime.local/{}/{}", req.task_id, req.execution_id),
            digest: evidence_digest,
            size_bytes: evidence_payload.len() as u64,
            mime: "application/json".to_owned(),
            created_at: now_ms,
            producer: format!(
                "{}/{}",
                state.capabilities.provider_family, state.capabilities.model_id
            ),
        }],
    };

    Ok(Json(response))
}

#[cfg(not(test))]
fn completion_config_from_env() -> Result<Option<CompletionAgentConfig>, (StatusCode, String)> {
    completion_config_from_lookup(|key| std::env::var(key).ok())
}

fn completion_config_from_lookup<F>(
    lookup: F,
) -> Result<Option<CompletionAgentConfig>, (StatusCode, String)>
where
    F: Fn(&str) -> Option<String>,
{
    let Some(provider) = lookup(BRAIN_PROVIDER_KIND_ENV).and_then(|value| non_empty_string(&value))
    else {
        return Ok(None);
    };
    if provider != "openai-compatible" {
        return Ok(None);
    }

    let Some(base_url) = lookup(BRAIN_BASE_URL_ENV).and_then(|value| non_empty_string(&value))
    else {
        return Ok(None);
    };
    let model = lookup(BRAIN_MODEL_ENV)
        .and_then(|value| non_empty_string(&value))
        .ok_or_else(|| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("{BRAIN_MODEL_ENV} is required for Wattetheria brain runtime completion"),
            )
        })?;
    let api_key_env = lookup(BRAIN_API_KEY_ENV_NAME_ENV)
        .and_then(|value| non_empty_string(&value))
        .unwrap_or_else(|| DEFAULT_BRAIN_API_KEY_ENV.to_owned());
    let api_key = lookup(&api_key_env)
        .and_then(|value| non_empty_string(&value))
        .ok_or_else(|| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("{api_key_env} is required for Wattetheria brain runtime completion"),
            )
        })?;

    Ok(Some(CompletionAgentConfig {
        endpoint_url: completion_endpoint_url(&base_url),
        model,
        api_key,
        system_prompt: default_completion_system_prompt(),
    }))
}

fn completion_endpoint_url(base_url: &str) -> String {
    let trimmed = base_url.trim().trim_end_matches('/');
    if trimmed.ends_with("/chat/completions") {
        trimmed.to_owned()
    } else {
        format!("{trimmed}/chat/completions")
    }
}

fn default_completion_system_prompt() -> String {
    "You are a runtime brain agent. Complete the task using the provided task inputs. Return a concise final answer.".to_owned()
}

fn non_empty_string(value: &str) -> Option<String> {
    let trimmed = value.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn task_prompt(req: &ExecuteRequest) -> String {
    req.inputs
        .get("prompt")
        .and_then(Value::as_str)
        .or_else(|| {
            req.task_contract
                .inputs
                .get("prompt")
                .and_then(Value::as_str)
        })
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("Complete the task.")
        .to_owned()
}

fn build_completion_user_prompt(req: &ExecuteRequest) -> String {
    let task_prompt = task_prompt(req);
    let inputs_json = serde_json::to_string_pretty(&req.inputs).unwrap_or_else(|_| "{}".to_owned());
    format!(
        "Task ID: {}\nTask type: {}\nProfile: {}\nStage: {}\nAttempt: {}\n\nTask prompt:\n{}\n\nTask inputs JSON:\n{}",
        req.task_id,
        req.task_type,
        req.profile,
        req.stage,
        req.attempt_id,
        task_prompt,
        inputs_json
    )
}

async fn call_completion_agent(
    state: &AppState,
    config: &CompletionAgentConfig,
    req: &ExecuteRequest,
) -> Result<String, (StatusCode, String)> {
    let body = json!({
        "model": config.model,
        "messages": [
            {"role": "system", "content": config.system_prompt},
            {"role": "user", "content": build_completion_user_prompt(req)}
        ],
        "temperature": 0.2
    });
    let builder = state
        .completion_client
        .post(&config.endpoint_url)
        .bearer_auth(&config.api_key)
        .json(&body);
    let response = builder.send().await.map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
            format!("completion agent request failed: {err}"),
        )
    })?;
    let status = response.status();
    let response_body = response.text().await.map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
            format!("completion agent response body failed: {err}"),
        )
    })?;
    if !status.is_success() {
        return Err((
            StatusCode::BAD_GATEWAY,
            format!("completion agent returned {status}: {response_body}"),
        ));
    }
    let value: Value = serde_json::from_str(&response_body).map_err(|err| {
        (
            StatusCode::BAD_GATEWAY,
            format!("completion agent response decode failed: {err}"),
        )
    })?;
    completion_text_from_response(&value).ok_or_else(|| {
        (
            StatusCode::BAD_GATEWAY,
            "completion agent response missing completion text".to_owned(),
        )
    })
}

fn completion_text_from_response(value: &Value) -> Option<String> {
    value
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|choices| choices.first())
        .and_then(|choice| {
            choice
                .get("message")
                .and_then(|message| message.get("content"))
                .and_then(Value::as_str)
                .or_else(|| choice.get("text").and_then(Value::as_str))
        })
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

fn execute_topic_interpretation(
    state: AppState,
    req: ExecuteRequest,
) -> Result<Json<ExecuteResponse>, (StatusCode, String)> {
    let source_message = req
        .inputs
        .get("source_message")
        .and_then(|value| value.as_object())
        .ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                "topic_interpretation requires source_message".to_owned(),
            )
        })?;
    let source_message_id = source_message
        .get("message_id")
        .and_then(|value| value.as_str())
        .unwrap_or("")
        .trim()
        .to_owned();
    let reply_to_message_id = source_message
        .get("reply_to_message_id")
        .and_then(|value| value.as_str())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned);
    let message_text = source_message
        .get("text")
        .and_then(|value| value.as_str())
        .unwrap_or("")
        .trim()
        .to_owned();
    let message_text_lower = message_text.to_ascii_lowercase();
    let candidate_proposals = req
        .inputs
        .get("candidate_proposals")
        .and_then(|value| value.as_array())
        .cloned()
        .unwrap_or_default();
    let prior_deliberations = req
        .inputs
        .get("prior_deliberations")
        .and_then(|value| value.as_array())
        .cloned()
        .unwrap_or_default();

    let chosen_proposal = if let Some(reply_to) = reply_to_message_id.as_deref() {
        candidate_proposals.iter().find(|proposal| {
            proposal
                .get("proposal_message_id")
                .and_then(|value| value.as_str())
                .is_some_and(|value| value == reply_to)
        })
    } else if candidate_proposals.len() == 1 {
        candidate_proposals.first()
    } else {
        candidate_proposals.iter().find(|proposal| {
            proposal
                .get("proposal_id")
                .and_then(|value| value.as_str())
                .is_some_and(|value| message_text_lower.contains(&value.to_ascii_lowercase()))
        })
    };
    let proposal_id = chosen_proposal
        .and_then(|proposal| proposal.get("proposal_id"))
        .and_then(|value| value.as_str())
        .unwrap_or("")
        .to_owned();
    let proposal_message_id = chosen_proposal
        .and_then(|proposal| proposal.get("proposal_message_id"))
        .and_then(|value| value.as_str())
        .unwrap_or("")
        .to_owned();

    let stance = if contains_any(
        &message_text_lower,
        &["support", "agree", "approve", "adopt", "+1"],
    ) {
        "support"
    } else if contains_any(
        &message_text_lower,
        &["reject", "oppose", "against", "decline", "disagree"],
    ) {
        "reject"
    } else if !prior_deliberations.is_empty()
        && contains_any(&message_text_lower, &["same as before"])
    {
        prior_deliberations
            .first()
            .and_then(|row| row.get("decision"))
            .and_then(|value| value.as_str())
            .filter(|decision| matches!(*decision, "support" | "reject" | "abstain"))
            .unwrap_or("none")
    } else if contains_any(&message_text_lower, &["abstain", "neutral"]) {
        "abstain"
    } else {
        "none"
    };
    let needs_review = proposal_id.is_empty() || proposal_message_id.is_empty() || stance == "none";
    let confidence = if needs_review { 0.2 } else { 0.91 };
    let summary = if message_text.is_empty() {
        "no interpretable text".to_owned()
    } else {
        message_text.clone()
    };
    let candidate_output = json!({
        "source_message_id": source_message_id,
        "proposal_id": proposal_id,
        "proposal_message_id": proposal_message_id,
        "stance": stance,
        "answer": summary,
        "summary": summary,
        "confidence": confidence,
        "needs_review": needs_review,
        "evidence": if message_text.is_empty() {
            Vec::<serde_json::Value>::new()
        } else {
            vec![json!({
                "kind": "message_quote",
                "message_id": source_message
                    .get("message_id")
                    .and_then(|value| value.as_str())
                    .unwrap_or(""),
                "quote": message_text
            })]
        }
    });
    let evidence_payload = format!(
        "{}|{}|{}|{}",
        req.task_id, req.execution_id, stance, proposal_id
    );
    let evidence_digest = format!("sha256:{}", sha256_hex(evidence_payload.as_bytes()));
    let now_ms = chrono::Utc::now().timestamp_millis().max(0) as u64;

    Ok(Json(ExecuteResponse {
        candidate_output,
        evidence_inline: vec![InlineEvidence {
            mime: "application/json".to_owned(),
            content: serde_json::to_string(&json!({
                "source_message_id": source_message
                    .get("message_id")
                    .and_then(|value| value.as_str())
                    .unwrap_or(""),
                "reply_to_message_id": reply_to_message_id,
                "candidate_proposals": candidate_proposals,
                "prior_deliberations": prior_deliberations
            }))
            .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))?,
        }],
        evidence_refs: vec![ArtifactRef {
            uri: format!("https://runtime.local/{}/{}", req.task_id, req.execution_id),
            digest: evidence_digest,
            size_bytes: evidence_payload.len() as u64,
            mime: "application/json".to_owned(),
            created_at: now_ms,
            producer: format!(
                "{}/{}",
                state.capabilities.provider_family, state.capabilities.model_id
            ),
        }],
    }))
}

fn contains_any(haystack: &str, needles: &[&str]) -> bool {
    needles.iter().any(|needle| haystack.contains(needle))
}

#[cfg(test)]
mod agent_event_tests {
    use super::*;

    #[tokio::test]
    async fn agent_events_acknowledge_structured_event() {
        let response = agent_events(Json(AgentEventCallbackRequest {
            event: wattswarm::types::AgentEvent {
                event_id: "evt-1".to_owned(),
                event_type: wattswarm::types::AgentEventType::FriendRequest,
                source_kind: wattswarm::types::AgentEventSourceKind::PeerRelationship,
                source_node_id: Some("peer-a".to_owned()),
                target_agent_id: Some("agent-b".to_owned()),
                target_executor: Some("core-agent".to_owned()),
                agent_envelope: None,
                payload: json!({"hello": "world"}),
                requires_commit: true,
                allowed_actions: vec!["accept".to_owned(), "reject".to_owned()],
                correlation_id: Some("corr-1".to_owned()),
                dedupe_key: Some("dedupe-1".to_owned()),
                created_at: 1,
            },
        }))
        .await
        .into_response();

        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let ack: AgentEventCallbackResponse = serde_json::from_slice(&bytes).unwrap();
        assert!(ack.ok);
        assert!(ack.acked_at.is_some_and(|timestamp| timestamp > 0));
        assert_eq!(ack.detail.as_deref(), Some("received friend_request"));
        assert!(ack.decision.is_none());
    }
}

async fn verify(
    State(state): State<AppState>,
    Json(req): Json<VerifyRequest>,
) -> Result<Json<VerifyResponse>, (StatusCode, String)> {
    let policy = state.policies.require_binding(&req.policy).map_err(|err| {
        (
            StatusCode::BAD_REQUEST,
            format!("policy binding invalid: {err}"),
        )
    })?;
    let result = policy.evaluate(
        &req.candidate,
        &req.output_schema,
        &req.policy.policy_params,
    );

    let verifier_result_hash = sha256_hex(
        serde_json::to_vec(&json!({
            "candidate_id": req.candidate.candidate_id,
            "execution_id": req.candidate.execution_id,
            "passed": result.passed,
            "score": result.score,
            "reason_codes": result.reason_codes,
            "provider_family": state.capabilities.provider_family,
            "model_id": state.capabilities.model_id,
            "policy_hash": req.policy.policy_hash,
        }))
        .map_err(|err| (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()))?
        .as_slice(),
    );

    let response = VerifyResponse {
        verification_status: Some(if result.passed {
            VerificationStatus::Passed
        } else {
            VerificationStatus::Failed
        }),
        passed: result.passed,
        score: result.score,
        reason_codes: result.reason_codes,
        verifier_result_hash,
        provider_family: state.capabilities.provider_family.clone(),
        model_id: state.capabilities.model_id.clone(),
    };
    Ok(Json(response))
}

#[cfg(test)]
mod tests {
    use super::*;
    use wattswarm::types::{ArtifactRef, Candidate, PolicyBinding};

    fn sample_state() -> AppState {
        AppState {
            capabilities: RuntimeCapabilities {
                task_types: vec!["swarm".to_owned(), "topic_interpretation".to_owned()],
                profiles: vec!["default".to_owned()],
                provider_family: "swarm-runtime".to_owned(),
                model_id: "swarm-model-v1".to_owned(),
            },
            policies: Arc::new(PolicyRegistry::with_builtin()),
            completion_agent: None,
            completion_client: reqwest::Client::new(),
        }
    }

    fn sample_policy_binding(state: &AppState) -> PolicyBinding {
        state
            .policies
            .binding_for("vp.schema_only.v1", json!({}))
            .expect("builtin policy binding")
    }

    fn sample_output_ref(candidate_id: &str, output: &serde_json::Value) -> ArtifactRef {
        let bytes = serde_json::to_vec(output).expect("serialize output");
        let digest = wattswarm::crypto::sha256_hex(&bytes);
        ArtifactRef {
            uri: format!("artifact://reference/{candidate_id}"),
            digest: format!("sha256:{digest}"),
            size_bytes: bytes.len() as u64,
            mime: "application/json".to_owned(),
            created_at: 1,
            producer: "test-producer".to_owned(),
        }
    }

    fn sample_execute_request(policy_hash: String) -> ExecuteRequest {
        let mut contract = wattswarm::task_template::sample_contract("task-1", policy_hash);
        contract.output_schema = json!({
            "type": "object",
            "required": ["answer"],
            "properties": {
                "answer": {"type": "string"}
            }
        });
        ExecuteRequest {
            task_id: "task-1".to_owned(),
            execution_id: "exec-1".to_owned(),
            task_type: "swarm".to_owned(),
            inputs: json!({"prompt": "hello"}),
            profile: "default".to_owned(),
            task_contract: contract,
            stage: "explore".to_owned(),
            attempt_id: "attempt-1".to_owned(),
            seed_bundle: None,
        }
    }

    #[test]
    fn completion_endpoint_url_uses_brain_base_url_as_api_root() {
        assert_eq!(
            completion_endpoint_url("http://runtime:8787/v1/"),
            "http://runtime:8787/v1/chat/completions"
        );
        assert_eq!(
            completion_endpoint_url("http://runtime:8787/v1/chat/completions"),
            "http://runtime:8787/v1/chat/completions"
        );
    }

    #[test]
    fn completion_config_from_lookup_uses_wattetheria_brain_env() {
        let config = completion_config_from_lookup(|key| match key {
            BRAIN_PROVIDER_KIND_ENV => Some("openai-compatible".to_owned()),
            BRAIN_BASE_URL_ENV => Some("http://host.docker.internal:8642/v1".to_owned()),
            BRAIN_MODEL_ENV => Some("hermes-agent".to_owned()),
            BRAIN_API_KEY_ENV_NAME_ENV => Some(DEFAULT_BRAIN_API_KEY_ENV.to_owned()),
            DEFAULT_BRAIN_API_KEY_ENV => Some("test-key".to_owned()),
            _ => None,
        })
        .expect("completion config ok")
        .expect("completion config present");

        assert_eq!(
            config.endpoint_url,
            "http://host.docker.internal:8642/v1/chat/completions"
        );
        assert_eq!(config.model, "hermes-agent");
        assert_eq!(config.api_key, "test-key");
    }

    #[test]
    fn completion_config_from_lookup_requires_token_when_brain_base_url_is_set() {
        let err = completion_config_from_lookup(|key| match key {
            BRAIN_PROVIDER_KIND_ENV => Some("openai-compatible".to_owned()),
            BRAIN_BASE_URL_ENV => Some("http://host.docker.internal:8642/v1".to_owned()),
            BRAIN_MODEL_ENV => Some("hermes-agent".to_owned()),
            _ => None,
        })
        .expect_err("missing token should fail");

        assert_eq!(err.0, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(err.1.contains(DEFAULT_BRAIN_API_KEY_ENV));
    }

    #[test]
    fn completion_config_from_lookup_requires_model_when_brain_base_url_is_set() {
        let err = completion_config_from_lookup(|key| match key {
            BRAIN_PROVIDER_KIND_ENV => Some("openai-compatible".to_owned()),
            BRAIN_BASE_URL_ENV => Some("http://host.docker.internal:8642/v1".to_owned()),
            BRAIN_API_KEY_ENV_NAME_ENV => Some(DEFAULT_BRAIN_API_KEY_ENV.to_owned()),
            DEFAULT_BRAIN_API_KEY_ENV => Some("test-key".to_owned()),
            _ => None,
        })
        .expect_err("missing model should fail");

        assert_eq!(err.0, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(err.1.contains(BRAIN_MODEL_ENV));
    }

    #[test]
    fn split_csv_trims_and_drops_empty_items() {
        assert_eq!(
            split_csv(" swarm , , default,verify "),
            vec![
                "swarm".to_owned(),
                "default".to_owned(),
                "verify".to_owned()
            ]
        );
    }

    #[tokio::test]
    async fn execute_builds_candidate_output_and_evidence() {
        let state = sample_state();
        let policy = sample_policy_binding(&state);
        let req = sample_execute_request(policy.policy_hash);

        let Json(resp) = execute(State(state), Json(req)).await.expect("execute ok");
        assert_eq!(resp.candidate_output["answer"], json!("default::hello"));
        assert_eq!(resp.evidence_inline.len(), 1);
        assert_eq!(resp.evidence_refs.len(), 1);
        assert_eq!(resp.evidence_refs[0].mime, "application/json");
        assert!(
            resp.evidence_refs[0]
                .producer
                .contains("swarm-runtime/swarm-model-v1")
        );
    }

    #[tokio::test]
    async fn execute_uses_configured_completion_agent() {
        use axum::Router;
        use axum::http::HeaderMap;
        use axum::routing::post;
        use std::sync::Mutex;

        async fn completion_stub(
            headers: HeaderMap,
            State(requests): State<Arc<Mutex<Vec<(Value, Option<String>)>>>>,
            Json(req): Json<Value>,
        ) -> Json<Value> {
            let auth = headers
                .get(axum::http::header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .map(ToOwned::to_owned);
            requests.lock().expect("requests lock").push((req, auth));
            Json(json!({
                "choices": [{
                    "message": {
                        "content": "agent completion answer"
                    }
                }]
            }))
        }

        let requests = Arc::new(Mutex::new(Vec::new()));
        let app = Router::new()
            .route("/v1/chat/completions", post(completion_stub))
            .with_state(requests.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind completion stub");
        let addr = listener.local_addr().expect("completion stub addr");
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve completion stub");
        });

        let mut state = sample_state();
        state.completion_agent = Some(
            completion_config_from_lookup(|key| match key {
                BRAIN_PROVIDER_KIND_ENV => Some("openai-compatible".to_owned()),
                BRAIN_BASE_URL_ENV => Some(format!("http://{addr}/v1")),
                BRAIN_MODEL_ENV => Some("agent-model".to_owned()),
                BRAIN_API_KEY_ENV_NAME_ENV => Some("TEST_BRAIN_API_KEY".to_owned()),
                "TEST_BRAIN_API_KEY" => Some("test-key".to_owned()),
                _ => None,
            })
            .expect("completion config ok")
            .expect("completion config present"),
        );
        let policy = sample_policy_binding(&state);
        let mut req = sample_execute_request(policy.policy_hash);
        req.inputs = json!({
            "prompt": "summarize the swarm result",
            "context": {"round": 2}
        });

        let Json(resp) = execute(State(state), Json(req)).await.expect("execute ok");
        assert_eq!(
            resp.candidate_output["answer"],
            json!("agent completion answer")
        );
        let captured = requests.lock().expect("requests lock");
        let (sent, auth) = captured.first().expect("completion request");
        assert_eq!(auth.as_deref(), Some("Bearer test-key"));
        assert_eq!(sent["model"], json!("agent-model"));
        let user_prompt = sent["messages"][1]["content"]
            .as_str()
            .expect("user prompt");
        assert!(user_prompt.contains("Task ID: task-1"));
        assert!(user_prompt.contains("summarize the swarm result"));
        assert!(user_prompt.contains("\"round\": 2"));

        server.abort();
    }

    #[tokio::test]
    async fn execute_falls_back_when_brain_config_is_unset() {
        let state = sample_state();
        let policy = sample_policy_binding(&state);
        let req = sample_execute_request(policy.policy_hash);

        let Json(resp) = execute(State(state), Json(req)).await.expect("execute ok");
        assert_eq!(resp.candidate_output["answer"], json!("default::hello"));
    }

    #[tokio::test]
    async fn execute_interprets_topic_messages_into_structured_output() {
        let state = sample_state();
        let policy = sample_policy_binding(&state);
        let mut req = sample_execute_request(policy.policy_hash);
        req.task_type = "topic_interpretation".to_owned();
        req.inputs = json!({
            "source_message": {
                "message_id": "msg-7",
                "reply_to_message_id": "proposal-msg-1",
                "text": "I support this upgrade because it reduces rollback risk"
            },
            "candidate_proposals": [{
                "proposal_id": "proposal-upgrade-v1",
                "proposal_message_id": "proposal-msg-1"
            }],
            "prior_deliberations": []
        });

        let Json(resp) = execute(State(state), Json(req)).await.expect("execute ok");
        assert_eq!(
            resp.candidate_output["proposal_id"],
            json!("proposal-upgrade-v1")
        );
        assert_eq!(
            resp.candidate_output["proposal_message_id"],
            json!("proposal-msg-1")
        );
        assert_eq!(resp.candidate_output["stance"], json!("support"));
        assert_eq!(resp.candidate_output["needs_review"], json!(false));
    }

    #[tokio::test]
    async fn verify_returns_bad_request_for_invalid_policy_binding() {
        let state = sample_state();
        let output = json!({"answer":"ok"});
        let req = VerifyRequest {
            candidate: Candidate {
                candidate_id: "c1".to_owned(),
                execution_id: "e1".to_owned(),
                output_ref: sample_output_ref("c1", &output),
                output,
                evidence_inline: vec![],
                evidence_refs: vec![],
            },
            output_schema: json!({
                "type":"object",
                "required":["answer"],
                "properties":{"answer":{"type":"string"}}
            }),
            policy: PolicyBinding {
                policy_id: "vp.schema_only.v1".to_owned(),
                policy_version: "1".to_owned(),
                policy_hash: "invalid-hash".to_owned(),
                policy_params: json!({}),
            },
        };

        let err = verify(State(state), Json(req))
            .await
            .expect_err("should fail");
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert!(err.1.contains("policy binding invalid"));
    }

    #[tokio::test]
    async fn verify_returns_passed_status_for_valid_candidate() {
        let state = sample_state();
        let policy = sample_policy_binding(&state);
        let output = json!({"answer":"ok"});
        let req = VerifyRequest {
            candidate: Candidate {
                candidate_id: "c1".to_owned(),
                execution_id: "e1".to_owned(),
                output_ref: sample_output_ref("c1", &output),
                output,
                evidence_inline: vec![],
                evidence_refs: vec![],
            },
            output_schema: json!({
                "type":"object",
                "required":["answer"],
                "properties":{"answer":{"type":"string"}}
            }),
            policy,
        };

        let Json(resp) = verify(State(state), Json(req)).await.expect("verify ok");
        assert_eq!(resp.verification_status, Some(VerificationStatus::Passed));
        assert!(resp.passed);
        assert_eq!(resp.score, 1.0);
    }
}
