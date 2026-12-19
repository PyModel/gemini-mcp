//! Live `ProcessQuery` HTTP/2 turn execution with OAuth token refresh & `401` eviction retry,
//! single-deadline budget enforcement, centralized multi-account failover & downgrade backoff,
//! tool-choice & structured-output validation, and telemetry/audit integration.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use serde_json::{Value, json};

pub(crate) use crate::gateway::account_meta::{
    record_account_turn_failure, record_account_turn_failure_for_model,
};
use crate::gateway::accounts::AccountManager;
use crate::gateway::environment::EnvSnapshot;
use crate::gateway::error::GatewayFault;
use crate::gateway::failover_select::FailedAttemptRetention;
use crate::gateway::idle_selector::{IdleFacts, IdleProgressTracker, select_idle_deadline};
pub use crate::gateway::image_gen::{
    GeneratedImage, MAX_GENERATED_IMAGE_BYTES, execute_image_generation,
    validate_generated_image_url,
};
use crate::gateway::media_turn::{
    BackgroundCleanupGuard, ConversationCleanupGuard, DEFAULT_CLEANUP_TIMEOUT,
    scan_remaining_frames_for_conv_id,
};
use crate::gateway::media_upload::{ResolvedAttachments, is_stale_blob_rejection};
use crate::gateway::native_tool_diag::{NativeToolMode, NativeToolTurnTracker};
use crate::gateway::output_recovery::{
    append_structured_output_recovery, should_retry_same_account_output,
};
use crate::gateway::pool::AccountPool;
pub(crate) use crate::gateway::provider_pool::{
    CandidateAccount, OpenedCandidateStream, OutputVerifyInput, StreamOpenContext,
    StreamOpenFailure, TurnWireBudget, UpstreamLogCtx, extract_grpc_message, extract_grpc_status,
    extract_grpc_status_strict, map_grpc_status_with_message, open_h2_with_token_retry,
    open_h2_with_token_retry_bytes, open_h2_with_token_retry_stream, open_streaming_candidate,
    record_account_turn_success, remaining_budget, resolve_access_token,
    resolve_post_text_idle_timeout, send_h2_with_token_retry, should_failover_fault,
    upload_turn_media_for_candidate_detailed, verify_native_output, wait_acquire_account_slot,
};
use crate::gateway::request_timings::{RequestTimings, elapsed_ms};
use crate::gateway::snapshot_identity::{SnapshotTracker, SnapshotUpdate};
use crate::gateway::state::StateStore;
use crate::gateway::streaming_format::ThoughtAccumulator;
use crate::gateway::telemetry::TelemetryStore;
use crate::gateway::transport_recovery::{
    UnaryTransportAction, apply_native_tool_metadata, build_unary_wire_for_attempt,
    downgrade_backoff_wait, flush_account_rotated_token, handle_unary_transport_fault,
    is_transient_transport_fault, maybe_retry_open_transport, salvage_or_verify_output,
};
pub use crate::gateway::turn_finalize::{ExecutionOutcome, TurnExecutionError, UpstreamEndpoints};
pub(crate) use crate::gateway::turn_finalize::{
    drain_and_verify_unary_trailers, finalize_turn_result, prepare_chat_turn,
    record_completed_turn_account,
};
use crate::openai::contract::{NormalizedChatRequest, ToolChoice};
use crate::openai::tool_nonce::{
    MAX_CODE_EXEC_MARKER_BYTES, ToolDriftCheck, ToolDriftReason, build_tool_drift_retry_prompt,
    contains_builtin_code_exec_from, detect_tool_drift_reason, extract_nonce_tool_calls,
    has_caller_result_after_closed_tool_calls, strip_builtin_code_exec_tail,
};
use crate::openai::tool_repair::{
    build_tool_malformed_retry_prompt, has_unclosed_tool_envelope, is_recoverable_tool_fault,
};
use crate::wire::protobuf::MAX_MESSAGE_BYTES;
use crate::wire::robin::{decode_grpc_frames_bytes, decode_process_query_frame};
use crate::wire::transport::H2ChunkPoll;

/// Once `model_fields.19 == 2` signals candidate completion, wait briefly for `f1003.f2` / trailers.
pub(crate) const CANDIDATE_FINISH_IDLE_TIMEOUT: Duration = Duration::from_millis(500);
/// Bounded trailer-drain window after receiving an explicit `f1003.f2` completion frame (`A-002`).
pub(crate) const TERMINAL_TRAILER_DRAIN_TIMEOUT: Duration = Duration::from_millis(1_500);
/// Short backoff schedule for single-account transient downgrade `429` retries (`A-013`).
const DOWNGRADE_BACKOFF_SECS: [u64; 2] = [4, 9];
/// Shorter backoff schedule for single-account transient `MODEL_DOWNGRADE_REJECTED` retries.
const MODEL_DOWNGRADE_BACKOFF_SECS: [u64; 2] = [2, 5];

mod turn;

pub use turn::execute_chat_turn;
