//! One logical generation may span several physical provider attempts.
//! Only local identifiers and bounded categories enter operational logs.

use super::{Engine, ObservabilityEvent, ObservabilityRecorder, StreamOutcome};
use std::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use zk_llm::{ChatRequest, ProviderError};

pub(super) struct GenerationTrace<'a> {
    recorder: &'a dyn ObservabilityRecorder,
    session: &'a str,
    run: &'a str,
    request: Uuid,
    started: Instant,
    finished: bool,
}

impl GenerationTrace<'_> {
    fn record(&self, action: &str, outcome: &str, code: Option<&str>) {
        let mut event = ObservabilityEvent::new("llm", action, outcome);
        event.session_id = Some(self.session.to_owned());
        event.run_id = Some(self.run.to_owned());
        event
            .attributes
            .insert("requestId".into(), self.request.to_string().into());
        if outcome != "started" {
            event.duration_ms = u64::try_from(self.started.elapsed().as_millis()).ok();
        }
        if let Some(code) = code {
            event.attributes.insert("errorCode".into(), code.into());
        }
        self.recorder.record(event);
    }

    pub(super) fn first_token(&self) {
        self.record("first_token", "ok", None);
    }

    fn finish(mut self, result: Result<&StreamOutcome, &ProviderError>) {
        self.finished = true;
        let (outcome, code) = match result {
            Err(ProviderError::Cancelled) => ("cancelled", None),
            Err(error) => ("error", Some(error.diagnostic_code())),
            Ok(stream) if stream.cancelled => ("cancelled", None),
            Ok(stream) if let Some(failure) = &stream.runtime_failure => {
                ("error", Some(failure.code()))
            }
            Ok(stream)
                if matches!(stream.last_error, Some(ProviderError::Cancelled))
                    && stream.finish.is_none() =>
            {
                ("cancelled", None)
            }
            Ok(stream) if stream.interrupted() => ("error", Some(super::RESPONSE_INTERRUPTED)),
            Ok(stream) if stream.finish.is_none() => (
                "error",
                stream
                    .last_error
                    .as_ref()
                    .map(ProviderError::diagnostic_code),
            ),
            Ok(_) => ("completed", None),
        };
        self.record("request", outcome, code);
    }
}

impl Drop for GenerationTrace<'_> {
    fn drop(&mut self) {
        if !self.finished {
            // A dropped future alone cannot establish why the owner stopped.
            self.record("request", "dropped", None);
        }
    }
}

impl Engine {
    pub(super) async fn generate(
        &self,
        session_id: &str,
        run_id: &str,
        mut outbound: ChatRequest,
        cancel: &CancellationToken,
    ) -> Result<StreamOutcome, ProviderError> {
        let trace = GenerationTrace {
            recorder: self.observability.as_ref(),
            session: session_id,
            run: run_id,
            request: Uuid::new_v4(),
            started: Instant::now(),
            finished: false,
        };
        let child_run = outbound.execution.as_mut().and_then(|owner| {
            owner.request_id = Some(trace.request);
            (owner.kind == "subAgent").then_some(run_id)
        });
        trace.record("request", "started", None);
        let result = match self.provider.chat_stream(outbound, cancel.clone()) {
            Ok(stream) => Ok(self
                .consume_stream(session_id, stream, cancel, child_run, &trace)
                .await),
            Err(error) => Err(error),
        };
        trace.finish(result.as_ref());
        result
    }
}
