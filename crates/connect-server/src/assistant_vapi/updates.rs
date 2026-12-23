//! Serialized updates use this owned socket and leave independent receipts.
//! The job that owns the socket goes on with its own work: it sends the new
//! content when asked and watches for the provider's exact answer.
use super::*;

/// Longest wait for the provider to repeat the new content.
const ANSWER: Duration = Duration::from_secs(5);

/// New content on its way to the provider, held by the owner of the socket.
pub(super) struct Sending {
    /// The rights to the new content and to everything sent before it.
    read: Option<AssistantProviderContextRead>,
    content: String,
    truncated: Arc<AtomicBool>,
    answer: Option<oneshot::Sender<Result<String>>>,
}
impl Sending {
    /// The message to send now, or nothing when a right to it is gone. The
    /// caller keeps the read, or an installed route that covers the content.
    pub(super) fn take(&mut self) -> Option<(Message, AssistantProviderContextRead)> {
        match self.read.take() {
            Some(read) if read.current() => {
                Some((initialization::system_message(&self.content), read))
            }
            _ => {
                self.finish(Err(Error::forbidden()));
                None
            }
        }
    }
    /// Look at one provider event. True once its answer is complete.
    pub(super) fn observe(&mut self, text: &str) -> Result<bool> {
        let mut truncated = false;
        let body = initialization::repeated(text, &self.content, &mut truncated)?;
        if truncated {
            self.truncated.store(true, Ordering::Release);
        }
        let Some(body) = body else {
            return Ok(false);
        };
        self.finish(Ok(body));
        Ok(true)
    }
    /// The socket cannot answer any more, or its owner stops.
    pub(super) fn finish(&mut self, answer: Result<String>) {
        if let Some(waiting) = self.answer.take() {
            let _ = waiting.send(answer);
        }
    }
}
/// How an update reaches the socket. It closes when the owner stops.
pub(super) type Wire = mpsc::Sender<Sending>;
pub(super) async fn process(
    service: &Arc<Service>,
    context: &AssistantProviderContext,
    applied: &Arc<AssistantProviderApplied>,
    wire: &Wire,
    stop: &CancellationToken,
    status: &watch::Sender<AssistantVapiStatus>,
    ended: &AtomicBool,
    request: UpdateRequest,
) -> Result<()> {
    if request.reply.is_closed() {
        return Ok(());
    }
    let (result, fatal) = apply(
        service,
        context,
        applied,
        wire,
        stop,
        status,
        ended,
        &request.operation_id,
    )
    .await;
    let problem = result.as_ref().err().cloned();
    let _ = request.reply.send(result);
    if fatal {
        Err(problem.unwrap_or_else(|| problem_error("provider-context-stopped")))
    } else {
        status.send_replace(AssistantVapiStatus::ContextReady);
        Ok(())
    }
}
async fn not_exported(
    service: &Arc<Service>,
    update: &Arc<connect_store::AssistantProviderUpdate>,
    error: Error,
) -> (Result<String>, bool) {
    let result = retry(|| {
        let s = service.store.clone();
        let u = update.clone();
        move || s.record_native_assistant_update_rejected(&u.not_exported())
    })
    .await;
    match result {
        Ok(()) => (Err(error), false),
        Err(record) => (Err(record), true),
    }
}
async fn apply(
    service: &Arc<Service>,
    context: &AssistantProviderContext,
    applied: &Arc<AssistantProviderApplied>,
    wire: &Wire,
    stop: &CancellationToken,
    status: &watch::Sender<AssistantVapiStatus>,
    ended: &AtomicBool,
    operation_id: &str,
) -> (Result<String>, bool) {
    let prepared = retry(|| {
        let s = service.clone();
        let c = context.clone();
        let p = applied.clone();
        let operation = operation_id.to_owned();
        move || {
            let read = s.try_assistant_memory_read(&c, &p)?;
            s.prepare_assistant_update(&operation, &c, &p, read)
        }
    })
    .await;
    let update = match prepared {
        Ok(update) => Arc::new(update),
        Err(error) => return (Err(error), false),
    };
    let state = retry(|| {
        let s = service.store.clone();
        let u = update.clone();
        move || s.native_assistant_update_status(&u)
    })
    .await;
    let state = match state {
        Ok(state) => state,
        Err(error) => return (Err(error), true),
    };
    if state.state == "delivered" {
        return (Ok(update.delivery_id().into()), false);
    }
    if state.state != "pending" || state.export_started {
        return (
            Err(problem_error("reconciliation-required")),
            state.export_started,
        );
    }
    if stop.is_cancelled() || wire.is_closed() {
        return not_exported(service, &update, problem_error("cancelled")).await;
    }
    let selected = retry(|| {
        let s = service.clone();
        let u = update.clone();
        let p = applied.clone();
        move || s.try_assistant_update_read(&u, &p)
    })
    .await;
    let selected = match selected {
        Ok(read) => read,
        Err(error) => return not_exported(service, &update, error).await,
    };
    let content = match selected.context_json() {
        Ok(body) => body.to_owned(),
        Err(error) => {
            drop(selected);
            return not_exported(service, &update, error).await;
        }
    };
    let original_cutoff = selected.expires_at();
    drop(selected);
    // From here the installed audio also depends on the new content.
    if let Err(error) = applied.sending(&update) {
        return not_exported(service, &update, error).await;
    }
    // Retry only pre-reservation admission, under the same original cutoff.
    // Once begin returns its original export, leave this loop permanently.
    let admitted = retry(|| {
        let s = service.clone();
        let u = update.clone();
        let p = applied.clone();
        let expected = content.clone();
        let (stop, wire) = (stop.clone(), wire.clone());
        move || {
            if stop.is_cancelled()
                || wire.is_closed()
                || chrono::Utc::now().timestamp() >= original_cutoff
            {
                return Err(Error::forbidden());
            }
            let mut selected = s.try_assistant_update_read(&u, &p)?;
            selected.limit(original_cutoff)?;
            if selected.context_json()? != expected {
                return Err(Error::forbidden());
            }
            s.begin_assistant_update(&u, selected)
        }
    })
    .await;
    let export = match admitted {
        Ok(admitted) => admitted,
        Err(error) => {
            let s = service.store.clone();
            let u = update.clone();
            let state = blocking(move || s.native_assistant_update_status(&u)).await;
            return match state {
                Ok(state) if !state.export_started => not_exported(service, &update, error).await,
                _ => (Err(error), true),
            };
        }
    };
    let export = Arc::new(export);
    let selected = retry(|| {
        let s = service.clone();
        let e = export.clone();
        move || s.try_assistant_begun_update_read(&e)
    })
    .await;
    let selected = match selected {
        Ok(read) => read,
        Err(error) => {
            // Original begin is durable but no socket write occurred. Retain
            // the same export receipt; never call begin or export again.
            let rejected = Arc::new(export.rejected(AssistantContextFailure::Incomplete));
            let recorded = retry(|| {
                let s = service.store.clone();
                let r = rejected.clone();
                move || s.record_native_assistant_update_rejected(&r)
            })
            .await;
            return (Err(recorded.err().unwrap_or(error)), true);
        }
    };
    status.send_replace(AssistantVapiStatus::Updating {
        delivery_id: update.delivery_id().into(),
    });
    let truncated = Arc::new(AtomicBool::new(false));
    let (answer, answered) = oneshot::channel();
    let sending = Sending {
        read: Some(selected),
        content,
        truncated: truncated.clone(),
        answer: Some(answer),
    };
    let result = match wire.try_send(sending) {
        Err(_) => Err(problem_error("cancelled")),
        Ok(()) => match tokio::time::timeout(ANSWER, answered).await {
            Ok(Ok(Ok(body))) => export.acknowledged(&body),
            Ok(Ok(Err(error))) => Err(error),
            Ok(Err(_)) => Err(problem_error("provider-context-unconfirmed")),
            Err(_) => Err(problem_error("provider-context-timeout")),
        },
    };
    match result {
        Ok(ack) => {
            let ack = Arc::new(ack);
            let recorded = retry(|| {
                let s = service.store.clone();
                let p = ack.clone();
                move || s.record_native_assistant_update_delivered(&p)
            })
            .await;
            match recorded {
                Ok(()) => (Ok(update.delivery_id().into()), false),
                Err(error) => (Err(error), true),
            }
        }
        Err(error) => {
            let recorded = if truncated.load(Ordering::Acquire) {
                let rejected = Arc::new(export.rejected(AssistantContextFailure::Truncated));
                retry(|| {
                    let s = service.store.clone();
                    let p = rejected.clone();
                    move || s.record_native_assistant_update_rejected(&p)
                })
                .await
            } else if ended.load(Ordering::Acquire) {
                let export = export.clone();
                retry(|| {
                    let s = service.store.clone();
                    let p = export.clone();
                    move || s.native_assistant_update_incomplete(&p)
                })
                .await
            } else {
                let export = export.clone();
                retry(|| {
                    let s = service.store.clone();
                    let p = export.clone();
                    move || s.native_assistant_update_uncertain(&p)
                })
                .await
            };
            (Err(recorded.err().unwrap_or(error)), true)
        }
    }
}

/// One update of a job without audio, which has nothing else to do meanwhile.
pub(super) async fn exchange(
    service: &Arc<Service>,
    context: &AssistantProviderContext,
    applied: &Arc<AssistantProviderApplied>,
    socket: &mut Socket,
    stop: &CancellationToken,
    status: &watch::Sender<AssistantVapiStatus>,
    ended: &mut bool,
    capture: &mut Option<crate::agent_observations::Capture>,
    request: UpdateRequest,
) -> Result<()> {
    let (wire, mut outbox) = mpsc::channel(1);
    let terminal = AtomicBool::new(false);
    let update = process(
        service, context, applied, &wire, stop, status, &terminal, request,
    );
    tokio::pin!(update);
    let result = loop {
        let mut sending: Sending = tokio::select! {biased;
            result = &mut update => break result,
            Some(sending) = outbox.recv() => sending,
        };
        let Some((message, read)) = sending.take() else {
            continue;
        };
        let answer = current_io(&read, async {
            socket
                .send(message)
                .await
                .map_err(|_| problem_error("provider-context-unconfirmed"))?;
            let mut truncated = false;
            let mut end = false;
            let body = initialization::acknowledge(
                socket,
                &sending.content,
                applied.provider_ref(),
                capture.as_mut(),
                &mut truncated,
                &mut end,
                stop,
            )
            .await;
            if truncated {
                sending.truncated.store(true, Ordering::Release);
            }
            if end {
                terminal.store(true, Ordering::Release);
            }
            body
        })
        .await;
        drop(read);
        sending.finish(answer);
    };
    *ended |= terminal.load(Ordering::Acquire);
    result
}
