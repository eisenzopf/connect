//! The queue and its currently published route share one data-only signal.
use super::*;
use tokio::sync::futures::OwnedNotified;

impl Queue {
    pub(super) fn new(binding: Binding, signal: Arc<Signal>) -> Self {
        Self {
            binding,
            items: VecDeque::new(),
            failed: false,
            signal,
        }
    }

    // Both locks are held. The queue cannot receive a packet, and the route
    // cannot be replaced, until this notification has captured its generation.
    pub(super) fn listen(&self) -> OwnedNotified {
        // notify_waiters reaches an already created OwnedNotified even before
        // the first poll. Never use notify_one on this shared signal.
        self.signal.changed.clone().notified_owned()
    }
}

impl Inbox {
    pub(in crate::sdk::worker) fn session_ended(
        &self,
        cid: &ConversationId,
        sid: &SessionId,
    ) -> Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::local(ErrorKind::Protocol))?;
        let mut wake = Vec::new();
        retain(&mut state, |key, queue| {
            if &key.conversation_id != cid || &key.session_id != sid {
                return true;
            }
            wake.push(queue.signal.changed.clone());
            false
        });
        drop(state);
        for changed in wake {
            changed.notify_waiters();
        }
        Ok(())
    }

    pub(in crate::sdk::worker) fn end(&self) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.ended = true;
        let queues = std::mem::take(&mut state.queues);
        state.messages = 0;
        state.bytes = 0;
        drop(state);
        for queue in queues.into_values() {
            queue.signal.changed.notify_waiters();
        }
    }

    pub(super) async fn receive(
        &self,
        cache: &std::sync::Mutex<NativeCache>,
        routes: &media_routes::Routes,
        key: &streams::StreamKey,
        options: RequestOptions,
    ) -> Result<ReceivedData> {
        options.validate()?;
        let until = tokio::time::Instant::now() + options.timeout;
        let mut original: Option<Arc<Signal>> = None;
        loop {
            if tokio::time::Instant::now() >= until {
                return Err(Error::request(ErrorKind::Deadline, None, false));
            }
            if options.signal.is_cancelled() {
                return Err(Error::request(ErrorKind::Cancelled, None, false));
            }
            let notified = {
                let cache = cache
                    .lock()
                    .map_err(|_| Error::local(ErrorKind::Protocol))?;
                let mut state = self
                    .state
                    .lock()
                    .map_err(|_| Error::local(ErrorKind::Protocol))?;
                if state.ended {
                    return Err(Error::request(ErrorKind::Cancelled, None, false));
                }
                prune(&mut state, &cache);
                let binding =
                    binding(&cache, key, false).map_err(|e| Error::request(e.kind, None, false))?;
                if original.as_ref().is_some_and(|s| !s.current()) {
                    return Err(Error::request(ErrorKind::Unsupported, None, false));
                }
                let signal = Signal::capture(routes, key, &binding)?;
                let queue = state
                    .queues
                    .entry(key.clone())
                    .or_insert_with(|| Queue::new(binding, signal));
                if queue.failed {
                    return Err(Error::request(ErrorKind::ResyncRequired, None, false));
                }
                if let Some((data, size)) = queue.items.pop_front() {
                    state.messages = state.messages.saturating_sub(1);
                    state.bytes = state.bytes.saturating_sub(size);
                    return Ok(data);
                }
                original = Some(queue.signal.clone());
                queue.listen()
            };
            tokio::select! { biased;
                _=options.signal.cancelled()=>return Err(Error::request(ErrorKind::Cancelled,None,false)),
                _=tokio::time::sleep_until(until)=>return Err(Error::request(ErrorKind::Deadline,None,false)),
                _=notified=>(),
            }
        }
    }
}
