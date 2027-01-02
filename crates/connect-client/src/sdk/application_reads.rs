//! A bounded owner for explicitly selected application HTTP work: one request
//! for one call, never repeated. A call with an operation key is a change.
use super::*;
use crate::application::{ApplicationClient, ApplicationOperation};
use connect_protocol::{Operation as ApplicationCommand, Outcome};
use tokio::sync::{mpsc, oneshot, Mutex, OwnedSemaphorePermit, Semaphore};
/// What one call asks of the application HTTP listener.
#[allow(dead_code)] // `Route` is for the administration functions.
pub(super) enum Work {
    Operation(ApplicationCommand),
    Download {
        path: String,
        offset: u64,
        limit: u32,
    },
    Route {
        method: reqwest::Method,
        path: &'static str,
        body: Vec<u8>,
    },
    Upload {
        path: String,
        request_id: String,
        offset: u64,
        data: Vec<u8>,
    },
}
#[allow(dead_code)] // `Raw` is for the administration functions.
pub(super) enum Answer {
    Outcome(Outcome),
    Raw(u16, Vec<u8>),
    Bytes(crate::application::FileBytes),
}
enum Prepared {
    Operation(ApplicationOperation),
    Download {
        path: String,
        offset: u64,
        limit: u32,
    },
    Route {
        method: reqwest::Method,
        path: &'static str,
        body: Vec<u8>,
    },
    Upload {
        path: String,
        request_id: String,
        offset: u64,
        data: Vec<u8>,
    },
}
impl Prepared {
    async fn run(
        self,
        application: &mut ApplicationClient,
        stop: CancellationToken,
    ) -> crate::Result<Answer> {
        Ok(match self {
            Self::Operation(command) => {
                Answer::Outcome(application.execute_as_given(command, stop).await?)
            }
            Self::Download {
                path,
                offset,
                limit,
            } => Answer::Bytes(
                application
                    .download_bytes(&path, offset, limit, stop)
                    .await?,
            ),
            Self::Route { method, path, body } => {
                let (status, bytes) = application.route(method, path, body, stop).await?;
                Answer::Raw(status, bytes)
            }
            Self::Upload {
                path,
                request_id,
                offset,
                data,
            } => Answer::Outcome(
                application
                    .upload_bytes(&path, &request_id, offset, data, stop)
                    .await?,
            ),
        })
    }
}
struct Read {
    command: Prepared,
    key: Option<OperationKey>,
    expires: tokio::time::Instant,
    signal: CancellationToken,
    reply: oneshot::Sender<Result<Answer>>,
    _slot: OwnedSemaphorePermit,
}
pub(super) struct OwnedReads {
    requests: mpsc::Sender<Read>,
    slots: Arc<Semaphore>,
    stop: CancellationToken,
    native_closed: Arc<lifetime::Lifetime>,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}
impl Drop for OwnedReads {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
impl OwnedReads {
    pub(super) fn start(
        mut application: ApplicationClient,
        native_closed: Arc<lifetime::Lifetime>,
    ) -> Arc<Self> {
        let (requests, mut receiver) = mpsc::channel::<Read>(16);
        let slots = Arc::new(Semaphore::new(16));
        let stop = CancellationToken::new();
        let stopping = stop.clone();
        let native = native_closed.clone();
        let task = tokio::spawn(async move {
            loop {
                let read = tokio::select! {biased;_=stopping.cancelled()=>break,read=receiver.recv()=>match read {Some(r)=>r,None=>break}};
                let key = read.key.as_ref();
                let fail = |kind, sent| Error::request(kind, key, sent);
                let result = if read.reply.is_closed() || read.signal.is_cancelled() {
                    Err(fail(ErrorKind::Cancelled, false))
                } else if native.is_closed() {
                    Err(native.error(key, false))
                } else if tokio::time::Instant::now() >= read.expires {
                    Err(fail(ErrorKind::Deadline, false))
                } else {
                    // The IO is independently disposable. No pooled socket or
                    // canonical framing/authority can be reused after cancellation.
                    // A change given up here has an unknown outcome and says so.
                    tokio::select! {biased;
                        _=stopping.cancelled()=>Err(fail(ErrorKind::Cancelled, true)),
                        _=read.signal.cancelled()=>Err(fail(ErrorKind::Cancelled, true)),
                        result=tokio::time::timeout_at(read.expires,read.command.run(&mut application,stopping.clone()))=>match result {
                            Ok(result)=>result.map_err(|e|administration::application_error(e,key)),
                            Err(_)=>Err(fail(ErrorKind::Deadline, true)),
                        }
                    }
                };
                let _ = read.reply.send(result);
            }
            receiver.close();
            while let Some(read) = receiver.recv().await {
                let _ = read
                    .reply
                    .send(Err(Error::request(ErrorKind::Cancelled, None, false)));
            }
        });
        Arc::new(Self {
            requests,
            slots,
            stop,
            native_closed,
            task: Mutex::new(Some(task)),
        })
    }
    pub(super) async fn receipts(
        &self,
        cid: &ConversationId,
        message: &MessageId,
        after: Option<String>,
        options: RequestOptions,
    ) -> Result<connect_protocol::receipts::ReceiptPage> {
        let command = ApplicationCommand::MessageReceipts {
            conversation_id: cid.as_str().into(),
            message_id: message.as_str().into(),
            after,
            limit: 100,
        };
        match self.call(command, None, options).await? {
            Outcome::MessageReceipts(page) => Ok(page),
            _ => Err(Error::request(ErrorKind::Protocol, None, false)),
        }
    }
    /// One application operation. `key` names a change by its saved request ID.
    pub(super) async fn call(
        &self,
        command: ApplicationCommand,
        key: Option<&OperationKey>,
        options: RequestOptions,
    ) -> Result<Outcome> {
        match self.submit(Work::Operation(command), key, options).await? {
            Answer::Outcome(outcome) => Ok(outcome),
            _ => Err(Error::request(ErrorKind::Protocol, key, key.is_some())),
        }
    }
    /// One request, whatever its route. Never repeated here.
    pub(super) async fn submit(
        &self,
        work: Work,
        key: Option<&OperationKey>,
        options: RequestOptions,
    ) -> Result<Answer> {
        let fail = |kind, sent| Error::request(kind, key, sent);
        options.validate().map_err(|e| fail(e.kind, false))?;
        if self.stop.is_cancelled() || options.signal.is_cancelled() {
            return Err(fail(ErrorKind::Cancelled, false));
        }
        if self.native_closed.is_closed() {
            return Err(self.native_closed.error(key, false));
        }
        let expires = tokio::time::Instant::now() + options.timeout;
        let slot = tokio::select! {biased;_=options.signal.cancelled()=>return Err(fail(ErrorKind::Cancelled,false)),result=tokio::time::timeout_at(expires,self.slots.clone().acquire_owned())=>result.map_err(|_|fail(ErrorKind::Deadline,false))?.map_err(|_|fail(ErrorKind::Cancelled,false))?};
        let permit = tokio::select! {biased;_=options.signal.cancelled()=>return Err(fail(ErrorKind::Cancelled,false)),result=tokio::time::timeout_at(expires,self.requests.reserve())=>result.map_err(|_|fail(ErrorKind::Deadline,false))?.map_err(|_|fail(ErrorKind::Cancelled,false))?};
        let command = match work {
            Work::Operation(command) => Prepared::Operation(
                ApplicationOperation::try_from(command)
                    .map_err(|e| administration::application_error(e, key))?,
            ),
            Work::Download {
                path,
                offset,
                limit,
            } => Prepared::Download {
                path,
                offset,
                limit,
            },
            Work::Route { method, path, body } => Prepared::Route { method, path, body },
            Work::Upload {
                path,
                request_id,
                offset,
                data,
            } => Prepared::Upload {
                path,
                request_id,
                offset,
                data,
            },
        };
        let (reply, response) = oneshot::channel();
        permit.send(Read {
            command,
            key: key.cloned(),
            expires,
            signal: options.signal.clone(),
            reply,
            _slot: slot,
        });
        tokio::select! {biased;_=options.signal.cancelled()=>Err(fail(ErrorKind::Cancelled,true)),result=tokio::time::timeout_at(expires,response)=>result.map_err(|_|fail(ErrorKind::Deadline,true))?.map_err(|_|fail(ErrorKind::Cancelled,true))?}
    }
    pub(super) async fn close(&self, options: RequestOptions) -> Result<()> {
        options.validate()?;
        self.stop.cancel();
        self.slots.close();
        let fail = || Error::local(ErrorKind::CleanupIncomplete);
        let expires = tokio::time::Instant::now() + options.timeout;
        let mut task = tokio::select! {biased;_=options.signal.cancelled()=>return Err(fail()),result=tokio::time::timeout_at(expires,self.task.lock())=>result.map_err(|_|fail())?};
        if let Some(job) = task.as_mut() {
            let result = tokio::select! {biased;_=options.signal.cancelled()=>return Err(fail()),result=tokio::time::timeout_at(expires,job)=>result.map_err(|_|fail())?};
            *task = None;
            result.map_err(|_| fail())?;
        }
        Ok(())
    }
}
