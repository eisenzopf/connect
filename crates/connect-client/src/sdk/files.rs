//! Files of a Conversation over the application HTTP operations.
//!
//! Every function is one request. A caller who got no answer to a change
//! repeats it under the same operation ID; nothing here repeats or waits.
//! A read can be answered `capacity-exceeded` while the server checks
//! another file of the tenant: the caller repeats that same call.
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use connect_protocol::{
    attachments::ArtifactLink, messages::MessageAudience, Artifact, ArtifactChunk,
    Operation as ApplicationCommand, Outcome,
};

/// What `begin_file` announces. The bytes follow by `append_file` or `upload_file`.
#[derive(Clone, Debug)]
pub struct BeginFile {
    pub name: String,
    pub media_type: String,
    pub size: u64,
    pub sha256: String,
    pub to: MessageAudience,
    pub expires_at: Option<i64>,
}

fn artifact(outcome: Outcome) -> Option<Artifact> {
    match outcome {
        Outcome::Artifact(value) => Some(value),
        _ => None,
    }
}
fn chunk(outcome: Outcome) -> Option<ArtifactChunk> {
    match outcome {
        Outcome::ArtifactChunk(value) => Some(value),
        _ => None,
    }
}
fn link(outcome: Outcome) -> Option<ArtifactLink> {
    match outcome {
        Outcome::ArtifactLink(value) => Some(value),
        _ => None,
    }
}

impl Conversation {
    fn cid(&self) -> String {
        self.id().as_str().into()
    }
    pub async fn begin_file(&self, input: BeginFile, options: MutationOptions) -> Result<Artifact> {
        let conversation_id = self.cid();
        self.client()
            .application_change(
                options,
                |request_id| ApplicationCommand::ArtifactBegin {
                    to: input.to,
                    request_id,
                    conversation_id,
                    name: input.name,
                    media_type: input.media_type,
                    size: input.size,
                    sha256: input.sha256,
                    expires_at: input.expires_at,
                },
                artifact,
            )
            .await
    }
    /// The bytes travel as base64 in the operation. The server states the
    /// largest chunk (`limits.artifact_chunk_bytes`, 32 KiB unless set) and
    /// refuses a larger one; only more than 1 MiB, which no server accepts,
    /// is not sent.
    pub async fn append_file(
        &self,
        file_id: &str,
        offset: u64,
        data: &[u8],
        options: MutationOptions,
    ) -> Result<Artifact> {
        let conversation_id = self.cid();
        let bounded = !data.is_empty() && data.len() <= crate::application::MAX_CHUNK;
        let data = if bounded {
            STANDARD.encode(data)
        } else {
            String::new()
        };
        let operation = |request_id| ApplicationCommand::ArtifactAppend {
            request_id,
            conversation_id,
            artifact_id: file_id.into(),
            offset,
            data,
        };
        if !bounded {
            return Err(unsent(operation, &options));
        }
        self.client()
            .application_change(options, operation, artifact)
            .await
    }
    pub async fn finish_file(&self, file_id: &str, options: MutationOptions) -> Result<Artifact> {
        let conversation_id = self.cid();
        self.client()
            .application_change(
                options,
                |request_id| ApplicationCommand::ArtifactFinish {
                    request_id,
                    conversation_id,
                    artifact_id: file_id.into(),
                },
                artifact,
            )
            .await
    }
    pub async fn read_file(
        &self,
        file_id: &str,
        offset: u64,
        limit: u32,
        options: RequestOptions,
    ) -> Result<ArtifactChunk> {
        let operation = ApplicationCommand::ArtifactGet {
            conversation_id: self.cid(),
            artifact_id: file_id.into(),
            offset,
            limit,
        };
        self.client()
            .application_read(operation, options, chunk)
            .await
    }
    pub async fn inspect_file(&self, file_id: &str, options: RequestOptions) -> Result<Artifact> {
        let operation = ApplicationCommand::ArtifactInspect {
            conversation_id: self.cid(),
            artifact_id: file_id.into(),
        };
        self.client()
            .application_read(operation, options, artifact)
            .await
    }
    /// `expires_in` is in seconds. The link is a secret of its holder.
    pub async fn issue_file_upload_link(
        &self,
        file_id: &str,
        expires_in: u32,
        options: RequestOptions,
    ) -> Result<ArtifactLink> {
        let operation = ApplicationCommand::ArtifactUploadLink {
            conversation_id: self.cid(),
            artifact_id: file_id.into(),
            expires_in,
        };
        self.client()
            .application_read(operation, options, link)
            .await
    }
    /// `expires_in` is in seconds. The link is a secret of its holder.
    pub async fn issue_file_download_link(
        &self,
        file_id: &str,
        message_id: MessageId,
        expires_in: u32,
        options: RequestOptions,
    ) -> Result<ArtifactLink> {
        let operation = ApplicationCommand::ArtifactDownloadLink {
            conversation_id: self.cid(),
            artifact_id: file_id.into(),
            message_id: message_id.into(),
            expires_in,
        };
        self.client()
            .application_read(operation, options, link)
            .await
    }
    /// `link` is the path of an issued link. It is sent and never kept or printed.
    pub async fn read_file_by_link(
        &self,
        file_id: &str,
        link: &str,
        offset: u64,
        limit: u32,
        options: RequestOptions,
    ) -> Result<ArtifactChunk> {
        let operation = ApplicationCommand::ArtifactLinkGet {
            conversation_id: self.cid(),
            artifact_id: file_id.into(),
            link: link.into(),
            offset,
            limit,
        };
        self.client()
            .application_read(operation, options, chunk)
            .await
    }
    /// `link` is the path of an issued link. Sized as `append_file`.
    pub async fn append_file_by_link(
        &self,
        file_id: &str,
        link: &str,
        offset: u64,
        data: &[u8],
        options: MutationOptions,
    ) -> Result<Artifact> {
        let conversation_id = self.cid();
        let bounded = !data.is_empty() && data.len() <= crate::application::MAX_CHUNK;
        let data = if bounded {
            STANDARD.encode(data)
        } else {
            String::new()
        };
        let operation = |request_id| ApplicationCommand::ArtifactLinkAppend {
            request_id,
            conversation_id,
            artifact_id: file_id.into(),
            link: link.into(),
            offset,
            data,
        };
        if !bounded {
            return Err(unsent(operation, &options));
        }
        self.client()
            .application_change(options, operation, artifact)
            .await
    }
    pub async fn delete_file(&self, file_id: &str, options: MutationOptions) -> Result<Artifact> {
        let conversation_id = self.cid();
        self.client()
            .application_change(
                options,
                |request_id| ApplicationCommand::ArtifactDelete {
                    request_id,
                    conversation_id,
                    artifact_id: file_id.into(),
                },
                artifact,
            )
            .await
    }
    /// One chunk of raw bytes from the file's byte route, at most 1 MiB.
    pub async fn download_file(
        &self,
        file_id: &str,
        offset: u64,
        limit: u32,
        options: RequestOptions,
    ) -> Result<FileBytes> {
        self.client()
            .application_download(self.id(), file_id, None, offset, limit, options)
            .await
    }
    /// One chunk of raw bytes to the file's byte route, at most 1 MiB.
    pub async fn upload_file(
        &self,
        file_id: &str,
        offset: u64,
        data: Vec<u8>,
        options: MutationOptions,
    ) -> Result<Artifact> {
        self.upload(file_id, None, offset, data, options).await
    }
    /// As `download_file`, on the byte route of an issued download link.
    pub async fn download_file_by_link(
        &self,
        link: &ArtifactLink,
        offset: u64,
        limit: u32,
        options: RequestOptions,
    ) -> Result<FileBytes> {
        self.client()
            .application_download(
                self.id(),
                &link.artifact_id,
                Some(link),
                offset,
                limit,
                options,
            )
            .await
    }
    /// As `upload_file`, on the byte route of an issued upload link.
    pub async fn upload_file_by_link(
        &self,
        link: &ArtifactLink,
        offset: u64,
        data: Vec<u8>,
        options: MutationOptions,
    ) -> Result<Artifact> {
        self.upload(&link.artifact_id, Some(link), offset, data, options)
            .await
    }
    async fn upload(
        &self,
        file_id: &str,
        link: Option<&ArtifactLink>,
        offset: u64,
        data: Vec<u8>,
        options: MutationOptions,
    ) -> Result<Artifact> {
        let unwanted = options.extensions.as_ref().is_some_and(|e| !e.is_empty());
        let data = if unwanted { Vec::new() } else { data };
        let outcome = self
            .client()
            .application_upload(
                self.id(),
                file_id,
                link,
                offset,
                data,
                &options.operation_id,
                options.request,
            )
            .await?;
        artifact(outcome).ok_or_else(|| Error::local(ErrorKind::Protocol))
    }
}

/// The refusal of a change whose input cannot form a request: nothing sent.
fn unsent(build: impl FnOnce(String) -> ApplicationCommand, options: &MutationOptions) -> Error {
    let operation = build(options.operation_id.as_str().into());
    Error::request(
        ErrorKind::Validation,
        Some(&OperationKey {
            operation_id: options.operation_id.clone(),
            command: operation.name().into(),
            scope: OperationScope {
                conversation_id: operation.conversation_id().and_then(|id| id.parse().ok()),
                ..Default::default()
            },
        }),
        false,
    )
}
