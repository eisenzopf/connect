//! Actual signed native capability IO with bounded QUIC receive credit.
use super::*;
use rvoip_auth_core::sig9421::{
    ResolvedVerificationKey, Sig9421Signer, Sig9421Verifier, SignatureVerificationContext,
    StaticKeyResolver,
};
use rvoip_uctp::v2::{Envelope, MAX_ENVELOPE_BYTES, RAW_QUIC_ALPN};
use std::sync::Arc;

pub(super) const WINDOW: u32 = 4096;
pub(crate) struct NativePeer {
    _endpoint: quinn::Endpoint,
    connection: quinn::Connection,
    writer: quinn::SendStream,
    pub(super) reader: quinn::RecvStream,
    signer: Sig9421Signer,
    verifier: Sig9421Verifier,
    verification: SignatureVerificationContext,
    expires_at: i64,
    session_token: String,
}
impl NativePeer {
    pub(super) async fn control(&mut self) -> Envelope {
        for _ in 0..128 {
            let frame = self.frame(None).await;
            if !matches!(
                frame.kind(),
                "connection.ready" | "stream.opened" | "stream.closed" | "connection.quality"
            ) {
                return frame;
            }
        }
        panic!("missing control behind lifecycle hints");
    }
    pub(crate) async fn send_keepalive(&mut self) -> String {
        let request = envelope(
            "auth.keepalive",
            json!({"session_token":self.session_token}),
        );
        let id = request["id"].as_str().unwrap().to_owned();
        self.send(request, true).await;
        id
    }
    pub(crate) async fn barrier(&mut self) {
        let id = self.send_keepalive().await;
        let frame = self.control().await;
        assert_eq!(frame.kind(), "ack");
        assert_eq!(frame.original()["in_reply_to"], id);
    }
    pub(crate) async fn native(&mut self, cid: &str) {
        let capabilities = json!({"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"});
        let scoped = |mut frame: Value| {
            frame["cid"] = json!(cid);
            frame["sid"] = json!("native-session");
            frame["connid"] = json!("capability-slow");
            frame["operation_id"] = json!("capability-slow-offer");
            frame
        };
        let mut offer = scoped(envelope(
            "connection.offer",
            json!({"substrate":"quic","capabilities":capabilities,"streams_offered":[{"id":"capability-slow-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]}),
        ));
        offer["expected_revision"] = json!(0);
        self.send(offer, true).await;
        let admitted = self.control().await;
        assert_eq!(
            admitted.kind(),
            "connection.answer",
            "{:?}",
            admitted.original()
        );
        let request = self.control().await;
        assert_eq!(request.kind(), "connection.offer");
        for field in ["cid", "sid", "connid", "operation_id"] {
            assert_eq!(
                request.original()[field],
                scoped(envelope("auth.keepalive", json!({})))[field]
            );
        }
        let p = &request.original()["payload"];
        let streams=p["substrate_setup"]["streams"].as_array().unwrap().iter().map(|s|json!({"id":s["strm_id"],"kind":s["kind"],"direction":match s["direction"].as_str().unwrap(){"sendonly"=>"recvonly","recvonly"=>"sendonly",_=>"sendrecv"},"codec":s["codec"]})).collect::<Vec<_>>();
        let mut answer = scoped(envelope(
            "connection.answer",
            json!({"by_participant":p["by_participant"],"substrate":"quic","capabilities":capabilities,"streams_answered":streams,"substrate_setup":p["substrate_setup"]}),
        ));
        answer["in_reply_to"] = json!(request.id());
        self.send(answer, true).await;
        self.barrier().await;
    }
}

fn envelope(kind: &str, payload: Value) -> Value {
    json!({"v":2,"type":kind,"id":format!("env_{}",uuid::Uuid::new_v4().simple()),"ts":chrono::Utc::now(),"payload":payload})
}
impl Drop for NativePeer {
    fn drop(&mut self) {
        self.connection
            .close(0u32.into(), b"capability fixture complete");
    }
}
impl NativePeer {
    pub(crate) async fn open(config: &CanonicalClientConfig) -> Self {
        Self::with_receive_window(config, WINDOW).await
    }
    pub(crate) async fn with_receive_window(config: &CanonicalClientConfig, window: u32) -> Self {
        config.validate().unwrap();
        let _ = rustls::crypto::ring::default_provider().install_default();
        let secret = std::fs::read(&config.signing_private_key).unwrap();
        let signer = match config.signing_algorithm.as_str() {
            "EdDSA" => Sig9421Signer::ed25519(&config.signing_key_id, &secret),
            "ES256" => Sig9421Signer::es256(&config.signing_key_id, &secret),
            _ => panic!("fixture signing algorithm"),
        }
        .unwrap();
        let verification =
            SignatureVerificationContext::new("connect-server", config.server_key_id.clone())
                .unwrap();
        let mut keys = StaticKeyResolver::new();
        keys.insert_contextual(
            &verification,
            &config.server_key_id,
            ResolvedVerificationKey {
                public_key: std::fs::read(&config.server_public_key).unwrap(),
                algorithm: config.server_algorithm.clone(),
                not_before: Some(config.server_key_not_before),
                expires_at: Some(config.server_key_expires_at),
                revoked: false,
            },
        );
        let verifier = Sig9421Verifier::new(Arc::new(keys));
        let cert = rustls::pki_types::CertificateDer::from(
            std::fs::read(&config.trust_certificate).unwrap(),
        );
        let mut tls = rvoip_uctp::substrate::dev_client_config_trusting(&cert).unwrap();
        tls.alpn_protocols = vec![RAW_QUIC_ALPN.to_vec()];
        let mut transport = quinn::TransportConfig::default();
        transport.datagram_receive_buffer_size(Some(64 * 1024));
        transport.datagram_send_buffer_size(64 * 1024);
        transport.stream_receive_window(window.into());
        transport.receive_window(window.into());
        transport.max_concurrent_bidi_streams(0u32.into());
        transport.max_concurrent_uni_streams(0u32.into());
        transport.max_idle_timeout(Some(Duration::from_secs(30).try_into().unwrap()));
        let mut client = quinn::ClientConfig::new(Arc::new(
            quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap(),
        ));
        client.transport_config(Arc::new(transport));
        let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        endpoint.set_default_client_config(client);
        let connection = tokio::time::timeout(
            Duration::from_secs(5),
            endpoint
                .connect(config.endpoint, &config.server_name)
                .unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
        let (writer, reader) = connection.open_bi().await.unwrap();
        let mut peer = Self {
            _endpoint: endpoint,
            connection,
            writer,
            reader,
            signer,
            verifier,
            verification,
            expires_at: 0,
            session_token: String::new(),
        };
        let hello = envelope(
            "auth.hello",
            json!({"device":{"id":config.device_id,"kind":config.device_kind,"platform":config.device_platform,"sdk_version":"gate6-capability-quic-fixture"},"auth_methods":["bearer"],"application_profiles":["connect/2"]}),
        );
        peer.send(hello.clone(), false).await;
        let challenge = peer.frame(None).await;
        assert_eq!(challenge.kind(), "auth.challenge");
        assert_eq!(challenge.original()["in_reply_to"], hello["id"]);
        assert!(challenge.original()["payload"]["accepted_methods"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "bearer"));
        assert!(
            challenge.original()["payload"]["server_capabilities"]["application_profiles"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v == "connect/2")
        );
        let mut response = envelope(
            "auth.response",
            json!({"method":"bearer","credential":config.credential}),
        );
        response["in_reply_to"] = json!(challenge.id());
        peer.send(response.clone(), true).await;
        let session = peer.frame(None).await;
        assert_eq!(session.kind(), "auth.session");
        assert_eq!(session.original()["in_reply_to"], response["id"]);
        assert_eq!(
            session.original()["payload"]["identity_id"],
            config.identity_id
        );
        assert_eq!(
            session.original()["payload"]["application_profile"],
            "connect/2"
        );
        assert_eq!(session.original()["payload"]["assurance"], "identified");
        peer.session_token = session.original()["payload"]["session_token"]
            .as_str()
            .unwrap()
            .to_owned();
        peer.expires_at = chrono::DateTime::parse_from_rfc3339(
            session.original()["payload"]["expires_at"]
                .as_str()
                .unwrap(),
        )
        .unwrap()
        .timestamp();
        assert!(peer.expires_at > chrono::Utc::now().timestamp());
        peer
    }
    async fn send(&mut self, value: Value, signed: bool) {
        let checked = Envelope::from_value(if signed {
            self.signer.sign(&value).unwrap()
        } else {
            value
        })
        .unwrap();
        let bytes = serde_json::to_vec(checked.original()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            self.writer
                .write_all(&(bytes.len() as u32).to_be_bytes())
                .await
                .unwrap();
            self.writer.write_all(&bytes).await.unwrap();
        })
        .await
        .unwrap();
    }
    pub(super) async fn prefix(&mut self) -> usize {
        let mut size = [0; 4];
        tokio::time::timeout(Duration::from_secs(5), self.reader.read_exact(&mut size))
            .await
            .unwrap()
            .unwrap();
        let size = u32::from_be_bytes(size) as usize;
        assert!((1..=MAX_ENVELOPE_BYTES).contains(&size));
        size
    }
    pub(super) async fn frame(&mut self, size: Option<usize>) -> Envelope {
        let size = match size {
            Some(size) => size,
            None => self.prefix().await,
        };
        let mut bytes = vec![0; size];
        tokio::time::timeout(Duration::from_secs(5), self.reader.read_exact(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        let frame = Envelope::parse(&bytes).unwrap();
        self.verifier
            .verify_with_context(frame.original(), &self.verification)
            .await
            .unwrap();
        frame
    }
    pub(crate) async fn pause_on_dtmf(mut self) -> (Self, String) {
        // Keep unrelated hints/control flowing. Stop only after reading the
        // actual DTMF frame ID, leaving more body bytes than remaining credit.
        for _ in 0..128 {
            let size = self.prefix().await;
            let head = size.min(192);
            let mut bytes = vec![0; head];
            tokio::time::timeout(Duration::from_secs(5), self.reader.read_exact(&mut bytes))
                .await
                .unwrap()
                .unwrap();
            let id = std::str::from_utf8(&bytes)
                .ok()
                .and_then(|s| s.split_once("\"id\":\"").map(|(_, rest)| rest))
                .and_then(|s| s.split_once('"').map(|(id, _)| id.to_owned()));
            if let Some(id) = id.filter(|id| id.starts_with("dtmf_")) {
                assert!(
                    size > 256 + head + 4,
                    "DTMF must exceed all available receive credit"
                );
                return (self, id);
            }
            bytes.resize(size, 0);
            tokio::time::timeout(
                Duration::from_secs(5),
                self.reader.read_exact(&mut bytes[head..]),
            )
            .await
            .unwrap()
            .unwrap();
            let frame = Envelope::parse(&bytes).unwrap();
            self.verifier
                .verify_with_context(frame.original(), &self.verification)
                .await
                .unwrap();
            assert_ne!(
                frame.kind(),
                "dtmf.received",
                "DTMF frame ID was not in its bounded prefix"
            );
            eprintln!("drained {} before controlled partial DTMF", frame.kind());
        }
        panic!("DTMF missing behind bounded control frames")
    }
}
