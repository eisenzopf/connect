//! One real server, one real Chrome and the built browser package for a group
//! of SDK functions. The page (`fixtures/gate6-sdk-http-browser`) signs four
//! callers in through the public enrollment and runs the group's module. This
//! side serves the page, approves the enrollments as the administrator would,
//! and passes single lines between the page and the test.
use super::*;
use rcgen::PublicKeyData;
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    process::{Child, Command, Stdio},
    sync::Arc,
};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

mod availability;
mod calls;
mod contacts;
mod context;
mod conversations;
mod directory;
mod enrollment;
mod event_pages;
mod files;
mod inbox;
mod membership;
mod receipts;
mod records;
mod tasks;

/// Both browser transports. The application functions travel by HTTPS on
/// either; the signed connection beside them is the one named here.
pub(super) const TRANSPORTS: [&str; 2] = ["webtransport", "wss-webrtc"];
/// What every caller's application sign-in may do besides the group's own
/// operations: the page makes a conversation and sends a message in places.
const COMMON: [&str; 1] = ["history"];

/// One line the page sent, and the way to answer it.
pub(super) type Line = (Value, oneshot::Sender<Value>);

#[derive(Clone)]
struct Backend {
    origin: String,
    administration: String,
    administrator: String,
    identities: [String; 2],
    http: reqwest::Client,
    files: Arc<HashMap<String, Vec<u8>>>,
    lines: mpsc::Sender<Line>,
}

pub(super) struct Stage {
    pub(super) h: Hosted,
    origin: String,
    certificate: String,
    stop: CancellationToken,
    pages: tokio::task::JoinHandle<()>,
    chrome: Chrome,
    port: u16,
    /// Lines of `t.exchange(..)` in the page, in the order they were sent.
    pub(super) lines: mpsc::Receiver<Line>,
}

/// A page that is running a group.
pub(super) struct Running {
    /// The test function that started the page.
    test: String,
    driver: tokio::process::Child,
    group: String,
    transport: &'static str,
}

fn fixture_file(name: &str) -> Vec<u8> {
    std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/gate6-sdk-http-browser")
            .join(name),
    )
    .unwrap()
}

impl Stage {
    pub(super) async fn start() -> Self {
        Self::start_on(None).await
    }

    /// As `start`, with a step on the stopped installation before the run's
    /// server starts (for a group that needs a restored copy).
    pub(super) async fn start_on(prepare: Option<Prepare>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("https://{}", listener.local_addr().unwrap());
        let h = Hosted::start(&origin, prepare).await;
        let mut files = HashMap::new();
        for entry in std::fs::read_dir(installed_sdks::typescript_dist()).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().to_str().unwrap().to_owned();
            if name.ends_with(".js") {
                files.insert(format!("/sdk/{name}"), std::fs::read(entry.path()).unwrap());
            }
        }
        files.insert(
            "/".into(),
            b"<!doctype html><meta charset=utf-8><title>SDK and HTTP</title><script type=module src=/application-browser.mjs></script>"
                .to_vec(),
        );
        files.insert(
            "/application-browser.mjs".into(),
            fixture_file("application-browser.mjs"),
        );
        let groups = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/gate6-sdk-http-browser/groups");
        for entry in std::fs::read_dir(groups).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().to_str().unwrap().to_owned();
            if name.ends_with(".mjs") {
                files.insert(
                    format!("/groups/{name}"),
                    std::fs::read(entry.path()).unwrap(),
                );
            }
        }
        let (lines, received) = mpsc::channel(8);
        let backend = Backend {
            origin: origin.clone(),
            administration: h.url(HttpSurface::Administration, ""),
            administrator: h.f.admin.clone(),
            identities: [h.f.client.identity_id.clone(), h.f.peer.identity_id.clone()],
            http: h.http.clone(),
            files: Arc::new(files),
            lines,
        };
        let own = std::fs::read(&h.f.config.certificate).unwrap();
        let certificate = if own.starts_with(b"-----") {
            CertificateDer::from_pem_slice(&own).unwrap()
        } else {
            CertificateDer::from(own)
        };
        let key = PrivateKeyDer::from_pem_file(&h.f.config.private_key).unwrap();
        let hash = URL_SAFE_NO_PAD.encode(Sha256::digest(certificate.as_ref()));
        let mut tls = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![certificate], key)
            .unwrap();
        tls.alpn_protocols = vec![b"http/1.1".to_vec()];
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(tls));
        let stop = CancellationToken::new();
        let pages = tokio::spawn(serve(listener, acceptor, backend, stop.clone()));
        let pair =
            rcgen::KeyPair::from_pem(&std::fs::read_to_string(&h.f.config.private_key).unwrap())
                .unwrap();
        let spki = base64::engine::general_purpose::STANDARD
            .encode(Sha256::digest(pair.subject_public_key_info()));
        let profile = h.f.temp.path().join("chrome");
        std::fs::create_dir(&profile).unwrap();
        let mut chrome = Chrome::launch(&profile, &h.f.temp.path().join("chrome.log"), &spki);
        let port = chrome.debug_port(&profile).await;
        Self {
            h,
            origin,
            certificate: hash,
            stop,
            pages,
            chrome,
            port,
            lines: received,
        }
    }

    /// Start the group's module in a new page, on one transport.
    /// `operations` are the rights of the callers' application sign-ins;
    /// `scene` is whatever the group's module needs from this side.
    pub(super) fn page(
        &self,
        group: &str,
        transport: &'static str,
        operations: &[&str],
        scene: Value,
    ) -> Running {
        let c = &self.h.f.client;
        let mut rights: Vec<&str> = COMMON.to_vec();
        rights.extend_from_slice(operations);
        rights.sort_unstable();
        rights.dedup();
        // A planted fault, on both transports or only on the one that
        // CONNECT_SDK_HTTP_PLANT_ON names.
        let plant = std::env::var("CONNECT_SDK_HTTP_PLANT").ok().filter(|_| {
            std::env::var("CONNECT_SDK_HTTP_PLANT_ON").map_or(true, |on| on == transport)
        });
        let store = &self.h.f.server.store;
        let address =
            |identity: &str| format!("connect:{}@local", store.identity(identity).unwrap().alias);
        let run = json!({
            "actors": [], "group": group, "transport": transport, "scene": scene,
            "operations": rights, "plant": plant,
            "suffix": uuid::Uuid::new_v4().simple().to_string(),
            "identity_id": c.identity_id, "recipient_id": self.h.f.peer.identity_id,
            "owner_address": address(&c.identity_id), "peer_address": address(&self.h.f.peer.identity_id),
            "api_origin": self.h.url(HttpSurface::Application, ""),
            "wt_url": self.h.f.server.webtransport_url, "wss_url": self.h.f.server.websocket_url,
            "certificate_sha256": self.certificate, "server_keyid": c.server_key_id,
            "server_public_raw": URL_SAFE_NO_PAD.encode(std::fs::read(&c.server_public_key).unwrap()),
            "server_not_before": c.server_key_not_before.timestamp(),
            "server_expires_at": c.server_key_expires_at.timestamp(),
        });
        let input = self
            .h
            .f
            .temp
            .path()
            .join(format!("page-{group}-{transport}.json"));
        std::fs::write(
            &input,
            serde_json::to_vec(&json!({
                "debug_port": self.port, "page_url": format!("{}/", self.origin), "run": run,
                "user_gesture": false, "typed_media_ui": false,
            }))
            .unwrap(),
        )
        .unwrap();
        let driver = tokio::process::Command::new(
            std::env::var_os("CONNECT_GATE6_NODE").expect("CONNECT_GATE6_NODE names Node"),
        )
        .arg(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/gate6-webtransport-browser/run-browser.mjs"),
        )
        .arg(input)
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
        Running {
            test: std::thread::current()
                .name()
                .and_then(|name| name.rsplit("::").next())
                .expect("a page is started on the test's own thread")
                .to_owned(),
            driver,
            group: group.to_owned(),
            transport,
        }
    }

    /// The next line of the page, with the way to answer it.
    pub(super) async fn line(&mut self) -> Line {
        tokio::time::timeout(Duration::from_secs(60), self.lines.recv())
            .await
            .expect("the page sent its line in time")
            .expect("the page server runs")
    }

    /// The next line of this page. A page that ends instead fails the test
    /// at once with what it reported.
    pub(super) async fn line_of(&mut self, page: &mut Running) -> Line {
        tokio::select! {
            line = self.line() => line,
            _ = page.driver.wait() => {
                let mut said = String::new();
                if let Some(mut out) = page.driver.stderr.take() {
                    out.read_to_string(&mut said).await.unwrap();
                }
                if let Some(mut out) = page.driver.stdout.take() {
                    out.read_to_string(&mut said).await.unwrap();
                }
                panic!("{} on {} ended before its line: {said}", page.group, page.transport);
            }
        }
    }

    /// Run a group on both transports. The page names every function it has
    /// proven, in order, and this side knows which functions the group has.
    pub(super) async fn group(
        &self,
        name: &str,
        functions: &[&str],
        operations: &[&str],
        scene: Value,
    ) {
        for transport in TRANSPORTS {
            let result = self
                .page(name, transport, operations, scene.clone())
                .finish()
                .await;
            assert_eq!(result["transport"], transport, "{name}");
            let proven: Vec<&str> = result["proven"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect();
            assert_eq!(
                proven, functions,
                "functions proven for {name} on {transport}"
            );
        }
    }

    pub(super) async fn close(self) {
        drop(self.chrome);
        self.stop.cancel();
        self.pages.await.unwrap();
        self.h.f.server.shutdown().await.unwrap();
    }
}

impl Running {
    /// The page's own result. A failed page fails the test with what it
    /// reported, which names the function it was at.
    pub(super) async fn finish(self) -> Value {
        let (group, transport) = (self.group.clone(), self.transport);
        let output = tokio::time::timeout(Duration::from_secs(120), self.driver.wait_with_output())
            .await
            .expect("the page finished in time")
            .unwrap();
        if let Some(dir) = std::env::var_os("CONNECT_GATE6_SDK_HTTP_ARTIFACTS") {
            let dir = std::path::PathBuf::from(dir);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(
                dir.join(format!("{group}-{transport}.json")),
                &output.stdout,
            )
            .unwrap();
        }
        assert!(
            output.status.success(),
            "{group} on {transport} failed in the page: {}\n{}",
            String::from_utf8_lossy(&output.stderr),
            String::from_utf8_lossy(&output.stdout)
        );
        let value: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(value["result"]["passed"], true, "{group} on {transport}");
        assert_eq!(value["result"]["transport"], transport, "{group}");
        // One line for each test and transport, for the confirming run's log.
        println!(
            "SDK-HTTP-BROWSER {} {transport} chrome {} ok",
            self.test,
            value["browser"]["product"]
                .as_str()
                .and_then(|product| product.strip_prefix("Chrome/"))
                .expect("Chrome names its version")
        );
        value["result"].clone()
    }
}

fn header<'a>(headers: &'a str, name: &str) -> Option<&'a str> {
    headers.lines().find_map(|line| {
        line.split_once(':')
            .filter(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.trim())
    })
}

async fn answer(
    backend: &Backend,
    method: &str,
    path: &str,
    headers: &str,
    body: Vec<u8>,
) -> (u16, &'static str, Vec<u8>) {
    if method == "GET" {
        return match backend.files.get(path) {
            Some(bytes) if path == "/" => (200, "text/html", bytes.clone()),
            Some(bytes) => (200, "text/javascript", bytes.clone()),
            None => (404, "text/plain", b"missing".to_vec()),
        };
    }
    if method != "POST" || header(headers, "origin") != Some(backend.origin.as_str()) {
        return (403, "text/plain", b"refused".to_vec());
    }
    match path {
        // What a deployment's own backend does for its signed-in user: it
        // approves the browser's request as the administrator.
        "/approve" => {
            let mut request: EnrollmentRequest = serde_json::from_slice(&body).unwrap();
            request.normalize().unwrap();
            assert!(backend.identities.contains(&request.identity_id));
            assert!(request.transport != EnrollmentTransport::Quic);
            let response = backend
                .http
                .post(format!("{}/v2/enrollments", backend.administration))
                .bearer_auth(&backend.administrator)
                .header("Content-Type", "application/json")
                .body(body)
                .send()
                .await
                .unwrap();
            let status = response.status().as_u16();
            (
                status,
                "application/json",
                response.bytes().await.unwrap().to_vec(),
            )
        }
        "/exchange" => {
            let (reply, answered) = oneshot::channel();
            backend
                .lines
                .send((serde_json::from_slice(&body).unwrap(), reply))
                .await
                .unwrap();
            match answered.await {
                Ok(value) => (200, "application/json", serde_json::to_vec(&value).unwrap()),
                Err(_) => (500, "text/plain", b"unanswered".to_vec()),
            }
        }
        _ => (404, "text/plain", b"missing".to_vec()),
    }
}

async fn serve(
    listener: tokio::net::TcpListener,
    acceptor: tokio_rustls::TlsAcceptor,
    backend: Backend,
    stop: CancellationToken,
) {
    let mut children = tokio::task::JoinSet::new();
    loop {
        tokio::select! { biased;
            _ = stop.cancelled() => break,
            Some(_) = children.join_next() => {},
            accepted = listener.accept() => {
                let (socket, _) = accepted.unwrap();
                let (acceptor, backend) = (acceptor.clone(), backend.clone());
                children.spawn(async move {
                    let _ = tokio::time::timeout(Duration::from_secs(90), async move {
                        let Ok(mut stream) = acceptor.accept(socket).await else { return; };
                        let mut input = Vec::new();
                        let mut part = [0; 4096];
                        let (headers, body) = loop {
                            let Ok(n) = stream.read(&mut part).await else { return; };
                            if n == 0 { return; }
                            input.extend_from_slice(&part[..n]);
                            if input.len() > 73_728 { return; }
                            if let Some(end) = input.windows(4).position(|v| v == b"\r\n\r\n") {
                                let text = String::from_utf8(input[..end].to_vec()).unwrap();
                                let length = header(&text, "content-length").map_or(0, |v| v.parse::<usize>().unwrap());
                                if input.len() >= end + 4 + length {
                                    break (text, input[end + 4..end + 4 + length].to_vec());
                                }
                            }
                        };
                        let mut words = headers.lines().next().unwrap().split_whitespace();
                        let (method, path) = (words.next().unwrap(), words.next().unwrap());
                        let (status, mime, body) = answer(&backend, method, path, &headers, body).await;
                        let head = format!("HTTP/1.1 {status} Fixture\r\nContent-Type: {mime}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n", body.len());
                        let _ = stream.write_all(head.as_bytes()).await;
                        let _ = stream.write_all(&body).await;
                        let _ = stream.shutdown().await;
                    }).await;
                });
            }
        }
    }
    children.abort_all();
    while children.join_next().await.is_some() {}
}

/// Chrome as this test's own process with its own empty profile.
struct Chrome(Child);
impl Drop for Chrome {
    fn drop(&mut self) {
        let id = self.0.id();
        let _ = self.0.kill();
        #[cfg(unix)]
        {
            let _ = Command::new("/bin/kill")
                .args(["-KILL", "--", &format!("-{id}")])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
        let _ = self.0.wait();
    }
}
impl Chrome {
    /// `CONNECT_GATE6_CHROME` names the browser, as for the other browser
    /// programs. It trusts nothing but this server's key.
    fn launch(profile: &Path, log: &Path, spki: &str) -> Self {
        let binary = std::path::PathBuf::from(
            std::env::var_os("CONNECT_GATE6_CHROME")
                .expect("CONNECT_GATE6_CHROME names the installed Chrome"),
        );
        assert!(binary.is_file(), "explicit installed Chrome required");
        let mut command = Command::new(binary);
        command
            .args([
                "--headless=new",
                "--remote-debugging-address=127.0.0.1",
                "--remote-debugging-port=0",
                "--no-first-run",
                "--no-default-browser-check",
                "--disable-background-networking",
                "--disable-sync",
                "--disable-breakpad",
                "--disable-crash-reporter",
            ])
            .arg(format!("--ignore-certificate-errors-spki-list={spki}"))
            .arg(format!("--user-data-dir={}", profile.display()))
            .arg("about:blank")
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(log).unwrap());
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.process_group(0);
        }
        Self(command.spawn().unwrap())
    }
    async fn debug_port(&mut self, profile: &Path) -> u16 {
        let until = tokio::time::Instant::now() + Duration::from_secs(12);
        loop {
            if let Ok(text) = std::fs::read_to_string(profile.join("DevToolsActivePort")) {
                if let Some(port) = text.lines().next().and_then(|v| v.parse().ok()) {
                    return port;
                }
            }
            assert!(self.0.try_wait().unwrap().is_none());
            assert!(
                tokio::time::Instant::now() < until,
                "Chrome started in time"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}
