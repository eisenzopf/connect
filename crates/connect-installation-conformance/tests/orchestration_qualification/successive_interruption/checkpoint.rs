//! One reader per checkpoint. Only the atomically published file carries
//! evidence. A local connection wakes the reader without transmitting data.
use super::*;
use std::{
    io::ErrorKind,
    net::{Ipv4Addr, SocketAddr, TcpStream},
};
use tokio::net::TcpListener;

const DEADLINE: Duration = Duration::from_secs(55);

fn publish(dir: &Path, path: &Path, data: &Value) {
    let mut temp = tempfile::NamedTempFile::new_in(dir).unwrap();
    serde_json::to_writer(temp.as_file_mut(), data).unwrap();
    temp.persist_noclobber(path).unwrap();
}

fn read(path: &Path) -> Option<Value> {
    match std::fs::read(path) {
        Ok(bytes) => Some(serde_json::from_slice(&bytes).unwrap()),
        Err(e) if e.kind() == ErrorKind::NotFound => None,
        Err(e) => panic!("read checkpoint {}: {e}", path.display()),
    }
}

fn registration(dir: &Path, name: &str) -> PathBuf {
    dir.join(format!(".{name}.listener"))
}

pub(super) fn write_ready(dir: &Path, name: &str, data: &Value) {
    publish(dir, &dir.join(name), data);
    let Some(port) = read(&registration(dir, name)) else {
        // A later subscriber will see the file on its first read.
        return;
    };
    let peer = SocketAddr::from((
        Ipv4Addr::LOCALHOST,
        serde_json::from_value::<u16>(port).unwrap(),
    ));
    match TcpStream::connect_timeout(&peer, DEADLINE) {
        Ok(_) => {}
        // A reader may have observed the committed file and closed already.
        Err(e) if e.kind() == ErrorKind::ConnectionRefused => {}
        Err(e) => panic!("signal checkpoint {name}: {e}"),
    }
}

struct Subscription {
    registration: PathBuf,
    listener: TcpListener,
}

impl Drop for Subscription {
    fn drop(&mut self) {
        // Also runs when the child exits, the deadline wins, or select! cancels.
        let _ = std::fs::remove_file(&self.registration);
    }
}

impl Subscription {
    fn register(dir: &Path, name: &str) -> Self {
        // A synchronous loopback bind has no DNS or peer dependency. Listen
        // before publishing the port so an early notification stays queued.
        let socket = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        socket.set_nonblocking(true).unwrap();
        let listener = TcpListener::from_std(socket).unwrap();
        let registration = registration(dir, name);
        publish(
            dir,
            &registration,
            &json!(listener.local_addr().unwrap().port()),
        );
        Self {
            registration,
            listener,
        }
    }
}

pub(super) async fn read_when_ready(dir: &Path, name: &str) -> Value {
    tokio::time::timeout(DEADLINE, async {
        let subscription = Subscription::register(dir, name);
        let path = dir.join(name);
        loop {
            if let Some(data) = read(&path) {
                return data;
            }
            // A wake only permits another read. It cannot prove publication
            // or extend the original absolute timeout.
            subscription.listener.accept().await.unwrap();
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for child checkpoint {name}"))
}

#[tokio::test]
async fn published_checkpoints_survive_early_delivery_and_cancelled_waiters() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let marker = registration(root, "cut");
    {
        let mut waiting = std::pin::pin!(read_when_ready(root, "cut"));
        tokio::select! {
            biased;
            _ = &mut waiting => panic!("checkpoint without publication"),
            _ = std::future::ready(()) => assert!(marker.exists()),
        }
    }
    assert!(!marker.exists());
    let mut waiting = std::pin::pin!(read_when_ready(root, "cut"));
    tokio::select! {
        biased;
        _ = &mut waiting => panic!("checkpoint without publication"),
        _ = std::future::ready(()) => assert!(marker.exists()),
    }
    write_ready(root, "cut", &json!("observed"));
    assert_eq!(waiting.await, "observed");
    assert!(!marker.exists());
    assert_eq!(read_when_ready(root, "cut").await, "observed");
}
