// Guard fixture for connect-session-runtime's clippy.toml. The test
// `runtime_clippy_config_catches_bypasses` builds this file as a scratch crate
// with that clippy.toml and fails unless clippy reports a disallowed type or
// method on every line marked BYPASS. Not part of any build.
#![allow(dead_code, unused_imports, unused_must_use, clippy::all)]
#![warn(clippy::disallowed_methods, clippy::disallowed_types, clippy::disallowed_macros)]

use std::net::ToSocketAddrs;
use std::path::Path;

fn renamed_module() {
    use std::fs as f;
    f::remove_dir_all("x"); // BYPASS
}

fn renamed_in_group() {
    use std::{fs as g};
    g::read_to_string("x"); // BYPASS
}

fn std_self_rename() {
    use std::{self as s};
    s::os::unix::net::UnixStream::connect("x"); // BYPASS
}

fn unix_sockets() {
    std::os::unix::net::UnixListener::bind("x"); // BYPASS
    std::os::unix::net::UnixDatagram::unbound(); // BYPASS
}

fn unix_fs() {
    std::os::unix::fs::symlink("a", "b"); // BYPASS
}

fn path_io() {
    let p = Path::new("x");
    p.exists(); // BYPASS
    p.read_dir(); // BYPASS
    p.metadata(); // BYPASS
    p.canonicalize(); // BYPASS
    p.is_file(); // BYPASS
}

fn dns() {
    "example.com:80".to_socket_addrs(); // BYPASS
}

fn files_sockets_processes() {
    std::fs::File::open("x"); // BYPASS
    std::net::TcpStream::connect("x"); // BYPASS
    std::net::UdpSocket::bind("x"); // BYPASS
    std::process::Command::new("x"); // BYPASS
    std::env::current_dir(); // BYPASS
}

macro_rules! via_macro { ($m:ident) => { std::$m::read("x") }; }
fn macro_module() {
    via_macro!(fs); // BYPASS
}

fn process_streams() {
    println!("x"); // BYPASS
    eprintln!("x"); // BYPASS
    print!("x"); // BYPASS
    dbg!(1); // BYPASS
}

fn clocks() {
    std::time::Instant::now(); // BYPASS
    std::time::SystemTime::now(); // BYPASS
}

fn threads_and_sleep() {
    std::thread::spawn(|| ()); // BYPASS
    std::thread::sleep(std::time::Duration::from_millis(1)); // BYPASS
    std::thread::park_timeout(std::time::Duration::from_millis(1)); // BYPASS
}

fn environment() {
    std::env::var("X"); // BYPASS
    std::env::args(); // BYPASS
    std::env::vars(); // BYPASS
}

fn clock_reads_without_now(t: std::time::SystemTime, i: std::time::Instant) {
    std::time::SystemTime::UNIX_EPOCH.elapsed(); // BYPASS
    t.elapsed(); // BYPASS
    t.duration_since(std::time::SystemTime::UNIX_EPOCH); // BYPASS
    i.elapsed(); // BYPASS
}

fn timed_waits(
    c: &std::sync::Condvar,
    g: std::sync::MutexGuard<'_, ()>,
    r: &std::sync::mpsc::Receiver<()>,
) {
    let d = std::time::Duration::from_millis(1);
    c.wait_timeout(g, d); // BYPASS
    r.recv_timeout(d); // BYPASS
}

#[allow(deprecated)]
fn home_and_backtrace() {
    std::env::home_dir(); // BYPASS
    std::backtrace::Backtrace::force_capture().to_string(); // BYPASS
    std::backtrace::Backtrace::capture(); // BYPASS
}
