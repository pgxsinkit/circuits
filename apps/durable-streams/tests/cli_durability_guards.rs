//! Startup guards on the durability flags, driven through the real binary.
//!
//! These are CLI-contract tests, not unit tests: the thing being protected is what an operator
//! typed, so the assertion has to be on the process the operator actually starts. `main()` exits
//! before the runtime or the store is built, so the refusal cases cost a process spawn and no I/O.

use std::io::{BufRead, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};

fn server() -> Command {
    Command::new(env!("CARGO_BIN_EXE_durable-streams-server"))
}

/// The data dir for one test. The returned [`tempfile::TempDir`] deletes its
/// tree on drop, so a panicking assertion cleans up too — a trailing
/// `remove_dir_all` runs only when every assertion passed.
fn temp_data_dir(tag: &str) -> tempfile::TempDir {
    tempfile::Builder::new().prefix(&format!("ds-test-cli-{tag}-")).tempdir().expect("create test temp dir")
}

/// A spawned server and the data directory it owns, reaped in `Drop`.
///
/// Cleanup cannot live in a tail after the assertions: that tail runs only when
/// every assertion passed, which is the run where it matters least. A panicking
/// assertion would otherwise leak a process holding the data-dir lock and its
/// port, breaking every later test and rerun.
///
/// `Drop::drop` runs before any field is dropped, so the kill + reap below
/// always precedes the `TempDir` removing the data dir. Removing the tree under
/// a live server would have it writing into unlinked paths on its way out.
struct ServerUnderTest {
    child: Child,
    dir: tempfile::TempDir,
    stdout_reader: Option<std::thread::JoinHandle<()>>,
}

impl ServerUnderTest {
    /// Consume the address reported after this child's successful bind. With
    /// `--port 0`, the kernel assigns and retains the port for that listener.
    fn wait_until_listening(&mut self) -> SocketAddr {
        let stdout = self.child.stdout.take().expect("server stdout must be piped");
        let (ready, received) = std::sync::mpsc::channel();
        self.stdout_reader = Some(std::thread::spawn(move || {
            let mut ready = Some(ready);
            for line in std::io::BufReader::new(stdout).lines() {
                let line = line.expect("read server stdout");
                let address = line
                    .strip_prefix("durable-streams-server listening on http://")
                    .and_then(|suffix| suffix.split_once(' '))
                    .and_then(|(address, _)| address.parse::<SocketAddr>().ok());
                if let Some(address) = address {
                    if let Some(ready) = ready.take() {
                        let _ = ready.send(address);
                    }
                }
            }
        }));
        let address = received.recv_timeout(std::time::Duration::from_secs(10)).unwrap_or_else(|error| {
            panic!(
                "server child {} did not report its listener: {error}; status {:?}",
                self.child.id(),
                self.child.try_wait()
            )
        });
        let status = self.child.try_wait().expect("read readiness child status");
        assert!(status.is_none(), "server child {} exited after binding {address}: {status:?}", self.child.id());
        address
    }
}

impl Drop for ServerUnderTest {
    fn drop(&mut self) {
        let _ = self.child.kill();
        // Reap it: a killed-but-unwaited child stays a zombie, and on a
        // panicking unwind nothing else will collect it. The data dir is removed
        // right after this, when the `TempDir` field drops.
        let _ = self.child.wait();
        if let Some(reader) = self.stdout_reader.take() {
            let _ = reader.join();
        }
    }
}

/// Spawn and give the process a bounded chance to exit on its own. `Some(code)` = it refused
/// (and is reaped); `None` = it was still running at the deadline, which for these tests means
/// it got past the startup guards. Kills the child either way.
///
/// The second element is whatever the child wrote to stderr, for the cases that assert on the
/// refusal message; it is empty unless the caller piped stderr. Draining the pipe only after the
/// bounded wait (or the kill) is what keeps this bounded: reading to EOF first would block for as
/// long as the child stays alive, which is exactly the regression these tests have to catch.
fn exit_code_within(mut child: Child, budget: std::time::Duration) -> (Option<i32>, String) {
    let deadline = std::time::Instant::now() + budget;
    let code = loop {
        match child.try_wait().expect("try_wait") {
            Some(status) => break Some(status.code().unwrap_or(-1)),
            None if std::time::Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
            None => std::thread::sleep(std::time::Duration::from_millis(25)),
        }
    };
    let mut stderr = Vec::new();
    if let Some(pipe) = child.stderr.as_mut() {
        let _ = pipe.read_to_end(&mut stderr);
    }
    (code, String::from_utf8_lossy(&stderr).into_owned())
}

/// The guard this file exists for: wal durability into the DEFAULT data dir is a temp dir, so
/// every append would be fsynced and discarded on restart with nothing to show for it. Refuse.
#[test]
fn wal_without_an_explicit_data_dir_refuses_to_start() {
    let out = server().args(["--durability", "wal", "--port", "14971"]).output().expect("spawn");

    assert_eq!(out.status.code(), Some(2), "wal with a defaulted --data-dir must exit 2");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--data-dir"), "the refusal must name the flag that fixes it; got: {stderr}");
}

/// The gate is whether `--data-dir` was NAMED, not whether the path looks durable — a throwaway
/// directory stays available to tests and benches that want the wal code path without
/// persistence. (The conformance harness relies on exactly this: it passes an explicit mkdtemp.)
#[test]
fn wal_with_an_explicit_data_dir_starts_even_under_tmp() {
    let dir = temp_data_dir("guard-wal-explicit");

    let child = server()
        .args(["--durability", "wal", "--port", "0", "--data-dir"])
        .arg(dir.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn");

    assert_eq!(
        exit_code_within(child, std::time::Duration::from_secs(5)).0,
        None,
        "an explicit --data-dir must satisfy the guard, even pointing at a temp path"
    );
}

/// The guard is wal-only. Memory mode makes no durability claim, so a defaulted temp data dir is
/// coherent there and must keep working — this is the path every lane and the `memory`
/// conformance configuration take.
#[test]
fn memory_without_an_explicit_data_dir_still_starts() {
    // No `--data-dir`: the server defaults to `<temp dir>/durable-streams-rust`,
    // which it creates and would leave behind. Point the CHILD's TMPDIR at a
    // self-removing directory — the defaulted path stays defaulted (that is what
    // this test is about), it just lands somewhere that cleans itself up.
    let tmp = temp_data_dir("memory-default-data-dir");
    let child = server()
        .args(["--durability", "memory", "--port", "0"])
        .env("TMPDIR", tmp.path())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn");

    assert_eq!(
        exit_code_within(child, std::time::Duration::from_secs(5)).0,
        None,
        "memory mode must not be caught by the wal data-dir guard"
    );
}

/// A data directory belongs to exactly one process. Memory mode is the case
/// worth pinning, because it is the one that looks like it should be exempt:
/// it opens no WAL, but it still writes the stream files and their meta
/// sidecars under `--data-dir`, so a second process on the same directory
/// corrupts the first's state just as surely.
#[test]
fn a_second_server_on_the_same_data_dir_is_refused() {
    let dir = temp_data_dir("data-dir-lock");

    let mut owner = ServerUnderTest {
        child: server()
            .args(["--durability", "memory", "--port", "0"])
            .arg("--data-dir")
            .arg(dir.path())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn owner"),
        dir,
        stdout_reader: None,
    };
    // The lock is taken during startup, so the contention assertion is only
    // meaningful once the first server is actually up.
    owner.wait_until_listening();

    // Spawned with a bounded wait rather than `output()`: if the lock regresses, the second
    // server starts and serves forever, and `output()` would block on its stderr until the CI
    // job timeout. The regression has to read as a failed assertion, not as a hung job.
    let second = server()
        .args(["--durability", "memory", "--port", "0"])
        .arg("--data-dir")
        .arg(owner.dir.path())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn second");

    let (code, stderr) = exit_code_within(second, std::time::Duration::from_secs(10));
    assert_eq!(
        code,
        Some(2),
        "a second server on a locked data dir must exit 2 (None = it was still running, i.e. the \
         lock did not hold); stderr: {stderr}"
    );
    assert!(stderr.contains("already locked"), "the refusal must say the directory is locked; got: {stderr}");
    drop(owner);
}

/// A live child is insufficient evidence of listener ownership: another
/// process can bind the released port before the child reaches its own bind.
#[test]
fn readiness_waits_for_the_child_to_bind() {
    let competitor = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = competitor.local_addr().unwrap().port();
    let dir = temp_data_dir("readiness-collision");
    // Gate exec through stdin so the competing listener is the only process
    // that can accept the probe until the test explicitly releases the child.
    let mut child = Command::new("sh")
        .args(["-c", "read -r gate; exec \"$@\"", "readiness-gate"])
        .arg(env!("CARGO_BIN_EXE_durable-streams-server"))
        .args(["--durability", "memory", "--port", "0", "--data-dir"])
        .arg(dir.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let mut gate = child.stdin.take().unwrap();
    let (ready, received) = std::sync::mpsc::channel();
    let waiter = std::thread::spawn(move || {
        let mut server = ServerUnderTest { child, dir, stdout_reader: None };
        let address = server.wait_until_listening();
        ready.send((server, address)).unwrap();
    });
    let premature = received.recv_timeout(std::time::Duration::from_millis(100));
    writeln!(gate, "start").unwrap();
    let was_premature = premature.is_ok();
    let (server, address) = match premature {
        Ok(value) => value,
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            received.recv_timeout(std::time::Duration::from_secs(10)).unwrap()
        }
        Err(error) => panic!("readiness worker failed: {error}"),
    };
    waiter.join().unwrap();
    assert!(!was_premature, "readiness accepted the competing listener before child exec: {address}");
    assert_ne!(address.port(), port, "readiness must identify the child's own listener");
    let mut socket = TcpStream::connect(address).unwrap();
    socket.set_read_timeout(Some(std::time::Duration::from_secs(2))).unwrap();
    socket.write_all(b"HEAD /not-created HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 404"), "the reported listener must serve this child's requests: {response}");
    drop(server);
}

#[test]
fn direct_delete_terminates_a_waiting_long_poll_over_http() {
    fn request(
        port: u16,
        method: &str,
        path: &str,
        written: Option<std::sync::mpsc::Sender<()>>,
    ) -> std::io::Result<String> {
        let mut socket = TcpStream::connect(("127.0.0.1", port))?;
        socket.set_read_timeout(Some(std::time::Duration::from_secs(2)))?;
        write!(
            socket,
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
        )?;
        if let Some(written) = written {
            written.send(()).unwrap();
        }
        let mut response = String::new();
        socket.read_to_string(&mut response)?;
        Ok(response)
    }
    let dir = temp_data_dir("delete-long-poll");
    let mut server = ServerUnderTest {
        child: server()
            .args(["--durability", "memory", "--port", "0"])
            .arg("--data-dir")
            .arg(dir.path())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
        dir,
        stdout_reader: None,
    };
    let address = server.wait_until_listening();
    let port = address.port();
    let response = request(port, "PUT", "/waiter", None).unwrap_or_else(|error| {
        panic!(
            "first PUT failed: {error}; child {} bound address {address} status {:?}",
            server.child.id(),
            server.child.try_wait()
        )
    });
    assert!(response.starts_with("HTTP/1.1 201"), "unexpected first PUT response: {response}");
    let (written, ready) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || request(port, "GET", "/waiter?offset=now&live=long-poll", Some(written)));
    ready.recv_timeout(std::time::Duration::from_secs(2)).unwrap();
    let response = request(port, "DELETE", "/waiter", None).unwrap_or_else(|error| {
        panic!(
            "DELETE failed: {error}; child {} bound address {address} status {:?}",
            server.child.id(),
            server.child.try_wait()
        )
    });
    assert!(response.starts_with("HTTP/1.1 204"), "unexpected DELETE response: {response}");
    let response = reader.join().unwrap().expect("DELETE must wake the wire reader before its socket timeout");
    // The server can parse the already-written GET after DELETE and answer
    // 404; an admitted waiter answers 410. Deterministic handler tests verify
    // the waiter and late-subscription cases, while this covers wire delivery.
    assert!(
        response.starts_with("HTTP/1.1 410") || response.starts_with("HTTP/1.1 404"),
        "reader must receive a terminal response: {response}"
    );
    drop(server);
}
