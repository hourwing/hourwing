// SPDX-License-Identifier: Apache-2.0

use std::io::{self, Read, Write};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

pub(super) enum Transfer<'a> {
    Put(&'a [u8]),
    Get(&'a mut [u8]),
}

#[derive(PartialEq, Eq)]
pub(super) enum Response {
    Complete,
    PreconditionFailed,
}

fn seconds(duration: Duration) -> String {
    format!("{}.{:03}", duration.as_secs(), duration.subsec_millis())
}

fn command(timeout: Duration, data: &Transfer<'_>) -> Command {
    let mut cmd = Command::new("/usr/bin/curl");
    // -q must be first. Never inherit proxy settings, TLS overrides, key log
    // paths, credentials or a user's curl configuration. Never follow Location.
    cmd.env_clear()
        .args(["-q", "--silent", "--fail", "--globoff", "--http1.1"])
        .args(["--noproxy", "*", "--max-redirs", "0"])
        .args([
            "--connect-timeout",
            &seconds(timeout.min(Duration::from_secs(10))),
        ])
        .args(["--max-time", &seconds(timeout)]);
    #[cfg(not(test))]
    cmd.args(["--proto", "=https"]);
    #[cfg(test)]
    cmd.args(["--proto", "=https,http"]);

    match data {
        Transfer::Put(bytes) => {
            // stdin streams the known-length upload. FD 2 is the read end of a
            // private configuration pipe. No shell, on-disk URL or inherited stderr.
            cmd.args(["--config", "/dev/fd/2", "--upload-file", "-"])
                .args(["--header", "If-None-Match: *"])
                .args(["--header", &format!("Content-Length: {}", bytes.len())])
                .args(["--header", "Transfer-Encoding:", "--header", "Expect:"])
                .args(["--output", "/dev/null", "--max-filesize", "65536"])
                .args(["--write-out", "%{http_code}"]);
        }
        Transfer::Get(dst) => {
            // Keep the status off the binary data stream, including on short reads.
            cmd.args(["--config", "-", "--max-filesize", &dst.len().to_string()])
                .args(["--write-out", "%{stderr}%{http_code}"]);
        }
    }
    cmd
}

pub(super) fn transfer(url: &str, timeout: Duration, data: Transfer<'_>) -> io::Result<Response> {
    let put = matches!(data, Transfer::Put(_));
    let (config_in, mut config) = io::pipe()?;
    let (mut status, status_out) = io::pipe()?;
    let mut cmd = command(timeout, &data);
    if put {
        cmd.stdin(Stdio::piped())
            .stdout(status_out)
            .stderr(config_in);
    } else {
        cmd.stdin(config_in)
            .stdout(Stdio::piped())
            .stderr(status_out);
    }
    let mut child = cmd.spawn()?;
    drop(cmd); // Close the parent's copies of the child's pipe ends.
    let input = child.stdin.take();
    let output = child.stdout.take();

    let (exit, (code, body)) = bounded(child, timeout, move || {
        // Only target::matches-validated URLs reach this point. No literal quote,
        // backslash, whitespace or control byte can add a curl option here.
        writeln!(config, "url = \"{url}\"")?;
        drop(config);
        let body = match data {
            Transfer::Put(bytes) => input.ok_or_else(transport_error)?.write_all(bytes),
            Transfer::Get(dst) => read_exact_body(output.ok_or_else(transport_error)?, dst),
        };
        // An early 412 may close the upload pipe before the last write.
        let mut code = [0; 3];
        read_exact_body(&mut status, &mut code).map_err(|_| transport_error())?;
        Ok((code, body))
    })?;
    match (exit.code(), &code) {
        (Some(0), b"200") => {
            body?;
            Ok(Response::Complete)
        }
        // --fail reports HTTP errors with exit 22. Only PutObject can lose a race.
        (Some(22), b"412") if put => Ok(Response::PreconditionFailed),
        (Some(28), _) => Err(io::ErrorKind::TimedOut.into()),
        (Some(18 | 63), _) if !put => Err(io::ErrorKind::InvalidData.into()),
        (Some(0 | 22), _) if code.iter().all(u8::is_ascii_digit) => Err(io::Error::other(format!(
            "S3 HTTP status {}",
            String::from_utf8_lossy(&code)
        ))),
        _ => Err(transport_error()),
    }
}

fn transport_error() -> io::Error {
    io::Error::other("S3 transfer failed")
}

fn read_exact_body(mut stream: impl Read, dst: &mut [u8]) -> io::Result<()> {
    if stream.read_exact(dst).is_err() || stream.read(&mut [0])? != 0 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(())
}

// Bound pipe I/O and name resolution as well as curl's network transfer.
// A successful exchange includes EOF on curl's status pipe. On all other
// paths kill and reap before the scope joins a potentially blocked pump.
fn bounded<T: Send>(
    mut child: Child,
    timeout: Duration,
    exchange: impl FnOnce() -> io::Result<T> + Send,
) -> io::Result<(ExitStatus, T)> {
    thread::scope(|scope| {
        let (tx, rx) = mpsc::sync_channel(1);
        let pump = thread::Builder::new().spawn_scoped(scope, move || {
            let _ = tx.send(exchange());
        });
        let response = pump.and_then(|_| {
            rx.recv_timeout(timeout).map_err(|e| match e {
                mpsc::RecvTimeoutError::Timeout => io::ErrorKind::TimedOut.into(),
                mpsc::RecvTimeoutError::Disconnected => transport_error(),
            })?
        });
        if response.is_err() {
            let _ = child.kill();
        }
        let exit = child.wait()?;
        Ok((exit, response?))
    })
}

#[test]
fn command_uses_only_static_options_and_sizes() {
    let mut dst = [0; 17];
    for data in [Transfer::Put(b"private body"), Transfer::Get(&mut dst)] {
        let cmd = command(Duration::from_millis(250), &data);
        let args: Vec<_> = cmd.get_args().map(|v| v.to_str().unwrap()).collect();
        assert_eq!(args[0], "-q");
        assert!(args.contains(&"--silent"));
        assert!(args.contains(&"--globoff"));
        assert!(!args.contains(&"--insecure"));
        assert!(!args.contains(&"--location"));
        assert!(args.windows(2).any(|a| a == ["--max-redirs", "0"]));
        assert!(args.windows(2).any(|a| a == ["--max-time", "0.250"]));
        assert!(!args
            .iter()
            .any(|arg| arg.contains("://") || arg.contains("private")));
        assert_eq!(cmd.get_envs().count(), 0);
    }
}
