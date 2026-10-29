//! Local socket ingress: a Unix socket (mode 0600) or a Windows named pipe, speaking the same JSON
//! lines as stdin. Each connection runs in its own task and hands commands to the main loop, which
//! owns the node. `{"cmd":"subscribe"}` turns a connection into a feed of delivered events.
use std::io;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{broadcast, mpsc, oneshot};

/// A command line and where its reply goes; the reply sender is dropped on shutdown.
pub type Req = (String, oneshot::Sender<String>);

async fn serve<S>(s: S, tx: mpsc::Sender<Req>, events: broadcast::Sender<String>)
where
    S: AsyncRead + AsyncWrite + Send + 'static,
{
    let (r, mut w) = tokio::io::split(s);
    let mut lines = BufReader::new(r).lines();
    let mut sub: Option<broadcast::Receiver<String>> = None;
    loop {
        let out = tokio::select! {
            line = lines.next_line() => match line {
                Ok(Some(l)) if serde_json::from_str::<Value>(&l).is_ok_and(|c| c["cmd"] == "subscribe") => {
                    sub = Some(events.subscribe());
                    json!({"ok": true}).to_string()
                }
                Ok(Some(l)) => {
                    let (rtx, rrx) = oneshot::channel();
                    if tx.send((l, rtx)).await.is_err() {
                        return;
                    }
                    match rrx.await {
                        Ok(reply) => reply,
                        Err(_) => return, // daemon shutting down
                    }
                }
                _ => return,
            },
            ev = async { sub.as_mut().unwrap().recv().await }, if sub.is_some() => match ev {
                Ok(e) => e,
                // slow reader: tell it how much it missed, it can re-query state
                Err(broadcast::error::RecvError::Lagged(n)) => json!({"lagged": n}).to_string(),
                Err(_) => return,
            },
        };
        if w.write_all(format!("{out}\n").as_bytes()).await.is_err() {
            return;
        }
    }
}

/// Bind `path` now (so a bad path fails startup), then accept connections in the background.
#[cfg(unix)]
pub fn listen(path: &str, tx: mpsc::Sender<Req>, events: broadcast::Sender<String>) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::remove_file(path); // stale socket left by a crash
    // e.g. WSL can't create sockets on Windows drives (/mnt/c): "Operation not supported"
    let l = tokio::net::UnixListener::bind(path).map_err(|e| io::Error::new(e.kind(), format!("socket {path}: {e}")))?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?; // owner only
    tokio::spawn(async move {
        loop {
            match l.accept().await {
                Ok((s, _)) => drop(tokio::spawn(serve(s, tx.clone(), events.clone()))),
                Err(e) => eprintln!("rfsa-daemon: accept: {e}"),
            }
        }
    });
    Ok(())
}

#[cfg(windows)]
pub fn listen(path: &str, tx: mpsc::Sender<Req>, events: broadcast::Sender<String>) -> io::Result<()> {
    use tokio::net::windows::named_pipe::ServerOptions;
    // first_pipe_instance: fail if another process already owns this name
    let mut server = ServerOptions::new().first_pipe_instance(true).create(path)?;
    let path = path.to_string();
    tokio::spawn(async move {
        loop {
            if let Err(e) = server.connect().await {
                eprintln!("rfsa-daemon: pipe connect: {e}");
                continue;
            }
            // open the next instance before serving, so a new client never finds no pipe
            let next = match ServerOptions::new().create(&path) {
                Ok(s) => s,
                Err(e) => return eprintln!("rfsa-daemon: pipe create: {e}"),
            };
            drop(tokio::spawn(serve(std::mem::replace(&mut server, next), tx.clone(), events.clone())));
        }
    });
    Ok(())
}
