//! Write-ahead event log, <data>/events.log: one JSON event per line, appended on every delivery,
//! and a {"folded": [height, author, id]} line after each compaction that folds anything, synced
//! before a client can see the outcome as final. Replaying the markers re-folds what had folded, so
//! a restart never takes a checkpoint (or a "final" answer) back.
//!
//! The rule that makes crash recovery work: the log reaches disk before every frontier advert.
//! Peers fold (file away) an event only once every node has advertised holding it, so any event a
//! peer may already have folded is in this node's log, and a restart replays the log on top of
//! state.json. An event delivered but not yet advertised has been folded nowhere: peers still
//! hold it and send it back on sync. The log is emptied after each successful checkpoint.
use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Seek, SeekFrom, Write};
use std::path::Path;

use rfsa_daemon::core::event::CausalEvent;
use rfsa_daemon::core::ledger::Key;
use serde::{Deserialize, Serialize};

/// One line of the log.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
pub enum Entry {
    Folded { folded: Key },
    XShardAck { xshard_ack: String },
    Event(CausalEvent),
}

pub struct EventLog {
    file: BufWriter<File>,
    dirty: bool,
    // a failed write leaves a hole in the log; until a checkpoint covers it, the node must not
    // advertise anything, or peers could fold an event this node would lose in a crash
    broken: Option<String>,
}

impl EventLog {
    /// Opens (or creates) the log and returns what is in it, oldest first. A half-written last line
    /// from a crash is cut off, so new appends start on a clean line.
    pub fn open(path: &Path) -> io::Result<(Self, Vec<Entry>)> {
        let bytes = match std::fs::read(path) {
            Ok(b) => b,
            Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e),
        };
        let (mut events, mut good) = (Vec::new(), 0);
        while let Some(nl) = bytes[good..].iter().position(|&b| b == b'\n') {
            let Ok(ev) = serde_json::from_slice(&bytes[good..good + nl]) else { break };
            events.push(ev);
            good += nl + 1;
        }
        // plain write mode with explicit seeks: a Windows append-only handle may not truncate
        let mut opts = OpenOptions::new();
        opts.write(true).create(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600); // events hold balances
        let mut file = opts.open(path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        }
        if good < bytes.len() {
            file.set_len(good as u64)?;
            eprintln!("rfsa-daemon: dropped {} bytes of torn log tail", bytes.len() - good);
        }
        file.seek(SeekFrom::End(0))?;
        Ok((EventLog { file: BufWriter::new(file), dirty: false, broken: None }, events))
    }

    pub fn append(&mut self, ev: &CausalEvent) {
        self.write(ev);
    }

    /// Everything up to `key` in canonical order has folded.
    pub fn folded(&mut self, key: &Key) {
        self.write(&serde_json::json!({"folded": key}));
    }

    /// Outbound cross-shard transfer `tx_id` was acknowledged by the destination shard.
    pub fn xshard_ack(&mut self, tx_id: &str) {
        self.write(&serde_json::json!({"xshard_ack": tx_id}));
    }

    fn write<T: Serialize>(&mut self, line: &T) {
        if self.broken.is_some() {
            return;
        }
        let r = serde_json::to_writer(&mut self.file, line).map_err(io::Error::other).and_then(|_| self.file.write_all(b"\n"));
        match r {
            Ok(()) => self.dirty = true,
            Err(e) => self.broken = Some(e.to_string()),
        }
    }

    /// Hand everything appended so far to the OS: it then survives this process being killed, not
    /// a power cut. False if the log is broken.
    pub fn flush(&mut self) -> bool {
        if self.broken.is_none() {
            if let Err(e) = self.file.flush() {
                self.broken = Some(e.to_string());
            }
        }
        self.broken.is_none()
    }

    /// Everything appended so far is on disk. Call before advertising; Err means don't.
    pub fn sync(&mut self) -> io::Result<()> {
        if let Some(e) = &self.broken {
            return Err(io::Error::other(format!("event log write failed earlier: {e}")));
        }
        if self.dirty {
            self.file.flush()?;
            self.file.get_ref().sync_data()?;
            self.dirty = false;
        }
        Ok(())
    }

    /// Empty the log. Only after a checkpoint that already holds every logged event is on disk.
    /// (Order matters: the caller saves first, so a crash in between loses nothing.)
    pub fn truncate(&mut self) -> io::Result<()> {
        // push out anything buffered first: those events are in the checkpoint just written
        let _ = self.file.flush();
        self.file.get_ref().set_len(0)?;
        self.file.seek(SeekFrom::Start(0))?;
        self.file.get_ref().sync_data()?;
        self.dirty = false;
        self.broken = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn torn_tail_is_cut_and_appends_continue_cleanly() {
        let path = std::env::temp_dir().join(format!("rfsa-wal-test-{}.log", std::process::id()));
        let ev = |seq| CausalEvent::new(0, seq, seq, vec![], json!({"op": "deposit", "acct": "a", "amt": 1}));
        let mut bytes = Vec::new();
        for seq in 1..=2 {
            bytes.extend(serde_json::to_vec(&ev(seq)).unwrap());
            bytes.push(b'\n');
        }
        bytes.extend(br#"{"id":"half-written"#); // a crash mid-append
        std::fs::write(&path, &bytes).unwrap();

        let seqs = |got: Vec<Entry>| -> Vec<u64> {
            got.into_iter().map(|e| if let Entry::Event(e) = e { e.seq } else { 0 }).collect()
        };
        let (mut log, got) = EventLog::open(&path).unwrap();
        assert_eq!(seqs(got), [1, 2]);
        log.append(&ev(3));
        log.folded(&(2, 0, ev(2).id));
        log.sync().unwrap();
        drop(log);
        let (mut log, got) = EventLog::open(&path).unwrap();
        assert!(matches!(&got[3], Entry::Folded { folded } if folded.0 == 2));
        assert_eq!(seqs(got), [1, 2, 3, 0]);

        log.truncate().unwrap();
        log.append(&ev(4));
        log.sync().unwrap();
        drop(log);
        let (_, got) = EventLog::open(&path).unwrap();
        assert_eq!(seqs(got), [4]);
        std::fs::remove_file(&path).unwrap();
    }
}
