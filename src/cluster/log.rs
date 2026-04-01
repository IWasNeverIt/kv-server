use serde::{Deserialize, Serialize};

// ── Command ───────────────────────────────────────────────────────────────────
//
// The set of mutations that can be replicated through Raft. Only write commands
// go through the log — reads are served directly from the local state machine.

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Command {
    Set { key: String, value: String },
    Del { key: String },
    /// Appended by a new leader immediately after election. Forces any
    /// uncommitted entries from prior terms to be committed safely (§5.4.2).
    Noop,
}

// ── LogEntry ──────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    /// The term in which the entry was created.
    pub term: u64,
    /// 1-based position in the log. Index 0 is always the sentinel entry.
    pub index: u64,
    pub command: Command,
}

// ── RaftLog ───────────────────────────────────────────────────────────────────
//
// The append-only replicated log. All index arithmetic is 1-based; entries[0]
// is a sentinel (term=0, index=0) so that prevLogIndex=0 is always valid.

pub struct RaftLog {
    entries: Vec<LogEntry>,
    /// Highest log index known to be committed (replicated on a quorum).
    pub commit_index: u64,
    /// Highest log index applied to the state machine.
    pub last_applied: u64,
}

impl RaftLog {
    pub fn new() -> Self {
        Self {
            entries: vec![LogEntry { term: 0, index: 0, command: Command::Noop }],
            commit_index: 0,
            last_applied: 0,
        }
    }

    pub fn last_index(&self) -> u64 {
        self.entries.last().map(|e| e.index).unwrap_or(0)
    }

    pub fn last_term(&self) -> u64 {
        self.entries.last().map(|e| e.term).unwrap_or(0)
    }

    /// Returns the term of the entry at `index`, or 0 if out of range.
    pub fn term_at(&self, index: u64) -> u64 {
        self.entries.get(index as usize).map(|e| e.term).unwrap_or(0)
    }

    /// Append a new entry created by the leader and return its index.
    pub fn append(&mut self, term: u64, command: Command) -> u64 {
        let index = self.last_index() + 1;
        self.entries.push(LogEntry { term, index, command });
        index
    }

    /// Append an entry received from the leader (preserves its index/term).
    pub fn append_entry(&mut self, entry: LogEntry) {
        self.entries.push(entry);
    }

    /// Delete all entries from `index` onward (used on log conflict).
    pub fn truncate_from(&mut self, index: u64) {
        self.entries.truncate(index as usize);
    }

    /// Returns a slice of entries starting at `next_index` (for AppendEntries).
    pub fn slice_from(&self, next_index: u64) -> &[LogEntry] {
        let start = next_index as usize;
        if start >= self.entries.len() { &[] } else { &self.entries[start..] }
    }

    /// Advance commit_index up to `leader_commit`, capped at last_index.
    pub fn advance_commit(&mut self, leader_commit: u64) {
        if leader_commit > self.commit_index {
            self.commit_index = leader_commit.min(self.last_index());
        }
    }

    /// Return all entries that are committed but not yet applied, and advance
    /// last_applied to match commit_index.
    pub fn take_unapplied(&mut self) -> Vec<LogEntry> {
        let from = (self.last_applied + 1) as usize;
        let to = (self.commit_index + 1) as usize;
        if from >= to || from >= self.entries.len() {
            return vec![];
        }
        let entries = self.entries[from..to.min(self.entries.len())].to_vec();
        self.last_applied = self.commit_index.min(self.last_index());
        entries
    }
}
