use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot, watch};

use crate::cluster::log::{Command, LogEntry, RaftLog};
use crate::cluster::node::{
    AppendEntriesArgs, AppendEntriesReply, RaftMsg, RequestVoteArgs, RequestVoteReply,
    spawn_append_request, spawn_vote_request,
};

// ── Node role ─────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
pub enum NodeRole {
    Follower,
    Candidate,
    Leader,
}

// ── Leader-only bookkeeping ───────────────────────────────────────────────────

struct LeaderState {
    /// next_index[peer] = the next log index to send to that peer (optimistic).
    next_index: HashMap<u64, u64>,
    /// match_index[peer] = highest log index known to be replicated there (conservative).
    match_index: HashMap<u64, u64>,
    /// Client proposes waiting for their entry to be committed.
    pending: Vec<PendingPropose>,
}

struct PendingPropose {
    log_index: u64,
    done: oneshot::Sender<Result<(), &'static str>>,
}

// ── RaftNode ──────────────────────────────────────────────────────────────────

pub struct RaftNode {
    // ── Persistent state (in production these survive crashes via WAL) ────────
    pub id: u64,
    current_term: u64,
    voted_for: Option<u64>,
    log: RaftLog,

    // ── Volatile state ────────────────────────────────────────────────────────
    role: NodeRole,
    leader_id: Option<u64>,
    leader_state: Option<LeaderState>,

    // ── Cluster topology ──────────────────────────────────────────────────────
    /// Addresses of peer nodes keyed by node ID.
    peer_addrs: HashMap<u64, SocketAddr>,
    /// Minimum number of nodes (including self) needed for a quorum.
    quorum: usize,

    // ── Channels ──────────────────────────────────────────────────────────────
    /// All inbound events: RPCs from peers and proposals from clients.
    msg_rx: mpsc::Receiver<RaftMsg>,
    /// Clone of the sender side; handed to outbound RPC helpers so replies
    /// route back through the same channel.
    msg_tx: mpsc::Sender<RaftMsg>,
    /// Committed log entries are forwarded here for the applier task.
    apply_tx: mpsc::UnboundedSender<LogEntry>,
    /// Broadcasts the current role so ClusterHandle::is_leader() is cheap.
    role_tx: watch::Sender<NodeRole>,
}

impl RaftNode {
    pub fn new(
        id: u64,
        peer_addrs: HashMap<u64, SocketAddr>,
        msg_rx: mpsc::Receiver<RaftMsg>,
        msg_tx: mpsc::Sender<RaftMsg>,
        apply_tx: mpsc::UnboundedSender<LogEntry>,
        role_tx: watch::Sender<NodeRole>,
    ) -> Self {
        let n = peer_addrs.len() + 1; // total nodes including self
        let quorum = n / 2 + 1;
        Self {
            id,
            current_term: 0,
            voted_for: None,
            log: RaftLog::new(),
            role: NodeRole::Follower,
            leader_id: None,
            leader_state: None,
            peer_addrs,
            quorum,
            msg_rx,
            msg_tx,
            apply_tx,
            role_tx,
        }
    }

    // ── Main loop ─────────────────────────────────────────────────────────────

    pub async fn run(mut self) {
        loop {
            match self.role.clone() {
                NodeRole::Follower  => self.run_follower().await,
                NodeRole::Candidate => self.run_candidate().await,
                NodeRole::Leader    => self.run_leader().await,
            }
        }
    }

    // ── Follower ──────────────────────────────────────────────────────────────
    //
    // Wait for a heartbeat from the leader. If none arrives before the election
    // timeout fires, convert to Candidate. The loop restarts the timer on every
    // inbound message, which resets the clock on valid leader contact.

    async fn run_follower(&mut self) {
        loop {
            let timeout = election_timeout();
            tokio::select! {
                _ = tokio::time::sleep(timeout) => {
                    println!("[raft {}] election timeout — starting election (term {})",
                             self.id, self.current_term + 1);
                    self.set_role(NodeRole::Candidate);
                    return;
                }
                msg = self.msg_rx.recv() => {
                    let Some(msg) = msg else { return };
                    let stay = self.handle_as_follower(msg).await;
                    if !stay { return; }
                    // Loop: fresh timer on next iteration.
                }
            }
        }
    }

    /// Handle one message while in Follower state.
    /// Returns `true` to stay in follower and reset the timer, `false` to exit.
    async fn handle_as_follower(&mut self, msg: RaftMsg) -> bool {
        match msg {
            RaftMsg::AppendRequest { args, reply } => {
                if args.term > self.current_term {
                    self.step_down(args.term);
                }
                let r = self.handle_append_entries(args);
                let stayed_follower = self.role == NodeRole::Follower;
                let _ = reply.send(r);
                stayed_follower
            }
            RaftMsg::VoteRequest { args, reply } => {
                let r = self.handle_request_vote(args);
                let granted = r.vote_granted;
                let _ = reply.send(r);
                // Only reset timer if we actually granted the vote.
                granted || self.role == NodeRole::Follower
            }
            RaftMsg::Propose { done, .. } => {
                // Redirect: we are not the leader.
                let _ = done.send(Err("not leader"));
                true
            }
            // Stale replies from previous term — ignore.
            _ => true,
        }
    }

    // ── Candidate ─────────────────────────────────────────────────────────────
    //
    // Increment term, vote for self, broadcast RequestVote to all peers.
    // Collect replies until we have a quorum (→ Leader) or the timer fires
    // (→ restart election with a new random timeout).

    async fn run_candidate(&mut self) {
        self.current_term += 1;
        self.voted_for = Some(self.id);
        let mut votes = 1usize; // we vote for ourselves

        let args = RequestVoteArgs {
            term: self.current_term,
            candidate_id: self.id,
            last_log_index: self.log.last_index(),
            last_log_term: self.log.last_term(),
        };
        for (&pid, &addr) in &self.peer_addrs {
            spawn_vote_request(pid, addr, args.clone(), self.msg_tx.clone());
        }

        println!("[raft {}] candidate for term {}, need {}/{} votes",
                 self.id, self.current_term, self.quorum, self.peer_addrs.len() + 1);

        let deadline = tokio::time::Instant::now() + election_timeout();

        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            tokio::select! {
                _ = tokio::time::sleep(remaining) => {
                    // Split vote or no quorum — stay Candidate, outer loop retries.
                    println!("[raft {}] election timed out, retrying", self.id);
                    return;
                }
                msg = self.msg_rx.recv() => {
                    let Some(msg) = msg else { return };
                    match msg {
                        RaftMsg::VoteReply { reply, .. } => {
                            if reply.term > self.current_term {
                                self.step_down(reply.term);
                                return;
                            }
                            if reply.vote_granted && reply.term == self.current_term {
                                votes += 1;
                                println!("[raft {}] got vote ({}/{})",
                                         self.id, votes, self.quorum);
                                if votes >= self.quorum {
                                    self.set_role(NodeRole::Leader);
                                    return;
                                }
                            }
                        }
                        // A valid leader emerged while we were campaigning.
                        RaftMsg::AppendRequest { args, reply } => {
                            if args.term >= self.current_term {
                                self.step_down(args.term);
                                let r = self.handle_append_entries(args);
                                let _ = reply.send(r);
                                return;
                            }
                            // Stale leader, reject.
                            let _ = reply.send(AppendEntriesReply {
                                term: self.current_term, success: false,
                                match_index: 0, from_id: self.id,
                            });
                        }
                        RaftMsg::VoteRequest { args, reply } => {
                            let r = self.handle_request_vote(args);
                            let stepped_down = self.role == NodeRole::Follower;
                            let _ = reply.send(r);
                            if stepped_down { return; }
                        }
                        RaftMsg::Propose { done, .. } => {
                            let _ = done.send(Err("not leader"));
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    // ── Leader ────────────────────────────────────────────────────────────────
    //
    // 1. Initialise per-peer next_index / match_index.
    // 2. Append a Noop entry to commit anything left over from prior terms.
    // 3. Drive a 50 ms heartbeat loop.
    // 4. Accept client Propose commands: append → replicate → commit → reply.

    async fn run_leader(&mut self) {
        println!("[raft {}] became leader for term {}", self.id, self.current_term);
        self.leader_id = Some(self.id);

        let next_idx = self.log.last_index() + 1;
        self.leader_state = Some(LeaderState {
            next_index:  self.peer_addrs.keys().map(|&id| (id, next_idx)).collect(),
            match_index: self.peer_addrs.keys().map(|&id| (id, 0)).collect(),
            pending: Vec::new(),
        });

        // Noop entry commits any prior-term entries that are already replicated
        // on a quorum but were never committed because the old leader crashed.
        self.log.append(self.current_term, Command::Noop);
        self.broadcast_append_entries();

        let heartbeat = Duration::from_millis(50);

        loop {
            tokio::select! {
                _ = tokio::time::sleep(heartbeat) => {
                    self.broadcast_append_entries();
                }
                msg = self.msg_rx.recv() => {
                    let Some(msg) = msg else { return };
                    let stay = self.handle_as_leader(msg).await;
                    if !stay { return; }
                }
            }
        }
    }

    async fn handle_as_leader(&mut self, msg: RaftMsg) -> bool {
        match msg {
            RaftMsg::AppendReply { from, reply } => {
                if reply.term > self.current_term {
                    self.step_down(reply.term);
                    return false;
                }
                if let Some(ls) = &mut self.leader_state {
                    if reply.success {
                        // Advance match_index monotonically.
                        let mi = ls.match_index.entry(from).or_insert(0);
                        *mi = (*mi).max(reply.match_index);
                        ls.next_index.insert(from, reply.match_index + 1);
                    } else {
                        // Follower rejected: jump to its actual position.
                        let ni = ls.next_index.entry(from).or_insert(1);
                        *ni = reply.match_index.saturating_add(1).max(1);
                        // Immediately retry with the corrected index.
                        // Drop the borrow on leader_state before calling send_append_to.
                        let _ = ls;
                        self.send_append_to(from);
                        return true;
                    }
                }
                self.maybe_advance_commit();
                self.apply_committed();
                self.resolve_pending();
                true
            }
            RaftMsg::Propose { cmd, done } => {
                let idx = self.log.append(self.current_term, cmd);
                if let Some(ls) = &mut self.leader_state {
                    ls.pending.push(PendingPropose { log_index: idx, done });
                }
                self.broadcast_append_entries();
                true
            }
            RaftMsg::AppendRequest { args, reply } => {
                if args.term > self.current_term {
                    // Higher term: step down, process the request as follower.
                    self.step_down(args.term);
                    let r = self.handle_append_entries(args);
                    let _ = reply.send(r);
                    return false;
                }
                // We are the legitimate leader; reject the stale request.
                let _ = reply.send(AppendEntriesReply {
                    term: self.current_term, success: false,
                    match_index: 0, from_id: self.id,
                });
                true
            }
            RaftMsg::VoteRequest { args, reply } => {
                let r = self.handle_request_vote(args);
                let stepped_down = self.role != NodeRole::Leader;
                let _ = reply.send(r);
                !stepped_down
            }
            _ => true,
        }
    }

    // ── Core Raft RPCs ────────────────────────────────────────────────────────

    fn handle_request_vote(&mut self, args: RequestVoteArgs) -> RequestVoteReply {
        if args.term > self.current_term {
            self.step_down(args.term);
        }

        let can_vote = self.voted_for.is_none()
            || self.voted_for == Some(args.candidate_id);

        // Candidate's log must be at least as up-to-date as ours (§5.4.1).
        // "More up-to-date" = higher last term, or same term and longer log.
        let candidate_log_ok =
            (args.last_log_term, args.last_log_index)
                >= (self.log.last_term(), self.log.last_index());

        let vote_granted = args.term >= self.current_term && can_vote && candidate_log_ok;
        if vote_granted {
            self.voted_for = Some(args.candidate_id);
        }

        RequestVoteReply {
            term: self.current_term,
            vote_granted,
            voter_id: self.id,
        }
    }

    fn handle_append_entries(&mut self, args: AppendEntriesArgs) -> AppendEntriesReply {
        let reject = |term: u64, node_id: u64| AppendEntriesReply {
            term, success: false, match_index: 0, from_id: node_id,
        };

        if args.term < self.current_term {
            return reject(self.current_term, self.id);
        }

        // Valid leader contact — record who the leader is.
        self.leader_id = Some(args.leader_id);
        if self.role != NodeRole::Follower {
            self.set_role(NodeRole::Follower);
        }

        // Log consistency check: our log must contain an entry at prevLogIndex
        // with the same term as the leader recorded there.
        if args.prev_log_index > 0
            && self.log.term_at(args.prev_log_index) != args.prev_log_term
        {
            return AppendEntriesReply {
                term: self.current_term,
                success: false,
                // Hint at where our log actually agrees so the leader can skip
                // back to the right index in one round-trip.
                match_index: args.prev_log_index.saturating_sub(1),
                from_id: self.id,
            };
        }

        // Append entries, resolving any conflicts.
        for entry in args.entries {
            if entry.index <= self.log.last_index() {
                if self.log.term_at(entry.index) != entry.term {
                    // Conflicting entry: truncate and overwrite.
                    self.log.truncate_from(entry.index);
                    self.log.append_entry(entry);
                }
                // Identical entry already present — skip.
            } else {
                self.log.append_entry(entry);
            }
        }

        self.log.advance_commit(args.leader_commit);
        self.apply_committed();

        AppendEntriesReply {
            term: self.current_term,
            success: true,
            match_index: self.log.last_index(),
            from_id: self.id,
        }
    }

    // ── Leader helpers ────────────────────────────────────────────────────────

    fn broadcast_append_entries(&self) {
        let peer_ids: Vec<u64> = self.peer_addrs.keys().copied().collect();
        for peer_id in peer_ids {
            self.send_append_to(peer_id);
        }
    }

    fn send_append_to(&self, peer_id: u64) {
        let Some(ls) = &self.leader_state else { return };
        let Some(&addr) = self.peer_addrs.get(&peer_id) else { return };

        let next = ls.next_index.get(&peer_id).copied().unwrap_or(1);
        let prev_index = next.saturating_sub(1);
        let prev_term  = self.log.term_at(prev_index);
        let entries    = self.log.slice_from(next).to_vec();

        let args = AppendEntriesArgs {
            term: self.current_term,
            leader_id: self.id,
            prev_log_index: prev_index,
            prev_log_term: prev_term,
            entries,
            leader_commit: self.log.commit_index,
        };

        spawn_append_request(peer_id, addr, args, self.msg_tx.clone());
    }

    /// Advance commit_index to the highest index replicated on a quorum,
    /// but only for entries in the current term (Raft §5.4.2 safety rule).
    fn maybe_advance_commit(&mut self) {
        let Some(ls) = &self.leader_state else { return };

        // Gather all match indices; the leader always has every entry it appended.
        let mut indices: Vec<u64> = ls.match_index.values().copied().collect();
        indices.push(self.log.last_index());
        indices.sort_unstable();

        let n = indices.len();
        // The quorum-th largest value (sort ascending, take from the right end).
        // E.g. 3 nodes, quorum=2: [3,4,5].sort → [3,4,5], take [3-2]=1 → 4.
        let quorum_index = indices[n - self.quorum];

        if quorum_index > self.log.commit_index
            && self.log.term_at(quorum_index) == self.current_term
        {
            self.log.commit_index = quorum_index;
        }
    }

    fn apply_committed(&mut self) {
        for entry in self.log.take_unapplied() {
            let _ = self.apply_tx.send(entry);
        }
    }

    /// Resolve any client Propose futures whose entry is now committed.
    fn resolve_pending(&mut self) {
        let commit = self.log.commit_index;
        if let Some(ls) = &mut self.leader_state {
            let mut i = 0;
            while i < ls.pending.len() {
                if ls.pending[i].log_index <= commit {
                    let p = ls.pending.remove(i);
                    let _ = p.done.send(Ok(()));
                } else {
                    i += 1;
                }
            }
        }
    }

    // ── State transitions ─────────────────────────────────────────────────────

    fn set_role(&mut self, role: NodeRole) {
        self.role = role.clone();
        let _ = self.role_tx.send(role);
    }

    fn step_down(&mut self, new_term: u64) {
        self.current_term = new_term;
        self.voted_for = None;
        // Fail any pending proposes — the client must retry on the new leader.
        if let Some(ls) = self.leader_state.take() {
            for p in ls.pending {
                let _ = p.done.send(Err("lost leadership"));
            }
        }
        self.set_role(NodeRole::Follower);
    }
}

// ── Randomised election timeout (150–300 ms) ──────────────────────────────────

fn election_timeout() -> Duration {
    let ms = 150 + rand::random::<u64>() % 150;
    Duration::from_millis(ms)
}
