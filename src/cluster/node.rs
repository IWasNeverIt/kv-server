use std::net::SocketAddr;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};

use crate::cluster::log::{Command, LogEntry};

// ── Wire-protocol types (serde, go over TCP) ──────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVoteArgs {
    pub term: u64,
    pub candidate_id: u64,
    pub last_log_index: u64,
    pub last_log_term: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVoteReply {
    pub term: u64,
    pub vote_granted: bool,
    /// The replying node's ID so the leader can route the reply correctly.
    pub voter_id: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesArgs {
    pub term: u64,
    pub leader_id: u64,
    pub prev_log_index: u64,
    pub prev_log_term: u64,
    pub entries: Vec<LogEntry>,
    pub leader_commit: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesReply {
    pub term: u64,
    pub success: bool,
    /// Where the follower's log actually ends — avoids O(n) back-off on the
    /// leader side by jumping straight to the right next_index.
    pub match_index: u64,
    pub from_id: u64,
}

/// Everything that flows over the TCP wire between Raft peers.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WireMsg {
    RequestVote(RequestVoteArgs),
    VoteReply(RequestVoteReply),
    AppendEntries(AppendEntriesArgs),
    AppendReply(AppendEntriesReply),
}

// ── Internal channel message (never serialised) ───────────────────────────────
//
// All inbound events for RaftNode arrive through a single mpsc channel as
// RaftMsg.  Requests from peers include a oneshot sender so the node can reply
// without knowing how the reply gets back onto the wire.

pub enum RaftMsg {
    /// A peer is requesting our vote (we must reply via the oneshot).
    VoteRequest {
        args: RequestVoteArgs,
        reply: oneshot::Sender<RequestVoteReply>,
    },
    /// A leader is sending us entries / a heartbeat (we must reply).
    AppendRequest {
        args: AppendEntriesArgs,
        reply: oneshot::Sender<AppendEntriesReply>,
    },
    /// A reply came back for a RequestVote we sent.
    VoteReply { from: u64, reply: RequestVoteReply },
    /// A reply came back for an AppendEntries we sent.
    AppendReply { from: u64, reply: AppendEntriesReply },
    /// A connected client wants to commit a command (leader only).
    Propose {
        cmd: Command,
        done: oneshot::Sender<Result<(), &'static str>>,
    },
}

// ── Framing: 4-byte big-endian length prefix + JSON body ─────────────────────

async fn send_wire(stream: &mut TcpStream, msg: &WireMsg) -> std::io::Result<()> {
    let bytes = serde_json::to_vec(msg)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    stream.write_all(&(bytes.len() as u32).to_be_bytes()).await?;
    stream.write_all(&bytes).await
}

async fn recv_wire(stream: &mut TcpStream) -> std::io::Result<WireMsg> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf).await?;
    serde_json::from_slice(&buf)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

/// Open a connection, send one WireMsg, receive one reply, close.
pub async fn call_wire(addr: SocketAddr, msg: &WireMsg) -> Option<WireMsg> {
    let mut stream = TcpStream::connect(addr).await.ok()?;
    send_wire(&mut stream, msg).await.ok()?;
    recv_wire(&mut stream).await.ok()
}

// ── Inbound RPC listener ──────────────────────────────────────────────────────
//
// Accepts TCP connections from any peer. For each connection, reads one WireMsg,
// wraps it in a RaftMsg (with a oneshot for the reply), sends it to RaftNode,
// waits for the reply on the oneshot, then writes the reply back.

pub async fn rpc_listener(addr: SocketAddr, tx: mpsc::Sender<RaftMsg>) {
    let listener = TcpListener::bind(addr).await
        .unwrap_or_else(|e| panic!("cannot bind raft port {}: {}", addr, e));
    println!("[raft] listening for peer RPCs on {}", addr);

    loop {
        let Ok((mut stream, _)) = listener.accept().await else { continue };
        let tx = tx.clone();
        tokio::spawn(async move {
            let Ok(wire) = recv_wire(&mut stream).await else { return };
            match wire {
                WireMsg::RequestVote(args) => {
                    let (rtx, rrx) = oneshot::channel();
                    if tx.send(RaftMsg::VoteRequest { args, reply: rtx }).await.is_err() {
                        return;
                    }
                    if let Ok(reply) = rrx.await {
                        let _ = send_wire(&mut stream, &WireMsg::VoteReply(reply)).await;
                    }
                }
                WireMsg::AppendEntries(args) => {
                    let (rtx, rrx) = oneshot::channel();
                    if tx.send(RaftMsg::AppendRequest { args, reply: rtx }).await.is_err() {
                        return;
                    }
                    if let Ok(reply) = rrx.await {
                        let _ = send_wire(&mut stream, &WireMsg::AppendReply(reply)).await;
                    }
                }
                _ => {} // replies never arrive at the listener
            }
        });
    }
}

// ── Outbound RPC helpers ──────────────────────────────────────────────────────
//
// Each helper spawns a task that dials the peer, sends the RPC, reads the reply,
// and routes it back into the RaftNode's inbound channel as a *Reply variant.
// If the peer is unreachable the reply is simply dropped (the election timeout
// or heartbeat timer will trigger a retry).

pub fn spawn_vote_request(
    peer_id: u64,
    addr: SocketAddr,
    args: RequestVoteArgs,
    tx: mpsc::Sender<RaftMsg>,
) {
    tokio::spawn(async move {
        let wire = WireMsg::RequestVote(args);
        if let Some(WireMsg::VoteReply(reply)) = call_wire(addr, &wire).await {
            let _ = tx.send(RaftMsg::VoteReply { from: peer_id, reply }).await;
        }
    });
}

pub fn spawn_append_request(
    peer_id: u64,
    addr: SocketAddr,
    args: AppendEntriesArgs,
    tx: mpsc::Sender<RaftMsg>,
) {
    tokio::spawn(async move {
        // Retry once after a short pause if the peer is temporarily unreachable.
        for attempt in 0..2u32 {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let wire = WireMsg::AppendEntries(args.clone());
            if let Some(WireMsg::AppendReply(reply)) = call_wire(addr, &wire).await {
                let _ = tx.send(RaftMsg::AppendReply { from: peer_id, reply }).await;
                return;
            }
        }
    });
}
