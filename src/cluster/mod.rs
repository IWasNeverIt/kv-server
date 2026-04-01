pub mod log;
pub mod node;
pub mod raft;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use tokio::sync::{mpsc, oneshot, watch};

pub use log::Command;
pub use node::RaftMsg;
pub use raft::NodeRole;

use crate::cluster::log::LogEntry;
use crate::cluster::node::rpc_listener;
use crate::cluster::raft::RaftNode;

// ── StateMachine ──────────────────────────────────────────────────────────────
//
// The existing in-memory KV store implements this trait. Committed log entries
// are applied through it so the store is mutated only once an entry is durable
// on a quorum — never directly in the command handler.

pub trait StateMachine: Send + 'static {
    fn apply(&mut self, cmd: Command);
}

// ── Cluster config ────────────────────────────────────────────────────────────

pub struct PeerConfig {
    pub id: u64,
    pub raft_addr: SocketAddr,
}

pub struct ClusterConfig {
    pub node_id: u64,
    /// Port clients (redis-cli, etc.) connect to.
    pub client_addr: SocketAddr,
    /// Port used for Raft peer-to-peer RPCs.
    pub raft_addr: SocketAddr,
    pub peers: Vec<PeerConfig>,
}

impl ClusterConfig {
    /// Build a ClusterConfig from environment variables:
    ///
    /// ```
    /// RAFT_NODE_ID=1
    /// RAFT_ADDR=127.0.0.1:7001
    /// RAFT_CLIENT_PORT=6379           (optional, default 6379)
    /// RAFT_PEERS=2,127.0.0.1:7002;3,127.0.0.1:7003
    /// ```
    pub fn from_env() -> Option<Self> {
        let node_id: u64 = std::env::var("RAFT_NODE_ID").ok()?.parse().ok()?;
        let raft_addr: SocketAddr = std::env::var("RAFT_ADDR").ok()?.parse().ok()?;
        let client_port: u16 = std::env::var("RAFT_CLIENT_PORT")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(6379);
        let client_addr = format!("127.0.0.1:{}", client_port).parse().ok()?;

        let mut peers = Vec::new();
        for entry in std::env::var("RAFT_PEERS").ok()?.split(';') {
            let mut parts = entry.splitn(2, ',');
            let id: u64 = parts.next()?.trim().parse().ok()?;
            let addr: SocketAddr = parts.next()?.trim().parse().ok()?;
            peers.push(PeerConfig { id, raft_addr: addr });
        }

        Some(ClusterConfig { node_id, client_addr, raft_addr, peers })
    }
}

// ── ClusterHandle ─────────────────────────────────────────────────────────────
//
// Given to the command handler so it can submit writes to Raft and check
// whether this node is currently the leader.

pub struct ClusterHandle {
    msg_tx: mpsc::Sender<RaftMsg>,
    role_rx: watch::Receiver<NodeRole>,
}

impl ClusterHandle {
    /// Submit a write command to the Raft log. Blocks until the entry is
    /// committed by a quorum and applied to the state machine, then returns.
    /// Returns `Err` if this node is not the leader or the cluster is
    /// unavailable — the caller should surface this to the client.
    pub async fn propose(&self, cmd: Command) -> Result<(), &'static str> {
        let (done_tx, done_rx) = oneshot::channel();
        self.msg_tx
            .send(RaftMsg::Propose { cmd, done: done_tx })
            .await
            .map_err(|_| "cluster unavailable")?;
        done_rx.await.map_err(|_| "cluster error")?
    }

    pub fn is_leader(&self) -> bool {
        *self.role_rx.borrow() == NodeRole::Leader
    }

    /// Returns the ID of the current leader if known (for redirect hints).
    pub fn leader_hint(&self) -> Option<u64> {
        // The leader publishes its own ID via the watch channel indirectly;
        // for now callers learn the leader from the MOVED error convention.
        if self.is_leader() { None } else { None } // extended in future PRs
    }
}

// ── start_cluster ─────────────────────────────────────────────────────────────
//
// Wires everything together:
//   1. Spawn rpc_listener — inbound RPCs from peers.
//   2. Build RaftNode and spawn its run loop.
//   3. Spawn the applier task — applies committed entries to the state machine.
//
// Returns a ClusterHandle the command handler uses for proposals.

pub async fn start_cluster<S>(config: ClusterConfig, state_machine: Arc<Mutex<S>>) -> ClusterHandle
where
    S: StateMachine,
{
    let (msg_tx, msg_rx) = mpsc::channel::<RaftMsg>(256);
    let (apply_tx, mut apply_rx) = mpsc::unbounded_channel::<LogEntry>();
    let (role_tx, role_rx) = watch::channel(NodeRole::Follower);

    // Build peer address map.
    let peer_addrs: HashMap<u64, SocketAddr> = config
        .peers
        .iter()
        .map(|p| (p.id, p.raft_addr))
        .collect();

    // ── 1. Inbound RPC listener ───────────────────────────────────────────────
    let listener_tx = msg_tx.clone();
    let raft_addr = config.raft_addr;
    tokio::spawn(async move {
        rpc_listener(raft_addr, listener_tx).await;
    });

    // ── 2. RaftNode ───────────────────────────────────────────────────────────
    let node = RaftNode::new(
        config.node_id,
        peer_addrs,
        msg_rx,
        msg_tx.clone(),
        apply_tx,
        role_tx,
    );
    tokio::spawn(async move { node.run().await });

    // ── 3. Applier task ───────────────────────────────────────────────────────
    // Receives committed LogEntry values and applies them to the state machine.
    // This is the *only* path that mutates the store in cluster mode.
    tokio::spawn(async move {
        while let Some(entry) = apply_rx.recv().await {
            let mut sm = state_machine.lock().unwrap();
            sm.apply(entry.command);
        }
    });

    ClusterHandle { msg_tx, role_rx }
}
