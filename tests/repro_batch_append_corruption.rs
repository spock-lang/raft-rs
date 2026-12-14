//! Standalone native reproduction of tikv/raft-rs batch_append corruption + follower panic!
//! Zero Spock dependency — uses only `raft` public API.
//!
//! Root cause (`src/util.rs:78-84`):
//! `is_continuous_ents(msg, ents)` returns `true` whenever `msg.entries.is_empty()`,
//! failing to check `msg.index + 1 == ents[0].index`.
//!
//! When `batch_append = true`, if the leader has queued an empty `MsgAppend { index: N, entries: [] }`
//! (e.g. from a commit broadcast) and then steps a rejecting `MsgAppendResponse` that rolls back
//! `pr.next_idx` to `K <= N`, `try_batching` appends `ents = [K..=N]` onto the queued empty
//! `MsgAppend` whose `msg.index` is STILL `N`!
//!
//! The follower then receives `MsgAppend { index: N, entries: [K..=N] }`, computes
//! `last_new_index = N + (N - K + 1) > leader.last_index()`, replies with a phantom matched index,
//! causing the leader to send `commit > follower.last_index()` and fatally crash the follower in
//! `RaftLog::commit_to` (`to_commit X is out of range [last_index Y]`)!

use raft::prelude::*;
use raft::storage::MemStorage;
use raft::{Config, RawNode, StateRole};
use slog::{Discard, Logger, o};

fn process_ready(node: &mut RawNode<MemStorage>, store: &MemStorage, out: &mut Vec<Message>) {
    if !node.has_ready() {
        return;
    }
    let mut rd = node.ready();
    out.extend(rd.take_messages());
    if !rd.entries().is_empty() {
        store.wl().append(rd.entries()).unwrap();
    }
    if let Some(hs) = rd.hs() {
        store.wl().set_hardstate(hs.clone());
    }
    out.extend(rd.take_persisted_messages());
    let mut light = node.advance(rd);
    if let Some(commit) = light.commit_index() {
        store.wl().mut_hard_state().commit = commit;
    }
    out.extend(light.take_messages());
    node.advance_apply();
}

fn deliver_all(nodes: &mut [RawNode<MemStorage>], stores: &[MemStorage]) {
    let mut q = Vec::new();
    for i in 0..nodes.len() {
        process_ready(&mut nodes[i], &stores[i], &mut q);
    }
    let mut guard = 0;
    while !q.is_empty() && guard < 100 {
        guard += 1;
        let mut next = Vec::new();
        for m in q {
            let idx = (m.to - 1) as usize;
            nodes[idx].step(m).unwrap();
        }
        for i in 0..nodes.len() {
            process_ready(&mut nodes[i], &stores[i], &mut next);
        }
        q = next;
    }
}

#[test]
fn repro_batch_append_corrupts_empty_msg_append_and_crashes_follower() {
    let logger = Logger::root(Discard, o!());
    let mut cs = ConfState::default();
    cs.voters = vec![1, 2, 3];

    let stores: Vec<MemStorage> = (0..3).map(|_| MemStorage::new_with_conf_state(cs.clone())).collect();
    let mut nodes: Vec<RawNode<MemStorage>> = (1..=3u64)
        .map(|id| {
            let mut c = Config::new(id);
            c.batch_append = true;
            RawNode::new(&c, stores[(id - 1) as usize].clone(), &logger).unwrap()
        })
        .collect();

    // 1. Elect node 1 as leader and commit entries 1..=3 across all 3 nodes.
    nodes[0].campaign().unwrap();
    deliver_all(&mut nodes, &stores);
    assert_eq!(nodes[0].raft.state, StateRole::Leader);

    nodes[0].propose(vec![], b"e2".to_vec()).unwrap();
    nodes[0].propose(vec![], b"e3".to_vec()).unwrap();
    deliver_all(&mut nodes, &stores);
    assert_eq!(nodes[0].raft.raft_log.committed, 3);
    assert_eq!(nodes[2].raft.raft_log.last_index(), 3);

    // 2. Propose entry 4 on leader 1; replicate & ack from node 2 ONLY (creating a commit broadcast
    //    empty MsgAppend { index: 3, entries: [] } queued to node 3 before ready() is drained),
    //    OR step a commit-advancing AppendResponse from node 2 followed immediately by a stale
    //    rejecting AppendResponse from node 3 in the same batch before ready()!
    nodes[0].propose(vec![], b"e4".to_vec()).unwrap();
    let mut msgs = Vec::new();
    process_ready(&mut nodes[0], &stores[0], &mut msgs);

    // Deliver entry 4 to node 2 and node 3, collect their AppendResponses, hold node 3's response.
    let mut from_node2 = Vec::new();
    for m in msgs {
        if m.to == 2 {
            nodes[1].step(m).unwrap();
            process_ready(&mut nodes[1], &stores[1], &mut from_node2);
        } else if m.to == 3 {
            // Node 3 also receives entry 4 (so node 3 has last_index = 4), we don't even need its ack yet
            nodes[2].step(m).unwrap();
            let mut ignored = Vec::new();
            process_ready(&mut nodes[2], &stores[2], &mut ignored);
        }
    }

    // Step node 2's AppendResponse(index=4) into leader 1 -> leader commits 4 and queues an
    // EMPTY MsgAppend { to: 3, index: 4, entries: [] } in leader 1's self.msgs!
    for m in from_node2 {
        if m.to == 1 {
            nodes[0].step(m).unwrap();
        }
    }

    // BEFORE calling leader.ready(), a delayed rejecting MsgAppendResponse arrives from node 3
    // (e.g. from an earlier reordered probe with reject_hint = 2, log_term = 1)!
    let mut stale_reject = Message::default();
    stale_reject.set_msg_type(MessageType::MsgAppendResponse);
    stale_reject.from = 3;
    stale_reject.to = 1;
    stale_reject.term = nodes[0].raft.term;
    stale_reject.index = 4;
    stale_reject.reject = true;
    stale_reject.reject_hint = 2;
    stale_reject.log_term = 1;
    nodes[0].step(stale_reject).unwrap();

    // Drain leader 1's messages and inspect any MsgAppend to node 3!
    let mut out = Vec::new();
    process_ready(&mut nodes[0], &stores[0], &mut out);
    for m in &out {
        if m.to == 3 && m.get_msg_type() == MessageType::MsgAppend && !m.entries.is_empty() {
            assert_eq!(
                m.index + 1,
                m.entries[0].index,
                "CORRUPTED MsgAppend produced by batch_append! msg.index={} but entries[0].index={} (entries len={})",
                m.index,
                m.entries[0].index,
                m.entries.len()
            );
        }
    }

    // Deliver the messages to node 3 and back to leader 1 -> on unpatched raft-rs, node 3 replies
    // with phantom matched index 6 (> leader last_index 4!) and subsequently panics on commit_to!
    for m in out {
        if m.to == 3 {
            nodes[2].step(m).unwrap();
        }
    }
    let mut node3_out = Vec::new();
    process_ready(&mut nodes[2], &stores[2], &mut node3_out);
    for m in &node3_out {
        if m.get_msg_type() == MessageType::MsgAppendResponse {
            assert!(
                m.index <= nodes[0].raft.raft_log.last_index(),
                "Follower 3 replied with phantom index {} > leader last_index {}!",
                m.index,
                nodes[0].raft.raft_log.last_index()
            );
        }
    }
}

