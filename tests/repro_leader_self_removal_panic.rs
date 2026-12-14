//! Standalone native reproductions of tikv/raft-rs panics when a leader removes itself
//! (maybe_commit & on_persist_entries) and when a removed node restores a snapshot.
//! Zero Spock dependency — uses only `raft` public API.

use raft::prelude::*;
use raft::storage::MemStorage;
use raft::{Config, RawNode, StateRole};
use slog::{Discard, Logger, o};

fn drain_all_msgs(rd: &mut raft::Ready) -> Vec<Message> {
    let mut out = rd.take_messages();
    out.extend(rd.take_persisted_messages());
    out
}

fn step_and_deliver(nodes: &mut [RawNode<MemStorage>], stores: &[MemStorage], msgs: Vec<Message>) {
    let mut queue = msgs;
    let mut guard = 0;
    while !queue.is_empty() && guard < 200 {
        guard += 1;
        let mut next = Vec::new();
        for m in queue {
            let idx = (m.to - 1) as usize;
            nodes[idx].step(m).unwrap();
        }
        for i in 0..nodes.len() {
            if nodes[i].has_ready() {
                let mut rd = nodes[i].ready();
                next.extend(rd.take_messages());
                if !rd.entries().is_empty() {
                    stores[i].wl().append(rd.entries()).unwrap();
                }
                if let Some(hs) = rd.hs() {
                    stores[i].wl().set_hardstate(hs.clone());
                }
                next.extend(rd.take_persisted_messages());
                let mut light = nodes[i].advance(rd);
                next.extend(light.take_messages());
                nodes[i].advance_apply();
            }
        }
        queue = next;
    }
}

/// Reproduces panic in Raft::maybe_commit (src/raft.rs:962):
/// Leader 1 removes itself via ConfChange while another entry is also in flight;
/// after applying RemoveNode(1), follower MsgAppendResponse advances commit index ->
/// self.mut_prs().get_mut(self_id).unwrap() PANICS!
#[test]
fn repro_leader_self_removal_maybe_commit_panics() {
    let logger = Logger::root(Discard, o!());
    let mut cs = ConfState::default();
    cs.voters = vec![1, 2, 3];

    let stores: Vec<MemStorage> = (0..3).map(|_| MemStorage::new_with_conf_state(cs.clone())).collect();
    let mut nodes: Vec<RawNode<MemStorage>> = (1..=3u64)
        .map(|id| RawNode::new(&Config::new(id), stores[(id - 1) as usize].clone(), &logger).unwrap())
        .collect();

    // Elect node 1 as leader.
    nodes[0].campaign().unwrap();
    let mut rd = nodes[0].ready();
    let msgs = drain_all_msgs(&mut rd);
    if let Some(hs) = rd.hs() { stores[0].wl().set_hardstate(hs.clone()); }
    if !rd.entries().is_empty() { stores[0].wl().append(rd.entries()).unwrap(); }
    let mut light = nodes[0].advance(rd);
    let mut all = msgs;
    all.extend(light.take_messages());
    nodes[0].advance_apply();
    step_and_deliver(&mut nodes, &stores, all);
    assert_eq!(nodes[0].raft.state, StateRole::Leader);

    // Leader 1 proposes ConfChange removing itself (node 1), plus a follow-up entry.
    let mut cc = ConfChangeV2::default();
    let mut single = ConfChangeSingle::default();
    single.node_id = 1;
    single.set_change_type(ConfChangeType::RemoveNode);
    cc.changes.push(single);
    nodes[0].propose_conf_change(vec![], cc.clone()).unwrap();
    nodes[0].propose(vec![], b"after-remove".to_vec()).unwrap();

    // Persist on leader 1 and replicate ONLY the conf change + entry to followers 2 & 3,
    // stopping before delivering followers' final AppendResponse for the follow-up entry.
    let mut rd = nodes[0].ready();
    let mut to_followers = drain_all_msgs(&mut rd);
    if !rd.entries().is_empty() { stores[0].wl().append(rd.entries()).unwrap(); }
    if let Some(hs) = rd.hs() { stores[0].wl().set_hardstate(hs.clone()); }
    let mut light = nodes[0].advance(rd);
    to_followers.extend(light.take_messages());
    nodes[0].advance_apply();

    // Let follower 2 & 3 process the AppendEntries and collect their AppendResponses.
    let mut responses = Vec::new();
    for m in to_followers {
        let idx = (m.to - 1) as usize;
        nodes[idx].step(m).unwrap();
        if nodes[idx].has_ready() {
            let mut r = nodes[idx].ready();
            responses.extend(r.take_messages());
            if !r.entries().is_empty() { stores[idx].wl().append(r.entries()).unwrap(); }
            if let Some(hs) = r.hs() { stores[idx].wl().set_hardstate(hs.clone()); }
            responses.extend(r.take_persisted_messages());
            let mut l = nodes[idx].advance(r);
            responses.extend(l.take_messages());
            nodes[idx].advance_apply();
        }
    }

    // Apply RemoveNode(1) on leader 1 directly (simulating committing & applying cc while another
    // entry at a higher index is still uncommitted on leader 1), then feed follower AppendResponses!
    let _ = nodes[0].apply_conf_change(&cc).unwrap();
    assert_eq!(nodes[0].raft.state, StateRole::Leader);
    assert!(nodes[0].raft.prs().get(1).is_none());

    // Now stepping follower AppendResponse causes leader 1 to call maybe_commit() -> PANICS!
    for r in responses {
        if r.to == 1 {
            nodes[0].step(r).unwrap();
        }
    }
}

/// Reproduces panic in Raft::on_persist_entries (src/raft.rs:1162):
/// Leader 1 uses async persistence (advance_append_async + on_persist_ready), applies
/// RemoveNode(1), and then on_persist_ready fires for a subsequent entry -> PANICS!
#[test]
fn repro_leader_self_removal_on_persist_entries_panics() {
    let logger = Logger::root(Discard, o!());
    let mut cs = ConfState::default();
    cs.voters = vec![1, 2, 3];

    let stores: Vec<MemStorage> = (0..3).map(|_| MemStorage::new_with_conf_state(cs.clone())).collect();
    let mut nodes: Vec<RawNode<MemStorage>> = (1..=3u64)
        .map(|id| RawNode::new(&Config::new(id), stores[(id - 1) as usize].clone(), &logger).unwrap())
        .collect();

    // Elect node 1 as leader.
    nodes[0].campaign().unwrap();
    let mut rd = nodes[0].ready();
    let mut all = drain_all_msgs(&mut rd);
    if let Some(hs) = rd.hs() { stores[0].wl().set_hardstate(hs.clone()); }
    if !rd.entries().is_empty() { stores[0].wl().append(rd.entries()).unwrap(); }
    let mut light = nodes[0].advance(rd);
    all.extend(light.take_messages());
    nodes[0].advance_apply();
    step_and_deliver(&mut nodes, &stores, all);
    assert_eq!(nodes[0].raft.state, StateRole::Leader);

    // Propose an entry, start async persist, apply ConfChange removing leader 1 before
    // on_persist_ready arrives (valid in pipelined async persistence!).
    let mut cc = ConfChangeV2::default();
    let mut single = ConfChangeSingle::default();
    single.node_id = 1;
    single.set_change_type(ConfChangeType::RemoveNode);
    cc.changes.push(single);

    nodes[0].propose(vec![], b"inflight".to_vec()).unwrap();
    let rd = nodes[0].ready();
    let num = rd.number();
    stores[0].wl().append(rd.entries()).unwrap();
    nodes[0].advance_append_async(rd);

    // Apply RemoveNode(1) on leader 1 (leader remains StateRole::Leader per post_conf_change)
    nodes[0].apply_conf_change(&cc).unwrap();
    assert_eq!(nodes[0].raft.state, StateRole::Leader);

    // Async persistence notification arrives -> Raft::on_persist_entries -> PANICS at src/raft.rs:1162!
    nodes[0].on_persist_ready(num);
}

