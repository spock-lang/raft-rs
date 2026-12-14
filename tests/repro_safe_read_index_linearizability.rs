//! Standalone native reproduction of tikv/raft-rs ReadOnlyOption::Safe linearizability violation!
//! Zero Spock dependency — uses only `raft` public API.
//!
//! Scenario:
//! 1. 2-node cluster {1, 2} with ReadOnlyOption::Safe (strict quorum-confirmed linearizable reads).
//! 2. Node 1 is elected Leader in term 1.
//! 3. Node 1 proposes, commits, and applies ConfChange(RemoveNode(1)), shrinking voters to {2}.
//!    Per Raft::post_conf_change (src/raft.rs:2839), Node 1 remains StateRole::Leader in term 1.
//! 4. Node 1 is partitioned from Node 2.
//! 5. Node 2 (now the sole voter {2}) elects itself Leader in term 2 and commits a new write
//!    at index `committed_on_2 > committed_on_1`.
//! 6. A client calls `node1.read_index(...)` on partitioned Node 1 (with ReadOnlyOption::Safe).
//! 7. BUG: `handle_read_index` checks `self.prs().is_singleton()` which only checks
//!    `voters.incoming.len() == 1` without verifying `self.id` is that single voter!
//!    Node 1 immediately answers the Safe ReadIndex with stale `committed_on_1 < committed_on_2`
//!    without contacting Node 2 — violating linearizability!

use raft::prelude::*;
use raft::storage::MemStorage;
use raft::{Config, RawNode, ReadOnlyOption, StateRole};
use slog::{Discard, Logger, o};

fn process_ready(node: &mut RawNode<MemStorage>, store: &MemStorage, cc: &ConfChangeV2, out_msgs: &mut Vec<Message>) -> Vec<ReadState> {
    let mut read_states = Vec::new();
    if !node.has_ready() {
        return read_states;
    }
    let mut rd = node.ready();
    out_msgs.extend(rd.take_messages());
    read_states.extend(rd.take_read_states());
    if !rd.entries().is_empty() {
        store.wl().append(rd.entries()).unwrap();
    }
    if let Some(hs) = rd.hs() {
        store.wl().set_hardstate(hs.clone());
    }
    out_msgs.extend(rd.take_persisted_messages());
    for e in rd.take_committed_entries() {
        if e.get_entry_type() == EntryType::EntryConfChangeV2 {
            let cs = node.apply_conf_change(cc).unwrap();
            store.wl().set_conf_state(cs);
        }
    }
    let mut light = node.advance(rd);
    if let Some(commit) = light.commit_index() {
        store.wl().mut_hard_state().commit = commit;
    }
    out_msgs.extend(light.take_messages());
    for e in light.take_committed_entries() {
        if e.get_entry_type() == EntryType::EntryConfChangeV2 {
            let cs = node.apply_conf_change(cc).unwrap();
            store.wl().set_conf_state(cs);
        }
    }
    node.advance_apply();
    read_states
}

fn deliver_all(nodes: &mut [RawNode<MemStorage>], stores: &[MemStorage], cc: &ConfChangeV2) {
    let mut queue = Vec::new();
    for i in 0..nodes.len() {
        process_ready(&mut nodes[i], &stores[i], cc, &mut queue);
    }
    let mut guard = 0;
    while !queue.is_empty() && guard < 100 {
        guard += 1;
        let mut next = Vec::new();
        for m in queue {
            let idx = (m.to - 1) as usize;
            nodes[idx].step(m).unwrap();
        }
        for i in 0..nodes.len() {
            process_ready(&mut nodes[i], &stores[i], cc, &mut next);
        }
        queue = next;
    }
}

#[test]
fn repro_safe_read_index_violates_linearizability_after_leader_self_removal() {
    let logger = Logger::root(Discard, o!());
    let mut cs = ConfState::default();
    cs.voters = vec![1, 2];

    let stores = vec![
        MemStorage::new_with_conf_state(cs.clone()),
        MemStorage::new_with_conf_state(cs),
    ];
    let mut nodes: Vec<RawNode<MemStorage>> = (1..=2u64)
        .map(|id| {
            let mut c = Config::new(id);
            c.read_only_option = ReadOnlyOption::Safe;
            c.check_quorum = true;
            RawNode::new(&c, stores[(id - 1) as usize].clone(), &logger).unwrap()
        })
        .collect();

    let mut cc = ConfChangeV2::default();
    let mut single = ConfChangeSingle::default();
    single.node_id = 1;
    single.set_change_type(ConfChangeType::RemoveNode);
    cc.changes.push(single);

    // 1. Elect Node 1 as Leader in term 1.
    nodes[0].campaign().unwrap();
    deliver_all(&mut nodes, &stores, &cc);
    assert_eq!(nodes[0].raft.state, StateRole::Leader);
    assert_eq!(nodes[0].raft.term, 1);

    // 2. Node 1 removes itself via ConfChangeV2 -> voters becomes {2}.
    nodes[0].propose_conf_change(vec![], cc.clone()).unwrap();
    deliver_all(&mut nodes, &stores, &cc);

    // Confirm both nodes applied the removal; Node 1 is still Leader in term 1, voters = {2}.
    assert_eq!(nodes[0].raft.state, StateRole::Leader);
    assert!(!nodes[0].raft.prs().conf().voters().contains(1));
    assert!(nodes[0].raft.prs().conf().voters().contains(2));
    let committed_on_1 = nodes[0].raft.raft_log.committed;

    // 3. Partition Node 1 from Node 2. Node 2 (sole voter {2}) elects itself Leader in term 2
    //    and commits a brand new write at index > committed_on_1!
    nodes[1].campaign().unwrap();
    let mut dropped = Vec::new();
    for _ in 0..5 {
        process_ready(&mut nodes[1], &stores[1], &cc, &mut dropped);
    }
    assert_eq!(nodes[1].raft.state, StateRole::Leader);
    assert_eq!(nodes[1].raft.term, 2);

    nodes[1].propose(vec![], b"committed-in-term-2".to_vec()).unwrap();
    for _ in 0..5 {
        process_ready(&mut nodes[1], &stores[1], &cc, &mut dropped);
    }
    let committed_on_2 = nodes[1].raft.raft_log.committed;
    assert!(
        committed_on_2 > committed_on_1,
        "node 2 must have committed new entries: {committed_on_2} > {committed_on_1}"
    );

    // 4. Now a client issues a ReadOnlyOption::Safe ReadIndex on partitioned Node 1!
    //    Linearizability forbids returning any ReadState with index < committed_on_2.
    nodes[0].read_index(b"safe-read".to_vec());
    let mut out_from_1 = Vec::new();
    let read_states = process_ready(&mut nodes[0], &stores[0], &cc, &mut out_from_1);

    for rs in &read_states {
        assert!(
            rs.index >= committed_on_2,
            "LINEARIZABILITY VIOLATION in ReadOnlyOption::Safe! Partitioned removed leader 1              answered read_index with stale index {} while leader 2 already committed index {}",
            rs.index,
            committed_on_2
        );
    }
}

