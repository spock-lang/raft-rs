//! Standalone native reproduction of tikv/raft-rs RawNode::campaign() bug on non-promotable nodes.
//! Zero Spock dependency — uses only `raft` public API.

use raft::prelude::*;
use raft::storage::MemStorage;
use raft::{Config, RawNode, StateRole};
use slog::{Discard, Logger, o};

#[test]
fn repro_campaign_on_empty_conf_panics() {
    let logger = Logger::root(Discard, o!());
    let cfg = Config::new(1);
    let mut node = RawNode::new(&cfg, MemStorage::new(), &logger).unwrap();
    assert!(!node.raft.promotable());
    // Calling public RawNode::campaign() on an unbootstrapped / empty-conf node
    // panics inside Raft::become_leader at src/raft.rs:1341:
    //   self.mut_prs().get_mut(id).unwrap().become_replicate();
    node.campaign().unwrap();
    assert_eq!(node.raft.state, StateRole::Follower);
    assert_eq!(node.raft.term, 0);
}

#[test]
fn repro_campaign_on_learner_becomes_candidate() {
    let logger = Logger::root(Discard, o!());
    let mut cs = ConfState::default();
    cs.voters = vec![1, 2, 3];
    cs.learners = vec![4];
    let cfg = Config::new(4);
    let mut learner = RawNode::new(&cfg, MemStorage::new_with_conf_state(cs), &logger).unwrap();
    assert!(!learner.raft.promotable());
    // A learner must never become Candidate or increment term on campaign().
    learner.campaign().unwrap();
    assert_eq!(learner.raft.state, StateRole::Follower);
    assert_eq!(learner.raft.term, 0);
}

