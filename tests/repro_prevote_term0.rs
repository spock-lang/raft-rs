//! Standalone native reproduction of tikv/raft-rs panic on PreVote rejection at term 0.
//! Zero Spock dependency — uses only `raft` public API.

use raft::prelude::*;
use raft::storage::MemStorage;
use raft::{Config, RawNode};
use slog::{Discard, Logger, o};

fn drain_all_msgs(rd: &mut raft::Ready) -> Vec<Message> {
    let mut out = rd.take_messages();
    out.extend(rd.take_persisted_messages());
    out
}

#[test]
fn repro_prevote_reject_at_term_zero_panics() {
    let logger = Logger::root(Discard, o!());
    let mut cs = ConfState::default();
    cs.voters = vec![1, 2, 3];

    let mut c1 = Config::new(1);
    c1.pre_vote = true;
    c1.priority = 0;

    let mut c2 = Config::new(2);
    c2.pre_vote = true;
    c2.priority = 1; // higher priority than node 1

    let mut n1 = RawNode::new(&c1, MemStorage::new_with_conf_state(cs.clone()), &logger).unwrap();
    let mut n2 = RawNode::new(&c2, MemStorage::new_with_conf_state(cs), &logger).unwrap();

    // Node 1 starts a PreVote campaign while both nodes are at term 0.
    n1.campaign().unwrap();
    let mut rd1 = n1.ready();
    let msgs: Vec<Message> = drain_all_msgs(&mut rd1).into_iter().filter(|m| m.to == 2).collect();
    assert!(!msgs.is_empty(), "expected MsgRequestPreVote to node 2");
    n1.advance(rd1);

    // Node 2 (at term 0, priority 1 > 0) rejects the PreVote and panics in RaftCore::send:
    //   "term should be set when sending MsgRequestPreVoteResponse"
    for m in msgs {
        n2.step(m).unwrap();
    }

    // Drain node 2's rejection back to node 1; node 1 must stay at term 0 (no term inflation)
    // and neither node may panic.
    let mut rd2 = n2.ready();
    let resps = drain_all_msgs(&mut rd2);
    assert_eq!(resps.len(), 1);
    assert_eq!(resps[0].get_msg_type(), MessageType::MsgRequestPreVoteResponse);
    assert!(resps[0].reject);
    n2.advance(rd2);

    for r in resps {
        n1.step(r).unwrap();
    }
    assert_eq!(n1.raft.term, 0);
    assert_eq!(n2.raft.term, 0);
}

