# Membership transition cases for PIC1/PIC2 review

These cases describe the serialized single-voter change algorithm and its
regression coverage. See [G4](checkpoints/G4.md) for tested revisions and
Compose evidence.

| Case | Required observation | Coverage |
| --- | --- | --- |
| Latest effective configuration | Before commit, the latest log configuration controls quorum and the committed view stays unchanged. | `latest_uncommitted_configuration_is_effective_and_truncation_restores_prior` and `new_leader_rolls_back_an_uncommitted_removal_recovered_from_disk`. |
| Truncation and restart | Recovery retains the last log configuration without claiming it committed; a new leader can overwrite it and restore the previous view. | `new_leader_rolls_back_an_uncommitted_removal_recovered_from_disk`. |
| Current-term guard | A new leader does not stage or propose a change until an entry from its current term has committed; an outstanding log change blocks further proposals until applied. | Admission and staging in `raft-core/src/membership.rs`. |
| Staging | The learner cannot count toward quorum and is not promoted before reaching the target durably; KV continues while admin requests wait. | `staged_add_serializes_with_leader_removal_and_retries_after_failover`, `expired_learner_does_not_block_the_queue_or_accept_a_conflicting_key`, and `compose_membership.py`. |
| Leader removal | Commit with the new voter set; step down, apply, and return the result. The successor returns the same configuration for the same request key. | `staged_add_serializes_with_leader_removal_and_retries_after_failover` and `compose_membership.py`. |
| Removed voter restart | An unadmitted or removed node cannot vote in the new configuration. An offline voter that restarts from an old log cannot disrupt a leader that knows its removal. | `a_removed_voter_restarting_from_an_old_log_cannot_disrupt_the_leader` and `compose_joiner.py`. |
| Compacted catch-up | A staged node can install a snapshot, catch up, and restart with the committed configuration. Retry preserves the compacted admin result. | `staged_joiner_restores_compacted_kv_and_admin_retry_returns_original_configuration`. |
| Transitional traffic | Append and snapshot traffic is not filtered by membership, including from a leader pending its own removal. | `staged_add_serializes_with_leader_removal_and_retries_after_failover` and `compose_membership.py`. |

Run the deterministic cases with `cargo test -p raft-core --test simulation --locked`.
PIC 1 and PIC 2 review the transition and durability behavior together before
the integration gate is formally closed.
