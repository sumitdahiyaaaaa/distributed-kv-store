
# Fault-Tolerance and Recovery Experiments

**Experimenter:** Sumit Dahiya  
**Date:** December 22, 2026  
**Environment:** macOS, Python 3.9.6

## Experiment 1: Follower Failure and Recovery

### Objective
Evaluate whether the primary accepts writes while the follower is unavailable and whether replication catches up automatically after the follower restarts.

### Procedure
1. Started the primary and follower servers.
2. Inserted the student key and verified replication.
3. Terminated the follower process.
4. Submitted two additional writes to the primary during the outage.
5. Restarted the follower.
6. Compared the database state and sequence numbers.

### Results

| Metric | Primary | Follower |
|---|---:|---:|
| Final sequence number | 3 | 3 |
| Stored keys | 2 | 2 |
| University value recovered | Yes | Yes |

Result: PASS

## Experiment 2: Primary Crash Recovery

### Objective
Evaluate data persistence after abrupt process termination using the write-ahead log.

### Procedure
1. Verified that the primary contained two keys at sequence number 3.
2. Terminated the primary using SIGKILL.
3. Confirmed that the primary was unavailable.
4. Restarted the primary using the existing write-ahead log.
5. Verified the recovered values and sequence number.

### Results

| Metric | Before crash | After recovery |
|---|---:|---:|
| Sequence number | 3 | 3 |
| Stored keys | 2 | 2 |
| Observed lost keys | 0 | 0 |

Result: PASS

## Automated Testing

All six automated tests passed on the local development environment in 1.101 seconds.

## Conclusion

The experiments demonstrated asynchronous replication catch-up, continued primary write availability during a follower outage, and successful recovery of acknowledged writes following abrupt primary process termination.

These are limited local experiments and do not establish durability under hardware failure, network partitions, or every possible crash scenario.

