# Recommendation delivery recovery

Claim checks the current intent head, expiry and source grant in the quota
transaction. The deadline is exclusive. Late unknown-delivery reports cannot
reopen an acknowledged, released or unread-only claim. Reconciliation of
unsubmitted work returns reserved quota and keeps revoked content on hold.

## Behavior publish admission

The controller consumes decided snapshots before testing admission. Sealing and
authorization remain independent of provider availability. A row in
`behavior_publish_gate` coordinates each scope across restarts and controllers
using the same local SQLite file. Only a lease owner can update its retry state.
The two-minute lease follows the existing stale-claim window. This is not a
distributed lock. An interrupted unknown model call keeps the processing claim
until stale recovery. On process death, unreconciled token reservations remain
charged conservatively for that UTC day.

A healthy pass starts at most four recognition calls. A recovery pass starts one.
Authentication failures back off from one to fifteen minutes. Circuit, unavailable
fallback chain and other transient failures back off from five seconds to two
minutes. A native HTTP 429 also respects a longer Retry-After. A budget refusal
rechecks after one minute or at UTC midnight, whichever comes first. Every probe
still requires a current grant and a fresh budget reservation. No foreground retry
policy or daily allowance changes. A credential change is picked up on the next
eligible probe.

`Controller.PublishStats` separates sealed batches, considered rows, skipped
scheduling passes, recognition calls, observed native HTTP client attempts,
backoffs, probes, recoveries and committed snapshots. Counters are local to a
controller instance. Third-party transports need their own counters. Native
attempts measure HTTP client invocations and do not imply billing or receipt by
the remote service. Repeated deferrals log a reason transition and a five-minute
skip count without payloads, credentials or scope identifiers.
