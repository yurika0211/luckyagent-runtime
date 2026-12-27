# Recommendation delivery recovery

Claim checks the current intent head, expiry and source grant in the quota
transaction. The deadline is exclusive. Late unknown-delivery reports cannot
reopen an acknowledged, released or unread-only claim. Reconciliation of
unsubmitted work returns reserved quota and keeps revoked content on hold.
