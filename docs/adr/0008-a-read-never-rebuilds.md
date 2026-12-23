# 8. A read never rebuilds

## Decision

A projection is **current** when it was built by the code running now:
same version, same tables. A new version, or any change to its tables, makes it not current, and the engine's loop rebuilds it from the whole log; a read never writes, and reads one that is not current as not yet built (no rows, no dead letters), unless a newer version built it. An event it fails on, or that writes an undeclared table, becomes a **dead letter**: skipped, or (declared `stop`) held there.

**A read never rebuilds.** Rebuilding drops rows, so only the loop does it, or an explicit `rebuild`; every read (`query`, `rows`, `row`, `dead_letters`, a retry) takes a projection as it stands and answers one built by older code as not yet built. A read thus never serves, nor a retry writes to, rows another version made. The store checks again, in the transaction that reads or writes, that the projection is built as the engine judged it (ADR 0011); one rebuilt between is judged anew.

**An older version leaves what a newer one built.** A projection whose checkpoint carries a higher version than the code running now is refused `newer_version`: the loop neither rebuilds nor follows it, and every read refuses it rather than answer no rows. `tick` and `settle` answer that refusal once their other loops and projections ran. A program that gets `newer_version` is the older of two running on one store: it hands over to the newer one (a daemon swaps to the installed version) and does not retry.

A program rolled back on purpose calls `Engine::rebuild`, which starts the projection anew at its own version, whatever built it; the next tick catches it up.

## Why

During a deploy, old and new code run side by side. A read that rebuilt
would drop the rows the other version serves; a read that served the
other version's rows would answer with code that is not running. An
older version that rebuilt what a newer one built would take turns with it,
each rebuilding from the log's start, and neither would ever settle. The
version only rises in a deploy, so the higher one is the one to keep; a
rollback is a decision, made by an explicit call.
