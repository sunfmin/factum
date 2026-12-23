------------------------------- MODULE Tasks -------------------------------
(* What factum promises for the tasks a process queues and workers pull    *)
(* (ADR 0005), as the simulation's workers run them                        *)
(* (crates/conformance/src/sim/tasks.rs): each task is the one step of a process *)
(* of its own; it is printed (at most once) or delivered (one at a time    *)
(* per ordering key, in order, paced), either tried twice.                 *)
(*                                                                         *)
(* One action for each store write, and for a worker given its task: the   *)
(* simulation pauses a worker after each, and prints one record per step,  *)
(* so its runs are traces of this model. Time is left out: any lease may   *)
(* have run out, any backoff or pace may have passed, at any step, and a   *)
(* worker may stop between any two steps forever.                          *)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Attempts,   \* the attempts each task type declares (sim/tasks.rs)
    Keys,       \* the ordering keys of deliveries
    MaxTasks    \* bound: how many tasks TLC queues

VARIABLES
    tasks,    \* each task as the simulation prints it (sim/tasks.rs, `tasks_state`)
    paced,    \* the ordering keys held back by the pace of a task that ended
    claims    \* the attempts workers hold: claimed, or given and not reported

vars == <<tasks, paced, claims>>

AtMostOnce(type) == type = "print"
NoRow == [exists |-> FALSE, held |-> FALSE, attempts |-> 0, taken_over |-> FALSE, waiting |-> FALSE]
NewRow == [NoRow EXCEPT !.exists = TRUE]
T == DOMAIN tasks

(* Whether a claim ends the task without running it                        *)
(* (`RetryPolicy::on_claim`).                                              *)
Spent(type, row) == row.taken_over /\ (AtMostOnce(type) \/ row.attempts > Attempts)

(* The tasks of `t`'s ordering key, `t` aside.                             *)
Rivals(t) == {u \in T \ {t} : tasks[t].key # "" /\ tasks[u].key = tasks[t].key}

-----------------------------------------------------------------------------
\* A process is started for the task (sim `queue`); its row is not there yet.
Queue(type, key) ==
    /\ tasks' = Append(tasks, [type |-> type, key |-> key, put |-> 0, row |-> NoRow,
                               handed |-> 0, said |-> "", cancel |-> FALSE, outcome |-> ""])
    /\ UNCHANGED <<paced, claims>>

\* The process's step requested (`effects` of StepRequested): the task's row
\* put, after every one put before it.
Put(t) ==
    /\ tasks[t].put = 0
    /\ tasks' = [tasks EXCEPT ![t].row = NewRow,
                              ![t].put = 1 + Cardinality({u \in T : tasks[u].put > 0})]
    /\ UNCHANGED <<paced, claims>>

\* A worker's claim (`claim_task`; the store's `claim`, `claim_row`): of an
\* ordering key only the first put of the rows there, and not while paced.
Claim(t) ==
    LET row == tasks[t].row IN
    /\ row.exists
    /\ \A u \in Rivals(t) : tasks[u].row.exists => tasks[u].put > tasks[t].put
    /\ tasks[t].key \notin paced
    /\ tasks' = [tasks EXCEPT ![t].row = [row EXCEPT !.held = TRUE, !.attempts = @ + 1,
                                                     !.taken_over = row.held]]
    /\ claims' = claims \cup {[t |-> t, attempt |-> row.attempts + 1,
                              taken_over |-> row.held, given |-> FALSE]}
    /\ UNCHANGED paced

\* The step's outcome recorded, the row done with it and, in the same
\* commit, its key paced (`end_attempt`). The pace runs from when the
\* attempt's end was decided, so it may have passed by the commit; it never
\* cuts short one that holds.
End(t, outcome, said, cancel) ==
    /\ tasks[t].row.exists
    /\ tasks' = [tasks EXCEPT ![t].row = NoRow, ![t].outcome = outcome,
                              ![t].said = said, ![t].cancel = cancel]
    /\ paced' \in {paced, paced \cup ({tasks[t].key} \ {""})}

\* Whether the claim still holds the row: every write of an attempt is
\* guarded by its lease.
Holds(c) == tasks[c.t].row.held /\ tasks[c.t].row.attempts = c.attempt

\* `claim_task` ends a claim that is spent.
EndUnknown(c) ==
    /\ ~c.given /\ Spent(tasks[c.t].type, [taken_over |-> c.taken_over, attempts |-> c.attempt])
    /\ Holds(c)
    /\ End(c.t, "unknown", tasks[c.t].said, FALSE)
    /\ claims' = claims \ {c}

\* `claim_task` answers any other: the worker has the task, and starts it.
\* It writes nothing, so its lease may be another's by now.
Hand(c) ==
    /\ ~c.given /\ ~Spent(tasks[c.t].type, [taken_over |-> c.taken_over, attempts |-> c.attempt])
    /\ tasks' = [tasks EXCEPT ![c.t].handed = @ + 1]
    /\ claims' = (claims \ {c}) \cup {[c EXCEPT !.given = TRUE]}
    /\ UNCHANGED paced

\* A worker reports the attempt it was given, once, under its lease
\* (`finish_task`): done.
Reports(c) == c.given /\ claims' = claims \ {c}
Done(c) == Reports(c) /\ Holds(c) /\ End(c.t, "ok", "ok", FALSE)

\* Or failed: tried again while its attempts last, else Failed
\* (`RetryPolicy::after_failure`).
Failed(c) ==
    /\ Reports(c) /\ Holds(c)
    /\ IF c.attempt >= Attempts
       THEN End(c.t, "failed", "error", FALSE)
       ELSE /\ tasks' = [tasks EXCEPT ![c.t].said = "error",
                                      ![c.t].row = [@ EXCEPT !.held = FALSE, !.taken_over = FALSE]]
            /\ UNCHANGED paced

\* A report that writes nothing, whatever it says: its lease is another's
\* by now, or its commit failed.
Refused(c) ==
    /\ Reports(c)
    /\ \E said \in {"ok", "error"} : tasks' = [tasks EXCEPT ![c.t].said = said]
    /\ UNCHANGED paced

\* Anyone cancels a task, held or not (`cancel_task`).
Cancel(t) == End(t, "cancelled", tasks[t].said, TRUE) /\ UNCHANGED claims

\* The clock passes a pace.
Pass == /\ paced' \in SUBSET paced
        /\ UNCHANGED <<tasks, claims>>

(* A write this model leaves out (the processes' own rows, the orders'),   *)
(* or a step that writes nothing: a fault cued.                            *)
Unseen == UNCHANGED vars

-----------------------------------------------------------------------------
Init == tasks = <<>> /\ paced = {} /\ claims = {}

Next == \/ Queue("print", "")
        \/ \E key \in Keys : Queue("deliver", key)
        \/ \E t \in T : Put(t) \/ Claim(t) \/ Cancel(t)
        \/ \E c \in claims : EndUnknown(c) \/ Hand(c) \/ Done(c) \/ Failed(c) \/ Refused(c)
        \/ Pass \/ Unseen

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* The promise, by the name the simulation checks it by (`tasks_seen`).     *)

\* How a task ends, `t` before the step and `u` after it: as its worker
\* said; Failed only once its attempts are spent; Unknown only when the
\* lease of an attempt that may have done it ran out, and none is left.
EndsAsItShould(t, u) ==
    CASE u.outcome = "ok" -> t.row.held /\ u.said = "ok"
      [] u.outcome = "failed" -> t.row.held /\ u.said = "error" /\ t.row.attempts >= Attempts
      [] u.outcome = "unknown" -> t.row.held /\ Spent(t.type, t.row)
      [] u.outcome = "cancelled" -> u.cancel
      [] OTHER -> FALSE

\* A worker is given it at most once per attempt declared; one done at most
\* once, again only after its worker answered that it failed.
HandedAsItShould(t, u) ==
    /\ u.handed <= Attempts
    /\ AtMostOnce(t.type) /\ t.handed > 0 => t.said = "error"

\* Of an ordering key, one at a time, in the order they were put, paced.
ClaimedInTurn(t) ==
    /\ tasks[t].key \notin paced
    /\ \A u \in Rivals(t) :
         /\ ~tasks[u].row.held
         /\ tasks[u].put \in 1..tasks[t].put => tasks[u].outcome # ""

task_ends_as_action_does ==
    [][\A i \in T :
         LET t == tasks[i]
             u == tasks'[i]
         IN /\ u.outcome # t.outcome => t.outcome = "" /\ EndsAsItShould(t, u)
            /\ u.handed > t.handed => HandedAsItShould(t, u)
            /\ u.row.attempts > t.row.attempts => ClaimedInTurn(i)]_vars

TypeOK ==
    /\ \A t \in T : /\ tasks[t].outcome \in {"", "ok", "failed", "unknown", "cancelled"}
                    /\ tasks[t].row.exists <=> tasks[t].put > 0 /\ tasks[t].outcome = ""
    /\ paced \subseteq Keys

(* The bounds TLC checks within (Tasks.cfg's CONSTRAINT; a trace is not    *)
(* bounded). Tasks share only their ordering key, so two show every order; *)
(* one claim past the last attempt shows a takeover after it.              *)
Bounds == /\ Len(tasks) <= MaxTasks
          /\ \A t \in T : tasks[t].row.attempts <= Attempts + 1
=============================================================================
