----------------------------- MODULE Approval -----------------------------
(* A step that waits for a person, decided through several copies of the    *)
(* API and expired by any of them: Decide and ExpireApprovals in           *)
(* internal/store/approvals.go. Each is one transaction.                   *)
EXTENDS Naturals, FiniteSets

CONSTANTS Replicas,
          OnlyWaiting,  \* TRUE: a decision needs the step still waiting
          InTime        \* TRUE: and the deadline not passed

VARIABLES step, decisions, started, late, asked, lateDecision
vars == <<step, decisions, started, late, asked, lateDecision>>

Init == /\ step = "waiting" /\ decisions = 0 /\ started = 0 /\ late = FALSE
        /\ asked = {} /\ lateDecision = FALSE

\* The step that follows is created by the transaction that approves, unless it
\* is there already.
Decide(r, to) ==
  /\ r \notin asked /\ asked' = asked \cup {r}
  /\ IF (step = "waiting" \/ ~OnlyWaiting) /\ (~late \/ ~InTime)
     THEN /\ step' = to
          /\ decisions' = decisions + 1
          /\ started' = IF to = "approved" /\ started = 0 THEN 1 ELSE started
          /\ lateDecision' = (lateDecision \/ late)
     ELSE UNCHANGED <<step, decisions, started, lateDecision>>
  /\ UNCHANGED late

Expire == /\ late /\ step = "waiting"
          /\ step' = "expired" /\ decisions' = decisions + 1
          /\ UNCHANGED <<started, late, asked, lateDecision>>

Deadline == ~late /\ late' = TRUE /\ UNCHANGED <<step, decisions, started, asked, lateDecision>>

Next == \/ \E r \in Replicas, to \in {"approved", "rejected"} : Decide(r, to)
        \/ Expire \/ Deadline
        \/ (late /\ step # "waiting" /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(Deadline) /\ WF_vars(Expire)

---------------------------------------------------------------------------
DecidedOnce == decisions <= 1
RunsOnlyIfApproved == started = 1 => step = "approved"
NotAfterTheDeadline == ~lateDecision
NeverWaitsForever == <>(step # "waiting")
===========================================================================
