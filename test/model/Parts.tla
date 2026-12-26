------------------------------- MODULE Parts -------------------------------
(* A step that runs once for each element of a list, and the step that      *)
(* gathers its parts: advance, CancelRun and RetryRun in internal/store.    *)
(* One step here is one transaction there. Claims and leases are those of   *)
(* Jobs.tla, cut down to what parts need.                                   *)
EXTENDS Naturals, FiniteSets

CONSTANTS NParts, NWorkers,
          Parallel,      \* most parts that run at once
          MaxLapses, MaxFails,
          LockRun,       \* TRUE: an end holds the run's row while it looks at the other parts
          CancelFences,  \* TRUE: cancelling moves the epoch of what runs
          RetryFailed,   \* TRUE: a retry runs only the parts that failed
          RenewChecks    \* TRUE: renewing a lapsed lease needs a place among the parts

Parts == 1..NParts
Workers == 1..NWorkers
Idle == <<0, 0>>

VARIABLES run,        \* "running", "succeeded" or "failed"
          part, epoch, leased,
          gather,     \* how often the step after the parts was created
          holds,      \* of a worker: the part and the epoch of its claim
          saw,        \* without the lock: what an end has read and not yet acted on
          successes,  \* of each part, over all retries
          cancelled, late, lapses, fails, retries
vars == <<run, part, epoch, leased, gather, holds, saw, successes, cancelled, late, lapses, fails, retries>>

Open(i) == part[i] \in {"queued", "running"}
Live == Cardinality({i \in Parts : part[i] = "running" /\ leased[i]})
Claimable(i) == part[i] = "queued" \/ (part[i] = "running" /\ ~leased[i])

Init ==
  /\ run = "running"
  /\ part = [i \in Parts |-> "queued"]   \* the list is known and the parts are made
  /\ epoch = [i \in Parts |-> 0]
  /\ leased = [i \in Parts |-> FALSE]
  /\ gather = 0
  /\ holds = [w \in Workers |-> Idle]
  /\ saw = [w \in Workers |-> {}]
  /\ successes = [i \in Parts |-> 0]
  /\ cancelled = FALSE /\ late = FALSE
  /\ lapses = 0 /\ fails = 0 /\ retries = 0

\* What advance does once it knows which parts have succeeded, `done`, and
\* whether any is still to come.
Advance(done, open, failed) ==
  IF run # "running" THEN UNCHANGED <<run, gather>>
  ELSE IF done = Parts /\ gather = 0 THEN gather' = 1 /\ UNCHANGED run
  ELSE IF ~open /\ failed THEN run' = "failed" /\ UNCHANGED gather
  ELSE UNCHANGED <<run, gather>>

Claim(w, i) ==
  /\ holds[w] = Idle /\ Claimable(i) /\ Live < Parallel
  /\ part' = [part EXCEPT ![i] = "running"]
  /\ epoch' = [epoch EXCEPT ![i] = @ + 1]
  /\ leased' = [leased EXCEPT ![i] = TRUE]
  /\ holds' = [holds EXCEPT ![w] = <<i, epoch[i] + 1>>]
  /\ UNCHANGED <<run, gather, saw, successes, cancelled, late, lapses, fails, retries>>

Applies(i, e) == part[i] = "running" /\ e = epoch[i]

Drop(w) == /\ holds' = [holds EXCEPT ![w] = Idle]
           /\ saw' = [saw EXCEPT ![w] = {}]

Record(w, i, done) ==
  /\ part' = [part EXCEPT ![i] = "succeeded"]
  /\ leased' = [leased EXCEPT ![i] = FALSE]
  /\ successes' = [successes EXCEPT ![i] = @ + 1]
  /\ late' = (late \/ cancelled)
  /\ Advance(done, \E j \in Parts \ {i} : Open(j), \E j \in Parts : part[j] = "failed")
  /\ Drop(w)
  /\ UNCHANGED <<epoch, cancelled, lapses, fails, retries>>

Done(i) == {j \in Parts : part[j] = "succeeded"} \cup {i}

\* With the lock, ends take their turn: each sees what those before it did.
Succeed(w) ==
  /\ holds[w] # Idle
  /\ LET i == holds[w][1] IN
     IF ~Applies(i, holds[w][2])
     THEN Drop(w) /\ UNCHANGED <<run, part, epoch, leased, gather, successes, cancelled, late, lapses, fails, retries>>
     ELSE IF LockRun THEN Record(w, i, Done(i))
     ELSE IF saw[w] = {}
          THEN /\ saw' = [saw EXCEPT ![w] = Done(i)]
               /\ UNCHANGED <<run, part, epoch, leased, gather, holds, successes, cancelled, late, lapses, fails, retries>>
          ELSE Record(w, i, saw[w])

Fail(w) ==
  /\ holds[w] # Idle /\ saw[w] = {} /\ fails < MaxFails
  /\ LET i == holds[w][1] IN
     /\ Applies(i, holds[w][2])
     /\ part' = [part EXCEPT ![i] = "failed"]
     /\ leased' = [leased EXCEPT ![i] = FALSE]
     /\ fails' = fails + 1
     /\ Advance({j \in Parts : part[j] = "succeeded"}, \E j \in Parts \ {i} : Open(j), TRUE)
     /\ Drop(w)
     /\ UNCHANGED <<epoch, successes, cancelled, late, lapses, retries>>

\* The step after the parts has run.
Gathered ==
  /\ run = "running" /\ gather = 1
  /\ run' = "succeeded"
  /\ UNCHANGED <<part, epoch, leased, gather, holds, saw, successes, cancelled, late, lapses, fails, retries>>

Held(i) == \E w \in Workers : holds[w] = <<i, epoch[i]>>

Lapse(i) ==
  /\ part[i] = "running" /\ leased[i]
  /\ IF Held(i) THEN lapses < MaxLapses /\ lapses' = lapses + 1 ELSE UNCHANGED lapses
  /\ leased' = [leased EXCEPT ![i] = FALSE]
  /\ UNCHANGED <<run, part, epoch, gather, holds, saw, successes, cancelled, late, fails, retries>>

Renew(w) ==
  /\ holds[w] # Idle
  /\ LET i == holds[w][1] IN
     /\ Applies(i, holds[w][2]) /\ ~leased[i]
     /\ RenewChecks => Live < Parallel
     /\ leased' = [leased EXCEPT ![i] = TRUE]
  /\ UNCHANGED <<run, part, epoch, gather, holds, saw, successes, cancelled, late, lapses, fails, retries>>

Cancel ==
  /\ run = "running" /\ ~cancelled /\ retries = 0
  /\ cancelled' = TRUE /\ run' = "failed"
  /\ IF CancelFences
     THEN /\ part' = [i \in Parts |-> IF Open(i) THEN "failed" ELSE part[i]]
          /\ epoch' = [i \in Parts |-> IF Open(i) THEN epoch[i] + 1 ELSE epoch[i]]
          /\ leased' = [i \in Parts |-> IF Open(i) THEN FALSE ELSE leased[i]]
     ELSE UNCHANGED <<part, epoch, leased>>
  /\ UNCHANGED <<gather, holds, saw, successes, late, lapses, fails, retries>>

Retry ==
  /\ run = "failed" /\ retries = 0
  /\ retries' = 1 /\ run' = "running" /\ cancelled' = FALSE
  /\ part' = [i \in Parts |-> IF part[i] = "failed" \/ (~RetryFailed /\ part[i] = "succeeded") THEN "queued" ELSE part[i]]
  \* The retry advances the run in the same transaction.
  /\ gather' = IF gather = 0 /\ \A i \in Parts : part'[i] = "succeeded" THEN 1 ELSE gather
  /\ UNCHANGED <<epoch, leased, holds, saw, successes, late, lapses, fails>>

Next == \/ \E w \in Workers, i \in Parts : Claim(w, i)
        \/ \E w \in Workers : Succeed(w) \/ Fail(w) \/ Renew(w)
        \/ \E i \in Parts : Lapse(i)
        \/ Gathered \/ Cancel \/ Retry

Fairness == /\ \A w \in Workers : WF_vars(\E i \in Parts : Claim(w, i)) /\ WF_vars(Succeed(w))
            /\ \A i \in Parts : SF_vars(\E w \in Workers : Claim(w, i)) /\ WF_vars(Lapse(i) /\ ~Held(i))
            /\ WF_vars(Gathered)
Spec == Init /\ [][Next]_vars /\ Fairness

---------------------------------------------------------------------------
\* Each part succeeds once, whatever is retried, lapses or is claimed twice.
OncePerPart == \A i \in Parts : successes[i] <= 1
\* The step after the parts is made once, and only when all of them have succeeded.
GatherOnce == gather <= 1
GatherOnlyWhenComplete == gather > 0 => \A i \in Parts : part[i] = "succeeded"
AtMostParallel == Live <= Parallel
NothingAfterCancel == ~late
\* A run does not stay running for ever.
EveryRunEnds == []<>(run # "running")
===========================================================================
