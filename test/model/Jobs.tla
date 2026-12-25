------------------------------- MODULE Jobs -------------------------------
(* Jobs of one tool: claims under a lease, fenced by an epoch, projects    *)
(* taking turns under a limit of running jobs. It follows the statements   *)
(* of internal/store: claim.go, and Extend and the outcomes in store.go.   *)
(* One step here is one transaction there.                                 *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS NJobs,        \* jobs 1..NJobs, older first
          OfFirst,      \* jobs 1..OfFirst are project 1's, the rest project 2's
          NWorkers, MaxAttempts,
          Limit,        \* running jobs a project may have
          MaxLapses,    \* leases that run out while their worker still works
          MaxReleases,  \* jobs handed back by a worker that stops
          Fencing,      \* TRUE: an outcome needs the claim's epoch
          TakeTurns,    \* TRUE: projects take turns; FALSE: oldest job first
          RenewChecks   \* TRUE: renewing a lapsed lease needs a place

Jobs == 1..NJobs
Workers == 1..NWorkers
Projects == {1, 2}
Of(j) == IF j <= OfFirst THEN 1 ELSE 2
Idle == <<0, 0>>

VARIABLES paused,       \* queued, but in the pause after a failure
          state, epoch, attempts, leased, result, writes, holds, order,
          overtaken, lapses, releases, stale
vars == <<paused, state, epoch, attempts, leased, result, writes, holds, order,
          overtaken, lapses, releases, stale>>

Ended(j) == state[j] \in {"succeeded", "failed", "dead"}
Claimable(j) == (state[j] = "queued" /\ ~paused[j]) \/ (state[j] = "running" /\ ~leased[j])
\* A job whose lease ran out has no worker, so it takes no place.
Running(p) == Cardinality({j \in Jobs : Of(j) = p /\ state[j] = "running" /\ leased[j]})
Eligible(p) == Running(p) < Limit /\ \E j \in Jobs : Of(j) = p /\ Claimable(j)
Oldest(S) == CHOOSE j \in S : \A k \in S : j <= k
Place(p) == CHOOSE i \in 1..Len(order) : order[i] = p
\* Fewest running first, then the one that has waited longest for a turn.
Before(p, q) == Running(p) < Running(q) \/ (Running(p) = Running(q) /\ Place(p) < Place(q))
Turn == CHOOSE p \in Projects : Eligible(p) /\ \A q \in Projects \ {p} : Eligible(q) => Before(p, q)
Next_ == IF TakeTurns
         THEN Oldest({j \in Jobs : Of(j) = Turn /\ Claimable(j)})
         ELSE Oldest({j \in Jobs : Claimable(j) /\ Eligible(Of(j))})

Init ==
  /\ paused = [j \in Jobs |-> FALSE]
  /\ state = [j \in Jobs |-> "queued"]
  /\ epoch = [j \in Jobs |-> 0]
  /\ attempts = [j \in Jobs |-> 0]
  /\ leased = [j \in Jobs |-> FALSE]
  /\ result = [j \in Jobs |-> 0]
  /\ writes = [j \in Jobs |-> 0]
  /\ holds = [w \in Workers |-> Idle]
  /\ order = <<1, 2>>
  /\ overtaken = [p \in Projects |-> 0]
  /\ lapses = 0 /\ releases = 0 /\ stale = FALSE

Claim(w) ==
  /\ holds[w] = Idle
  /\ \E p \in Projects : Eligible(p)
  /\ LET j == Next_
         p == Of(j)
         spent == attempts[j] >= MaxAttempts  \* every earlier attempt was lost
     IN /\ epoch' = [epoch EXCEPT ![j] = @ + 1]
        /\ attempts' = [attempts EXCEPT ![j] = IF spent THEN @ ELSE @ + 1]
        /\ state' = [state EXCEPT ![j] = IF spent THEN "dead" ELSE "running"]
        /\ leased' = [leased EXCEPT ![j] = ~spent]
        /\ writes' = [writes EXCEPT ![j] = IF spent THEN @ + 1 ELSE @]
        /\ holds' = [holds EXCEPT ![w] = IF spent THEN Idle ELSE <<j, epoch[j] + 1>>]
        /\ order' = Append(SelectSeq(order, LAMBDA q : q # p), p)
        /\ overtaken' = [q \in Projects |->
             IF q = p THEN 0
             ELSE IF Eligible(q) /\ Running(q) = 0 THEN overtaken[q] + 1 ELSE overtaken[q]]
  /\ UNCHANGED <<paused, result, lapses, releases, stale>>

\* What an outcome needs: the job running, and the claim's epoch.
Applies(j, e) == state[j] = "running" /\ (e = epoch[j] \/ ~Fencing)

Finish(w, to) ==
  /\ holds[w] # Idle
  /\ LET j == holds[w][1]
         e == holds[w][2]
         ends == to # "queued"
     IN IF Applies(j, e)
        THEN /\ state' = [state EXCEPT ![j] = to]
             /\ leased' = [leased EXCEPT ![j] = FALSE]
             /\ writes' = [writes EXCEPT ![j] = IF ends THEN @ + 1 ELSE @]
             /\ result' = [result EXCEPT ![j] = IF to = "succeeded" THEN e ELSE @]
             /\ stale' = (stale \/ e # epoch[j])
             /\ paused' = [paused EXCEPT ![j] = to = "queued"]
        ELSE UNCHANGED <<paused, state, leased, writes, result, stale>>
  /\ holds' = [holds EXCEPT ![w] = Idle]
  /\ UNCHANGED <<epoch, attempts, order, overtaken, lapses, releases>>

Succeed(w) == Finish(w, "succeeded")
Refuse(w) == Finish(w, "failed")
Fail(w) == /\ holds[w] # Idle
           /\ Finish(w, IF attempts[holds[w][1]] >= MaxAttempts THEN "dead" ELSE "queued")

\* A worker that stops hands its job back, and the attempt does not count.
Release(w) ==
  /\ holds[w] # Idle /\ releases < MaxReleases
  /\ LET j == holds[w][1]
     IN IF Applies(j, holds[w][2])
        THEN /\ state' = [state EXCEPT ![j] = "queued"]
             /\ attempts' = [attempts EXCEPT ![j] = @ - 1]
             /\ leased' = [leased EXCEPT ![j] = FALSE]
        ELSE UNCHANGED <<state, attempts, leased>>
  /\ holds' = [holds EXCEPT ![w] = Idle]
  /\ releases' = releases + 1
  /\ UNCHANGED <<paused, epoch, result, writes, order, overtaken, lapses, stale>>

Crash(w) ==
  /\ holds[w] # Idle /\ lapses < MaxLapses
  /\ holds' = [holds EXCEPT ![w] = Idle]
  /\ lapses' = lapses + 1
  /\ UNCHANGED <<paused, state, epoch, attempts, leased, result, writes, order, overtaken, releases, stale>>

Held(j) == \E w \in Workers : holds[w] = <<j, epoch[j]>>

\* A lease runs out: always when nobody holds the job any more, and a few times
\* although somebody does (a pause, a cut network).
Lapse(j) ==
  /\ state[j] = "running" /\ leased[j]
  /\ IF Held(j) THEN lapses < MaxLapses /\ lapses' = lapses + 1 ELSE UNCHANGED lapses
  /\ leased' = [leased EXCEPT ![j] = FALSE]
  /\ UNCHANGED <<paused, state, epoch, attempts, result, writes, holds, order, overtaken, releases, stale>>

\* The heartbeat of a worker that is late.
Renew(w) ==
  /\ holds[w] # Idle
  /\ LET j == holds[w][1]
     IN /\ Applies(j, holds[w][2]) /\ ~leased[j]
        /\ RenewChecks => Running(Of(j)) < Limit
        /\ leased' = [leased EXCEPT ![j] = TRUE]
  /\ UNCHANGED <<paused, state, epoch, attempts, result, writes, holds, order, overtaken, lapses, releases, stale>>

\* The pause after a failure ends.
Resume(j) ==
  /\ paused[j] /\ paused' = [paused EXCEPT ![j] = FALSE]
  /\ UNCHANGED <<state, epoch, attempts, leased, result, writes, holds, order, overtaken, lapses, releases, stale>>

Done == (\A j \in Jobs : Ended(j)) /\ (\A w \in Workers : holds[w] = Idle) /\ UNCHANGED vars

Next == \/ \E w \in Workers : Claim(w) \/ Succeed(w) \/ Refuse(w) \/ Fail(w) \/ Release(w) \/ Crash(w) \/ Renew(w)
        \/ \E j \in Jobs : Lapse(j) \/ Resume(j)
        \/ Done

\* Free workers claim, busy ones finish, and time passes.
Fairness == /\ \A w \in Workers : WF_vars(Claim(w)) /\ WF_vars(Succeed(w) \/ Refuse(w) \/ Fail(w))
            /\ \A j \in Jobs : WF_vars(Lapse(j) /\ ~Held(j)) /\ WF_vars(Resume(j))
Spec == Init /\ [][Next]_vars /\ Fairness

---------------------------------------------------------------------------
\* No outcome is written by a claim that another has replaced.
Fenced == ~stale
\* No job is ended twice, and a result is the last claim's.
EndedOnce == \A j \in Jobs : writes[j] <= 1 /\ (Ended(j) <=> writes[j] = 1)
ResultIsOwners == \A j \in Jobs : state[j] = "succeeded" => result[j] = epoch[j]
AttemptsBounded == \A j \in Jobs : attempts[j] <= MaxAttempts
LimitKept == \A p \in Projects : Running(p) <= Limit
\* A project with a job waiting and none running is passed over at most once
\* for each other project.
TurnsTaken == \A p \in Projects : overtaken[p] <= Cardinality(Projects) - 1
\* Every accepted job ends.
EveryJobEnds == <>(\A j \in Jobs : Ended(j))
===========================================================================
