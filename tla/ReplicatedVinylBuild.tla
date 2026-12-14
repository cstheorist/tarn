------------------------ MODULE ReplicatedVinylBuild ------------------------
(* A vinyl index that ALTER TABLE builds on a replicated shard (issues     *)
(* #263, #254, #331). One leader and one replica, synchronous replication  *)
(* with a quorum of two: the leader confirms a write once the replica      *)
(* holds it, and the replica commits the write when it applies the         *)
(* CONFIRM that follows it in the leader's log.                            *)
(*                                                                         *)
(* The Tarantool behaviour it rests on, abstracted:                        *)
(*  - A build reads the table as of its confirmed writes and maintains the *)
(*    new index for the writes made after it starts. A synchronous write   *)
(*    made before it and confirmed after it is in neither.                 *)
(*  - The leader writes the build's DDL row as soon as the build ends,     *)
(*    behind any write still waiting for its quorum and so ahead of that   *)
(*    write's CONFIRM (TXN_WAIT_SYNC).                                     *)
(*  - A replica applies the log in order. Applying the DDL row runs the    *)
(*    build, whose final dump waits until no write the replica applied     *)
(*    still waits for its CONFIRM; the rows after it wait meanwhile.       *)
(*                                                                         *)
(* Tarn's protections: the build runs behind the table's fence, once       *)
(* its writes have drained (BugBuildBesidePending skips the drain and lets *)
(* table writes go on), and while it runs the leader logs a row only once  *)
(* every earlier write is confirmed (BugDDLAheadOfConfirm skips that).     *)
(*                                                                         *)
(* The leader's own replay of its log (issue #331). The DDL row is         *)
(* flagged to wait for the synchronous queue when it commits while a       *)
(* write waits there (TXN_WAIT_SYNC), before it waits for room in the      *)
(* queue. The CONFIRM that makes room releases it, and the row keeps the   *)
(* flag. Replaying, the leader holds a flagged DDL until a CONFIRM after   *)
(* it leaves no earlier write unconfirmed, and the table's next DDL waits  *)
(* for it to commit. So the build ends with a synchronous write whose      *)
(* CONFIRM comes before the next DDL (BugNoBuildBarrier skips it).         *)
(* One row; a table write gives it the key that is the write's number.     *)
(* Leader changes, aborted writes and the leader's own final dump, which   *)
(* only waits, are not modelled.                                           *)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS TableWrites, OtherWrites, BugBuildBesidePending, BugDDLAheadOfConfirm, BugNoBuildBarrier
ASSUME /\ TableWrites \subseteq (Nat \ {0}) /\ OtherWrites \subseteq (Nat \ {0})
       /\ TableWrites \cap OtherWrites = {}
       /\ BugBuildBesidePending \in BOOLEAN /\ BugDDLAheadOfConfirm \in BOOLEAN
       /\ BugNoBuildBarrier \in BOOLEAN

Writes == TableWrites \cup OtherWrites
Barrier == 0    \* the build's synchronous write after its DDL (M.build_barrier)
AllWrites == Writes \cup {Barrier}

VARIABLES
    wst,      \* write -> "idle", "logged" (waiting for its quorum) or "confirmed"
    log,      \* the leader's log: writes, CONFIRMs and DDL rows, in order
    build,    \* "none", "building", "committed" (its DDL row waits for room) or
              \* "built" (its DDL row is logged)
    flag,     \* whether the build's DDL row is flagged to wait for the queue
    nextddl,  \* whether the table's next DDL row is logged
    index,    \* the key the leader's new index holds for the row; -1 before the build
    applied,  \* how many log entries the replica has applied
    pending   \* writes the replica applied whose CONFIRM it has not applied
vars == <<wst, log, build, flag, nextddl, index, applied, pending>>

Entries == [t : {"write", "confirm"}, w : AllWrites] \cup [t : {"ddl"}, flag : BOOLEAN]
           \cup [t : {"next"}]
Max(S) == CHOOSE x \in S : \A y \in S : y <= x

\* The row's key as of the confirmed table writes: the last one's, in log order.
Committed ==
    LET done == {i \in 1..Len(log) : log[i].t = "write" /\ log[i].w \in TableWrites
                                      /\ wst[log[i].w] = "confirmed"}
    IN IF done = {} THEN 0 ELSE log[Max(done)].w

\* A write still waiting for its quorum is ahead of any row logged now.
Unconfirmed == {w \in AllWrites : wst[w] = "logged"}

DDLAt == {i \in 1..Len(log) : log[i].t = "ddl"}

\* The build's transaction has committed on the leader: its row is logged,
\* and every write logged before it is confirmed.
DDLDone ==
    /\ build = "built"
    /\ \A d \in DDLAt : \A i \in 1..(d - 1) : log[i].t = "write" => wst[log[i].w] = "confirmed"

Init ==
    /\ wst = [w \in AllWrites |-> "idle"]
    /\ log = <<>>
    /\ build = "none"
    /\ flag = FALSE
    /\ nextddl = FALSE
    /\ index = -1
    /\ applied = 0
    /\ pending = {}

\* A write executes and reaches the log. Behind the table's fence no table
\* write runs while the build does; while it runs, a write is logged only
\* once the ones before it are confirmed (replication_synchro_queue_max_size),
\* and none while the build's DDL row waits for room ahead of it.
Write(w) ==
    /\ wst[w] = "idle"
    /\ (w \in TableWrites /\ build = "building") => BugBuildBesidePending
    /\ (build = "building" /\ ~BugDDLAheadOfConfirm) => Unconfirmed = {}
    /\ build # "committed"
    /\ wst' = [wst EXCEPT ![w] = "logged"]
    /\ log' = Append(log, [t |-> "write", w |-> w])
    \* The new index takes the writes made after the build starts.
    /\ index' = IF w \in TableWrites /\ build # "none" THEN w ELSE index
    /\ UNCHANGED <<build, flag, nextddl, applied, pending>>

\* The first unconfirmed write is confirmed once the replica holds it.
Confirm ==
    \E i \in 1..Len(log) :
        /\ log[i].t = "write" /\ wst[log[i].w] = "logged"
        /\ \A j \in 1..(i - 1) : log[j].t = "write" => wst[log[j].w] # "logged"
        /\ applied >= i
        /\ wst' = [wst EXCEPT ![log[i].w] = "confirmed"]
        /\ log' = Append(log, [t |-> "confirm", w |-> log[i].w])
        /\ UNCHANGED <<build, flag, nextddl, index, applied, pending>>

\* The build reads the confirmed table, once the table's writes have drained.
StartBuild ==
    /\ build = "none"
    /\ ~BugBuildBesidePending => \A w \in TableWrites : wst[w] # "logged"
    /\ build' = "building"
    /\ index' = Committed
    /\ UNCHANGED <<wst, log, flag, nextddl, applied, pending>>

\* The build's transaction commits. Its row is encoded now, flagged to wait
\* for the queue if a write waits there. Without the queue limit it is
\* logged at once; with it, it waits for room.
CommitDDL ==
    /\ build = "building"
    /\ flag' = (Unconfirmed # {})
    /\ IF BugDDLAheadOfConfirm
          THEN /\ build' = "built"
               /\ log' = Append(log, [t |-> "ddl", flag |-> Unconfirmed # {}])
          ELSE /\ build' = "committed"
               /\ log' = log
    /\ UNCHANGED <<wst, nextddl, index, applied, pending>>

\* The DDL row, logged once every earlier write is confirmed: the CONFIRM
\* that makes room releases it, its flag unchanged.
LogDDL ==
    /\ build = "committed"
    /\ Unconfirmed = {}
    /\ build' = "built"
    /\ log' = Append(log, [t |-> "ddl", flag |-> flag])
    /\ UNCHANGED <<wst, flag, nextddl, index, applied, pending>>

\* Once the build has committed, the leader writes a synchronous transaction.
LogBarrier ==
    /\ ~BugNoBuildBarrier
    /\ DDLDone
    /\ wst[Barrier] = "idle"
    /\ wst' = [wst EXCEPT ![Barrier] = "logged"]
    /\ log' = Append(log, [t |-> "write", w |-> Barrier])
    /\ UNCHANGED <<build, flag, nextddl, index, applied, pending>>

\* The table's next DDL (the next index of the table, say), once the build
\* has committed and its synchronous write is confirmed.
LogNext ==
    /\ ~nextddl
    /\ DDLDone
    /\ ~BugNoBuildBarrier => wst[Barrier] = "confirmed"
    /\ nextddl' = TRUE
    /\ log' = Append(log, [t |-> "next"])
    /\ UNCHANGED <<wst, build, flag, index, applied, pending>>

\* The replica applies the next entry. Its build waits for its pending writes.
Apply ==
    /\ applied < Len(log)
    /\ LET e == log[applied + 1] IN
        /\ e.t = "ddl" => pending = {}
        /\ pending' = CASE e.t = "write" -> pending \cup {e.w}
                        [] e.t = "confirm" -> pending \ {e.w}
                        [] OTHER -> pending
    /\ applied' = applied + 1
    /\ UNCHANGED <<wst, log, build, flag, nextddl, index>>

Next == (\E w \in Writes : Write(w)) \/ Confirm \/ StartBuild \/ CommitDDL \/ LogDDL
        \/ LogBarrier \/ LogNext \/ Apply
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ wst \in [AllWrites -> {"idle", "logged", "confirmed"}]
    /\ log \in Seq(Entries)
    /\ build \in {"none", "building", "committed", "built"}
    /\ flag \in BOOLEAN
    /\ nextddl \in BOOLEAN
    /\ index \in {-1, 0} \cup TableWrites
    /\ applied \in 0..Len(log)
    /\ pending \subseteq AllWrites

\* Once built, and with no table write waiting for its quorum, the leader's
\* index holds the row's committed key.
IndexComplete ==
    (build = "built" /\ \A w \in TableWrites : wst[w] # "logged") => index = Committed

\* The replica never faces a DDL row while a write it applied waits for a
\* CONFIRM: that CONFIRM is behind the DDL row, so it would wait for good.
ReplicaApplies ==
    ~(applied < Len(log) /\ log[applied + 1].t = "ddl" /\ pending # {})

\* Replaying log[1..k], the leader has committed the DDL row at d: at once if
\* it is not flagged, or else at a CONFIRM after it by which every write
\* logged before it is confirmed.
ReplayCommits(d, k) ==
    \/ ~log[d].flag
    \/ \E j \in (d + 1)..k :
          /\ log[j].t = "confirm"
          /\ \A i \in 1..(d - 1) :
                log[i].t = "write" => \E c \in 1..j : log[c].t = "confirm" /\ log[c].w = log[i].w

\* The leader's replay never stops at the table's next DDL row, which waits
\* for the build's to commit (alter_space_wait_not_being_altered): its
\* commit would come from a row behind the one replayed.
LeaderReplays ==
    \A n \in 1..Len(log) : log[n].t = "next" => \A d \in DDLAt : d < n /\ ReplayCommits(d, n - 1)
=============================================================================
