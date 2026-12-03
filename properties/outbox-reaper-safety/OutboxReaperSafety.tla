--------------------------- MODULE OutboxReaperSafety ---------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS NumTx, NumParts, PartSize, Groups, LockCheck

VARIABLES txState, txXid, txRows, nextXid, nextId, rowXid, committed, everCommitted,
          lastTx, lastId, delivered, dropped

vars == <<txState, txXid, txRows, nextXid, nextId, rowXid, committed, everCommitted,
          lastTx, lastId, delivered, dropped>>

Txs == 1..NumTx
MaxRows == NumParts * PartSize
Ids == 1..MaxRows
Parts == 1..NumParts

PartIds(p) == {i \in Ids : (i - 1) \div PartSize + 1 = p}

DroppedIds == UNION {PartIds(p) : p \in dropped}

Init ==
    /\ txState = [t \in Txs |-> "idle"]
    /\ txXid = [t \in Txs |-> 0]
    /\ txRows = [t \in Txs |-> {}]
    /\ nextXid = 1
    /\ nextId = 1
    /\ rowXid = [i \in Ids |-> 0]
    /\ committed = {}
    /\ everCommitted = {}
    /\ lastTx = [g \in Groups |-> 0]
    /\ lastId = [g \in Groups |-> 0]
    /\ delivered = [g \in Groups |-> {}]
    /\ dropped = {}

OpenXids == {txXid[t] : t \in {u \in Txs : txState[u] = "open" /\ txXid[u] # 0}}

Xmin == IF OpenXids = {} THEN nextXid ELSE CHOOSE x \in OpenXids : \A y \in OpenXids : x <= y

Begin(t) ==
    /\ txState[t] = "idle"
    /\ txState' = [txState EXCEPT ![t] = "open"]
    /\ UNCHANGED <<txXid, txRows, nextXid, nextId, rowXid, committed, everCommitted, lastTx, lastId, delivered, dropped>>

BusinessWrite(t) ==
    /\ txState[t] = "open"
    /\ txXid[t] = 0
    /\ txXid' = [txXid EXCEPT ![t] = nextXid]
    /\ nextXid' = nextXid + 1
    /\ UNCHANGED <<txState, txRows, nextId, rowXid, committed, everCommitted, lastTx, lastId, delivered, dropped>>

InsertOutbox(t) ==
    /\ txState[t] = "open"
    /\ nextId <= MaxRows
    /\ LET xid == IF txXid[t] = 0 THEN nextXid ELSE txXid[t] IN
         /\ txXid' = [txXid EXCEPT ![t] = xid]
         /\ nextXid' = IF txXid[t] = 0 THEN nextXid + 1 ELSE nextXid
         /\ rowXid' = [rowXid EXCEPT ![nextId] = xid]
    /\ txRows' = [txRows EXCEPT ![t] = txRows[t] \union {nextId}]
    /\ nextId' = nextId + 1
    /\ UNCHANGED <<txState, committed, everCommitted, lastTx, lastId, delivered, dropped>>

Commit(t) ==
    /\ txState[t] = "open"
    /\ txState' = [txState EXCEPT ![t] = "committed"]
    /\ committed' = committed \union txRows[t]
    /\ everCommitted' = everCommitted \union txRows[t]
    /\ UNCHANGED <<txXid, txRows, nextXid, nextId, rowXid, lastTx, lastId, delivered, dropped>>

Abort(t) ==
    /\ txState[t] = "open"
    /\ txState' = [txState EXCEPT ![t] = "aborted"]
    /\ txRows' = [txRows EXCEPT ![t] = {}]
    /\ UNCHANGED <<txXid, nextXid, nextId, rowXid, committed, everCommitted, lastTx, lastId, delivered, dropped>>

AfterCursor(g, i) ==
    \/ rowXid[i] > lastTx[g]
    \/ /\ rowXid[i] = lastTx[g]
       /\ i > lastId[g]

Precedes(i, j) ==
    \/ rowXid[i] < rowXid[j]
    \/ /\ rowXid[i] = rowXid[j]
       /\ i < j

Eligible(g) == {i \in committed : rowXid[i] < Xmin /\ AfterCursor(g, i)}

Consume(g) ==
    /\ Eligible(g) # {}
    /\ LET i == CHOOSE i \in Eligible(g) : \A j \in Eligible(g) : i = j \/ Precedes(i, j) IN
         /\ lastTx' = [lastTx EXCEPT ![g] = rowXid[i]]
         /\ lastId' = [lastId EXCEPT ![g] = i]
         /\ delivered' = [delivered EXCEPT ![g] = delivered[g] \union {i}]
    /\ UNCHANGED <<txState, txXid, txRows, nextXid, nextId, rowXid, committed, everCommitted, dropped>>

SequenceClosed(p) == nextId > p * PartSize

NoInFlightInsert(p) ==
    \A t \in Txs : txState[t] = "open" => txRows[t] \intersect PartIds(p) = {}

FullyConsumed(p) ==
    \A i \in committed \intersect PartIds(p) : \A g \in Groups : ~AfterCursor(g, i)

Reap(p) ==
    /\ p \notin dropped
    /\ SequenceClosed(p)
    /\ IF LockCheck THEN NoInFlightInsert(p) ELSE TRUE
    /\ FullyConsumed(p)
    /\ dropped' = dropped \union {p}
    /\ committed' = committed \ PartIds(p)
    /\ UNCHANGED <<txState, txXid, txRows, nextXid, nextId, rowXid, everCommitted, lastTx, lastId, delivered>>

Next ==
    \/ \E t \in Txs : Begin(t) \/ BusinessWrite(t) \/ InsertOutbox(t) \/ Commit(t) \/ Abort(t)
    \/ \E g \in Groups : Consume(g)
    \/ \E p \in Parts : Reap(p)

Spec == Init /\ [][Next]_vars

NoUnconsumedRowDropped ==
    \A i \in everCommitted \intersect DroppedIds : \A g \in Groups : i \in delivered[g]

NoCommitIntoDroppedPartition == committed \intersect DroppedIds = {}

SomePartitionDropped == dropped = {}

=============================================================================
