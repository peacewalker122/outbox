--------------------------- MODULE OutboxSnapshotOrder ---------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS NumTx, MaxRows, ConsumerRule

VARIABLES txState, txXid, txRows, nextXid, nextId, rowXid, committed, lastTx, lastId, delivered

vars == <<txState, txXid, txRows, nextXid, nextId, rowXid, committed, lastTx, lastId, delivered>>

Txs == 1..NumTx
Ids == 1..MaxRows

Init ==
    /\ txState = [t \in Txs |-> "idle"]
    /\ txXid = [t \in Txs |-> 0]
    /\ txRows = [t \in Txs |-> {}]
    /\ nextXid = 1
    /\ nextId = 1
    /\ rowXid = [i \in Ids |-> 0]
    /\ committed = {}
    /\ lastTx = 0
    /\ lastId = 0
    /\ delivered = {}

OpenXids == {txXid[t] : t \in {u \in Txs : txState[u] = "open" /\ txXid[u] # 0}}

Xmin == IF OpenXids = {} THEN nextXid ELSE CHOOSE x \in OpenXids : \A y \in OpenXids : x <= y

Begin(t) ==
    /\ txState[t] = "idle"
    /\ txState' = [txState EXCEPT ![t] = "open"]
    /\ UNCHANGED <<txXid, txRows, nextXid, nextId, rowXid, committed, lastTx, lastId, delivered>>

BusinessWrite(t) ==
    /\ txState[t] = "open"
    /\ txXid[t] = 0
    /\ txXid' = [txXid EXCEPT ![t] = nextXid]
    /\ nextXid' = nextXid + 1
    /\ UNCHANGED <<txState, txRows, nextId, rowXid, committed, lastTx, lastId, delivered>>

InsertOutbox(t) ==
    /\ txState[t] = "open"
    /\ nextId <= MaxRows
    /\ LET xid == IF txXid[t] = 0 THEN nextXid ELSE txXid[t] IN
         /\ txXid' = [txXid EXCEPT ![t] = xid]
         /\ nextXid' = IF txXid[t] = 0 THEN nextXid + 1 ELSE nextXid
         /\ rowXid' = [rowXid EXCEPT ![nextId] = xid]
    /\ txRows' = [txRows EXCEPT ![t] = txRows[t] \union {nextId}]
    /\ nextId' = nextId + 1
    /\ UNCHANGED <<txState, committed, lastTx, lastId, delivered>>

Commit(t) ==
    /\ txState[t] = "open"
    /\ txState' = [txState EXCEPT ![t] = "committed"]
    /\ committed' = committed \union txRows[t]
    /\ UNCHANGED <<txXid, txRows, nextXid, nextId, rowXid, lastTx, lastId, delivered>>

Abort(t) ==
    /\ txState[t] = "open"
    /\ txState' = [txState EXCEPT ![t] = "aborted"]
    /\ txRows' = [txRows EXCEPT ![t] = {}]
    /\ UNCHANGED <<txXid, nextXid, nextId, rowXid, committed, lastTx, lastId, delivered>>

AfterCursor(i) ==
    IF ConsumerRule = "id"
        THEN i > lastId
        ELSE \/ rowXid[i] > lastTx
             \/ /\ rowXid[i] = lastTx
                /\ i > lastId

Precedes(i, j) ==
    IF ConsumerRule = "id"
        THEN i < j
        ELSE \/ rowXid[i] < rowXid[j]
             \/ /\ rowXid[i] = rowXid[j]
                /\ i < j

Visible(i) == i \in committed /\ rowXid[i] < Xmin

Eligible == {i \in Ids : Visible(i) /\ AfterCursor(i)}

Consume ==
    /\ Eligible # {}
    /\ LET i == CHOOSE i \in Eligible : \A j \in Eligible : i = j \/ Precedes(i, j) IN
         /\ lastTx' = rowXid[i]
         /\ lastId' = i
         /\ delivered' = delivered \union {i}
    /\ UNCHANGED <<txState, txXid, txRows, nextXid, nextId, rowXid, committed>>

Next ==
    \/ \E t \in Txs : Begin(t) \/ BusinessWrite(t) \/ InsertOutbox(t) \/ Commit(t) \/ Abort(t)
    \/ Consume

Spec == Init /\ [][Next]_vars

NoSkip == \A i \in committed : i \notin delivered => AfterCursor(i)

DeliveredWereCommitted == delivered \subseteq committed

NotAllDelivered == delivered # Ids

=============================================================================
