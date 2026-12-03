--------------------------- MODULE OutboxPartitionCoverage ---------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS PartitionSize, MaxId, Premake, Thresholds, MaxLostAlerts, MaxHandlerLag

VARIABLES seq, present, pendingAlerts, alertAge, lostAlerts, insertFailed

vars == <<seq, present, pendingAlerts, alertAge, lostAlerts, insertFailed>>

BucketOfId(id) == (id - 1) \div PartitionSize

LastValue(s) == IF s = 0 THEN 1 ELSE s

EnsureBuckets(s) ==
    LET current == LastValue(s) \div PartitionSize IN
        {current + i : i \in 0..Premake}

Init ==
    /\ seq = 0
    /\ present = EnsureBuckets(0)
    /\ pendingAlerts = 0
    /\ alertAge = 0
    /\ lostAlerts = 0
    /\ insertFailed = FALSE

CrossesThreshold(id) == id % PartitionSize \in Thresholds

Allocate ==
    /\ seq < MaxId
    /\ ~insertFailed
    /\ alertAge < MaxHandlerLag
    /\ LET id == seq + 1 IN
         /\ seq' = id
         /\ insertFailed' = (BucketOfId(id) \notin present)
         /\ \/ /\ CrossesThreshold(id)
               /\ pendingAlerts' = pendingAlerts + 1
               /\ alertAge' = alertAge + 1
               /\ UNCHANGED <<lostAlerts>>
            \/ /\ CrossesThreshold(id)
               /\ lostAlerts < MaxLostAlerts
               /\ lostAlerts' = lostAlerts + 1
               /\ alertAge' = IF pendingAlerts > 0 THEN alertAge + 1 ELSE 0
               /\ UNCHANGED <<pendingAlerts>>
            \/ /\ ~CrossesThreshold(id)
               /\ alertAge' = IF pendingAlerts > 0 THEN alertAge + 1 ELSE 0
               /\ UNCHANGED <<pendingAlerts, lostAlerts>>
    /\ UNCHANGED <<present>>

WatcherHandlesAlert ==
    /\ pendingAlerts > 0
    /\ present' = present \union EnsureBuckets(seq)
    /\ pendingAlerts' = 0
    /\ alertAge' = 0
    /\ UNCHANGED <<seq, lostAlerts, insertFailed>>

CronEnsure ==
    /\ present' = present \union EnsureBuckets(seq)
    /\ UNCHANGED <<seq, pendingAlerts, alertAge, lostAlerts, insertFailed>>

Next == Allocate \/ WatcherHandlesAlert \/ CronEnsure

Spec == Init /\ [][Next]_vars

NoInsertIntoMissingPartition == ~insertFailed

NotAllIdsAllocated == seq < MaxId

=============================================================================
