# Conformance tests

One set of tests, run against a real etcd and against kine.
A test that is green on etcd and red on kine shows a difference of kine; a test that is red on etcd is a wrong test.

## Running

```bash
KINE_CONFORMANCE_TARGET=etcd        go test -race ./tests/conformance/...
KINE_CONFORMANCE_TARGET=kine-sqlite go test -race ./tests/conformance/...

docker run -d --name kine-conformance-pg -e POSTGRES_PASSWORD=pw -p 127.0.0.1::5432 postgres:17-alpine
docker port kine-conformance-pg 5432
KINE_CONFORMANCE_TARGET=kine-postgres \
KINE_CONFORMANCE_DSN='postgres://postgres:pw@127.0.0.1:<port>/postgres?sslmode=disable' \
    go test -count=1 -race ./tests/conformance/...
```

- Without `KINE_CONFORMANCE_TARGET` the tests run against kine on sqlite.
- etcd is the embedded server of the version in `go.mod`; kine is started in the test process.
- `-count=1` on PostgreSQL: the server is not a part of what `go test` caches a result by.
- Every test gets its own server; on PostgreSQL every test gets its own database, so point `KINE_CONFORMANCE_DSN` at a throw-away server.
- Add `-v` to see the known differences: they are reported as skipped tests with the reason.
- The tests of two kine on one database (`twokine_test.go`, `twokine_pages_test.go`, `order_test.go`, `lockorder_test.go`, `twoservers_test.go`, `unanswered_test.go`) run on the `kine-postgres` target only and are skipped on the others.
- `lockorder_test.go` holds a row of the log back by a trigger and an advisory lock in the database of the test, and puts a link that can be made slow between the second kine and PostgreSQL.
- `twoservers_test.go` is a client with the addresses of both kine: an interceptor sends its reads sorted or filtered by create revision to the second kine and the rest to the first.

## Known differences from etcd

A test in this table is still run on kine. It has to fail there with the listed failure: when it passes, or fails another way, the run is red until its entry in `knownDifferences` (`target_test.go`) and the row here are updated; the two are checked against each other.

| Test | etcd | kine |
|------|------|------|
| `TestKeyVersionCountsWrites` | the version of a key counts its writes since creation: 1, 2, 3 | kine does not keep the version, it is always 0 |
| `TestK8sLeaseSharedByKeys` | two keys written a second apart under one lease are deleted together, in one revision, when the lease ends | kine deletes the keys of an ended lease one after another, right after the lease: every delete is a revision of its own |

## Checked on kine only

A test in this table is skipped on etcd: what it checks is a decision of kine, and etcd does it another way.

| Test | etcd | kine |
|------|------|------|
| `TestLegacyLeaseKeyExpiresOnKine` | a key cannot be written under a lease that was not granted | a lease number below 2^30 that was not granted is the time to live of the key, in seconds, as it was before kine kept leases |
| `TestTxnUnsupportedStillRejected` | runs a transaction of any shape | a transaction that is neither one of kube-apiserver nor one of a single key is refused with `InvalidArgument`: two comparisons, a write of another key, a write where the comparison fails |
| `TestGrantWithIDRejectedOnKine` | a grant may ask for a lease number of its own | kine chooses the number: such a grant is refused with `InvalidArgument` |

## Refusals and differences without a conformance test

What kine refuses on purpose or answers in its own way. The tests of kine itself (`pkg/server`) pin the entries marked with a test; the others are only written down here.

| Request | etcd | kine | Test |
|---------|------|------|------|
| `DeleteRange` with `RangeEnd` | deletes the range | `Unimplemented`; one key at a time only | `TestDeleteRangeOfKeysRefused` |
| `DeleteRange` of a key that is written during each of 10 attempts | deletes the key | `Unavailable` | `TestDeleteRangeEndlessContention` |
| `Range` sorted or filtered by create revision over more than 10000 keys | returns the keys | `ResourceExhausted` | `TestListSortedRefusesHugeRange` |
| `Range` sorted or filtered by create revision over all keys at an earlier revision | returns the keys | `Unimplemented` | `TestListSortedRefusesAllKeysAtRevision` |
| `Range` over all keys at an earlier revision, not sorted | returns the keys | no keys and count 0 on the SQL backends | |
| `Range` over all keys | only the keys of clients | on the SQL backends also the row kine keeps its compact revision in; it is a part of the count | |
| `Range` over all keys with a limit | at most `limit` keys | the SQL backends ignore the limit: all keys but the last one; the key expiry relies on it for its first page | |
| `LeaseGrant` with a time to live of 0 or below | raises it to the shortest time to live of the server | raises it to 1 second, the shortest time to live of kine | `TestLeaseGrantRaisesTTLToShortest` |
| `LeaseGrant` with 10000 live leases | grants | `ResourceExhausted`; a kine counts the leases of its last list, up to a second old | `TestGrantRefusedAtLimit` |
| The end of a lease that is not kept alive | the leader ends it some time after its time to live | every kine lists the lease records once a second and ends a lease its time to live after it has first seen the revision of the record, within 2 seconds after the time to live; a kine that has just started counts from its start | `TestUnrenewedLeaseEnds` |
| The end of a lease after an outage of the storage | a new leader gives every lease its time to live again | a kine whose list of the leases was not answered in 10 seconds ends no lease in the 5 seconds after its next list is answered; a list answered after more than a second does the same, but once while lists stay slow. A failed renewal gives the 5 seconds to its own lease only. An outage shorter than the second between two lists, with no renewal failed through this kine, is not seen. Another kine, whose link to the storage works, ends the lease at its ordinary time: the lease could be renewed through it | `TestLeaseHasTimeForRenewalAfterOutage`, `TestLeaseHasTimeForRenewalAfterShortSilence`, `TestFailedRenewalCountsAsOutage` |
| `LeaseRevoke` whose caller gives up before kine has seen the keys of the lease deleted | answers when the lease and its keys are gone | the error of the caller's deadline or cancel, though the lease is ended already; a second revoke answers `ErrLeaseNotFound`, the keys go when their events come | `TestRevokeGivenUpByCaller` |
| A lease record under `/kine/leases/` that holds no time to live | there are no such records | the lease is never ended | `TestRecordWithoutTTLIsKept` |
| `Range` sorted by key, version, mod revision or value | sorts | `Unimplemented` | `TestRangeUnsupportedSortStillRejected` |
| `Range` with `MinCreateRevision`, `MinModRevision`, `MaxModRevision` or `Serializable` | filters, or reads without consensus | `Unimplemented` | `TestRangeUnsupportedSortStillRejected` |
| `Range` with the sort target create revision, no sort order and a limit | sorts only the first limit + 1 keys by name | sorts the whole range | |
| `Txn` of one key: one comparison for equality of the create or mod revision, at most one put or delete of that key where it holds, reads | runs any transaction | run as a whole; the reads are answered at the revision of the write, or, where the comparison fails, at the revision the compared key was read at, which may be above the create revision of that key | `TestParseSingleKeyTxn` |
| `Txn` that creates its key, the acquire of a mutex or the campaign of an election | answers when the write is applied | answers when no row with a lower revision can still appear, at the latest at the deadline of the client | `TestCreateWaitsForSettledRevision` |
| The same `Txn` not answered: the deadline of the client, its cancel, or a read of the answer that fails | the transaction is applied or not, the client cannot tell | the key is written and stays under its lease: the session that asks again is answered with it, a session that gives up loses it with its lease | `TestCreateTimesOutWhilePollStands`, `TestCreateStaysWhenItCannotBeAnswered`, `TestRetriedAcquireKeepsItsKey` |
| The same `Txn` under a lease that another kine has ended a moment ago | `ErrLeaseNotFound`, nothing written | `ErrLeaseNotFound`; the lease is asked for again after the wait, a key written meanwhile is deleted again, and a second acquire that finds that key is refused too, although its put does not run | `TestTxnRejectsLeaseRevokedMomentAgo`, `TestRetriedAcquireOfEndedLeaseIsRefused` |
| `Txn` of a recipe under a lease number below 2^30 | `ErrLeaseNotFound` unless granted | always `ErrLeaseNotFound`: such a number is the time to live of a key of kube-apiserver | `TestRecipeTxnRejectsLegacyLease` |
| `Txn` of one key written by others at each of 5 attempts | runs it | `Unavailable` | `TestTxnRetriesWhenKeyChangesUnderneath` |
| `Txn` that creates its key on a backend without an order of revisions (NATS) | runs it | `InvalidArgument`, as before | `TestCreateOnBackendWithoutWaiter` |
| `Range` sorted or filtered by create revision, without a revision | answers at the current revision | reads the highest revision from the storage itself, one query more than a plain read, waits until the poll of this kine has settled up to it, then answers at the settled revision and puts it in the header; a write answered before the read, through this kine or another, is in it; the read stands while a row of the log is being committed late | `TestSortedRangeReadsAtSettledRevision`, `TestSortedRangeAsksStorageForHighestRevision` |
| The same `Range` on a storage whose reads come from a replica that lags behind | there is no such storage | not supported: a rival whose key the replica does not have yet is missing in the queue, and a lock can have two holders; kine has to read the database it writes | |
| `Range` sorted or filtered by create revision at a revision, over all keys, or on a backend without an order of revisions (NATS) | answers at the revision | answered like a plain read, without that wait | `TestSortedRangeReadsAtSettledRevision` |
| `Alarm` with `ACTIVATE` | raises the alarm | refused; there are no alarms | |
