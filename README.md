Kine (Kine is not etcd)
=======================

Kine is an etcdshim that provides an etcd-compatible API on top of various backend datastores:
- SQL ([SQLite](/pkg/drivers/sqlite), [MySQL/MariaDB](/pkg/drivers/mysql), [Postgres](/pkg/drivers/pgsql))
- [Memory](/pkg/drivers/memory) (ephemeral btree)
- [NATS](/pkg/drivers/nats) (embedded or external JetStream)
- [T4](/pkg/drivers/t4) (standalone or with S3)

## Features
- Can be ran standalone so any k8s (not just K3s) can use Kine
- Implements the subset of the etcd V3 API required by the Kubernetes API server - not intended to be usable as a generic etcd server
  - [Lease](https://pkg.go.dev/go.etcd.io/etcd/client/v3#Lease): Grant, KeepAlive, Revoke
  - [Watcher](https://pkg.go.dev/go.etcd.io/etcd/client/v3#Watcher): Watch, RequestProgress, Close
  - [KV](https://pkg.go.dev/go.etcd.io/etcd/client/v3#KV): Put, Get, GetStream, Delete, Compact, Txn
  - [Cluster](https://pkg.go.dev/go.etcd.io/etcd/client/v3#Cluster): MemberList
  - [Maintenance](https://pkg.go.dev/go.etcd.io/etcd/client/v3#Maintenance): Status, AlarmList, AlarmDisarm

See an [example](/examples/minimal.md).

## High Availability

If you want to run multiple Kine instances (or multiple K3s server nodes, using the Kine embedded in K3s) you must use an external SQL database, or NATS, or T4.
* The SQLite and Memory backends support only a single Kine instance.
* The SQLite backend does not support use of shared-cache mode without WAL journal.
* The SQLite backend does not support use of temporary or in-memory databases; use the Memory backend instead.
* The SQLite backend does not not support running multiple instances against a shared DB file; either on a single host, or on shared storage mounted by multiple hosts.

## Locks and Elections

`Session`, `Mutex` and `Election` of the etcd client's `concurrency` package work, also with several Kine instances on one PostgreSQL. They are tested on PostgreSQL and SQLite only; the backends that are not SQL refuse to create a lock.
* Every lease that is granted, also one of the Kubernetes apiserver, is a record under `/kine/leases/`. Every instance lists the records every second while there are any, ends the leases that were not renewed, and deletes their keys.
* The time to live of a key under a lease counts from the grant or the last renewal of the lease, not from the write of the key.
* At most 10 000 leases live at a time; after that `LeaseGrant` is refused until some have ended.
* A key written by an earlier Kine under a lease number below 2^30 keeps that number as its time to live. After going back to an earlier Kine, the keys written under the new lease numbers no longer expire: it takes such a number for a time to live in seconds.
* Events of the SQL backends are sent strictly in the order of revisions: a revision whose row is not visible yet, because its insert is still open in another session, holds back the events after it until the row, or the empty row Kine puts in its place, is visible.
* At start Kine reads the log from the compact revision to the current one before it opens watches with a start revision, and it does not compact above the revision it has itself reached.

## Developer Documentation

A high level flow diagram and overview of code structure is available at [docs/flow.md](/docs/flow.md).
