## Endpoint Format

```
postgres://username:password@hostname:port/database-name
```

If you only supply `postgres://` as the endpoint, kine will attempt to do the following:
* Connect to localhost using `postgres` as the username and password
* Create a database named `kubernetes`

## Database size on CockroachDB

Kine uses `pg_total_relation_size` to report the size of the `kine` table and its indexes through etcd's `Maintenance/Status` API. CockroachDB supports this function from v26.3 and reads the size from its table metadata cache. Until the cache contains an entry for the table, the function returns `NULL`, Kine returns an error from `Status`, and the Kubernetes API server omits `apiserver_storage_size_bytes`. A fresh table can report zero until a later refresh.

Enable automatic metadata refresh on the CockroachDB cluster to keep the reported size up to date.

```sql
SET CLUSTER SETTING obs.tablemetadata.automatic_updates.enabled = true;
```

Automatic refresh is disabled by default. When enabled, its frequency is controlled by `obs.tablemetadata.data_valid_duration`, which defaults to 20 minutes. See [CockroachDB's refresh documentation](https://www.cockroachlabs.com/docs/stable/ui-databases-page#refresh-data).
