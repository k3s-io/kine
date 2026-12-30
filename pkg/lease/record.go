package lease

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"

	"github.com/k3s-io/kine/pkg/server"
)

// A lease exists while its record does: the key recordPrefix + number, the
// value its time to live in seconds.
const (
	recordPrefix = "/kine/leases/"
	recordEnd    = "/kine/leases0"
)

// randomID returns a lease number from server.FirstLeaseID up to the
// largest value of the 32 bit lease column of the SQL drivers. Only the
// storage tells whether it is free.
func randomID() int64 {
	return server.FirstLeaseID + rand.Int64N(1<<30)
}

// recordID returns the number of the lease the key is the record of.
func recordID(key string) (id int64, ok bool) {
	number, found := strings.CutPrefix(key, recordPrefix)
	if !found {
		return 0, false
	}
	id, err := strconv.ParseInt(number, 10, 64)
	// a number written another way, +1 or 01, is not the key of a lease
	if err != nil || server.IsLegacyLease(id) || recordKey(id) != key {
		return 0, false
	}
	return id, true
}

func recordKey(id int64) string {
	return recordPrefix + strconv.FormatInt(id, 10)
}

func recordValue(ttl int64) []byte {
	return []byte(strconv.FormatInt(ttl, 10))
}

func recordTTL(record *server.KeyValue) (int64, error) {
	ttl, err := strconv.ParseInt(string(record.Value), 10, 64)
	if err != nil || ttl < 1 || ttl > maxTTL {
		return 0, fmt.Errorf("lease record %s does not hold a time to live: %q", record.Key, record.Value)
	}
	return ttl, nil
}
