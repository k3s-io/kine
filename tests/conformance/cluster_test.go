package conformance

import (
	"slices"
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// The list of members holds the member that answered: the one with the member
// number of the response header.
func TestMemberListContainsSelf(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		resp, err := c.MemberList(requestContext(t))
		if err != nil {
			t.Fatalf("listing members: %v", err)
		}
		self := resp.Header.MemberId
		if !slices.ContainsFunc(resp.Members, func(m *etcdserverpb.Member) bool { return m.ID == self }) {
			t.Errorf("members %v do not hold the member %x that answered", resp.Members, self)
		}
	})
}
