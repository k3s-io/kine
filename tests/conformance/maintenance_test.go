package conformance

import (
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// The alarms of a healthy server are listed, and one that is not raised is
// switched off: both answers are empty, without an error.
func TestAlarmListEmpty(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		listed, err := c.AlarmList(requestContext(t))
		if err != nil {
			t.Fatalf("listing alarms: %v", err)
		}
		if listed.Header == nil || len(listed.Alarms) != 0 {
			t.Errorf("listing alarms: header %v, alarms %v, want a header and no alarms", listed.Header, listed.Alarms)
		}

		// with no alarm named the client only lists them
		disarmed, err := c.AlarmDisarm(requestContext(t), &clientv3.AlarmMember{
			MemberID: listed.Header.MemberId,
			Alarm:    etcdserverpb.AlarmType_NOSPACE,
		})
		if err != nil {
			t.Fatalf("switching off an alarm: %v", err)
		}
		if len(disarmed.Alarms) != 0 {
			t.Errorf("switching off an alarm: %v, want none", disarmed.Alarms)
		}
	})
}
