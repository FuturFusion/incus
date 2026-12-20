package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
)

type snapshotCommonTestSuite struct {
	daemonTestSuite
}

func (s *snapshotCommonTestSuite) TestSnapshotScheduling() {
	args := db.InstanceArgs{
		Type:      instancetype.Container,
		Ephemeral: false,
		Name:      "hal9000",
	}

	c, op, _, err := instance.CreateInternal(s.d.State(), args, nil, true, true, false)
	s.Req.Nil(err)
	through := endOfMinute(time.Now())
	s.Equal(true, snapshotIsScheduled("* * * * *",
		int64(c.ID()), through.Add(-time.Minute), through),
		"snapshot.schedule config '* * * * *' should have matched now")
	s.Equal(true, snapshotIsScheduled("@daily,"+
		"@hourly,"+
		"@midnight,"+
		"@weekly,"+
		"@monthly,"+
		"@annually,"+
		"@yearly,"+
		" * * * * *",
		int64(c.ID()), through.Add(-time.Minute), through),
		"snapshot.schedule config '* * * * *' should have matched now")
	op.Done(nil)
}

func TestSnapshotCommon(t *testing.T) {
	suite.Run(t, &snapshotCommonTestSuite{})
}

// TestSnapshotPeriod checks which scheduled times a run of a snapshot task handles, depending on the time since the last one.
func TestSnapshotPeriod(t *testing.T) {
	zone := time.FixedZone("UTC-5", -5*3600)
	at := func(clock string) time.Time {
		day, err := time.ParseInLocation("2006-01-02 15:04:05.0000", "2026-12-20 "+clock+".0000", zone)
		require.NoError(t, err)

		return day
	}

	tests := []struct {
		name     string
		now      time.Time
		elapsed  time.Duration
		schedule string
		last     time.Time
		due      bool
		reads    int // Reads of the last snapshot, none in a normal run.
	}{
		{name: "current minute", now: at("12:04:20"), elapsed: time.Minute, schedule: "5 12 * * *", due: true},
		{name: "next minute", now: at("12:04:20"), elapsed: time.Minute, schedule: "6 12 * * *"},
		{name: "minute of the last run", now: at("12:04:20"), elapsed: time.Minute, schedule: "4 12 * * *"},
		{name: "same minute as the last run", now: at("12:04:50"), elapsed: 40 * time.Second, schedule: "* * * * *"},
		{name: "minute skipped by a late start", now: at("12:05:00"), elapsed: time.Minute + time.Millisecond, schedule: "5 12 * * *", due: true, reads: 1},
		{name: "missed", now: at("14:34:20"), elapsed: 150 * time.Minute, schedule: "0 13 * * *", due: true, reads: 1},
		{name: "missed before the last run", now: at("14:34:20"), elapsed: 150 * time.Minute, schedule: "0 12 * * *"},
		{name: "missed in a list", now: at("14:34:20"), elapsed: 150 * time.Minute, schedule: "@never, 0 13 * * *", due: true, reads: 1},
		{name: "never", now: at("14:34:20"), elapsed: 150 * time.Minute, schedule: "@never"},
		{name: "invalid", now: at("14:34:20"), elapsed: 150 * time.Minute, schedule: "0 13"},
		{name: "missed and older snapshot", now: at("14:34:20"), elapsed: 150 * time.Minute, schedule: "0 13 * * *", last: at("12:58:59"), due: true, reads: 1},
		{name: "missed and covered in its minute", now: at("14:34:20"), elapsed: 150 * time.Minute, schedule: "0 13 * * *", last: at("12:59:00").UTC(), reads: 1},
		{name: "missed and covered later", now: at("14:34:20"), elapsed: 150 * time.Minute, schedule: "0 13 * * *", last: at("14:10:00").UTC(), reads: 1},
		{name: "missed again after a snapshot", now: at("14:34:20"), elapsed: 150 * time.Minute, schedule: "0 13,14 * * *", last: at("13:10:00").UTC(), due: true, reads: 1},
		{name: "current minute with a snapshot in it", now: at("12:59:30"), elapsed: time.Hour, schedule: "0 * * * *", last: at("12:59:10").UTC(), due: true},
		{name: "clock set forward", now: at("12:04:20").AddDate(10, 0, 0), elapsed: time.Minute, schedule: "0 6 * * *"},
		{name: "clock set back", now: at("12:04:20").AddDate(-10, 0, 0), elapsed: time.Minute, schedule: "5 12 * * *", due: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reads := 0
			due, err := newSnapshotPeriod(tt.now, tt.elapsed).isDue(tt.schedule, 1, func() (time.Time, error) {
				reads++

				return tt.last, nil
			})
			require.NoError(t, err)
			assert.Equal(t, tt.due, due)
			assert.Equal(t, tt.reads, reads)
		})
	}
}
