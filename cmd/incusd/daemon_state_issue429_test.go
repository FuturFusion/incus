package main

import (
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// issue429StateRace calls State while another goroutine changes a field under globalConfigMu (detected under -race).
func issue429StateRace(t *testing.T, d *Daemon, write func(i int)) {
	t.Helper()

	start := make(chan struct{})
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-start

		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}

			d.globalConfigMu.Lock()
			write(i)
			d.globalConfigMu.Unlock()
			runtime.Gosched()
		}
	}()

	close(start)
	for range 300 {
		_ = d.State()
		runtime.Gosched()
	}

	close(stop)
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("The writer did not stop")
	}
}

// TestDaemonStateServerNameIssue429 checks that State reads the server name under the lock a member rename writes it under.
func TestDaemonStateServerNameIssue429(t *testing.T) {
	d := &Daemon{serverName: "member0"}
	issue429StateRace(t, d, func(i int) { d.serverName = "member" + strconv.Itoa(i%2) })

	d.globalConfigMu.Lock()
	d.serverName = "renamed"
	d.globalConfigMu.Unlock()
	require.Equal(t, "renamed", d.State().ServerName)
}

// TestDaemonStateClusteredIssue429 checks that State reads the clustered flag under the lock bootstrap and join write it under.
func TestDaemonStateClusteredIssue429(t *testing.T) {
	d := &Daemon{}
	issue429StateRace(t, d, func(i int) { d.serverClustered = i%2 == 0 })

	d.globalConfigMu.Lock()
	d.serverClustered = true
	d.globalConfigMu.Unlock()
	require.True(t, d.State().ServerClustered)
}
