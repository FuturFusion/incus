package main

import (
	"maps"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/internal/server/instance"
)

// refreshWindowInstance is an instance with an ID and a config.
type refreshWindowInstance struct {
	instance.Instance

	id     int
	config map[string]string
}

// ID returns the instance's ID.
func (i *refreshWindowInstance) ID() int { return i.id }

// LocalConfig returns the instance's config.
func (i *refreshWindowInstance) LocalConfig() map[string]string { return i.config }

// TestKeepIdentityAfterRefresh checks which update after a refresh keeps the instance's identity, and what a shared one is replaced by.
func TestKeepIdentityAfterRefresh(t *testing.T) {
	const mac = "volatile.eth0.hwaddr"
	const hostName = "volatile.eth0.host_name"
	source := map[string]string{"volatile.uuid": "source", mac: "10:66:6a:00:00:01", hostName: "vethsource"}
	own := map[string]string{"volatile.uuid": "own", mac: "10:66:6a:00:00:02", hostName: "vethown"}
	inst := &refreshWindowInstance{id: 614614, config: own}
	defer localRefreshes.Delete(inst.ID())

	update := func(config map[string]string) (map[string]string, bool) {
		config = maps.Clone(config)
		newMAC := keepIdentityAfterRefresh(inst, config)

		return config, newMAC
	}

	config, newMAC := update(source)
	require.Equal(t, source, config, "update without a refresh")
	require.False(t, newMAC)

	recordRefresh(inst, source)
	config, newMAC = update(source)
	require.Equal(t, own, config, "update after a refresh")
	require.False(t, newMAC)

	other := &refreshWindowInstance{id: 614615, config: source}
	config = maps.Clone(source)
	require.False(t, keepIdentityAfterRefresh(other, config))
	require.Equal(t, source, config, "update of another instance")

	recordRefresh(inst, nil)
	config, _ = update(source)
	require.Equal(t, source, config, "update after a later refresh from another server")

	synctest.Test(t, func(t *testing.T) {
		recordRefresh(inst, source)
		time.Sleep(localRefreshWindow / 2)
		recordRefresh(inst, source)
		time.Sleep(localRefreshWindow - time.Second)
		config, _ := update(source)
		require.Equal(t, own, config, "update soon after the last refresh")

		time.Sleep(2 * time.Second)
		config, _ = update(source)
		require.Equal(t, source, config, "update long after a refresh")
	})

	for _, tt := range []struct {
		name   string
		own    map[string]string
		update map[string]string
		want   map[string]string
		newMAC bool
	}{
		{name: "shared MAC address", own: map[string]string{"volatile.uuid": "own", mac: source[mac]}, update: source, want: map[string]string{"volatile.uuid": "own"}, newMAC: true},
		{name: "shared host name", own: map[string]string{"volatile.uuid": "own", mac: own[mac], hostName: source[hostName]}, update: source, want: map[string]string{"volatile.uuid": "own", mac: own[mac]}},
		{name: "nothing of its own", own: map[string]string{}, update: source, want: map[string]string{}},
		{name: "key that the source lacks", own: map[string]string{"volatile.uuid": "own", "volatile.eth1.hwaddr": "10:66:6a:00:00:03", "volatile.vsock_id": "3"}, update: source, want: map[string]string{"volatile.uuid": "own", "volatile.eth1.hwaddr": "10:66:6a:00:00:03"}},
		{name: "key removed by the user", own: own, update: map[string]string{"volatile.uuid": "own"}, want: map[string]string{"volatile.uuid": "own"}},
		{name: "own NIC in a restricted project", own: map[string]string{"volatile.uuid": "own", "volatile.eth1.hwaddr": "10:66:6a:00:00:03"}, update: map[string]string{"volatile.uuid": "own"}, want: map[string]string{"volatile.uuid": "own", "volatile.eth1.hwaddr": "10:66:6a:00:00:03"}},
		{name: "other keys", own: own, update: map[string]string{"user.a": "b", "volatile.eth0.name": "eth0"}, want: map[string]string{"user.a": "b", "volatile.eth0.name": "eth0"}},
	} {
		inst.config = tt.own
		recordRefresh(inst, source)
		config, newMAC = update(tt.update)
		require.Equal(t, tt.want, config, tt.name)
		require.Equal(t, tt.newMAC, newMAC, tt.name)
	}
}
