//go:build linux

package qmp

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestIsShareMountedBlocker checks that only QEMU's own refusal for a mounted 9p share with the given tag matches.
func TestIsShareMountedBlocker(t *testing.T) {
	desc := "Migration is disabled when VirtFS export path '/opt/incus/agent/' is mounted in the guest using mount_tag 'agent'"
	blocker := &qmpError{Class: "GenericError", Desc: desc}

	cases := []struct {
		name string
		err  error
		tag  string
		want bool
	}{
		{name: "typed", err: blocker, tag: "agent", want: true},
		{name: "config", err: &qmpError{Class: "GenericError", Desc: "Migration is disabled when VirtFS export path '/run/incus/v/config.mount' is mounted in the guest using mount_tag 'config'"}, tag: "config", want: true},
		{name: "wrapped", err: fmt.Errorf("Failed starting state transfer to target: %w", blocker), tag: "agent", want: true},
		{name: "another_tag", err: blocker, tag: "config"},
		{name: "longer_tag", err: &qmpError{Class: "GenericError", Desc: "Migration is disabled when VirtFS export path '/srv' is mounted in the guest using mount_tag 'xagent'"}, tag: "agent"},
		{name: "wrong_class", err: &qmpError{Class: "CommandNotFound", Desc: desc}, tag: "agent"},
		{name: "untyped", err: errors.New(blocker.Error()), tag: "agent"},
		{name: "malformed_prefix", err: &qmpError{Class: "GenericError", Desc: "Unexpected: " + desc}, tag: "agent"},
		{name: "malformed_suffix", err: &qmpError{Class: "GenericError", Desc: desc + " unexpectedly"}, tag: "agent"},
		{name: "nil", tag: "agent"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, IsShareMountedBlocker(tc.err, tc.tag))
		})
	}
}
