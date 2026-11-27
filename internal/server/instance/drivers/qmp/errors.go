package qmp

import (
	"errors"
	"fmt"
	"strings"
)

// ErrMonitorDisconnect is returned when interacting with a disconnected Monitor.
var ErrMonitorDisconnect = errors.New("Monitor is disconnected")

// ErrMonitorTimeout is returned when a command doesn't get a reply in time (e.g. unresponsive QEMU).
var ErrMonitorTimeout = errors.New("Monitor command timed out")

// ErrMonitorBusy is returned when a command couldn't be sent in time because another one is in flight.
var ErrMonitorBusy = fmt.Errorf("%w while monitor busy", ErrMonitorTimeout)

// ErrCommandNotFound indicates that QEMU does not support the requested command.
var ErrCommandNotFound = errors.New("QMP command is not supported")

// ErrMonitorMessageTooLong is returned when the reply to a command is too large to be read.
var ErrMonitorMessageTooLong = errors.New("Monitor message is too long")

// ErrMonitorBadConsole is returned when the requested console doesn't exist.
var ErrMonitorBadConsole = errors.New("Requested console couldn't be found")

// ErrNotARingbuf is returned when the requested device isn't a ring buffer.
var ErrNotARingbuf = errors.New("Requested device isn't a ring buffer")

// IsShareMountedBlocker reports whether QEMU refused a migration because the guest has the 9p share with the given mount tag mounted.
func IsShareMountedBlocker(err error, tag string) bool {
	var qmpErr *qmpError
	if !errors.As(err, &qmpErr) || qmpErr.Class != "GenericError" {
		return false
	}

	return strings.HasPrefix(qmpErr.Desc, "Migration is disabled when VirtFS export path '") &&
		strings.HasSuffix(qmpErr.Desc, "' is mounted in the guest using mount_tag '"+tag+"'")
}
