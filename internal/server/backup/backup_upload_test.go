package backup

import (
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// uploadDeadlineConn records the read deadline that is in force.
type uploadDeadlineConn struct {
	net.Conn

	readDeadline time.Time
}

// Write accepts everything.
func (c *uploadDeadlineConn) Write(p []byte) (int, error) { return len(p), nil }

// Read returns nothing.
func (c *uploadDeadlineConn) Read(p []byte) (int, error) { return 0, nil }

// SetDeadline covers both directions.
func (c *uploadDeadlineConn) SetDeadline(t time.Time) error {
	c.readDeadline = t
	return nil
}

// SetReadDeadline covers the reads.
func (c *uploadDeadlineConn) SetReadDeadline(t time.Time) error {
	c.readDeadline = t
	return nil
}

// SetWriteDeadline doesn't touch the reads.
func (c *uploadDeadlineConn) SetWriteDeadline(t time.Time) error { return nil }

// TestUploadConnSlowSend checks that a transfer that makes progress keeps the wait for the response alive.
func TestUploadConnSlowSend(t *testing.T) {
	fake := &uploadDeadlineConn{}
	conn := &uploadConn{Conn: fake}

	// The client waits for the response from the start.
	_, err := conn.Read(nil)
	require.NoError(t, err)

	// Most of the idle time passes before the next part is sent.
	fake.readDeadline = time.Now().Add(time.Second)

	n, err := conn.Write(make([]byte, 200*1024))
	require.NoError(t, err)
	require.Equal(t, 200*1024, n)
	require.Greater(t, time.Until(fake.readDeadline), uploadIdleTimeout/2)
}
