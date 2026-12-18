package migration

import (
	"bytes"
	"errors"
	"io"
	"runtime"
	"testing"

	"github.com/lxc/incus/v7/shared/util"
)

// issue523CopyReader produces counted, deterministic nonzero bytes.
type issue523CopyReader struct {
	remaining int64
	read      int64
	state     uint32
	endErr    error
}

// newIssue523CopyReader returns a source ending with EOF or the supplied error.
func newIssue523CopyReader(size int64, endErr error) *issue523CopyReader {
	return &issue523CopyReader{remaining: size, state: 1, endErr: endErr}
}

// Read emits pseudorandom bytes and records how much of the source was consumed.
func (r *issue523CopyReader) Read(p []byte) (int, error) {
	if r.remaining == 0 {
		if r.endErr != nil {
			return 0, r.endErr
		}

		return 0, io.EOF
	}

	n := int(min(int64(len(p)), r.remaining))
	for i := range p[:n] {
		r.state ^= r.state << 13
		r.state ^= r.state >> 17
		r.state ^= r.state << 5
		p[i] = byte(r.state%255 + 1)
	}

	r.remaining -= int64(n)
	r.read += int64(n)
	return n, nil
}

// issue523CopyDestination permanently fails after accepting its byte allowance.
type issue523CopyDestination struct {
	remaining int64
	err       error
}

// Write accepts at most the remaining allowance before returning the injected error.
func (w *issue523CopyDestination) Write(p []byte) (int, error) {
	n := int(min(int64(len(p)), w.remaining))
	w.remaining -= int64(n)
	if n < len(p) {
		return n, w.err
	}

	return n, nil
}

// TestIssue523SafeCopyDestinationFailure checks early failure through the production copy loop.
func TestIssue523SafeCopyDestinationFailure(t *testing.T) {
	const size = 256 << 20

	for _, compress := range []bool{true, false} {
		name := "uncompressed"
		if compress {
			name = "compressed"
		}

		t.Run(name, func(t *testing.T) {
			if compress && runtime.NumCPU() == 1 {
				t.Skip("Concurrent compression needs more than one CPU")
			}

			wantErr := errors.New("issue523 destination failed")
			dst := &issue523CopyDestination{remaining: 8 << 20, err: wantErr}
			src := newIssue523CopyReader(size, nil)
			w, err := NewBlockWriter(dst, compress)
			if err != nil {
				t.Fatal(err)
			}

			defer func() { _ = w.Close() }()

			_, err = util.SafeCopy(w, src)
			if !errors.Is(err, wantErr) {
				t.Fatalf("SafeCopy returned %v, want %v", err, wantErr)
			}

			if src.read >= size {
				t.Fatalf("Read the entire source after the destination failed: %d bytes", src.read)
			}
		})
	}
}

// TestIssue523SafeCopyCompressedFrames checks complete data and finalized source-error prefixes.
func TestIssue523SafeCopyCompressedFrames(t *testing.T) {
	const size = 3*(4<<20) + 123

	want := make([]byte, size)
	_, err := io.ReadFull(newIssue523CopyReader(size, nil), want)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name   string
		endErr error
	}{
		{name: "healthy"},
		{name: "source_read_error", endErr: errors.New("issue523 source failed")},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var compressed bytes.Buffer
			w, err := NewBlockWriter(&compressed, true)
			if err != nil {
				t.Fatal(err)
			}

			defer func() { _ = w.Close() }()

			src := newIssue523CopyReader(size, tc.endErr)
			n, copyErr := util.SafeCopy(w, src)
			closeErr := w.Close()
			if !errors.Is(copyErr, tc.endErr) {
				t.Fatalf("SafeCopy returned %v, want %v", copyErr, tc.endErr)
			}

			if n != int64(len(want)) || src.read != n {
				t.Fatalf("Copied %d bytes from %d bytes read, want %d", n, src.read, len(want))
			}

			if closeErr != nil {
				t.Fatalf("Closing the writable destination failed: %v", closeErr)
			}

			r := NewBlockReader(io.NopCloser(&compressed), true)
			defer func() { _ = r.Close() }()

			got, err := io.ReadAll(r)
			if err != nil {
				t.Fatal(err)
			}

			if !bytes.Equal(want, got) {
				t.Fatalf("Decoded data differs: got %d bytes, want %d", len(got), len(want))
			}
		})
	}
}
