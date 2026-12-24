package local

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The AWS SDK for Go sends a whole object as a single unsigned chunk.
func TestChunkedReaderLargeUnsignedChunk(t *testing.T) {
	payload := bytes.Repeat([]byte("fincus!\n"), (maxChunkSize+8)/8)
	size := int64(len(payload))
	stream := func(end string) io.Reader {
		return io.MultiReader(strings.NewReader(fmt.Sprintf("%x\r\n", size)), bytes.NewReader(payload), strings.NewReader(end))
	}

	data, err := io.ReadAll(newChunkedReader(stream("\r\n0\r\nx-amz-checksum-crc32:AAAAAA==\r\n\r\n"), nil, size))
	require.NoError(t, err)
	require.True(t, bytes.Equal(payload, data))

	// More than the declared length is still refused.
	_, err = io.ReadAll(newChunkedReader(stream("\r\n0\r\n\r\n"), nil, size-1))
	require.ErrorContains(t, err, "exceeds the declared decoded content length")

	// A chunk that ends early or isn't terminated is an error, not a short object.
	_, err = io.ReadAll(newChunkedReader(strings.NewReader("10\r\nshort"), nil, -1))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)

	_, err = io.ReadAll(newChunkedReader(strings.NewReader("3\r\nabcXX0\r\n\r\n"), nil, -1))
	require.ErrorIs(t, err, errExpectedCRLF)
}

// Signed chunks have to be buffered, so their size stays bounded.
func TestChunkedReaderLargeSignedChunk(t *testing.T) {
	header := fmt.Sprintf("%x;chunk-signature=00\r\n", maxChunkSize+1)
	_, err := io.ReadAll(newChunkedReader(strings.NewReader(header), &chunkSigningContext{}, -1))
	require.ErrorContains(t, err, "exceeds the maximum")
}
