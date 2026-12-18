package main

import (
	"bytes"
	"io"
	"net/http"
)

// authorizationBodyLimit bounds how much of a request body an access check reads, as the handlers do.
const authorizationBodyLimit = 1024 * 1024

// readRequestBodyForAuthorization reads a body up to the limit and hands it back unchanged, also on a read failure.
func readRequestBodyForAuthorization(r *http.Request) ([]byte, error) {
	original := r.Body
	if original == nil {
		return nil, io.EOF
	}

	prefix, err := io.ReadAll(io.LimitReader(original, authorizationBodyLimit))
	r.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(prefix), original), original}

	return prefix, err
}
