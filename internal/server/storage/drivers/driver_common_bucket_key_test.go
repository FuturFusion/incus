package drivers

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestValidateBucketKey checks that generated credentials pass and that values which a command could take for an option don't.
func TestValidateBucketKey(t *testing.T) {
	d := &common{}
	validate := func(name string, accessKey string, secretKey string) error {
		return d.ValidateBucketKey(name, S3Credentials{AccessKey: accessKey, SecretKey: secretKey}, "admin")
	}

	for _, secretKey := range []string{"", "abc", "+abc/=", "/abc+", "0a-b_c.d"} {
		require.NoError(t, validate("key1", "ACCESS1", secretKey), secretKey)
	}

	for _, secretKey := range []string{"-abc", " abc", "a b", "a\nb", "=abc"} {
		require.EqualError(t, validate("key1", "ACCESS1", secretKey), "Invalid secret key", secretKey)
	}

	require.EqualError(t, validate("-key", "ACCESS1", "abc"), "Invalid key name")
	require.EqualError(t, validate("key1", "-ACCESS", "abc"), "Invalid access key")
}
