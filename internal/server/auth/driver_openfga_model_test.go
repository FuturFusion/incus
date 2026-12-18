package auth

import (
	"encoding/json"
	"testing"

	openfga "github.com/openfga/go-sdk"
	"github.com/openfga/go-sdk/client"
	"github.com/stretchr/testify/require"
)

// TestOpenFGAModelStorageBucketBackups checks that generated bucket and volume backup permissions match.
func TestOpenFGAModelStorageBucketBackups(t *testing.T) {
	var model client.ClientWriteAuthorizationModelRequest
	err := json.Unmarshal([]byte(authModel), &model)
	require.NoError(t, err)

	typeDefinitions := map[string]openfga.TypeDefinition{}
	for _, typeDefinition := range model.TypeDefinitions {
		typeDefinitions[typeDefinition.GetType()] = typeDefinition
	}

	bucket, ok := typeDefinitions[string(ObjectTypeStorageBucket)]
	require.True(t, ok, "Missing type %q", ObjectTypeStorageBucket)

	volume, ok := typeDefinitions[string(ObjectTypeStorageVolume)]
	require.True(t, ok, "Missing type %q", ObjectTypeStorageVolume)

	relation := string(EntitlementCanManageBackups)

	bucketUserset, ok := bucket.GetRelations()[relation]
	require.True(t, ok, "Type %q does not define %q", ObjectTypeStorageBucket, relation)

	volumeUserset, ok := volume.GetRelations()[relation]
	require.True(t, ok, "Type %q does not define %q", ObjectTypeStorageVolume, relation)

	require.Equal(t, volumeUserset, bucketUserset)

	bucketMetadata := bucket.GetMetadata()
	bucketRelationMetadata, ok := bucketMetadata.GetRelations()[relation]
	require.True(t, ok, "Type %q has no metadata for %q", ObjectTypeStorageBucket, relation)

	volumeMetadata := volume.GetMetadata()
	volumeRelationMetadata, ok := volumeMetadata.GetRelations()[relation]
	require.True(t, ok, "Type %q has no metadata for %q", ObjectTypeStorageVolume, relation)

	require.Equal(t, volumeRelationMetadata, bucketRelationMetadata)
}
