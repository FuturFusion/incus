package instance

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/api"
)

// TestIsVolatileConfigRestricted checks project restrictions for each instance type.
func TestIsVolatileConfigRestricted(t *testing.T) {
	instanceTypes := []struct {
		name          string
		value         api.InstanceType
		lowlevel      string
		otherLowlevel string
	}{
		{
			name:          "container",
			value:         api.InstanceTypeContainer,
			lowlevel:      "restricted.containers.lowlevel",
			otherLowlevel: "restricted.virtual-machines.lowlevel",
		},
		{
			name:          "vm",
			value:         api.InstanceTypeVM,
			lowlevel:      "restricted.virtual-machines.lowlevel",
			otherLowlevel: "restricted.containers.lowlevel",
		},
	}

	tests := []struct {
		name          string
		restricted    string
		lowlevel      string
		otherLowlevel string
		want          bool
	}{
		{"unrestricted-unset", "", "", "", false},
		{"unrestricted-block", "", "block", "", false},
		{"unrestricted-allow", "", "allow", "", false},
		{"false-unset", "false", "", "", false},
		{"false-block", "false", "block", "", false},
		{"false-allow", "false", "allow", "", false},
		{"restricted-unset", "true", "", "", true},
		{"restricted-block", "true", "block", "", true},
		{"restricted-allow", "true", "allow", "", false},
		{"other-type-allow", "true", "", "allow", true},
		{"block-other-type-allow", "true", "block", "allow", true},
	}

	for _, instanceType := range instanceTypes {
		t.Run(instanceType.name, func(t *testing.T) {
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					config := api.ConfigMap{}
					if tt.restricted != "" {
						config["restricted"] = tt.restricted
					}

					if tt.lowlevel != "" {
						config[instanceType.lowlevel] = tt.lowlevel
					}

					if tt.otherLowlevel != "" {
						config[instanceType.otherLowlevel] = tt.otherLowlevel
					}

					project := api.Project{ProjectPut: api.ProjectPut{Config: config}}
					require.Equal(t, tt.want, IsVolatileConfigRestricted(project, instanceType.value))
				})
			}
		})
	}
}
