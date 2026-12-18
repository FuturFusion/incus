//go:build linux

package resources_test

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/lxc/incus/v7/shared/resources"
)

func TestParseCPUSetMaxID(t *testing.T) {
	fullRange := make([]int64, 65536)
	for i := range fullRange {
		fullRange[i] = int64(i)
	}

	tests := []struct {
		input   string
		want    []int64
		wantErr string
	}{
		{
			input:   "0-65536",
			wantErr: `Invalid CPU/NUMA range "0-65536": end exceeds maximum ID 65535`,
		},
		{
			input:   "65536-65536",
			wantErr: `Invalid CPU/NUMA range "65536-65536": end exceeds maximum ID 65535`,
		},
		{
			input:   "0-0,65535-65536",
			wantErr: `Invalid CPU/NUMA range "65535-65536": end exceeds maximum ID 65535`,
		},
		{
			input:   "9223372036854775806-9223372036854775806",
			wantErr: `Invalid CPU/NUMA range "9223372036854775806-9223372036854775806": end exceeds maximum ID 65535`,
		},
		{
			input:   "65537-65536",
			wantErr: `Invalid CPU/NUMA range "65537-65536": end exceeds maximum ID 65535`,
		},
		{
			input:   "0-65535,0-65535",
			wantErr: `Invalid CPU/NUMA range "0-65535": total range expansion exceeds maximum of 65536 IDs`,
		},
		{
			input:   "0-65535,0-0",
			wantErr: `Invalid CPU/NUMA range "0-0": total range expansion exceeds maximum of 65536 IDs`,
		},
		{
			input:   "0-65535,3-1,0-0",
			wantErr: `Invalid CPU/NUMA range "0-0": total range expansion exceeds maximum of 65536 IDs`,
		},
		{
			input: "0-65535",
			want:  fullRange,
		},
		{
			input: "0-32767,32768-65535",
			want:  fullRange,
		},
		{
			input: "0-65535,70000",
			want:  append(fullRange, 70000),
		},
		{
			input: "70000,0-65535",
			want:  append([]int64{70000}, fullRange...),
		},
		{
			input: "3-1,0-65535",
			want:  fullRange,
		},
		{
			input: "65535",
			want:  []int64{65535},
		},
		{
			input: "65536",
			want:  []int64{65536},
		},
		{
			input: "0,65536",
			want:  []int64{0, 65536},
		},
		{
			input: "9223372036854775807",
			want:  []int64{9223372036854775807},
		},
		{
			input: "65534-65535",
			want:  []int64{65534, 65535},
		},
		{
			input: "8191,1023",
			want:  []int64{8191, 1023},
		},
		{
			input: "1,0-2",
			want:  []int64{1, 0, 1, 2},
		},
		{
			input: "3-1",
			want:  []int64{},
		},
		{
			input: "0-0",
			want:  []int64{0},
		},
	}

	parsers := []struct {
		name        string
		parse       func(string) ([]int64, error)
		errorFormat string
	}{
		{
			name:        "ParseCpuset",
			parse:       resources.ParseCpuset,
			errorFormat: "Invalid cpuset value %q: %s",
		},
		{
			name:        "ParseNumaNodeSet",
			parse:       resources.ParseNumaNodeSet,
			errorFormat: "Invalid NUMA node set value %q: %s",
		},
	}

	for _, parser := range parsers {
		t.Run(parser.name, func(t *testing.T) {
			for _, test := range tests {
				t.Run(test.input, func(t *testing.T) {
					got, err := parser.parse(test.input)
					if test.wantErr != "" {
						wantErr := fmt.Sprintf(parser.errorFormat, test.input, test.wantErr)
						if err == nil {
							t.Fatalf("expected error %q, got nil", wantErr)
						}

						if err.Error() != wantErr {
							t.Fatalf("expected error %q, got %q", wantErr, err.Error())
						}

						if got != nil {
							t.Fatalf("expected nil result, got %#v", got)
						}

						return
					}

					if err != nil {
						t.Fatalf("unexpected error: %v", err)
					}

					if !reflect.DeepEqual(got, test.want) {
						t.Fatalf("expected %#v, got %#v", test.want, got)
					}
				})
			}
		})
	}
}
