package apparmor

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestIssue760QemuImgProfileLayers checks that the profile allows each layer below the image by its real path, for reading and locking only, and refuses a layer that can't be found.
func TestIssue760QemuImgProfileLayers(t *testing.T) {
	dir, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)

	const imgRule = "  /dev/dm-0 rk,"
	base, err := qemuImgProfile("test", "/dev/dm-0", "/out.img", nil, nil)
	require.NoError(t, err)
	require.Contains(t, base, "\n"+imgRule+"\n")
	require.Equal(t, 1, strings.Count(base, "/dev/"), "Only the image is allowed without layers")

	// Each layer is reached through a link, as /dev/<vg>/<volume>, and gets exactly one rule: k is the lock qemu-img takes, no layer gets w.
	links := []string{}
	rules := imgRule
	for _, name := range []string{"s1", "s2", "s3"} {
		device := filepath.Join(dir, "dm-"+name)
		require.NoError(t, os.WriteFile(device, nil, 0o600))
		link := filepath.Join(dir, name+".block")
		require.NoError(t, os.Symlink(device, link))
		links = append(links, link)
		rules += "\n  " + device + " rk,"

		profile, err := qemuImgProfile("test", "/dev/dm-0", "/out.img", nil, links)
		require.NoError(t, err)
		require.Equal(t, strings.Replace(base, imgRule, rules, 1), profile)
	}

	missing := filepath.Join(dir, "missing.block")
	_, err = qemuImgProfile("test", "/dev/dm-0", "/out.img", nil, []string{links[0], missing})
	require.ErrorContains(t, err, fmt.Sprintf("Failed resolving backing file %q", missing))
}

func TestHandleWriter(t *testing.T) {
	status := []int64{}
	var buffer bytes.Buffer
	out := &nullWriteCloser{handleWriter(&buffer, func(percent int64, _ int64) {
		status = append(status, percent)
	})}

	for i := range 101 {
		for j := range 100 {
			n, err := fmt.Fprintf(out, "\t    (%02d.%02d/100%s)\r", i, j, "%")
			if err != nil {
				t.Fatal(err, n)
			}

			if i == 100 {
				break
			}
		}
	}

	if len(status) != 100 {
		t.Fatal(status)
	}

	for i := int64(1); i < 101; i++ {
		if status[i-1] != i {
			t.Fatal(status[i], i)
		}
	}

	output := buffer.String()
	// Do not check output carefully
	if len(output) == 0 {
		t.Fatal(output)
	}
}
