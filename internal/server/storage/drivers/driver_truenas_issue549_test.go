//go:build linux && cgo && !agent

package drivers

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIssue549SnapshotSource(t *testing.T) {
	rows := []struct {
		name    string
		kind    string
		refresh bool
		missing bool
		clone   bool
		head    bool
	}{
		{name: "copy-snapshot/block", kind: "block"},
		{name: "copy-snapshot/fs", kind: "fs"},
		{name: "copy-snapshot/vm", kind: "vm"},
		{name: "refresh-snapshot/block", kind: "block", refresh: true},
		{name: "refresh-snapshot/fs", kind: "fs", refresh: true},
		{name: "refresh-snapshot/vm", kind: "vm", refresh: true},
		{name: "missing-source-snapshot/copy", kind: "block", missing: true},
		{name: "missing-source-snapshot/refresh", kind: "block", refresh: true, missing: true},
		{name: "snapshot-copy-default-clone", kind: "block", clone: true},
		{name: "head-full-copy", kind: "block", head: true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			f := issue542Setup(t, row.kind)
			if !row.clone {
				f.d.config["truenas.clone_copy"] = "false"
			}

			history := "s0 s1 s2"
			if row.missing {
				history = "s0 s2"
			}

			f.seedPair(history, "")
			components := [][2]string{{f.source, f.target}}
			if f.vol.IsVMBlock() {
				components = append(components, [2]string{strings.TrimSuffix(f.source, ".block"), strings.TrimSuffix(f.target, ".block")})
			}

			if !row.refresh {
				for _, component := range components {
					require.NoError(t, os.Remove(f.file(component[1])))
				}
			}

			before := f.inventory()
			src := f.requested("s1")[0]
			if row.head {
				src = f.src
			}

			var err error
			if row.refresh {
				err = f.d.RefreshVolume(f.vol, src, nil, false, nil)
			} else {
				err = f.d.CreateVolumeFromCopy(f.vol, src, !row.head, false, nil)
			}

			if row.missing {
				require.ErrorContains(t, err, "Failed to replicate dataset")
				require.ErrorContains(t, err, fmt.Sprintf("Dataset '%s' does not have any matching snapshots to replicate", f.source))
				require.Equal(t, before, f.inventory())
				return
			}

			require.NoError(t, err)
			head := "s1"
			if row.head {
				head = "R"
			}

			for _, component := range components {
				target := component[1]
				require.Equal(t, "head "+head+"\n", f.read(f.file(target)))
				require.Empty(t, f.snapshots(target))
				before[filepath.Base(f.file(target))] = "head " + head + "\n"
			}

			require.Equal(t, before, f.inventory())
			replications := 0
			creates := 0
			clones := 0
			for _, call := range f.calls() {
				switch {
				case strings.HasPrefix(call, "replication start "):
					replications++
				case strings.HasPrefix(call, "snapshot create "):
					creates++
				case strings.HasPrefix(call, "snapshot clone "):
					clones++
				}
			}

			if row.head {
				require.Equal(t, len(components), creates)
			} else {
				require.Zero(t, creates)
			}

			if row.clone {
				require.Zero(t, replications)
				require.Equal(t, len(components), clones)
				return
			}

			require.Zero(t, clones)
			require.Equal(t, len(components), replications)
			for _, component := range components {
				index := f.callIndex("replication start ", " "+component[1])
				call := f.calls()[index]
				if row.head {
					require.True(t, strings.HasSuffix(call, " "+component[0]+" "+component[1]), call)
				} else {
					require.Equal(t, "replication start --recursive --readonly-policy=ignore --name-regex ^(snapshot-s1)$ "+component[0]+" "+component[1], call)
				}
			}
		})
	}
}

func TestIssue550RestoreMissing(t *testing.T) {
	rows := []struct {
		name      string
		kind      string
		primary   string
		companion string
		internal  string
		remove    bool
		want      string
	}{
		{name: "missing/block", kind: "block", primary: "s0 s2", want: "missing-primary"},
		{name: "missing/fs", kind: "fs", primary: "s0 s2", want: "missing-primary"},
		{name: "vm-block-missing", kind: "vm", primary: "s0 s2", companion: "s0 s1", want: "missing-primary"},
		{name: "vm-companion-missing", kind: "vm", primary: "s0 s1", companion: "s0 s2", want: "missing-companion"},
		{name: "vm-both-missing", kind: "vm", primary: "s0 s2", companion: "s0 s2", want: "missing-primary"},
		{name: "vm-missing-companion-before-delete-request", kind: "vm", primary: "s0 s1 s2", companion: "s0 s2", remove: true, want: "missing-companion"},
		{name: "vm-companion-internal-refusal", kind: "vm", primary: "s0 s1", companion: "s0 s1", internal: "companion", want: "internal"},
		{name: "present/block", kind: "block", primary: "s0 s1"},
		{name: "present/fs", kind: "fs", primary: "s0 s1"},
		{name: "present/vm", kind: "vm", primary: "s0 s1", companion: "s0 s1"},
		{name: "later-normal-removal-off/block", kind: "block", primary: "s0 s1 s2", want: "later"},
		{name: "later-normal-removal-off/vm", kind: "vm", primary: "s0 s1 s2", companion: "s0 s1 s2", want: "later"},
		{name: "later-normal-removal-on/block", kind: "block", primary: "s0 s1 s2", remove: true, want: "delete"},
		{name: "later-normal-removal-on/vm", kind: "vm", primary: "s0 s1 s2", companion: "s0 s1 s2", remove: true, want: "delete"},
		{name: "vm-primary-deletion-list", kind: "vm", primary: "s0 s1 s2", companion: "s0 s1 s2 s3", remove: true, want: "delete"},
		{name: "vm-primary-internal-refusal-first", kind: "vm", primary: "s1", companion: "s0 s2", internal: "primary", want: "internal"},
		{name: "listing-error", kind: "block", primary: "s0 s1", want: "query"},
	}

	for _, row := range rows {
		for _, method := range []string{"can-restore", "restore"} {
			t.Run(row.name+"/"+method, func(t *testing.T) {
				f := issue542Setup(t, row.kind)
				f.seed(f.target, "O", row.primary)
				targets := []string{f.target}
				companion := strings.TrimSuffix(f.target, ".block")
				if f.vol.IsVMBlock() {
					f.seed(companion, "O", row.companion)
					targets = append(targets, companion)
				}

				if row.internal != "" {
					dataset := f.target
					if row.internal == "companion" {
						dataset = companion
					}

					path := f.file(dataset)
					require.NoError(t, os.WriteFile(path, []byte(f.read(path)+"copy-internal I\n"), 0o600))
				}

				if row.remove {
					f.vol.config["truenas.remove_snapshots"] = "true"
				}

				if row.want == "query" {
					t.Setenv("ISSUE542_QUERY_ERROR", "list")
				}

				before := f.inventory()
				var err error
				if method == "can-restore" {
					err = f.d.CanRestoreVolume(f.vol, "s1")
				} else {
					require.NoError(t, os.WriteFile(filepath.Join(f.dir, "log"), nil, 0o600))
					err = f.d.RestoreVolume(f.vol, "s1", nil)
				}

				switch row.want {
				case "missing-primary", "missing-companion":
					dataset := f.target
					if row.want == "missing-companion" {
						dataset = companion
					}

					require.EqualError(t, err, fmt.Sprintf("Snapshot %q cannot be restored because it is missing from dataset %q", "s1", dataset))
					_, deleteSnapshots := errors.AsType[ErrDeleteSnapshots](err)
					require.False(t, deleteSnapshots)
				case "internal":
					require.EqualError(t, err, "Snapshot \"s1\" cannot be restored due to subsequent internal snapshot(s) (from a copy)")
				case "later":
					require.EqualError(t, err, "Snapshot \"s1\" cannot be restored due to subsequent snapshot(s). Set truenas.remove_snapshots to override")
				case "delete":
					deleteSnapshots, ok := errors.AsType[ErrDeleteSnapshots](err)
					require.True(t, ok, "Expected a deletion request, got %v", err)
					require.Equal(t, []string{"s2"}, deleteSnapshots.Snapshots)
				case "query":
					require.ErrorContains(t, err, "issue542 query-error")
				default:
					require.NoError(t, err)
				}

				rollbacks := []string{}
				listings := 0
				for _, call := range f.calls() {
					if strings.HasPrefix(call, "snapshot rollback ") {
						rollbacks = append(rollbacks, call)
					}

					if strings.HasPrefix(call, "list --no-headers -r -o name -t snapshot ") {
						listings++
					}
				}

				expectedRollbacks := []string{}
				if row.want == "" && method == "restore" {
					for _, dataset := range targets {
						expectedRollbacks = append(expectedRollbacks, "snapshot rollback "+dataset+"@snapshot-s1")
						key := filepath.Base(f.file(dataset))
						before[key] = strings.Replace(before[key], "head O\n", "head s1\n", 1)
						require.Equal(t, "s1", strings.Fields(f.read(f.file(dataset)))[1])
					}

					maxListings := 2
					if f.vol.IsVMBlock() {
						maxListings = 5
					}

					require.LessOrEqual(t, listings, maxListings)
				}

				require.ElementsMatch(t, expectedRollbacks, rollbacks)
				require.Equal(t, before, f.inventory())
			})
		}
	}
}
