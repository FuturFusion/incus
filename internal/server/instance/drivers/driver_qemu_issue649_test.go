package drivers

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
)

// TestIssue649MergeOutcome checks that a deletion of the newest snapshot whose merge failed for Incus only gives the head's name back
// once QEMU said that the guest stays on it, as QEMU still completes a merge it was told to complete after it was silent.
func TestIssue649MergeOutcome(t *testing.T) {
	issue649MergeOutcome(t, "outcome")
}

// TestIssue649MergeJob checks the same when QEMU refuses to end or to dismiss the merge job.
func TestIssue649MergeJob(t *testing.T) {
	issue649MergeOutcome(t, "job")
}

// TestIssue649MergeConnection checks the same when the connection to QEMU is lost while it is silent.
func TestIssue649MergeConnection(t *testing.T) {
	issue649MergeOutcome(t, "connection")
}

// issue649MergeOutcome runs the rows of one of the TestIssue649Merge tests.
func issue649MergeOutcome(t *testing.T, test string) {
	tests := []struct {
		name         string
		test         string
		lost         []string // QEMU runs them, but Incus gets an error.
		silent       string   // After the cancel, QEMU answers this query later than Incus waits.
		completes    bool
		gone         bool // QEMU ends while it is silent, as in a forced stop.
		reconnect    bool // The connection is lost while it is silent, QEMU lives on.
		late         bool // It also takes no new connection for a while, and its pid file can't be read.
		noDismiss    bool // QEMU never dismisses the concluded job.
		refuseCancel bool // QEMU refuses to cancel the job it was told to complete, and completes it a second later.
	}{
		{name: "completed", test: "outcome", lost: []string{"job-complete"}, silent: "query-block", completes: true},
		{name: "completed-job-left", test: "outcome", lost: []string{"job-complete", "block-job-cancel"}, silent: "query-block-jobs", completes: true},
		{name: "not-completed", test: "outcome", lost: []string{"block-commit"}, silent: "query-block"},
		{name: "completed-not-dismissed", test: "job", lost: []string{"job-complete", "block-job-cancel"}, silent: "query-block-jobs", completes: true, noDismiss: true},
		{name: "completed-after-refused-cancel", test: "job", lost: []string{"job-complete"}, completes: true, refuseCancel: true},
		{name: "completed-reconnected", test: "connection", lost: []string{"job-complete"}, silent: "query-block", completes: true, reconnect: true},
		{name: "completed-reconnected-late", test: "connection", lost: []string{"job-complete"}, silent: "query-block", completes: true, reconnect: true, late: true},
		{name: "qemu-gone", test: "connection", lost: []string{"job-complete"}, silent: "query-block", gone: true},
	}

	for _, tt := range tests {
		if tt.test != test {
			continue
		}

		t.Run(tt.name, func(t *testing.T) {
			d, model, nodes := issue596Disk(t)
			monitor, err := d.qmpConnect()
			require.NoError(t, err)

			// This fixture has no database for the stop of a QEMU that ends.
			monitor.SetInitialized(false)

			kill := issue649Alive(t, d)
			if tt.refuseCancel {
				// Without the pid file every pause is as short as it gets.
				require.NoError(t, os.Remove(d.pidFilePath()))
			}

			if tt.late {
				require.NoError(t, os.Remove(d.pidFilePath()))
				require.NoError(t, os.Mkdir(d.pidFilePath(), 0o700))

				pause := qemuMergeOutcomeReconnect
				qemuMergeOutcomeReconnect = 2 * time.Second
				defer func() { qemuMergeOutcomeReconnect = pause }()
			}

			if tt.gone {
				// Another process that looks like this QEMU doesn't keep the deletion waiting.
				_, _ = issue649Process(t, d)
			}

			model.mu.Lock()
			model.normalize()
			model.write("dev-root", 1)
			if tt.noDismiss {
				model.fail["job-dismiss"] = errors.New("Injected dismissal failure")
			}

			if tt.refuseCancel {
				model.fail["block-job-cancel"] = errors.New("Injected cancel refusal")
			}

			model.lost = map[string]error{}
			for _, command := range tt.lost {
				model.lost[command] = errors.New("Injected timeout")
			}

			model.busyGuest = true
			cancelled, held, cancels := false, false, 0
			ended := time.Time{}
			model.beforeReply = func(command bug107Command) bool {
				model.mu.Lock()
				if command.Execute == "block-job-cancel" {
					cancelled = true
					cancels++

					// The second refusal comes from the wait for the outcome, a second before QEMU completes the job.
					if tt.refuseCancel && cancels == 2 {
						held = true
						go func() {
							time.Sleep(time.Second)
							model.mu.Lock()
							defer model.mu.Unlock()

							for _, job := range model.jobs {
								model.finish(job)
								job.status = "concluded"
								job.ready = false
							}
						}()
					}
				}

				// QEMU is silent for longer than Incus waits for this answer.
				hold := cancelled && !held && command.Execute == tt.silent
				if hold {
					held = true
				}

				conn := model.conn
				model.mu.Unlock()

				if hold && tt.reconnect && !tt.late {
					issue649Listen(t, d, model)
				}

				// The connection goes once Incus stopped waiting for the answer, as the monitor's own flag isn't safe against a
				// command in flight (qmp/monitor.go, disconnected).
				if hold && (tt.gone || tt.reconnect) {
					time.Sleep(3 * time.Second)
					_ = conn.Close()
				}

				// Incus asks again 7 s after its question, and finds no monitor then.
				if hold && tt.late {
					_ = os.Remove(d.monitorPath())
					time.Sleep(5 * time.Second)
					issue649Listen(t, d, model)
				}

				if hold && tt.gone {
					_ = os.Remove(d.monitorPath())
					time.Sleep(200 * time.Millisecond)
					kill()

					model.mu.Lock()
					ended = time.Now()
					model.mu.Unlock()
				}

				if hold && (tt.gone || tt.reconnect) {
					return false
				}

				if hold {
					time.Sleep(6 * time.Second)
				}

				return true
			}

			model.mu.Unlock()

			done := make(chan error, 1)
			go func() { done <- d.DeleteQcow2Snapshot("root", 2, "", nil) }()

			select {
			case err = <-done:
			case <-time.After(30 * time.Second):
				t.Fatal("The deletion didn't return")
			}

			model.mu.Lock()
			defer model.mu.Unlock()
			require.True(t, held, "QEMU was never silent")

			if tt.completes {
				require.Equal(t, nodes[2], model.devices["dev-root"], "QEMU completed the merge")
				require.NoError(t, err, "The outdated top would get the head's name back while the guest is on the snapshot's layer")
				require.True(t, issue608Holds(model, 1))
				require.Less(t, cancels, 20, "The wait must not spin")
				if tt.noDismiss {
					// QEMU keeps the replaced top open for the job it can't dismiss.
					return
				}

				require.NotContains(t, model.nodes, nodes[3], "The replaced top must not stay open")
				require.Empty(t, model.jobs, "The merge job must be collected")
				return
			}

			require.Error(t, err)
			if tt.gone {
				// The volume gets its name back when the deletion returns, and the start of a forced restart needs it at once.
				require.Less(t, time.Since(ended), 3*time.Second, "The pause must end with QEMU")
			}

			if !tt.gone {
				require.Equal(t, nodes[3], model.devices["dev-root"], "The guest stays on the top, which keeps its name")
				require.Contains(t, model.nodes, nodes[3])
			}
		})
	}
}

// issue649Process starts a waiting process whose command line looks like the instance's QEMU, and returns its pid and its end.
func issue649Process(t *testing.T, d *qemu) (int, func()) {
	t.Helper()

	if d.localConfig == nil {
		d.localConfig = map[string]string{}
	}

	d.localConfig["volatile.uuid"] = "issue649-" + strconv.Itoa(os.Getpid())
	process := exec.Command("sh", "-c", "read unused", "qemu-system-x86_64", "-uuid", d.localConfig["volatile.uuid"])
	input, err := process.StdinPipe()
	require.NoError(t, err)
	require.NoError(t, process.Start())
	kill := sync.OnceFunc(func() {
		_ = process.Process.Kill()
		_ = input.Close()
		_ = process.Wait()
	})

	t.Cleanup(kill)

	return process.Process.Pid, kill
}

// issue649Alive makes the fixture's QEMU look alive, and returns its end.
func issue649Alive(t *testing.T, d *qemu) func() {
	t.Helper()

	want, kill := issue649Process(t, d)
	require.NoError(t, os.WriteFile(d.pidFilePath(), []byte(strconv.Itoa(want)), 0o600))

	// A process that just started may not show its command line yet.
	require.Eventually(t, func() bool {
		pid, err := d.pid()
		return err == nil && pid == want
	}, 10*time.Second, time.Millisecond)

	return kill
}

// issue649Listen lets the fake QEMU take one new connection on the monitor socket, which ends with the test.
func issue649Listen(t *testing.T, d *qemu, model *bug107Monitor) {
	_ = os.Remove(d.monitorPath())
	listener, err := net.Listen("unix", d.monitorPath())
	if err != nil {
		t.Error(err)
		return
	}

	done := make(chan struct{})
	go func() {
		defer close(done)

		conn, err := listener.Accept()
		if err != nil {
			return
		}

		defer func() { _ = conn.Close() }()
		_ = model.serve(conn)
	}()

	t.Cleanup(func() {
		_ = listener.Close()

		// The replacement connection is the cached monitor now, and nothing else ends it.
		monitor, err := d.qmpConnect()
		if err == nil {
			monitor.Disconnect()
		}

		<-done
	})
}

// TestIssue652OtherDiskName checks that another disk whose name looks like an older layer name of this disk is never taken for one of its layers.
func TestIssue652OtherDiskName(t *testing.T) {
	for _, other := range []string{"root_overlay0", "root_backing0"} {
		for _, batch := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/batch-%t", other, batch), func(t *testing.T) {
				bug107FakeQemuImg(t)
				d, model := newBug107Fixture(t)
				d.expandedDevices[other] = deviceConfig.Device{"type": "disk", "path": "/other", "pool": "test"}
				root, otherNode := d.blockNodeName("root"), d.blockNodeName(other)

				model.mu.Lock()
				model.addDisk(root, "host_device")
				model.addDisk(otherNode, "host_device")
				model.devices = map[string]string{"dev-root": root, "dev-other": otherNode}
				model.mu.Unlock()

				monitor, err := d.qmpConnect()
				require.NoError(t, err)

				chain, err := d.fetchBlockDeviceChain(monitor, root)
				require.NoError(t, err)
				require.Equal(t, []string{root}, chain, "Another disk's node is no layer of this disk")

				count, err := d.Qcow2BlockCount("root")
				require.NoError(t, err)
				require.Equal(t, 1, count)

				require.NoError(t, issue608Create(t, d, batch))

				model.mu.Lock()
				defer model.mu.Unlock()
				require.Equal(t, otherNode, model.devices["dev-other"], "The other disk's guest must stay on its own disk")
				require.Equal(t, qcow2OverlayName(root, 0), model.devices["dev-root"])
			})
		}
	}
}

// TestIssue652OtherDiskBitmaps checks that the dirty bitmaps of another disk named like a legacy layer of the root disk stay its own.
func TestIssue652OtherDiskBitmaps(t *testing.T) {
	bug107FakeQemuImg(t)
	d, model := newBug107Fixture(t)
	d.expandedDevices["root_overlay0"] = deviceConfig.Device{"type": "disk", "path": "/other", "pool": "test"}
	root, other := d.blockNodeName("root"), d.blockNodeName("root_overlay0")

	model.mu.Lock()
	model.addDisk(root, "host_device")
	model.addDisk(other, "host_device")
	model.normalize()
	issue61Bitmap(model.nodes[root], "root-backup", 65536, true, true)
	issue61Bitmap(model.nodes[other], "other-backup", 65536, true, true)
	model.devices = map[string]string{"dev-root": root, "dev-other": other}
	model.mu.Unlock()

	monitor, err := d.qmpConnect()
	require.NoError(t, err)

	repairs, err := d.planBitmapRepairs(monitor, []string{root})
	require.NoError(t, err)
	require.Contains(t, repairs, root)
	require.NotContains(t, repairs, other, "A repair of the root disk must not give the other disk a backing")

	migrated, err := d.prepareMigrationBitmaps(monitor)
	require.NoError(t, err)

	names := map[string][]string{}
	for top, bitmaps := range migrated {
		for _, bitmap := range bitmaps {
			names[top] = append(names[top], bitmap.Name)
		}
	}

	require.Equal(t, map[string][]string{root: {"root-backup"}, other: {"other-backup"}}, names, "Each disk's bitmaps go with its own top in a live move")
}

// TestIssue652GenuineLayers checks that the chain keeps this disk's own layers: an older layer whose name equals a share's name,
// and the current names beside a foreign disk named like an older overlay of a higher index.
func TestIssue652GenuineLayers(t *testing.T) {
	for _, noChildren := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy-base-beside-share/no-children-%t", noChildren), func(t *testing.T) {
			d, model := newBug107Fixture(t)
			d.expandedDevices["root_backing0"] = deviceConfig.Device{"type": "disk", "path": "/share", "source": "/srv/share"}
			root := d.blockNodeName("root")
			legacy := d.blockNodeName("root_backing0")

			model.mu.Lock()
			model.addDisk(legacy, "host_device")
			model.addDisk(root, "host_device").backing = legacy
			model.devices = map[string]string{"dev-root": root}
			model.noChildren = noChildren
			model.mu.Unlock()

			monitor, err := d.qmpConnect()
			require.NoError(t, err)

			chain, err := d.fetchBlockDeviceChain(monitor, root)
			require.NoError(t, err)
			if noChildren {
				// Without the links QEMU 10.1 reports, the name decides.
				require.Equal(t, []string{root}, chain)
				return
			}

			require.Equal(t, []string{legacy, root}, chain, "The disk's own older layer stays in its chain")
		})
	}

	t.Run("legacy-bases-beside-shares", func(t *testing.T) {
		d, model := newBug107Fixture(t)
		root := d.blockNodeName("root")
		bases := []string{d.blockNodeName("root_backing0"), d.blockNodeName("root_backing1")}
		for _, name := range []string{"root_backing0", "root_backing1"} {
			d.expandedDevices[name] = deviceConfig.Device{"type": "disk", "path": "/" + name, "source": "/srv/" + name}
		}

		model.mu.Lock()
		model.addDisk(bases[1], "host_device")
		model.addDisk(bases[0], "host_device").backing = bases[1]
		model.addDisk(root, "host_device").backing = bases[0]
		model.devices = map[string]string{"dev-root": root}
		model.mu.Unlock()

		monitor, err := d.qmpConnect()
		require.NoError(t, err)

		chain, err := d.fetchBlockDeviceChain(monitor, root)
		require.NoError(t, err)
		require.Equal(t, []string{bases[1], bases[0], root}, chain, "Both older layers stay, linked one through the other")
	})

	t.Run("legacy-overlay-beside-share", func(t *testing.T) {
		d, model := newBug107Fixture(t)
		d.expandedDevices["root_overlay0"] = deviceConfig.Device{"type": "disk", "path": "/share", "source": "/srv/share"}
		root := d.blockNodeName("root")
		legacy := d.blockNodeName("root_overlay0")

		model.mu.Lock()
		model.addDisk(root, "host_device")
		model.addDisk(legacy, "host_device").backing = root
		model.devices = map[string]string{"dev-root": legacy}
		model.mu.Unlock()

		monitor, err := d.qmpConnect()
		require.NoError(t, err)

		chain, err := d.fetchBlockDeviceChain(monitor, root)
		require.NoError(t, err)
		require.Equal(t, []string{root, legacy}, chain, "The disk's own older overlay stays its top")
	})

	t.Run("links-unknown", func(t *testing.T) {
		d, model := newBug107Fixture(t)
		d.expandedDevices["root_overlay0"] = deviceConfig.Device{"type": "disk", "path": "/other", "pool": "test"}
		root, other := d.blockNodeName("root"), d.blockNodeName("root_overlay0")

		model.mu.Lock()
		model.addDisk(root, "host_device")
		model.addDisk(other, "host_device")
		model.devices = map[string]string{"dev-root": root, "dev-other": other}
		queries := 0
		model.beforeReply = func(command bug107Command) bool {
			model.mu.Lock()
			defer model.mu.Unlock()

			// The lookup's own list of names is answered, the question for the links is not.
			if command.Execute == "query-named-block-nodes" {
				queries++
				return queries != 2
			}

			return true
		}

		model.mu.Unlock()

		monitor, err := d.qmpConnect()
		require.NoError(t, err)

		_, err = d.fetchBlockDeviceChain(monitor, root)
		require.ErrorContains(t, err, "Failed fetching block node backings", "Without the links nothing is decided")
	})

	t.Run("current-names-beside-foreign-overlay", func(t *testing.T) {
		bug107FakeQemuImg(t)
		d, model := newBug107Fixture(t)
		d.expandedDevices["root_overlay3"] = deviceConfig.Device{"type": "disk", "path": "/other", "pool": "test"}
		root, other := d.blockNodeName("root"), d.blockNodeName("root_overlay3")
		overlays := []string{qcow2OverlayName(root, 0), qcow2OverlayName(root, 1)}

		model.mu.Lock()
		model.addDisk(root, "host_device")
		model.addDisk(overlays[0], "host_device").backing = root
		model.addDisk(overlays[1], "host_device").backing = overlays[0]
		model.addDisk(other, "host_device")
		model.devices = map[string]string{"dev-root": overlays[1], "dev-other": other}
		model.mu.Unlock()

		require.NoError(t, issue608Create(t, d, false))

		model.mu.Lock()
		defer model.mu.Unlock()
		require.Equal(t, other, model.devices["dev-other"], "The other disk's guest must stay on its own disk")
		require.Equal(t, qcow2OverlayName(root, 2), model.devices["dev-root"])
	})
}

// TestIssue652ExportSkipsOtherDisk checks that a dependent disk without a block node isn't taken as attached because of another disk named like one of its older layers.
func TestIssue652ExportSkipsOtherDisk(t *testing.T) {
	d, model := newIssue160Fixture(t)
	d.expandedDevices["optional"] = deviceConfig.Device{"type": "disk", "pool": "test", "source": "optional", "dependent": "true", "required": "false"}
	d.expandedDevices["optional_overlay0"] = deviceConfig.Device{"type": "disk", "pool": "test", "source": "other", "path": "/other"}
	other := d.blockNodeName("optional_overlay0")

	model.mu.Lock()
	model.addDisk(other, "host_device")
	model.devices["dev-other"] = other
	model.normalize()
	model.mu.Unlock()

	boundary := issue160Boundary(model)
	conn, cleanup, err := d.ConnectNBDAllDisks(false)
	if cleanup != nil {
		defer cleanup()
	}

	require.NoError(t, err)
	require.NotNil(t, conn)
	issue160CheckExports(t, d, model, boundary, map[string]string{"root": d.blockNodeName("root"), "data": d.blockNodeName("data")})
}

// TestIssue652NoOwnLayer checks that a live snapshot of a disk whose only matching node belongs to another disk is refused, not put on that disk.
func TestIssue652NoOwnLayer(t *testing.T) {
	bug107FakeQemuImg(t)
	d, model := newBug107Fixture(t)
	d.expandedDevices["root_overlay0"] = deviceConfig.Device{"type": "disk", "path": "/other", "pool": "test"}
	other := d.blockNodeName("root_overlay0")

	model.mu.Lock()
	model.addDisk(other, "host_device")
	model.devices = map[string]string{"dev-other": other}
	model.mu.Unlock()

	err := issue608Create(t, d, false)
	require.ErrorContains(t, err, "No block device found for disk")

	model.mu.Lock()
	defer model.mu.Unlock()
	require.Equal(t, other, model.devices["dev-other"], "The other disk's guest must stay on its own disk")
}

// TestIssue648ConsoleLogBounded checks that a running VM's saved console output stays bounded however often it is read, keeping the newest lines.
func TestIssue648ConsoleLogBounded(t *testing.T) {
	// The bound the saved console output is kept to.
	const limit = 1024 * 1024

	d, model, _ := issue596Disk(t)
	issue606Connect(t, d, model, func() {})

	// Each read returns what the guest wrote since the read before, far less than the 1 MiB ring buffer.
	line := strings.Repeat("x", 99) + "\n"
	var text, chunk string
	for i := range 100 {
		chunk = fmt.Sprintf("%06d", i) + strings.Repeat(line, 160)[6:]

		model.mu.Lock()
		model.console = chunk
		model.mu.Unlock()

		var err error
		text, err = d.ConsoleLog()
		require.NoError(t, err)
		require.LessOrEqual(t, len(text), limit, "A read must not grow with every earlier read")
	}

	info, err := os.Stat(d.ConsoleBufferLogPath())
	require.NoError(t, err)
	require.LessOrEqual(t, info.Size(), int64(limit), "The saved console output must stay bounded")
	require.True(t, strings.HasSuffix(text, chunk), "The newest output is kept")
	require.GreaterOrEqual(t, len(text), limit/2-len(line), "At least half the bound is kept")
	require.Equal(t, len(line)-1, strings.Index(text, "\n"), "The kept output starts at the start of a line")
}

// TestIssue648ConsoleLogOversized checks a console log left larger than the bound by an older version, and a single line larger than the bound.
func TestIssue648ConsoleLogOversized(t *testing.T) {
	const limit = 1024 * 1024
	line := strings.Repeat("y", 99) + "\n"

	t.Run("left-by-older-version", func(t *testing.T) {
		d, model, _ := issue596Disk(t)
		old := strings.Repeat(line, 3*limit/len(line)) + "last\n"
		issue606Connect(t, d, model, func() { require.NoError(t, os.WriteFile(d.ConsoleBufferLogPath(), []byte(old), 0o600)) })

		text, err := d.ConsoleLog()
		require.NoError(t, err)
		require.LessOrEqual(t, len(text), limit)
		require.True(t, strings.HasSuffix(text, line+"last\n"), "The newest output is kept")
		require.Equal(t, len(line)-1, strings.Index(text, "\n"), "The kept output starts at the start of a line")

		saved, err := os.ReadFile(d.ConsoleBufferLogPath())
		require.NoError(t, err)
		require.True(t, text == string(saved), "The file holds what was returned")
	})

	t.Run("large-drain-stays-whole", func(t *testing.T) {
		d, model, _ := issue596Disk(t)
		old := strings.Repeat(line, 600*1024/len(line))
		issue606Connect(t, d, model, func() { require.NoError(t, os.WriteFile(d.ConsoleBufferLogPath(), []byte(old), 0o600)) })

		drain := strings.Repeat(strings.Repeat("b", 99)+"\n", 600*1024/len(line))

		model.mu.Lock()
		model.console = drain
		model.mu.Unlock()

		text, err := d.ConsoleLog()
		require.NoError(t, err)
		require.True(t, text == drain, "What this read took from the console comes back whole")
	})

	t.Run("older-fragment-kept", func(t *testing.T) {
		d, model, _ := issue596Disk(t)
		old := strings.Repeat("a", limit)
		issue606Connect(t, d, model, func() { require.NoError(t, os.WriteFile(d.ConsoleBufferLogPath(), []byte(old), 0o600)) })

		drain := strings.Repeat(line, 1000)

		model.mu.Lock()
		model.console = drain
		model.mu.Unlock()

		text, err := d.ConsoleLog()
		require.NoError(t, err)
		require.Equal(t, limit/2, len(text))
		require.True(t, strings.HasSuffix(text, drain), "No line of this read is cut")
		require.True(t, strings.HasPrefix(text, "a"), "Older output without a line start stays as a bounded fragment")
	})

	t.Run("link-kept", func(t *testing.T) {
		d, model, _ := issue596Disk(t)
		target := t.TempDir() + "/elsewhere.log"
		old := strings.Repeat(line, 3*limit/len(line))
		require.NoError(t, os.WriteFile(target, []byte(old), 0o600))
		issue606Connect(t, d, model, func() { require.NoError(t, os.Symlink(target, d.ConsoleBufferLogPath())) })

		text, err := d.ConsoleLog()
		require.NoError(t, err)
		require.LessOrEqual(t, len(text), limit)
		require.True(t, strings.HasSuffix(text, line))

		info, err := os.Lstat(d.ConsoleBufferLogPath())
		require.NoError(t, err)
		require.Equal(t, os.ModeSymlink, info.Mode().Type(), "A link stays a link")

		info, err = os.Stat(target)
		require.NoError(t, err)
		require.Equal(t, int64(len(old)), info.Size(), "The file the link points to is left as it is")
	})

	t.Run("one-long-line-ending-in-newline", func(t *testing.T) {
		d, model, _ := issue596Disk(t)
		old := strings.Repeat("w", 3*limit) + "\n"
		issue606Connect(t, d, model, func() { require.NoError(t, os.WriteFile(d.ConsoleBufferLogPath(), []byte(old), 0o600)) })

		text, err := d.ConsoleLog()
		require.NoError(t, err)
		require.Equal(t, limit/2, len(text), "The end of the line stays, not an empty log")
		require.True(t, strings.HasSuffix(text, "w\n"))

		info, err := os.Stat(d.ConsoleBufferLogPath())
		require.NoError(t, err)
		require.Equal(t, int64(limit/2), info.Size())
	})

	t.Run("not-appended-not-shortened", func(t *testing.T) {
		d, _, _ := issue596Disk(t)
		path := t.TempDir() + "/console.log"
		require.NoError(t, os.WriteFile(path, []byte(strings.Repeat(line, 3*limit/len(line))), 0o600))

		text, err := d.readConsoleLog(path, 0, false)
		require.NoError(t, err)
		require.LessOrEqual(t, len(text), limit)

		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Greater(t, info.Size(), int64(limit), "A file that couldn't be appended to stays as it is")
	})

	t.Run("link-at-temporary-path", func(t *testing.T) {
		d, model, _ := issue596Disk(t)
		target := t.TempDir() + "/elsewhere.log"
		require.NoError(t, os.WriteFile(target, []byte("keep\n"), 0o600))
		old := strings.Repeat(line, 3*limit/len(line))
		issue606Connect(t, d, model, func() {
			require.NoError(t, os.WriteFile(d.ConsoleBufferLogPath(), []byte(old), 0o600))
			require.NoError(t, os.Symlink(target, d.ConsoleBufferLogPath()+".tmp"))
		})

		text, err := d.ConsoleLog()
		require.NoError(t, err)
		require.LessOrEqual(t, len(text), limit)

		kept, err := os.ReadFile(target)
		require.NoError(t, err)
		require.Equal(t, "keep\n", string(kept), "Nothing is written through a link")

		// The link is gone, so the next read shortens the file.
		_, err = d.ConsoleLog()
		require.NoError(t, err)

		info, err := os.Lstat(d.ConsoleBufferLogPath())
		require.NoError(t, err)
		require.True(t, info.Mode().IsRegular())
		require.LessOrEqual(t, info.Size(), int64(limit))
	})

	t.Run("one-line-larger-than-bound", func(t *testing.T) {
		d, model, _ := issue596Disk(t)
		issue606Connect(t, d, model, func() {})

		long := strings.Repeat("z", 2*limit)

		model.mu.Lock()
		model.console = long
		model.mu.Unlock()

		text, err := d.ConsoleLog()
		require.NoError(t, err)
		require.Equal(t, limit, len(text), "The newest part of the line, as much as the bound holds")

		info, err := os.Stat(d.ConsoleBufferLogPath())
		require.NoError(t, err)
		require.Equal(t, int64(limit), info.Size())
	})
}
