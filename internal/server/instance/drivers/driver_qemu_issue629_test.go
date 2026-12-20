package drivers

import (
	"errors"
	"fmt"
	"path"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	issue629MiB = int64(1024 * 1024)
	issue629GiB = 1024 * issue629MiB
)

// issue629Memory answers QMP about the memory of a VM the way QEMU does.
type issue629Memory struct {
	base      int64            // Memory the VM was started with.
	max       int64            // Limit of the started and the added memory together.
	objects   []map[string]any // Memory backends in the order they were made.
	dimms     []map[string]any // Added memory devices by slot.
	ballooned int64            // What the guest gave back.
	stuck     bool             // The guest doesn't react to the balloon.
	aborted   string           // Why QEMU ended.
}

// installed returns the size of all memory of the VM.
func (m *issue629Memory) installed() int64 {
	size := m.base
	for _, dimm := range m.dimms {
		dimmSize, ok := dimm["size"].(int64)
		if ok {
			size += dimmSize
		}
	}

	return size
}

// sizes returns the size in MiB of each added memory device.
func (m *issue629Memory) sizes() []int64 {
	sizes := []int64{}
	for _, dimm := range m.dimms {
		sizes = append(sizes, dimm["size"].(int64)/issue629MiB)
	}

	return sizes
}

// plug attaches a memory backend, at the first free place unless told where.
func (m *issue629Memory) plug(args map[string]any) error {
	index := slices.IndexFunc(m.objects, func(object map[string]any) bool { return object["id"] == args["memdev"] })
	if index < 0 || slices.ContainsFunc(m.dimms, func(dimm map[string]any) bool { return path.Base(dimm["memdev"].(string)) == args["memdev"] }) {
		return fmt.Errorf("Memory backend %v is missing or in use", args["memdev"])
	}

	number := func(key string) (int64, bool) {
		value, ok := args[key].(float64)
		return int64(value), ok
	}

	size, ok := m.objects[index]["size"].(int64)
	if !ok || m.installed()+size > m.max {
		return errors.New("not enough space for the memory device")
	}

	slot, ok := number("slot")
	if !ok {
		slot = 0
		for slices.ContainsFunc(m.dimms, func(dimm map[string]any) bool { return dimm["slot"] == slot }) {
			slot++
		}
	}

	if slot >= 8 || slices.ContainsFunc(m.dimms, func(dimm map[string]any) bool { return dimm["slot"] == slot }) {
		return errors.New("no free slots available")
	}

	addr, ok := number("addr")
	if !ok {
		addr = 4 * issue629GiB
		for _, dimm := range m.dimms {
			addr = max(addr, dimm["addr"].(int64)+dimm["size"].(int64))
		}
	}

	node, _ := number("node")
	m.dimms = append(m.dimms, map[string]any{"id": args["id"], "memdev": fmt.Sprintf("/objects/%v", args["memdev"]), "size": size, "slot": slot, "node": node, "addr": addr})

	return nil
}

// reply answers the commands about memory.
func (m *issue629Memory) reply(command string, args map[string]any) (any, bool, error) {
	if m.aborted != "" {
		return nil, true, errors.New("Monitor is disconnected")
	}

	switch command {
	case "query-memory-size-summary":
		return map[string]int64{"base-memory": m.base, "plugged-memory": m.installed() - m.base}, true, nil
	case "query-balloon":
		return map[string]int64{"actual": m.installed() - m.ballooned}, true, nil
	case "balloon":
		if !m.stuck {
			m.ballooned = m.installed() - min(int64(args["value"].(float64)), m.installed())
		}

		return map[string]any{}, true, nil
	case "query-memdev":
		return m.objects, true, nil
	case "query-memory-devices":
		devices := []map[string]any{}
		for _, dimm := range m.dimms {
			devices = append(devices, map[string]any{"type": "dimm", "data": dimm})
		}

		return devices, true, nil
	case "object-add":
		size := int64(args["size"].(float64))
		if size <= 0 {
			m.aborted = fmt.Sprintf("Failed to find gap of requested size: %d", uint64(size))
			return nil, true, errors.New("Monitor is disconnected")
		}

		m.objects = append(m.objects, map[string]any{"id": args["id"], "size": size})
		return map[string]any{}, true, nil
	case "device_add":
		if args["driver"] != "pc-dimm" {
			return nil, false, nil
		}

		return map[string]any{}, true, m.plug(args)
	case "qom-get":
		if args["path"] != "/machine" || args["property"] != "memory" {
			return nil, false, nil
		}

		return map[string]int64{"size": m.base, "max-size": m.max, "slots": 8}, true, nil
	}

	return nil, false, nil
}

// newIssue629VM returns a running VM with the given size of memory.
func newIssue629VM(t *testing.T, name string, base int64) (*qemu, *issue629Memory) {
	t.Helper()

	d, model := newIssue581VM(t, name, nil)
	d.localConfig["volatile.vm.boot_state"] = issue581BootState

	memory := &issue629Memory{base: base, max: 256 * issue629GiB, objects: []map[string]any{{"id": "mem0", "size": base}}}
	model.mu.Lock()
	model.memory = memory.reply
	model.mu.Unlock()

	return d, memory
}

// TestIssue629MemoryLimitUpAndDown checks that a running VM gets every memory limit it is given, up and down, and only as much new memory as it needs.
func TestIssue629MemoryLimitUpAndDown(t *testing.T) {
	newIssue581Env(t)

	type step struct {
		limit string
		dimms []int64 // Added memory devices afterwards in MiB.
	}

	for _, tc := range []struct {
		name  string
		steps []step
	}{
		{name: "lower-above-start", steps: []step{{"2GiB", []int64{1024}}, {"1536MiB", []int64{1024}}}},
		{name: "cycle", steps: []step{
			{"2GiB", []int64{1024}},
			{"1536MiB", []int64{1024}},
			{"1GiB", []int64{1024}},
			{"512MiB", []int64{1024}},
			{"2GiB", []int64{1024}},
			{"3GiB", []int64{1024, 1024}},
			{"2560MiB", []int64{1024, 1024}},
			{"3GiB", []int64{1024, 1024}},
		}},
		{name: "raise-past-installed-from-below", steps: []step{{"2GiB", []int64{1024}}, {"512MiB", []int64{1024}}, {"3GiB", []int64{1024, 1024}}}},
		{name: "lower-below-start-first", steps: []step{{"512MiB", []int64{}}, {"1GiB", []int64{}}, {"512MiB", []int64{}}, {"2GiB", []int64{1024}}}},
		{name: "rounded-up", steps: []step{{"1100MiB", []int64{128}}, {"1152MiB", []int64{128}}, {"1050MiB", []int64{128}}, {"1200MiB", []int64{128, 128}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, memory := newIssue629VM(t, tc.name, issue629GiB)

			for _, s := range tc.steps {
				limit, err := ParseMemoryStr(s.limit)
				require.NoError(t, err)

				err = d.updateMemoryLimit(s.limit)
				require.Empty(t, memory.aborted, "QEMU ended at limit %s", s.limit)
				require.NoError(t, err, "limit %s", s.limit)
				require.Equal(t, s.dimms, memory.sizes(), "limit %s", s.limit)
				require.Equal(t, limit, memory.installed()-memory.ballooned, "limit %s", s.limit)
			}
		})
	}
}

// TestIssue629StuckBalloon checks that a guest which doesn't give its memory back only fails the update.
func TestIssue629StuckBalloon(t *testing.T) {
	newIssue581Env(t)

	d, memory := newIssue629VM(t, "stuck", issue629GiB)
	require.NoError(t, d.updateMemoryLimit("2GiB"))

	memory.stuck = true
	require.ErrorContains(t, d.updateMemoryLimit("1536MiB"), "Failed setting memory to 1536MiB (currently 2048MiB) as it was taking too long")
	require.Empty(t, memory.aborted)
	require.Equal(t, []int64{1024}, memory.sizes())
}
