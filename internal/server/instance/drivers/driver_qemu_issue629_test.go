package drivers

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/lxc/incus/v7/shared/revert"
)

const (
	issue629MiB = int64(1024 * 1024)
	issue629GiB = 1024 * issue629MiB
)

// issue629Object is a memory backend.
type issue629Object struct {
	ID   string `json:"id"`
	Size int64  `json:"size"`

	args map[string]any
}

// issue629DIMM is an added memory device.
type issue629DIMM struct {
	ID     string `json:"id"`
	Memdev string `json:"memdev"`
	Size   int64  `json:"size"`
	Slot   int    `json:"slot"`
	Node   int    `json:"node"`
	Addr   int64  `json:"addr"`

	Hotplugged bool `json:"hotplugged"`
}

// issue629Memory answers QMP about the memory of a VM the way QEMU does.
type issue629Memory struct {
	base      int64 // Memory the VM was started with.
	max       int64 // Limit of the started and the added memory together.
	objects   []issue629Object
	dimms     []issue629DIMM // In the order they were added.
	ballooned int64          // What the guest gave back.
	stuck     bool           // The guest doesn't react to the balloon.
	lateError bool           // Adding a device works but reports an error.
	aborted   string         // Why QEMU ended.
}

// installed returns the size of all memory of the VM.
func (m *issue629Memory) installed() int64 {
	size := m.base
	for _, dimm := range m.dimms {
		size += dimm.Size
	}

	return size
}

// sizes returns the size in MiB of each added memory device.
func (m *issue629Memory) sizes() []int64 {
	sizes := []int64{}
	for _, dimm := range m.dimms {
		sizes = append(sizes, dimm.Size/issue629MiB)
	}

	return sizes
}

// plug attaches a memory backend, at the first free place unless told where.
func (m *issue629Memory) plug(args map[string]any) error {
	encoded, err := json.Marshal(args)
	if err != nil {
		return err
	}

	dimm := issue629DIMM{Slot: -1, Hotplugged: true}
	err = json.Unmarshal(encoded, &dimm)
	if err != nil {
		return err
	}

	index := slices.IndexFunc(m.objects, func(object issue629Object) bool { return object.ID == dimm.Memdev })
	dimm.Memdev = "/objects/" + dimm.Memdev
	if index < 0 || slices.ContainsFunc(m.dimms, func(other issue629DIMM) bool { return other.Memdev == dimm.Memdev }) {
		return fmt.Errorf("Memory backend %q is missing or in use", dimm.Memdev)
	}

	dimm.Size = m.objects[index].Size
	if m.installed()+dimm.Size > m.max {
		return errors.New("not enough space for the memory device")
	}

	used := func(slot int) bool {
		return slices.ContainsFunc(m.dimms, func(other issue629DIMM) bool { return other.Slot == slot })
	}

	if dimm.Slot < 0 {
		dimm.Slot = 0
		for used(dimm.Slot) {
			dimm.Slot++
		}
	}

	if dimm.Slot >= 8 || used(dimm.Slot) {
		return errors.New("no free slots available")
	}

	if dimm.Addr == 0 {
		dimm.Addr = 4 * issue629GiB
		for _, other := range m.dimms {
			dimm.Addr = max(dimm.Addr, other.Addr+other.Size)
		}
	}

	m.dimms = append(m.dimms, dimm)

	return nil
}

// reply answers the commands about memory.
func (m *issue629Memory) reply(command string, args map[string]any) (any, bool, error) {
	if m.aborted != "" {
		return nil, true, errors.New("Monitor is disconnected")
	}

	number := func(key string) int64 {
		value, ok := args[key].(float64)
		if !ok {
			return 0
		}

		return int64(value)
	}

	switch command {
	case "query-memory-size-summary":
		return map[string]int64{"base-memory": m.base, "plugged-memory": m.installed() - m.base}, true, nil
	case "query-balloon":
		return map[string]int64{"actual": m.installed() - m.ballooned}, true, nil
	case "balloon":
		if !m.stuck {
			m.ballooned = m.installed() - min(number("value"), m.installed())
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
		if number("size") <= 0 {
			m.aborted = fmt.Sprintf("Failed to find gap of requested size: %d", uint64(number("size")))
			return nil, true, errors.New("Monitor is disconnected")
		}

		m.objects = append(m.objects, issue629Object{ID: issue581Arg(args, "id"), Size: number("size"), args: args})
		return map[string]any{}, true, nil
	case "device_add":
		if args["driver"] != "pc-dimm" {
			return nil, false, nil
		}

		err := m.plug(args)
		if err == nil && m.lateError {
			err = errors.New("late error")
		}

		return map[string]any{}, true, err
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

	memory := &issue629Memory{base: base, max: 256 * issue629GiB, objects: []issue629Object{{ID: "mem0", Size: base}}}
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

				err = d.updateMemoryLimit("", s.limit, revert.New())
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
	require.NoError(t, d.updateMemoryLimit("", "2GiB", revert.New()))

	memory.stuck = true
	require.ErrorContains(t, d.updateMemoryLimit("", "1536MiB", revert.New()), "Failed setting memory to 1536MiB (currently 2048MiB) as it was taking too long")
	require.Empty(t, memory.aborted)
	require.Equal(t, []int64{1024}, memory.sizes())
}
