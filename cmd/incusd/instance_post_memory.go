package main

import (
	"cmp"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/cluster"
	"github.com/lxc/incus/v7/internal/server/db"
	"github.com/lxc/incus/v7/internal/server/instance"
	instanceDrivers "github.com/lxc/incus/v7/internal/server/instance/drivers"
	"github.com/lxc/incus/v7/internal/server/instance/drivers/qemudefault"
	"github.com/lxc/incus/v7/internal/server/state"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/units"
)

// movingVM is a VM on its way from this member to another one, where it doesn't run yet.
type movingVM struct {
	id     int
	member string
}

var (
	movingVMsLock sync.Mutex
	movingVMs     = map[movingVM]int64{} // The memory of each.
)

// memorySize returns the bytes of a size or of a percentage of total.
func memorySize(value string, total int64) (int64, error) {
	percent, ok := strings.CutSuffix(value, "%")
	if !ok {
		return units.ParseByteSizeString(value)
	}

	n, err := strconv.ParseInt(percent, 10, 16)

	return total / 100 * n, err
}

// memberMemory asks a cluster member for its memory and the instances that run there, which it answers a notification with its own only, and returns the sum of their limits.
func memberMemory(s *state.State, member db.NodeInfo) (total int64, used int64, err error) {
	client, err := cluster.Connect(member.Address, s.Endpoints.NetworkCert(), s.ServerCert(), nil, true)
	if err != nil {
		return 0, 0, err
	}

	httpClient, err := client.GetHTTPClient()
	if err != nil {
		return 0, 0, err
	}

	httpClient.Timeout = 30 * time.Second

	resources, err := client.GetServerResources()
	if err != nil {
		return 0, 0, err
	}

	instances, err := client.GetInstancesAllProjects(api.InstanceTypeAny)
	if err != nil {
		return 0, 0, err
	}

	total = int64(resources.Memory.Total)
	for _, inst := range instances {
		limit := inst.ExpandedConfig["limits.memory"]
		if limit == "" && inst.Type == string(api.InstanceTypeVM) {
			limit = qemudefault.MemSize
		}

		if limit == "" || inst.StatusCode == api.Stopped {
			continue // A container without a limit isn't counted, but a paused instance is, as it keeps its memory.
		}

		size, err := memorySize(limit, total)
		if err != nil {
			return 0, 0, err
		}

		used += min(size, total) // An instance can't use more than the member has, whatever its limit.
	}

	return total, used, nil
}

// reserveMovingMemory counts the memory of a VM on its way if it fits into the room of the member. It returns the memory that was on its way before and the release, nil if it doesn't fit.
func reserveMovingMemory(vm movingVM, needed int64, room int64) (int64, func()) {
	movingVMsLock.Lock()
	defer movingVMsLock.Unlock()

	var moving int64
	for other, memory := range movingVMs {
		if other.member == vm.member && other != vm {
			moving += memory
		}
	}

	if needed > room-moving {
		return moving, nil
	}

	_, found := movingVMs[vm]
	if found {
		return moving, func() {} // Only one of several requests to move a VM can go on, and an earlier one has counted it.
	}

	movingVMs[vm] = needed

	return moving, func() {
		movingVMsLock.Lock()
		defer movingVMsLock.Unlock()

		delete(movingVMs, vm)
	}
}

// reserveMoveMemory returns the first of the members that has room for the memory of a running VM, and a function that gives the memory back once the move has ended.
func reserveMoveMemory(s *state.State, r *http.Request, inst instance.Instance, members []db.NodeInfo) (*db.NodeInfo, func(), error) {
	// The VM keeps the memory that it has here, so a percentage is one of this member's memory.
	needed, err := instanceDrivers.ParseMemoryStr(cmp.Or(inst.ExpandedConfig()["limits.memory"], qemudefault.MemSize))
	if err != nil {
		return nil, nil, err
	}

	var refusals []error
	for _, member := range members {
		total, used, err := memberMemory(s, member)
		reserve, reserveErr := memorySize(s.GlobalConfig.InstancesMemoryReserve(), total)
		err = errors.Join(err, reserveErr)
		if err != nil {
			refusals = append(refusals, fmt.Errorf("Failed checking the memory of cluster member %q: %w", member.Name, err))
			continue
		}

		moving, release := reserveMovingMemory(movingVM{inst.ID(), member.Name}, needed, total-reserve-used)
		if release != nil {
			return &member, release, nil
		}

		size := func(value int64) string { return units.GetByteSizeStringIEC(max(value, 0), 1) }
		refusals = append(refusals, fmt.Errorf("Cluster member %q has too little memory for instance %q: it needs %s, but only %s of %s are left after its running instances (%s), moves to it (%s) and the reserve (%s)", member.Name, inst.Name(), size(needed), size(total-reserve-used-moving), size(total), size(used), size(moving), size(reserve)))
	}

	// The numbers and the choice of the members tell about the instances of all projects.
	err = s.Authorizer.CheckPermission(r.Context(), r, auth.ObjectServer(), auth.EntitlementCanViewSensitive)
	if err != nil {
		return nil, nil, fmt.Errorf("No target for instance %q has enough memory, or it couldn't be checked", inst.Name())
	}

	return nil, nil, errors.Join(refusals...)
}
