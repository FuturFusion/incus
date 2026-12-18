package drivers

import (
	"errors"
	"fmt"
	"sync"

	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/units"
)

const (
	// qemuOverlayBudgetMinimum is the smallest room live migration snapshots get, less makes a busy guest abort at once.
	qemuOverlayBudgetMinimum = 64 * 1024 * 1024

	// qemuOverlayReserveMinimum is the least free space live migration snapshots leave on their file system.
	qemuOverlayReserveMinimum = 32 * 1024 * 1024

	// qemuOverlayMarginMinimum is the least room left to the guest while a migration aborts for its snapshots.
	qemuOverlayMarginMinimum = 4 * 1024 * 1024
)

// errOverlayBudgetExceeded marks a live migration aborted because its snapshots used up their room.
var errOverlayBudgetExceeded = errors.New("Live migration aborted: the guest wrote more than its temporary migration snapshots have room for")

// ephemeralSnapshotFileName returns the node name of the file holding the temporary snapshot of a disk.
func ephemeralSnapshotFileName(nodeName string) string {
	return derivedBlockNodeName(nodeName, "snapf")
}

// qemuOverlayBudget returns the room live migration snapshots get out of the available bytes of their file system,
// at most limit bytes when limit is positive, and the room left to the guest when the migration starts to abort.
func qemuOverlayBudget(available int64, limit int64) (int64, int64, error) {
	reserve := max(available/10, qemuOverlayReserveMinimum)

	budget := available - reserve
	if limit > 0 && limit < budget {
		budget = limit
	}

	margin := min(max(reserve/2, qemuOverlayMarginMinimum), budget/8)
	if budget < qemuOverlayBudgetMinimum {
		return 0, 0, fmt.Errorf("Not enough free space for the temporary live migration snapshots (%s budget, at least %s needed); raise size.state on the root disk or free space on this server", units.GetByteSizeString(max(budget, 0), 2), units.GetByteSizeString(qemuOverlayBudgetMinimum, 2))
	}

	return budget, margin, nil
}

// qemuOverlayAbort records why a live migration was aborted for its snapshots and whether their writes got merged back.
type qemuOverlayAbort struct {
	mu     sync.Mutex
	cause  error
	failed bool
}

// set records the cause of the abort, it returns false when the migration was already aborted.
func (a *qemuOverlayAbort) set(cause error) bool {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.cause != nil {
		return false
	}

	a.cause = cause
	return true
}

// err returns the cause of the abort, nil while the migration wasn't aborted for its snapshots.
func (a *qemuOverlayAbort) err() error {
	a.mu.Lock()
	defer a.mu.Unlock()

	return a.cause
}

// fail records that guest writes couldn't be merged back from a snapshot.
func (a *qemuOverlayAbort) fail() {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.failed = true
}

// recovered returns whether every snapshot got merged back after the abort.
func (a *qemuOverlayAbort) recovered() bool {
	a.mu.Lock()
	defer a.mu.Unlock()

	return !a.failed
}

// qemuWatchedOverlay is a live migration snapshot whose growth counts against the migration's budget.
type qemuWatchedOverlay struct {
	node    string // The snapshot's node, which takes the guest writes.
	file    string // The node of the file holding the snapshot.
	initial int64  // The file's size before QEMU wrote to it.
}

// qemuOverlayWatch aborts a live migration whose snapshots outgrow their budget or fail a guest write.
type qemuOverlayWatch struct {
	monitor *qmp.Monitor
	logger  logger.Logger
	budget  int64
	margin  int64
	hint    string // What the operator can do when the budget runs out.
	abort   func(error)

	mu       sync.Mutex
	overlays []qemuWatchedOverlay
	stopped  bool

	unlisten func()
	chDone   chan struct{}
	finished chan struct{}
	stopOnce sync.Once
}

// watchMigrationOverlays starts watching the snapshots added to it and the guest's disk requests, abort is called at most once with the cause.
func (d *qemu) watchMigrationOverlays(monitor *qmp.Monitor, budget int64, margin int64, hint string, abort func(error)) *qemuOverlayWatch {
	w := &qemuOverlayWatch{
		monitor:  monitor,
		logger:   d.logger,
		budget:   budget,
		margin:   margin,
		hint:     hint,
		chDone:   make(chan struct{}),
		finished: make(chan struct{}),
	}

	var once sync.Once
	w.abort = func(cause error) {
		once.Do(func() { abort(cause) })
	}

	chThreshold, unlistenThreshold := monitor.ListenForEvent(qmp.EventBlockWriteThreshold)
	chIOError, unlistenIOError := monitor.ListenForEvent(qmp.EventBlockIOError)
	w.unlisten = func() {
		unlistenThreshold()
		unlistenIOError()
	}

	go w.run(chThreshold, chIOError)

	return w
}

// run processes events until shutdown, including events queued before the listeners were removed.
// A full rescan on each threshold event also covers the events dropped while the listener was busy.
func (w *qemuOverlayWatch) run(chThreshold <-chan map[string]any, chIOError <-chan map[string]any) {
	defer func() {
		w.mu.Lock()
		w.stopped = true
		w.mu.Unlock()

		close(w.finished)
	}()

	stopping := false
	for {
		threshold := false
		var data map[string]any

		if stopping {
			select {
			case <-chThreshold:
				threshold = true
			case data = <-chIOError:
			default:
				return
			}
		} else {
			select {
			case <-w.chDone:
				stopping = true
				continue
			case <-chThreshold:
				threshold = true
			case data = <-chIOError:
			}
		}

		var err error
		if threshold {
			err = w.rearm()
		} else {
			err = w.ioError(data)
		}

		if err != nil {
			w.abort(err)
		}
	}
}

// add counts a snapshot against the budget, before it takes any guest write.
func (w *qemuOverlayWatch) add(overlay qemuWatchedOverlay) error {
	w.mu.Lock()
	w.overlays = append(w.overlays, overlay)
	w.mu.Unlock()

	err := w.rearm()
	if err != nil {
		w.abort(err)
	}

	return err
}

// rearm checks the snapshots' growth against the budget and spreads the remaining room over their write thresholds.
func (w *qemuOverlayWatch) rearm() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.stopped || len(w.overlays) == 0 {
		return nil
	}

	offsets, err := w.monitor.QueryNodeWriteOffsets()
	if err != nil {
		return fmt.Errorf("Live migration aborted: failed checking the growth of its temporary snapshots: %w", err)
	}

	sizes := make([]int64, 0, len(w.overlays))
	used := int64(0)
	for _, overlay := range w.overlays {
		offset, ok := offsets[overlay.file]
		if !ok {
			return fmt.Errorf("Live migration aborted: no write statistics for temporary snapshot %q", overlay.node)
		}

		size := max(overlay.initial, int64(offset))
		sizes = append(sizes, size)
		used += size
	}

	remaining := w.budget - used
	if remaining < w.margin {
		return fmt.Errorf("%w (%s in use, %s allowed); %s or retry when the guest writes less", errOverlayBudgetExceeded, units.GetByteSizeString(used, 2), units.GetByteSizeString(w.budget, 2), w.hint)
	}

	share := remaining / int64(len(w.overlays))
	for i, overlay := range w.overlays {
		err = w.monitor.BlockSetWriteThreshold(overlay.file, uint64(sizes[i]+share))
		if err != nil {
			return fmt.Errorf("Live migration aborted: failed watching the growth of its temporary snapshots: %w", err)
		}
	}

	return nil
}

// ioError returns the abort cause for a failed guest disk request. Any such request aborts the migration: QEMU names
// the node attached to the device, which while a snapshot is transferred is an unnamed mirror filter rather than the
// snapshot, and a guest that saw a failed request mustn't be handed over.
func (w *qemuOverlayWatch) ioError(data map[string]any) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.stopped || len(w.overlays) == 0 {
		return nil
	}

	node := fmt.Sprint(data["node-name"])
	reason := fmt.Sprint(data["reason"])
	w.logger.Error("Guest disk request failed during live migration", logger.Ctx{"node": node, "action": fmt.Sprint(data["action"]), "reason": reason})

	return fmt.Errorf("Live migration aborted: a guest disk request failed on %q (%s)", node, reason)
}

// checkMigrationIOStatus fails when a guest device recorded a failed request, which pauses the guest.
func (d *qemu) checkMigrationIOStatus(monitor *qmp.Monitor) error {
	statuses, err := monitor.QueryBlockIOStatus()
	if err != nil {
		return fmt.Errorf("Live migration aborted: failed checking the I/O status of the guest's disks: %w", err)
	}

	for node, status := range statuses {
		if status != "ok" {
			return fmt.Errorf("Live migration aborted: a guest disk recorded a failed request on %q (%s)", node, status)
		}
	}

	return nil
}

// stop ends the watch, no abort is started once it returns.
func (w *qemuOverlayWatch) stop() {
	w.stopOnce.Do(func() {
		w.unlisten()
		close(w.chDone)
	})

	<-w.finished
}
