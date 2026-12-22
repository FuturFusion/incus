package drivers

import (
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/lxc/incus/v7/internal/linux"
	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
	internalUtil "github.com/lxc/incus/v7/internal/util"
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

	// qemuOverlayHeadroomInterval is how often a watch checks the free space other writers of its snapshots' file system need.
	qemuOverlayHeadroomInterval = 5 * time.Second
)

var (
	// errOverlayBudgetExceeded marks a live migration aborted because its snapshots used up their room.
	errOverlayBudgetExceeded = errors.New("Live migration aborted: the guest wrote more than its temporary migration snapshots have room for")

	// errNBDOverlayBudgetExceeded marks a read-only NBD export broken because its snapshots used up their room.
	errNBDOverlayBudgetExceeded = errors.New("Temporary NBD backup snapshots exhausted their budget or filesystem headroom")
)

// ephemeralSnapshotFileName returns the node name of the file holding the temporary snapshot of a disk.
func ephemeralSnapshotFileName(nodeName string) string {
	return derivedBlockNodeName(nodeName, "snapf")
}

// qemuOverlayReserve returns the free space temporary snapshots leave to other writers of their file system, out of its available bytes.
func qemuOverlayReserve(available int64) int64 {
	return max(available/10, qemuOverlayReserveMinimum)
}

// qemuOverlayBudget returns the room temporary snapshots get out of the available bytes of their file system, and the
// room left to the guest when the migration starts to abort. With mergeBack, half of what other writers don't keep
// stays free, so the snapshots can still be merged back into a source disk on that file system.
func qemuOverlayBudget(available int64, mergeBack bool) (int64, int64, error) {
	reserve := qemuOverlayReserve(available)

	budget := available - reserve
	if mergeBack {
		budget /= 2
	}

	margin := min(max(reserve/2, qemuOverlayMarginMinimum), budget/8)
	if budget < qemuOverlayBudgetMinimum {
		return 0, 0, fmt.Errorf("Not enough free space for the temporary live migration snapshots (%s budget, at least %s needed); free space on this server", units.GetByteSizeString(max(budget, 0), 2), units.GetByteSizeString(qemuOverlayBudgetMinimum, 2))
	}

	return budget, margin, nil
}

// qemuOverlayAvailable returns the bytes unprivileged writers can still use on the file system holding path.
func qemuOverlayAvailable(path string) (int64, error) {
	fsStat, err := linux.StatVFS(path)
	if err != nil {
		return 0, err
	}

	return int64(min(fsStat.Bavail*uint64(fsStat.Bsize), math.MaxInt64)), nil
}

// qemuOverlayBackupsRoot returns the resolved backups location when temporary snapshots should go there, empty when they
// stay with the metadata images. That is when storage.backups_volume puts it on another file system with more free
// space, as HypervisorOS does with its local pool while INCUS_DIR sits on a small root file system. It is resolved once
// so that an operation keeps its file system when the setting changes. Like INCUS_DIR's, that file system must not have
// a quota of its own, which free space can't tell.
func qemuOverlayBackupsRoot() string {
	var localStat unix.Stat_t

	// Without any metadata image yet, their directory would be created on INCUS_DIR's file system.
	local := internalUtil.VarPath("virtual-machines-bitmaps")
	err := unix.Stat(local, &localStat)
	if errors.Is(err, unix.ENOENT) {
		local = internalUtil.VarPath()
		err = unix.Stat(local, &localStat)
	}

	if err != nil {
		return ""
	}

	var rootStat unix.Stat_t

	// Only storage.backups_volume makes the backups location a symlink, to a volume's mount path that stays put when the
	// setting changes. A plain directory would be renamed away by such a change, moving the checked file system.
	backups := internalUtil.VarPath("backups")
	err = unix.Lstat(backups, &rootStat)
	if err != nil || rootStat.Mode&unix.S_IFMT != unix.S_IFLNK {
		return ""
	}

	root, err := filepath.EvalSymlinks(backups)
	if err != nil {
		return ""
	}

	err = unix.Stat(root, &rootStat)
	if err != nil || rootStat.Dev == localStat.Dev {
		return ""
	}

	localAvailable, err := qemuOverlayAvailable(local)
	if err != nil {
		return ""
	}

	rootAvailable, err := qemuOverlayAvailable(root)
	if err != nil || rootAvailable <= localAvailable {
		return ""
	}

	return root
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

// qemuNBDOverlayPolicy sets the watch of a read-only NBD export's snapshots apart from a live migration's.
type qemuNBDOverlayPolicy struct {
	ready chan struct{} // Closed once the export is set up, the watch acts on its own from then on.

	reclaimed map[string]bool // The snapshots the break removed, their names may be another operation's since.
	cause     chan error      // Gets why the export broke, if set.
}

// qemuOverlayWatch aborts a live migration whose snapshots outgrow their budget, leave other writers too little free space or fail a guest write, or breaks a read-only NBD export whose snapshots run out of room.
type qemuOverlayWatch struct {
	monitor *qmp.Monitor
	logger  logger.Logger
	budget  int64
	margin  int64
	path    string                // A path on the snapshots' file system that outlives their own directory.
	reserve int64                 // The free space kept for other writers of that file system, fixed at admission.
	hint    string                // What the operator can do when the budget runs out.
	nbd     *qemuNBDOverlayPolicy // Set for a read-only NBD export, nil for a live migration.
	abort   func(error)

	mu       sync.Mutex
	overlays []qemuWatchedOverlay
	used     int64 // Aggregate usage from the last complete rescan, guarded by mu.
	stopped  bool

	unlisten func()
	chDone   chan struct{}
	finished chan struct{}
	stopOnce sync.Once
}

// watchMigrationOverlays watches snapshot growth, filesystem headroom and guest disk errors, calling abort at most once.
// Free space is checked through path, a directory on the snapshots' file system that outlives their own.
func (d *qemu) watchMigrationOverlays(monitor *qmp.Monitor, path string, budget int64, margin int64, reserve int64, hint string, abort func(error)) *qemuOverlayWatch {
	w := &qemuOverlayWatch{
		monitor:  monitor,
		logger:   d.logger,
		budget:   budget,
		margin:   margin,
		path:     path,
		reserve:  reserve,
		hint:     hint,
		chDone:   make(chan struct{}),
		finished: make(chan struct{}),
	}

	var once sync.Once
	w.abort = func(cause error) {
		once.Do(func() { abort(cause) })
	}

	w.listen()

	return w
}

// watchNBDOverlays admits a read-only NBD export whose snapshots go to overlayDir, its watch breaks the export when they run out of room.
// Later free space checks go through path, a directory on the same file system that outlives overlayDir.
func (d *qemu) watchNBDOverlays(monitor *qmp.Monitor, overlayDir string, path string) (*qemuOverlayWatch, error) {
	available, err := qemuOverlayAvailable(overlayDir)
	if err != nil {
		return nil, fmt.Errorf("Read-only NBD export refused: failed checking free space in %q on this member: %w", overlayDir, err)
	}

	// NBD backup snapshots are discarded, so no merge-back room is needed.
	budget, margin, err := qemuOverlayBudget(available, false)
	if err != nil {
		return nil, fmt.Errorf("Read-only NBD export refused: insufficient free space for temporary backup snapshots in %q on this member (at least %d MiB of snapshot budget is required); free space and retry", overlayDir, qemuOverlayBudgetMinimum/1024/1024)
	}

	w := &qemuOverlayWatch{
		monitor:  monitor,
		logger:   d.logger,
		budget:   budget,
		margin:   margin,
		path:     path,
		reserve:  available - budget,
		hint:     fmt.Sprintf("free space in %q on this member", path),
		nbd:      &qemuNBDOverlayPolicy{ready: make(chan struct{}), reclaimed: map[string]bool{}},
		chDone:   make(chan struct{}),
		finished: make(chan struct{}),
	}

	var once sync.Once
	w.abort = func(cause error) {
		once.Do(func() {
			// Nothing acts on the snapshots after this, an export still being set up fails with the cause instead.
			w.retire()
			if w.started() {
				w.breakNBD(cause)
			}
		})
	}

	w.listen()

	return w, nil
}

// listen subscribes to the events the watch acts on and starts processing them.
func (w *qemuOverlayWatch) listen() {
	chThreshold, unlistenThreshold := w.monitor.ListenForEvent(qmp.EventBlockWriteThreshold)

	// Failed guest disk requests only matter to a live migration, a guest that saw one mustn't be handed over.
	var chIOError <-chan map[string]any
	unlistenIOError := func() {}
	if w.nbd == nil {
		chIOError, unlistenIOError = w.monitor.ListenForEvent(qmp.EventBlockIOError)
	}

	w.unlisten = func() {
		unlistenThreshold()
		unlistenIOError()
	}

	go w.run(chThreshold, chIOError)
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

	// An NBD export's watch acts once the export is set up.
	if w.nbd != nil {
		select {
		case <-w.nbd.ready:
		case <-w.chDone:
			return
		}
	}

	// The free space of the snapshots' file system is checked from then on, other writers use it too.
	ticker := time.NewTicker(qemuOverlayHeadroomInterval)
	defer ticker.Stop()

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
			case <-ticker.C:
				err := w.checkHeadroom()
				if err != nil {
					w.abort(err)
				}

				continue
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

// rearm checks the snapshots' growth against the budget and the free space of their file system, and spreads one margin over their write thresholds.
func (w *qemuOverlayWatch) rearm() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.stopped || len(w.overlays) == 0 {
		return nil
	}

	offsets, err := w.monitor.QueryNodeWriteOffsets()
	if err != nil {
		return fmt.Errorf("%s: failed checking the growth of its temporary snapshots: %w", w.failure(), err)
	}

	sizes := make([]int64, 0, len(w.overlays))
	used := int64(0)
	for _, overlay := range w.overlays {
		offset, ok := offsets[overlay.file]
		if !ok {
			return fmt.Errorf("%s: no write statistics for temporary snapshot %q", w.failure(), overlay.node)
		}

		size := max(overlay.initial, int64(offset))
		sizes = append(sizes, size)
		used += size
	}

	w.used = used

	remaining := w.budget - used
	if remaining < w.margin {
		if w.nbd != nil {
			return fmt.Errorf("%w (%s in use, %s allowed); %s and retry", w.exceeded(), units.GetByteSizeString(used, 2), units.GetByteSizeString(w.budget, 2), w.hint)
		}

		return fmt.Errorf("%w (%s in use, %s allowed); %s or retry when the guest writes less", w.exceeded(), units.GetByteSizeString(used, 2), units.GetByteSizeString(w.budget, 2), w.hint)
	}

	err = w.headroom()
	if err != nil {
		return err
	}

	// Space the thresholds over one margin of growth because other writers share the file system.
	share := w.margin / int64(len(w.overlays))
	for i, overlay := range w.overlays {
		err = w.monitor.BlockSetWriteThreshold(overlay.file, uint64(sizes[i]+share))
		if err != nil {
			return fmt.Errorf("%s: failed watching the growth of its temporary snapshots: %w", w.failure(), err)
		}
	}

	return nil
}

// failure returns how the watch's errors begin.
func (w *qemuOverlayWatch) failure() string {
	if w.nbd != nil {
		return "Read-only NBD export broken"
	}

	return "Live migration aborted"
}

// exceeded returns the error the watch wraps once its snapshots run out of room.
func (w *qemuOverlayWatch) exceeded() error {
	if w.nbd != nil {
		return errNBDOverlayBudgetExceeded
	}

	return errOverlayBudgetExceeded
}

// headroom fails once the snapshots have less than a margin left before the free space falls to what other writers keep,
// plus for a live migration what merging its snapshots back needs. The caller holds the watch's lock.
func (w *qemuOverlayWatch) headroom() error {
	available, err := qemuOverlayAvailable(w.path)
	if err != nil {
		return fmt.Errorf("%s: failed checking free space in %q on this member: %w", w.failure(), w.path, err)
	}

	kept := w.reserve
	if w.nbd == nil {
		kept += w.used
	}

	if available-kept < w.margin {
		if w.nbd != nil {
			return fmt.Errorf("%w (%s free, %s kept for other writers); %s and retry", errNBDOverlayBudgetExceeded, units.GetByteSizeString(available, 2), units.GetByteSizeString(w.reserve, 2), w.hint)
		}

		return fmt.Errorf("%s: free space in %q on this member fell below what other writers and merging the snapshots back need (%s free, %s kept for other writers such as concurrent migrations, %s for merging the snapshots back, %s safety margin); retry later or free space", w.failure(), w.path, units.GetByteSizeString(available, 2), units.GetByteSizeString(w.reserve, 2), units.GetByteSizeString(w.used, 2), units.GetByteSizeString(w.margin, 2))
	}

	return nil
}

// checkHeadroom checks the free space kept for other writers and a possible merge-back.
func (w *qemuOverlayWatch) checkHeadroom() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.stopped || len(w.overlays) == 0 {
		return nil
	}

	return w.headroom()
}

// startNBD lets the watch of a set up NBD export act on its own, after checking its snapshots once more.
func (w *qemuOverlayWatch) startNBD() error {
	err := w.rearm()
	if err != nil {
		w.abort(err)
		return err
	}

	close(w.nbd.ready)
	return nil
}

// started returns whether the watch of an NBD export acts on its own.
func (w *qemuOverlayWatch) started() bool {
	select {
	case <-w.nbd.ready:
		return true
	default:
		return false
	}
}

// retire makes the watch ignore its events and checks from now on, waiting for one in progress.
func (w *qemuOverlayWatch) retire() {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.stopped = true
}

// nodes returns the snapshots the watch counts.
func (w *qemuOverlayWatch) nodes() []string {
	w.mu.Lock()
	defer w.mu.Unlock()

	nodes := make([]string, 0, len(w.overlays))
	for _, overlay := range w.overlays {
		nodes = append(nodes, overlay.node)
	}

	return nodes
}

// breakNBD cancels the backup jobs of an NBD export and frees their snapshots: the export's reads fail from now on, the guest writes on.
func (w *qemuOverlayWatch) breakNBD(cause error) {
	select {
	case w.nbd.cause <- cause:
	default:
	}

	w.logger.Error("Breaking read-only NBD export to protect filesystem space", logger.Ctx{"err": cause, "path": w.path, "budget": w.budget, "reserve": w.reserve, "margin": w.margin})

	// Every job stops copying before any snapshot goes, a running job keeps its snapshot in use.
	cancelled := []string{}
	for _, node := range w.nodes() {
		err := w.monitor.BlockJobCancelWait(node)
		if err != nil {
			w.logger.Warn("Failed cancelling temporary NBD backup job", logger.Ctx{"overlay": node, "err": err})
			continue
		}

		cancelled = append(cancelled, node)
	}

	// The export's own nodes stay until its teardown, which takes the snapshots being gone.
	for _, node := range cancelled {
		err := w.monitor.RemoveBlockDevice(node)
		if err != nil {
			w.logger.Warn("Failed reclaiming temporary NBD backup snapshot", logger.Ctx{"overlay": node, "err": err})
			continue
		}

		w.mu.Lock()
		w.nbd.reclaimed[node] = true
		w.mu.Unlock()
	}
}

// reclaimed returns whether the break removed the snapshot, the teardown then leaves its name alone.
func (w *qemuOverlayWatch) reclaimed(node string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.nbd.reclaimed[node]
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
