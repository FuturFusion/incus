package drivers

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	clusterConfig "github.com/lxc/incus/v7/internal/server/cluster/config"
	"github.com/lxc/incus/v7/internal/server/db"
	serverDevice "github.com/lxc/incus/v7/internal/server/device"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/drivers/qmp"
	localMigration "github.com/lxc/incus/v7/internal/server/migration"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/internal/server/sys"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
)

type bug107Node struct {
	name     string
	driver   string
	file     string
	protocol string
	backing  string
	dataFile string
	readOnly bool
	inactive bool // A migration to a file inactivated it, as a stateful snapshot's state save does.
	size     int  // Its virtual size, 64 MiB when zero.

	// A fixture sets bitmap to give the node a dirty bitmap "b0", persistent or not.
	bitmap     bool
	persistent bool

	damaged bool                     // Its persistent bitmaps are read-only.
	bitmaps map[string]*bug107Bitmap // Its dirty bitmaps by name.
	written map[int]bool             // The blocks written into the node.

	storedBitmaps map[string]*bug107Bitmap // Its persistent dirty bitmaps, kept only in its image while it's inactive.
}

// bug107Bitmap is a dirty bitmap, recording the blocks written while it is enabled.
type bug107Bitmap struct {
	granularity  int
	persistent   bool
	recording    bool
	busy         bool
	inconsistent bool
	removed      bool // Removed by the running transaction, its name stays taken until that completes.
	notStored    bool // A cancelled migration streamed it, QEMU no longer stores it in its image.
	blocks       map[int]bool
}

// issue159MappedBitmap is a bitmap entry of a block-bitmap-mapping node.
type issue159MappedBitmap struct {
	Name  string `json:"name"`
	Alias string `json:"alias"`
}

// issue159MappedNode is a node entry of the block-bitmap-mapping migration parameter.
type issue159MappedNode struct {
	NodeName string                 `json:"node-name"`
	Alias    string                 `json:"alias"`
	Bitmaps  []issue159MappedBitmap `json:"bitmaps"`
}

// issue159Migration is the bitmap migration setup in force when a migration started.
type issue159Migration struct {
	capabilities map[string]bool
	mapping      *[]issue159MappedNode
}

// bug107QMPError is an error reply of a given QMP error class.
type bug107QMPError struct {
	class string
	desc  string
}

// Error returns the error's description.
func (e *bug107QMPError) Error() string {
	return e.desc
}

type bug107Action struct {
	Type string `json:"type"`
	Data struct {
		Node        string `json:"node"`
		Overlay     string `json:"overlay"`
		Name        string `json:"name"`
		Granularity int    `json:"granularity"`
		Persistent  bool   `json:"persistent"`
		Disabled    bool   `json:"disabled"`
		Target      string `json:"target"`
		Bitmaps     []struct {
			Node string `json:"node"`
			Name string `json:"name"`
		} `json:"bitmaps"`

		// Copy-before-write backup jobs of NBD exports, parsed for issue 469.
		Device         string `json:"device"`
		Sync           string `json:"sync"`
		JobID          string `json:"job-id"`
		OnCbwError     string `json:"on-cbw-error"`
		FilterNodeName string `json:"filter-node-name"`
	} `json:"data"`
}

type bug107Arguments struct {
	Name     string           `json:"name"`
	Node     string           `json:"node"`
	Overlay  string           `json:"overlay"`
	NodeName string           `json:"node-name"`
	Device   string           `json:"device"`
	Top      string           `json:"top-node"`
	Base     string           `json:"base-node"`
	JobID    string           `json:"job-id"`
	ID       string           `json:"id"`
	FDSet    int              `json:"fdset-id"`
	Options  []map[string]any `json:"options"`
	Actions  []bug107Action   `json:"actions"`
	Shutdown string           `json:"shutdown"`
	Active   bool             `json:"active"`
	Image    string           `json:"image-node-name"`
	Backing  any              `json:"backing"`
	DataFile map[string]any   `json:"data-file"`
	Drive    string           `json:"drive"`

	// The name a commit records for the merged layer, parsed for issue 578 and nil when absent.
	BackingFile *string `json:"backing-file"`

	// Whether a job switches by itself, parsed for issue 625 and nil when absent.
	AutoFinalize *bool `json:"auto-finalize"`

	// Growth of temporary migration snapshots, parsed for issue 460. A file given by node name is a string.
	File           any    `json:"file"`
	WriteThreshold uint64 `json:"write-threshold"`

	// NBD export nodes and exports, parsed for issue 469.
	Driver   string `json:"driver"`
	Writable bool   `json:"writable"`
	Bitmaps  []struct {
		Node string `json:"node"`
		Name string `json:"name"`
	} `json:"bitmaps"`

	// Migration setup, parsed for issue 159.
	Capabilities []struct {
		Capability string `json:"capability"`
		State      bool   `json:"state"`
	} `json:"capabilities"`
	BitmapMapping *[]issue159MappedNode `json:"block-bitmap-mapping"`
}

type bug107Command struct {
	Execute   string          `json:"execute"`
	Arguments bug107Arguments `json:"arguments"`
	ID        json.RawMessage `json:"id"`
}

type bug107Job struct {
	top    string
	base   string
	status string
	ready  bool
	err    string

	completing bool // Told to complete, but the guest still writes faster than the job copies.
	merged     bool // Completed, which moved whatever was on the top to the base.

	backup bool   // A copy-before-write backup job, its target stays in use until it ends.
	filter string // The node name of a backup job's copy-before-write filter.
}

// kind returns the job's type as QEMU reports it.
func (j *bug107Job) kind() string {
	if j.backup {
		return "backup"
	}

	if j.top == "" {
		return "mirror"
	}

	return "commit"
}

// bug107Monitor models the supplied QEMU measurements M1 through M7.
type bug107Monitor struct {
	mu                   sync.Mutex
	nodes                map[string]*bug107Node
	jobs                 map[string]*bug107Job
	fdsets               []qmp.FdsetInfo
	commands             []bug107Command
	failReopen           bool
	failBackingFile      bool
	aborted              bool // A header write to an inactive node would have aborted QEMU.
	readOnlyOnParameters string
	reverseNodeOrder     bool
	devices              map[string]string
	cbwErrorRefused      string // The device whose backup action QEMU 10.0 refuses for its on-cbw-error (issue 469).
	status               string
	fail                 map[string]error
	lost                 map[string]error // Answered with an error instead of the result of the command, which QEMU ran.
	console              string           // Console output nobody read yet.
	busyGuest            bool             // The guest writes faster than a commit copies, so one told to complete does that later.
	quit                 chan struct{}
	noChildren           bool // QEMU before 10.1 does not report the children of a node.
	beforeReply          func(bug107Command) bool
	conn                 net.Conn // The served connection, a beforeReply hook may write events on it.

	// Outgoing migration job, kept apart from the run status (BUG-109).
	migration         string // Job status reported by query-migrate.
	migrationContinue string // Job status after migrate-continue, "completed" when empty.
	migrationCancel   string // Job status after cancelling an unfinished job, "cancelled" when empty.
	statusCancel      string // Run status after cancelling an unfinished job, "running" when empty.

	// Dirty bitmap migration as QEMU 11.1.3 does it (issue 159).
	capabilities  map[string]bool                    // Migration capabilities in force.
	bitmapMapping *[]issue159MappedNode              // The block-bitmap-mapping in force, nil if never set.
	migrations    []issue159Migration                // The setup in force at each migrate.
	streamed      []*bug107Bitmap                    // Persistent bitmaps the running migration streams.
	storeOnQuit   bool                               // Store the persistent bitmaps in stored at quit, as a clean stop does.
	stored        map[string]map[string]bug107Bitmap // Bitmaps stored in each node's image at quit.

	// Growth of temporary migration snapshots (issue 460).
	fileNodes       map[string]string // Explicitly named file child -> the node it belongs to.
	writeOffsets    map[string]uint64 // End of the highest write per node, reported by query-blockstats.
	writeThresholds map[string]uint64 // Write thresholds armed per node.
	ioStatus        map[string]string // I/O status per guest device, reported by query-block.
	exports         []qmp.BlockExport // NBD exports, tracked only when not nil (issue 770).
}

func newBug107Fixture(t *testing.T, names ...string) (*qemu, *bug107Monitor) {
	t.Helper()

	// A runtime directory of its own keeps the monitor socket path short and the cached monitor apart.
	dir, err := os.MkdirTemp("", "b107")
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	t.Setenv("INCUS_DIR", dir)

	d := &qemu{common: common{
		name:            "v",
		project:         api.Project{Name: "default"},
		logger:          logger.AddContext(logger.Ctx{}),
		expandedConfig:  map[string]string{"limits.memory": "1GiB"},
		expandedDevices: deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "test"}},
		state:           &state.State{OS: &sys.OS{}, DB: issue780TestDB(t)},
	}}
	if len(names) > 0 {
		d.name = names[0]
	}

	model := &bug107Monitor{
		nodes: map[string]*bug107Node{},
		jobs:  map[string]*bug107Job{},
	}

	err = os.MkdirAll(filepath.Dir(d.monitorPath()), 0o700)
	if err != nil {
		t.Fatal(err)
	}

	listener, err := net.Listen("unix", d.monitorPath())
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			done <- err
			return
		}

		defer func() { _ = conn.Close() }()
		done <- model.serve(conn)
	}()

	monitor, err := d.qmpConnect()
	if err != nil {
		t.Fatal(err)
	}

	// Let the monitor's own initial ring buffer read finish first, a disconnect racing it trips the race detector.
	deadline := time.Now().Add(10 * time.Second)
	for {
		model.mu.Lock()
		read := len(bug107Commands(model.commands, "ringbuf-read")) > 0
		model.mu.Unlock()

		if read {
			break
		}

		if time.Now().After(deadline) {
			t.Fatal("Timed out waiting for the monitor's initial ring buffer read")
		}

		time.Sleep(time.Millisecond)
	}

	// Commands run one at a time, so this one completes after that read.
	_, err = monitor.Status()
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		// Disconnect on purpose, so no shutdown event gets handled.
		monitor.Disconnect()

		_ = listener.Close()
		err := <-done

		// A reply to the monitor's own initial ring buffer read can race the disconnect.
		if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) && !errors.Is(err, syscall.EPIPE) && !errors.Is(err, syscall.ECONNRESET) {
			t.Error(err)
		}
	})

	return d, model
}

func (m *bug107Monitor) serve(conn net.Conn) error {
	m.mu.Lock()
	m.conn = conn
	m.mu.Unlock()

	encoder := json.NewEncoder(conn)
	decoder := json.NewDecoder(conn)
	err := encoder.Encode(map[string]any{
		"QMP": map[string]any{
			"version": map[string]any{
				"qemu":    map[string]int{"major": 10, "minor": 0, "micro": 13},
				"package": "",
			},
			"capabilities": []string{"oob"},
		},
	})
	if err != nil {
		return err
	}

	for {
		var command bug107Command
		err = decoder.Decode(&command)
		if err != nil {
			return err
		}

		m.mu.Lock()
		m.commands = append(m.commands, command)
		result, commandErr := m.handle(command)
		if commandErr == nil {
			commandErr = m.lost[command.Execute]
		}

		beforeReply := m.beforeReply
		m.mu.Unlock()

		if beforeReply != nil && !beforeReply(command) {
			continue
		}

		response := map[string]any{"id": command.ID}
		if commandErr != nil {
			class := "GenericError"
			var replyErr *bug107QMPError
			if errors.As(commandErr, &replyErr) {
				class = replyErr.class
			}

			response["error"] = map[string]string{"class": class, "desc": commandErr.Error()}
		} else {
			response["return"] = result
		}

		err = encoder.Encode(response)
		if err != nil {
			return err
		}

		if command.Execute == "quit" && m.quit != nil {
			select {
			case m.quit <- struct{}{}:
			default:
			}
		}
	}
}

// addDisk is called while holding the model lock.
func (m *bug107Monitor) addDisk(name string, protocolDriver string) *bug107Node {
	number := len(m.nodes) + 1
	protocol := fmt.Sprintf("#block%d", number)
	file := fmt.Sprintf("/dev/fdset/%d", number)
	m.nodes[protocol] = &bug107Node{name: protocol, driver: protocolDriver, file: file}
	node := &bug107Node{name: name, driver: "qcow2", protocol: protocol, file: file}
	m.nodes[name] = node
	return node
}

// stateSaved models completed state saving while holding the model lock.
func (m *bug107Monitor) stateSaved() {
	m.normalize()
	m.status = "postmigrate"
	for name := range m.nodes {
		m.inactivateNode(name)
	}
}

// inactivateNode keeps the persistent dirty bitmaps of a node and its protocol node only in the image, so QEMU no longer lists them.
func (m *bug107Monitor) inactivateNode(name string) {
	node := m.nodes[name]
	node.inactive = true
	if node.storedBitmaps == nil {
		node.storedBitmaps = map[string]*bug107Bitmap{}
	}

	for bitmapName, bitmap := range node.bitmaps {
		if bitmap.persistent {
			node.storedBitmaps[bitmapName] = bitmap
			delete(node.bitmaps, bitmapName)
		}
	}

	if node.protocol != "" {
		m.inactivateNode(node.protocol)
	}
}

// activateNode activates a node with its backing chain and protocol node, loading its persistent dirty bitmaps again.
func (m *bug107Monitor) activateNode(name string) {
	node := m.nodes[name]
	if !node.inactive {
		return
	}

	if node.backing != "" {
		m.activateNode(node.backing)
	}

	if node.protocol != "" {
		m.activateNode(node.protocol)
	}

	node.inactive = false
	for bitmapName, bitmap := range node.storedBitmaps {
		node.bitmaps[bitmapName] = bitmap
	}

	clear(node.storedBitmaps)
}

func (m *bug107Monitor) snapshot(nodeName string, overlayName string) error {
	err := m.redirect(nodeName, overlayName)
	if err != nil {
		return err
	}

	m.damage(nodeName)
	return nil
}

// redirect puts an overlay on top of a node, moving the node's devices to it.
func (m *bug107Monitor) redirect(nodeName string, overlayName string) error {
	_, exists := m.nodes[nodeName]
	if !exists {
		return fmt.Errorf("Unknown snapshot node %q", nodeName)
	}

	overlay, exists := m.nodes[overlayName]
	if !exists {
		return fmt.Errorf("Unknown snapshot overlay %q", overlayName)
	}

	if overlay.backing != "" || slices.Contains(slices.Collect(maps.Values(m.devices)), overlayName) {
		return errors.New("The overlay is already in use")
	}

	// A commit keeps the top of its disk busy until it's dismissed, except once the guest left that top.
	job := m.jobs[nodeName]
	if job != nil && job.kind() == "commit" && (!job.merged || job.top != nodeName) {
		return fmt.Errorf("Node '%s' is busy: block device is in use by block job: commit", nodeName)
	}

	overlay.backing = nodeName
	if m.nodes[nodeName].inactive {
		m.inactivateNode(overlayName)
	}

	for device, node := range m.devices {
		if node == nodeName {
			m.devices[device] = overlayName
		}
	}

	return nil
}

// damage models the failed read-only reopen ending a snapshot, it leaves the node's persistent bitmaps read-only.
func (m *bug107Monitor) damage(nodeName string) {
	node := m.nodes[nodeName]
	for _, bitmap := range node.bitmaps {
		if bitmap.persistent {
			node.damaged = true
		}
	}
}

// normalize turns the bitmap flag a fixture set on a node into its dirty bitmap "b0".
func (m *bug107Monitor) normalize() {
	for _, node := range m.nodes {
		if node.bitmaps == nil {
			node.bitmaps = map[string]*bug107Bitmap{}
		}

		if node.written == nil {
			node.written = map[int]bool{}
		}

		if node.bitmap {
			node.bitmaps["b0"] = &bug107Bitmap{granularity: 65536, persistent: node.persistent, recording: true, blocks: map[int]bool{}}
			node.bitmap = false
		}
	}
}

// clone returns a copy of the nodes and devices to try a transaction on.
func (m *bug107Monitor) clone() *bug107Monitor {
	trial := &bug107Monitor{nodes: map[string]*bug107Node{}, devices: maps.Clone(m.devices), jobs: map[string]*bug107Job{}}
	for id, job := range m.jobs {
		copied := *job
		trial.jobs[id] = &copied
	}

	for name, node := range m.nodes {
		copied := *node
		copied.written = maps.Clone(node.written)
		copied.bitmaps = map[string]*bug107Bitmap{}
		for bitmapName, bitmap := range node.bitmaps {
			copiedBitmap := *bitmap
			copiedBitmap.blocks = maps.Clone(bitmap.blocks)
			copied.bitmaps[bitmapName] = &copiedBitmap
		}

		copied.storedBitmaps = map[string]*bug107Bitmap{}
		for bitmapName, bitmap := range node.storedBitmaps {
			copiedBitmap := *bitmap
			copiedBitmap.blocks = maps.Clone(bitmap.blocks)
			copied.storedBitmaps[bitmapName] = &copiedBitmap
		}

		trial.nodes[name] = &copied
	}

	return trial
}

// virtualSize returns the virtual size of a node's image.
func (n *bug107Node) virtualSize() int {
	if n.size == 0 {
		return 64 * 1024 * 1024
	}

	return n.size
}

// usableBitmap returns a dirty bitmap of a node that an action may read or change, as QEMU checks it.
func (m *bug107Monitor) usableBitmap(nodeName string, bitmapName string, write bool) (*bug107Bitmap, error) {
	node, exists := m.nodes[nodeName]
	if !exists {
		return nil, fmt.Errorf("Cannot find device='%s' nor node-name='%s'", nodeName, nodeName)
	}

	bitmap, exists := node.bitmaps[bitmapName]
	if !exists {
		return nil, fmt.Errorf("Dirty bitmap '%s' not found", bitmapName)
	}

	if bitmap.busy || bitmap.removed {
		return nil, fmt.Errorf("Bitmap '%s' is currently in use by another operation and cannot be used", bitmapName)
	}

	if bitmap.inconsistent {
		return nil, fmt.Errorf("Bitmap '%s' is inconsistent and cannot be used", bitmapName)
	}

	if write && bitmap.persistent && node.damaged {
		return nil, fmt.Errorf("Bitmap '%s' is readonly and cannot be modified", bitmapName)
	}

	return bitmap, nil
}

// bitmapAction applies one dirty bitmap action of a transaction or a command.
func (m *bug107Monitor) bitmapAction(action bug107Action) error {
	data := action.Data
	switch action.Type {
	case "block-dirty-bitmap-add":
		node, exists := m.nodes[data.Node]
		if !exists {
			return fmt.Errorf("Cannot find device='%s' nor node-name='%s'", data.Node, data.Node)
		}

		_, exists = node.bitmaps[data.Name]
		if exists {
			return fmt.Errorf("Bitmap already exists: %s", data.Name)
		}

		node.bitmaps[data.Name] = &bug107Bitmap{granularity: data.Granularity, persistent: data.Persistent, recording: !data.Disabled, blocks: map[int]bool{}}
	case "block-dirty-bitmap-merge":
		target, err := m.usableBitmap(data.Node, data.Target, true)
		if err != nil {
			return err
		}

		for _, source := range data.Bitmaps {
			bitmap, err := m.usableBitmap(source.Node, source.Name, false)
			if err != nil {
				return err
			}

			targetSize, sourceSize := m.nodes[data.Node].virtualSize(), m.nodes[source.Node].virtualSize()
			if targetSize != sourceSize {
				return fmt.Errorf("Bitmaps are of different sizes (destination size is %d, source size is %d) and can't be merged", targetSize, sourceSize)
			}

			maps.Copy(target.blocks, bitmap.blocks)
		}

	case "block-dirty-bitmap-remove":
		node, exists := m.nodes[data.Node]
		if !exists {
			return fmt.Errorf("Cannot find device='%s' nor node-name='%s'", data.Node, data.Node)
		}

		bitmap, exists := node.bitmaps[data.Name]
		if !exists {
			return fmt.Errorf("Dirty bitmap '%s' not found", data.Name)
		}

		if bitmap.busy || bitmap.removed {
			return fmt.Errorf("Bitmap '%s' is currently in use by another operation and cannot be used", data.Name)
		}

		bitmap.removed = true
	default:
		return fmt.Errorf("Unexpected transaction action %q", action.Type)
	}

	return nil
}

// apply runs the actions of a transaction, the snapshots' failing read-only reopens come last as in QEMU.
func (m *bug107Monitor) apply(actions []bug107Action) error {
	snapshotted := []string{}
	for _, action := range actions {
		switch action.Type {
		case "blockdev-backup":
			_, exists := m.jobs[action.Data.JobID]
			if exists {
				return fmt.Errorf("Job ID '%s' already in use", action.Data.JobID)
			}

			if m.jobs == nil {
				m.jobs = map[string]*bug107Job{}
			}

			// The job inserts its copy-before-write filter above the device and runs until cancelled.
			m.jobs[action.Data.JobID] = &bug107Job{top: action.Data.Target, base: action.Data.Device, status: "running", backup: true, filter: action.Data.FilterNodeName}
		case "blockdev-snapshot":
			err := m.redirect(action.Data.Node, action.Data.Overlay)
			if err != nil {
				return err
			}

			snapshotted = append(snapshotted, action.Data.Node)
		default:
			err := m.bitmapAction(action)
			if err != nil {
				return err
			}
		}
	}

	// Removed bitmaps free their names once the transaction completes.
	for _, node := range m.nodes {
		maps.DeleteFunc(node.bitmaps, func(_ string, bitmap *bug107Bitmap) bool { return bitmap.removed })
	}

	for _, nodeName := range snapshotted {
		m.damage(nodeName)
	}

	return nil
}

// commitWrites writes the blocks of the top into the base, whose enabled bitmaps record them.
func (m *bug107Monitor) commitWrites(top string, base string) {
	node := m.nodes[base]
	for block := range m.nodes[top].written {
		node.written[block] = true
		for _, bitmap := range node.bitmaps {
			if bitmap.recording && !bitmap.inconsistent {
				bitmap.blocks[block] = true
			}
		}
	}
}

// write records a guest write of a block through a device, on its current node and that node's enabled bitmaps.
func (m *bug107Monitor) write(device string, block int) {
	node := m.nodes[m.devices[device]]
	node.written[block] = true
	for _, bitmap := range node.bitmaps {
		if bitmap.recording && !bitmap.inconsistent {
			bitmap.blocks[block] = true
		}
	}
}

// inChain returns whether a node is part of the backing chain starting at top.
func (m *bug107Monitor) inChain(top string, name string) bool {
	for node := m.nodes[top]; node != nil; node = m.nodes[node.backing] {
		if node.name == name {
			return true
		}
	}

	return false
}

func (m *bug107Monitor) finish(job *bug107Job) {
	job.merged = true

	for device, node := range m.devices {
		if node == job.top {
			m.devices[device] = job.base
		}
	}

	for _, node := range m.nodes {
		if node.backing == job.top {
			node.backing = job.base
		}
	}
}

// streamBitmaps starts the dirty bitmap migration of the mapped nodes, every node without a mapping, and reports whether QEMU accepts it.
func (m *bug107Monitor) streamBitmaps() bool {
	selected := map[string][]string{}
	if m.bitmapMapping != nil {
		for _, entry := range *m.bitmapMapping {
			names := []string{}
			for _, bitmap := range entry.Bitmaps {
				names = append(names, bitmap.Name)
			}

			selected[entry.NodeName] = names
		}
	} else {
		for name, node := range m.nodes {
			selected[name] = slices.Collect(maps.Keys(node.bitmaps))
		}
	}

	// QEMU checks every bitmap of a selected node, listed or not.
	for nodeName := range selected {
		node, exists := m.nodes[nodeName]
		if !exists {
			continue
		}

		for _, bitmap := range node.bitmaps {
			if bitmap.busy || bitmap.inconsistent {
				return false
			}
		}
	}

	m.streamed = nil
	for nodeName, names := range selected {
		node, exists := m.nodes[nodeName]
		if !exists {
			continue
		}

		for _, name := range names {
			bitmap, exists := node.bitmaps[name]
			if exists && bitmap.persistent {
				m.streamed = append(m.streamed, bitmap)
			}
		}
	}

	return true
}

// storeAtQuit keeps the persistent bitmaps QEMU stores in their images when it quits, then drops the running ones.
func (m *bug107Monitor) storeAtQuit() {
	m.stored = map[string]map[string]bug107Bitmap{}
	for name, node := range m.nodes {
		for bitmapName, bitmap := range node.bitmaps {
			if !bitmap.persistent || bitmap.notStored || bitmap.inconsistent {
				continue
			}

			if m.stored[name] == nil {
				m.stored[name] = map[string]bug107Bitmap{}
			}

			stored := *bitmap
			stored.blocks = maps.Clone(bitmap.blocks)
			m.stored[name][bitmapName] = stored
		}

		clear(node.bitmaps)
	}
}

func (m *bug107Monitor) handle(command bug107Command) (any, error) {
	m.normalize()
	err := m.fail[command.Execute]
	if err != nil {
		return nil, err
	}

	args := command.Arguments
	switch command.Execute {
	case "qmp_capabilities", "query-version", "set-action", "object-add":
		return map[string]any{}, nil
	case "remove-fd":
		m.fdsets = slices.DeleteFunc(m.fdsets, func(set qmp.FdsetInfo) bool { return set.ID == args.FDSet })
		return map[string]any{}, nil
	case "migrate-set-capabilities":
		if m.capabilities == nil {
			m.capabilities = map[string]bool{}
		}

		for _, capability := range args.Capabilities {
			m.capabilities[capability.Capability] = capability.State
		}

		return map[string]any{}, nil
	case "quit":
		if m.storeOnQuit {
			m.storeAtQuit()
		}

		return map[string]any{}, nil
	case "system_powerdown", "stop", "getfd", "nbd-server-start", "migrate-incoming":
		return map[string]any{}, nil
	case "nbd-server-stop":
		if m.exports != nil {
			m.exports = []qmp.BlockExport{}
		}

		return map[string]any{}, nil
	case "block-export-add":
		if m.exports != nil {
			m.exports = append(m.exports, qmp.BlockExport{NodeName: args.NodeName, Type: "nbd"})
		}

		return map[string]any{}, nil
	case "cont":
		for name := range m.nodes {
			m.activateNode(name)
		}

		return map[string]any{}, nil
	case "blockdev-set-active":
		_, exists := m.nodes[args.NodeName]
		if !exists || !args.Active {
			return nil, errors.New("Expected activation of a named block node")
		}

		m.activateNode(args.NodeName)
		return map[string]any{}, nil
	case "query-block-exports":
		if m.exports != nil {
			return m.exports, nil
		}

		return []map[string]any{}, nil
	case "query-iothreads":
		return []map[string]any{}, nil
	case "query-block":
		result := []map[string]any{}
		for _, device := range slices.Sorted(maps.Keys(m.devices)) {
			node := m.devices[device]
			entry := map[string]any{"device": device}
			if node != "" {
				entry["inserted"] = map[string]string{"node-name": node}
			}

			status := m.ioStatus[device]
			if status != "" {
				entry["io-status"] = status
			}

			result = append(result, entry)
		}

		return result, nil
	case "change-backing-file":
		node := m.nodes[args.Image]
		if node != nil && node.inactive {
			m.aborted = true
			return nil, errors.New("Header write on an inactive node would abort QEMU")
		}

		if m.failBackingFile {
			return nil, errors.New("Injected backing file failure")
		}

		return map[string]any{}, nil
	case "add-fd":
		return map[string]int{"fdset-id": 99, "fd": 7}, nil
	case "device_add":
		if args.Drive != "" {
			if m.devices == nil {
				m.devices = map[string]string{}
			}

			m.devices[args.ID] = args.Drive
		}

		return map[string]any{}, nil
	case "blockdev-add":
		_, exists := m.nodes[args.NodeName]
		if exists {
			return nil, fmt.Errorf("Duplicate node name %q", args.NodeName)
		}

		if args.DataFile != nil {
			dataName, ok := args.DataFile["node-name"].(string)
			if !ok {
				for number := 1; ; number++ {
					dataName = fmt.Sprintf("#issue64-data-%d", number)
					_, exists = m.nodes[dataName]
					if !exists && dataName != args.NodeName {
						break
					}
				}
			}

			_, exists = m.nodes[dataName]
			if exists || dataName == args.NodeName {
				return nil, fmt.Errorf("Duplicate node name %q", dataName)
			}

			node := m.addDisk(args.NodeName, "file")
			m.nodes[dataName] = &bug107Node{
				name:   dataName,
				driver: fmt.Sprint(args.DataFile["driver"]),
				file:   fmt.Sprintf("rbd:%s/%s", args.DataFile["pool"], args.DataFile["image"]),
			}

			node.dataFile = dataName
			return map[string]any{}, nil
		}

		// A snapshot-access node reads through a running backup job's copy-before-write filter.
		if args.Driver == "snapshot-access" {
			filter, ok := args.File.(string)
			if !ok || !slices.ContainsFunc(slices.Collect(maps.Values(m.jobs)), func(job *bug107Job) bool { return job.filter != "" && job.filter == filter }) {
				return nil, fmt.Errorf("Cannot find device='' nor node-name='%v'", args.File)
			}

			m.nodes[args.NodeName] = &bug107Node{name: args.NodeName, driver: "snapshot-access", file: filter}
			return map[string]any{}, nil
		}

		file, ok := args.File.(map[string]any)
		if ok {
			fileName, ok := file["node-name"].(string)
			if ok {
				_, exists = m.nodes[fileName]
				_, existsFile := m.fileNodes[fileName]
				if exists || existsFile || fileName == args.NodeName {
					return nil, fmt.Errorf("Duplicate node name %q", fileName)
				}

				if m.fileNodes == nil {
					m.fileNodes = map[string]string{}
				}

				m.fileNodes[fileName] = args.NodeName
			}
		}

		m.addDisk(args.NodeName, "file")
		return map[string]any{}, nil
	case "ringbuf-read":
		if args.Device != "console" {
			return "", nil
		}

		text := m.console
		m.console = ""
		return text, nil
	case "query-chardev":
		return []map[string]any{{"label": "console", "filename": "ringbuf"}}, nil
	case "query-status":
		if m.status != "" {
			return map[string]string{"status": m.status}, nil
		}

		return map[string]string{"status": "shutdown"}, nil
	case "migrate":
		m.migrations = append(m.migrations, issue159Migration{capabilities: maps.Clone(m.capabilities), mapping: m.bitmapMapping})
		if m.capabilities["dirty-bitmaps"] && !m.streamBitmaps() {
			// QEMU fails the migration right away and the guest keeps running.
			m.migration = "failed"
			return map[string]any{}, nil
		}

		m.migration = "pre-switchover"
		m.status = "finish-migrate"
		return map[string]any{}, nil
	case "migrate-continue":
		m.migration = cmp.Or(m.migrationContinue, "completed")
		if m.migration == "completed" {
			m.status = "postmigrate"
			m.streamed = nil
		}

		return map[string]any{}, nil
	case "migrate_cancel":
		if m.migration != "completed" {
			m.migration = cmp.Or(m.migrationCancel, "cancelled")
			m.status = cmp.Or(m.statusCancel, "running")
		}

		// A cancelled bitmap migration leaves the streamed bitmaps out of their images.
		if m.migration == "cancelled" || m.migration == "failed" {
			for _, bitmap := range m.streamed {
				bitmap.notStored = true
			}
		}

		m.streamed = nil
		return map[string]any{}, nil
	case "query-migrate":
		return map[string]string{"status": cmp.Or(m.migration, "none")}, nil
	case "migrate-set-parameters":
		if m.readOnlyOnParameters != "" {
			m.nodes[m.readOnlyOnParameters].readOnly = true
		}

		if args.BitmapMapping != nil {
			mapping := slices.Clone(*args.BitmapMapping)
			m.bitmapMapping = &mapping
		}

		return map[string]any{}, nil
	case "query-fdsets":
		return m.fdsets, nil
	case "query-named-block-nodes":
		// List the nodes in a fixed order, so tests can check both orders.
		names := slices.Sorted(maps.Keys(m.nodes))
		if m.reverseNodeOrder {
			slices.Reverse(names)
		}

		result := []map[string]any{}
		for _, name := range names {
			node := m.nodes[name]
			data := map[string]any{"extended-l2": false}
			if node.dataFile != "" {
				data["data-file"] = "header-name-is-not-the-runtime-child"
			}

			bitmaps := []qmp.BlockDirtyInfo{}
			for _, bitmapName := range slices.Sorted(maps.Keys(node.bitmaps)) {
				bitmap := node.bitmaps[bitmapName]
				bitmaps = append(bitmaps, qmp.BlockDirtyInfo{
					Name:         bitmapName,
					Count:        len(bitmap.blocks),
					Granularity:  bitmap.granularity,
					Recording:    bitmap.recording && !bitmap.inconsistent,
					Busy:         bitmap.busy,
					Persistent:   bitmap.persistent,
					Inconsistent: bitmap.inconsistent,
				})
			}

			file := node.file
			if node.driver == "qcow2" {
				file = fmt.Sprintf("json:{\"file\":{\"filename\":%q}}", file)
			}

			entry := map[string]any{
				"node-name":     node.name,
				"active":        !node.inactive,
				"drv":           node.driver,
				"ro":            node.readOnly,
				"file":          file,
				"dirty-bitmaps": bitmaps,
				"image": map[string]any{
					"virtual-size":    node.virtualSize(),
					"cluster-size":    65536,
					"format-specific": map[string]any{"data": data},
				},
			}

			if node.backing != "" && !m.noChildren {
				entry["children"] = []map[string]string{{"child": "backing", "node-name": node.backing}, {"child": "file", "node-name": node.protocol}}
			}

			result = append(result, entry)
		}

		return result, nil
	case "transaction":
		// QEMU 10.0 refuses the backup jobs' on-cbw-error before applying anything.
		for i, action := range args.Actions {
			if m.cbwErrorRefused != "" && action.Type == "blockdev-backup" && action.Data.Device == m.cbwErrorRefused && action.Data.OnCbwError != "" {
				return nil, fmt.Errorf("Parameter 'actions[%d].data.on-cbw-error' is unexpected", i)
			}
		}

		// QEMU applies all actions or none, so try them on a copy first.
		err := m.clone().apply(args.Actions)
		if err != nil {
			return nil, err
		}

		return map[string]any{}, m.apply(args.Actions)
	case "block-dirty-bitmap-remove":
		action := bug107Action{Type: command.Execute}
		action.Data.Node = args.Node
		action.Data.Name = args.Name
		err := m.clone().apply([]bug107Action{action})
		if err != nil {
			return nil, err
		}

		return map[string]any{}, m.apply([]bug107Action{action})
	case "blockdev-snapshot":
		err := m.snapshot(args.Node, args.Overlay)
		return map[string]any{}, err
	case "blockdev-reopen":
		if m.failReopen {
			return nil, errors.New("Injected reopen failure")
		}

		for _, options := range args.Options {
			name := fmt.Sprint(options["node-name"])
			node, exists := m.nodes[name]
			if !exists {
				return nil, fmt.Errorf("Unknown reopen node %q", name)
			}

			readOnly, ok := options["read-only"].(bool)
			if !ok || readOnly {
				return nil, errors.New("Expected a read-write reopen")
			}

			if node.dataFile != "" && options["data-file"] != node.dataFile {
				return nil, errors.New("Missing runtime data-file child")
			}
		}

		for _, options := range args.Options {
			name := fmt.Sprint(options["node-name"])
			m.nodes[name].readOnly = false
			m.nodes[name].damaged = false
		}

		return map[string]any{}, nil
	case "blockdev-mirror":
		m.jobs[args.JobID] = &bug107Job{status: "ready", ready: true}
		return map[string]any{}, nil
	case "block-job-cancel":
		job := m.jobs[args.Device]
		if job == nil {
			return nil, &bug107QMPError{class: "DeviceNotActive", desc: fmt.Sprintf("Block job '%s' not found", args.Device)}
		}

		if job.kind() != "commit" {
			// A backup job's copy-before-write filter goes with it.
			if job.filter != "" {
				delete(m.nodes, job.filter)
			}

			delete(m.jobs, args.Device)
			return map[string]any{}, nil
		}

		if job.status == "concluded" {
			return nil, fmt.Errorf("Job '%s' in state 'concluded' cannot accept command verb 'cancel'", args.Device)
		}

		// A commit told to complete before still does that, and only one that isn't ready yet ends with an error.
		if job.completing {
			m.finish(job)
		} else if !job.ready {
			job.err = "Operation canceled"
		}

		job.status = "concluded"
		job.ready = false
		return map[string]any{}, nil
	case "block-commit":
		top := args.Top
		if top == "" {
			top = args.Device
		}

		job := m.jobs[args.JobID]
		if job != nil && job.status == "concluded" {
			return nil, fmt.Errorf("Job ID '%s' already in use", args.JobID)
		} else if job != nil {
			return nil, errors.New("Need a root block node")
		}

		// A merged layer is kept by name, but has left the chain of the disk.
		if !m.inChain(args.Device, top) {
			return nil, fmt.Errorf("'%s' is not in this backing file chain", top)
		}

		base := args.Base
		if base == "" {
			base = args.Device
			for m.nodes[base].backing != "" {
				base = m.nodes[base].backing
			}
		}

		if !m.inChain(top, base) {
			return nil, fmt.Errorf("'%s' is not in this backing file chain", base)
		}

		if args.BackingFile != nil && top == args.Device {
			return nil, errors.New("'backing-file' specified, but 'top' is the active layer")
		}

		node := m.nodes[base]
		if node.inactive || m.nodes[top].inactive {
			return nil, errors.New("Cannot commit inactive block nodes")
		}

		if node.readOnly {
			node.readOnly = false
			node.damaged = false
		}

		job = &bug107Job{top: top, base: base, status: "concluded"}
		if node.damaged {
			job.err = "Operation not permitted"
		} else if top == args.Device {
			m.commitWrites(top, base)
			job.status = "ready"
			job.ready = true
		} else {
			m.commitWrites(top, base)
			if args.AutoFinalize != nil && !*args.AutoFinalize {
				job.status = "pending"
			} else {
				m.finish(job)
			}
		}

		m.jobs[args.JobID] = job
		return map[string]any{}, nil
	case "query-block-jobs":
		result := []map[string]any{}
		for id, job := range m.jobs {
			result = append(result, map[string]any{
				"device": id,
				"type":   job.kind(),
				"status": job.status,
				"ready":  job.ready,
				"error":  job.err,
			})
		}

		return result, nil
	case "job-complete":
		job := m.jobs[args.ID]
		if m.busyGuest {
			job.completing = true
			return map[string]any{}, nil
		}

		job.status = "concluded"
		job.ready = false
		m.finish(job)
		return map[string]any{}, nil
	case "job-finalize":
		job := m.jobs[args.ID]
		if job == nil || job.status != "pending" {
			return nil, fmt.Errorf("Job '%s' isn't pending", args.ID)
		}

		job.status = "concluded"
		m.finish(job)
		return map[string]any{}, nil
	case "job-dismiss":
		delete(m.jobs, args.ID)
		return map[string]any{}, nil
	case "blockdev-del":
		for _, node := range m.devices {
			if node == args.NodeName {
				return nil, fmt.Errorf("Node %s is in use", node)
			}
		}

		// A running backup job keeps its target in use.
		for _, job := range m.jobs {
			if job.backup && job.top == args.NodeName {
				return nil, fmt.Errorf("Node %s is in use", args.NodeName)
			}

			// So does a commit that nobody dismissed with the layer it merged.
			if job.kind() == "commit" && job.top == args.NodeName {
				return nil, fmt.Errorf("Node %s is in use", args.NodeName)
			}
		}

		delete(m.nodes, args.NodeName)

		// A file child opened with its node goes away with it.
		for fileName, owner := range m.fileNodes {
			if owner == args.NodeName {
				delete(m.fileNodes, fileName)
				delete(m.nodes, fileName)
			}
		}

		return map[string]any{}, nil
	case "block-set-write-threshold":
		_, exists := m.nodes[args.NodeName]
		_, existsFile := m.fileNodes[args.NodeName]
		if !exists && !existsFile {
			return nil, fmt.Errorf("Cannot find device='' nor node-name='%s'", args.NodeName)
		}

		if m.writeThresholds == nil {
			m.writeThresholds = map[string]uint64{}
		}

		m.writeThresholds[args.NodeName] = args.WriteThreshold
		return map[string]any{}, nil
	case "query-blockstats":
		result := []map[string]any{}
		for _, name := range slices.Sorted(maps.Keys(m.nodes)) {
			result = append(result, map[string]any{"node-name": name, "stats": map[string]any{"wr_highest_offset": m.writeOffsets[name]}})
		}

		for _, name := range slices.Sorted(maps.Keys(m.fileNodes)) {
			result = append(result, map[string]any{"node-name": name, "stats": map[string]any{"wr_highest_offset": m.writeOffsets[name]}})
		}

		return result, nil
	default:
		return nil, fmt.Errorf("Unexpected QMP command %q", command.Execute)
	}
}

func bug107Commands(commands []bug107Command, name string) []bug107Command {
	result := []bug107Command{}
	for _, command := range commands {
		if command.Execute == name {
			result = append(result, command)
		}
	}

	return result
}

func bug107Options(nodeName string, protocol string, dataFile string) map[string]any {
	options := map[string]any{
		"driver":        "qcow2",
		"node-name":     nodeName,
		"read-only":     false,
		"discard":       "unmap",
		"file":          protocol,
		"backing":       nil,
		"l2-cache-size": float64(65536),
	}

	if dataFile == "" {
		options["discard-no-unref"] = true
	} else {
		options["data-file"] = dataFile
	}

	return options
}

func TestBug107DeleteSnapshotReopensPersistentBitmaps(t *testing.T) {
	cases := []struct {
		name         string
		bitmap       bool
		persistent   bool
		readOnly     bool
		intermediate bool
	}{
		{name: "persistent-active", bitmap: true, persistent: true},
		{name: "persistent-intermediate", bitmap: true, persistent: true, intermediate: true},
		{name: "none"},
		{name: "transient", bitmap: true},
		{name: "read-only", bitmap: true, persistent: true, readOnly: true},
		{name: "unconditional-post-commit", intermediate: true},
	}

	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			d, model := newBug107Fixture(t)
			root := d.blockNodeName("root")
			first := qcow2OverlayName(root, 1)
			second := qcow2OverlayName(root, 2)

			model.mu.Lock()
			base := model.addDisk(root, "host_device")
			base.bitmap = test.bitmap
			base.persistent = test.persistent
			base.readOnly = test.readOnly
			model.addDisk(first, "host_device")
			if test.intermediate {
				model.addDisk(second, "host_device")
			}

			model.mu.Unlock()

			// Snapshot as before bitmaps moved with the top, leaving them on the layers below.
			monitor, err := d.qmpConnect()
			if err != nil {
				t.Fatal(err)
			}

			err = monitor.BlockDevSnapshot(root, first)
			if err != nil {
				t.Fatal(err)
			}

			if test.intermediate {
				err = monitor.BlockDevSnapshot(first, second)
				if err != nil {
					t.Fatal(err)
				}
			}

			backingFilename := ""
			if test.intermediate {
				backingFilename = "backing.qcow2"
			}

			err = d.DeleteQcow2Snapshot("root", 0, backingFilename, nil)
			if err != nil {
				t.Fatal(err)
			}

			model.mu.Lock()
			defer model.mu.Unlock()
			repaired := test.bitmap && test.persistent && !test.readOnly
			wantReopens := 0
			if repaired {
				wantReopens++
			}

			if test.intermediate {
				wantReopens++
			}

			reopens := bug107Commands(model.commands, "blockdev-reopen")
			if len(reopens) != wantReopens {
				t.Fatalf("Reopens = %d, want %d", len(reopens), wantReopens)
			}

			for _, command := range reopens {
				want := []map[string]any{bug107Options(root, base.protocol, "")}
				if !reflect.DeepEqual(command.Arguments.Options, want) {
					t.Errorf("Reopen options = %#v, want %#v", command.Arguments.Options, want)
				}
			}

			seenCommit := false
			beforeCommit := 0
			for _, command := range model.commands {
				if command.Execute == "block-commit" {
					seenCommit = true
				}

				if command.Execute == "blockdev-reopen" && !seenCommit {
					beforeCommit++
				}
			}

			if repaired && beforeCommit != 1 {
				t.Error("Persistent bitmap repair did not precede the commit")
			}

			if !repaired && beforeCommit != 0 {
				t.Error("Unexpected pre-commit reopen")
			}

			if base.damaged {
				t.Error("Commit left the base bitmap damaged")
			}

			_, exists := model.nodes[first]
			if exists {
				t.Error("Committed snapshot child was not removed")
			}
		})
	}
}

func TestBug107MergeEphemeralSnapshotReopensPersistentBitmaps(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy-%t", legacy), func(t *testing.T) {
			d, model := newBug107Fixture(t)
			root := d.blockNodeName("root")
			overlay := ephemeralSnapshotName(root)
			opaque := "rdwr:" + derivedBlockNodeName(root, "raw")
			if legacy {
				overlay = root + "_snap"
				opaque = root + "_raw"
			}

			model.mu.Lock()
			base := model.addDisk(root, "file")
			base.bitmap = true
			base.persistent = true
			base.dataFile = "#block-data"
			model.nodes[base.dataFile] = &bug107Node{name: base.dataFile, driver: "host_device", file: "/dev/fdset/42"}
			model.fdsets = []qmp.FdsetInfo{{ID: 42, FDs: []qmp.FdsetFdInfo{{FD: 7, Opaque: opaque}}}}
			model.addDisk(overlay, "file")
			model.mu.Unlock()

			monitor, err := d.qmpConnect()
			if err != nil {
				t.Fatal(err)
			}

			err = monitor.BlockDevSnapshot(root, overlay)
			if err != nil {
				t.Fatal(err)
			}

			err = d.mergeEphemeralSnapshot(monitor, root, overlay, root)
			if err != nil {
				t.Fatal(err)
			}

			model.mu.Lock()
			defer model.mu.Unlock()
			reopens := bug107Commands(model.commands, "blockdev-reopen")
			want := []map[string]any{bug107Options(root, base.protocol, base.dataFile)}
			if len(reopens) != 1 || !reflect.DeepEqual(reopens[0].Arguments.Options, want) {
				t.Fatalf("Reopens = %#v, want one reopen with %#v", reopens, want)
			}

			commits := bug107Commands(model.commands, "block-commit")
			if len(commits) != 1 || commits[0].Arguments.Base != root || commits[0].Arguments.Top != "" {
				t.Fatalf("Expected an active commit into %q: %#v", root, commits)
			}

			if base.damaged {
				t.Error("Persistent bitmap was not repaired")
			}

			_, exists := model.nodes[overlay]
			if exists {
				t.Error("Successfully merged overlay was retained")
			}
		})
	}
}

type bug107Driver struct {
	storageDrivers.Driver
}

// Info reports shared storage for the migration fixture.
func (bug107Driver) Info() storageDrivers.Info {
	return storageDrivers.Info{Remote: true}
}

type bug107Pool struct {
	storagePools.Pool
	check func() error
}

// Driver returns the shared-storage driver used by the fixture.
func (*bug107Pool) Driver() storageDrivers.Driver {
	return bug107Driver{}
}

// MigrateInstance checks repair ordering and stops the migration.
func (p *bug107Pool) MigrateInstance(_ instance.Instance, _ io.ReadWriteCloser, _ *localMigration.VolumeSourceArgs, _ *operations.Operation) error {
	return p.check()
}

func TestBug107MigrationRepairsBitmapsBeforeTransfer(t *testing.T) {
	tx, cleanup := db.NewTestClusterTx(t)
	t.Cleanup(cleanup)
	config, err := clusterConfig.Load(context.Background(), tx)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name       string
		retained   bool
		legacy     bool
		bitmap     bool
		persistent bool
		readOnly   bool
		becomesRO  bool
	}{
		{name: "backing", bitmap: true, persistent: true},
		{name: "retained", retained: true, bitmap: true, persistent: true},
		{name: "retained-legacy", retained: true, legacy: true, bitmap: true, persistent: true},
		{name: "none"},
		{name: "transient", bitmap: true},
		{name: "read-only", bitmap: true, persistent: true, readOnly: true},
		{name: "becomes-read-only", bitmap: true, persistent: true, becomesRO: true},
	}

	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			d, model := newBug107Fixture(t)
			d.state.GlobalConfig = config
			d.expandedDevices["other"] = deviceConfig.Device{"type": "disk", "path": "/other", "pool": "test"}
			root := d.blockNodeName("root")
			other := d.blockNodeName("other")

			model.mu.Lock()
			base := model.addDisk(root, "host_device")
			base.bitmap = test.bitmap
			base.persistent = test.persistent
			base.readOnly = test.readOnly
			base.damaged = test.bitmap && test.persistent
			overlay := qcow2OverlayName(root, 1)
			if test.retained {
				overlay = ephemeralSnapshotName(root)
				if test.legacy {
					overlay = root + "_snap"
				}
			}

			model.addDisk(overlay, "host_device").backing = root
			otherNode := model.addDisk(other, "host_device")
			otherNode.bitmap = true
			otherNode.persistent = true
			if test.becomesRO {
				model.readOnlyOnParameters = root
			}

			model.mu.Unlock()

			reached := errors.New("Storage transfer reached")
			called := false
			needsRepair := test.bitmap && test.persistent && !test.readOnly && !test.becomesRO
			pool := &bug107Pool{check: func() error {
				called = true
				model.mu.Lock()
				defer model.mu.Unlock()
				if needsRepair && base.damaged {
					return errors.New("Storage transfer preceded bitmap repair")
				}

				reopens := bug107Commands(model.commands, "blockdev-reopen")
				want := 0
				if needsRepair {
					want = 1
				}

				if len(reopens) != want {
					return fmt.Errorf("Reopens = %d, want %d", len(reopens), want)
				}

				if needsRepair {
					options := []map[string]any{bug107Options(root, base.protocol, "")}
					if !reflect.DeepEqual(reopens[0].Arguments.Options, options) {
						return fmt.Errorf("Unexpected migration reopen options: %#v", reopens[0].Arguments.Options)
					}
				}

				return reached
			}}
			committed := false
			err := d.migrateSendLive(context.Background(), pool, "source", "", 0, nil, nil, nil, []io.ReadWriteCloser{nil}, &localMigration.VolumeSourceArgs{}, true, &committed)
			if !errors.Is(err, reached) {
				t.Fatalf("Migration returned %v, want the storage-transfer sentinel", err)
			}

			if !called {
				t.Error("Storage transfer was not reached")
			}
		})
	}
}

// bug107FakeQemuImg puts a qemu-img on PATH that creates empty images and describes them as 64 MiB qcow2 images.
func bug107FakeQemuImg(t *testing.T) {
	t.Helper()

	dir := t.TempDir()
	script := "#!/bin/sh\n" +
		"if [ -n \"$INCUS_TEST_QEMU_IMG_LOG\" ]; then\n" +
		"  printf '%s\\000' \"$@\" >> \"$INCUS_TEST_QEMU_IMG_LOG\"\n" +
		"  trap 'printf \"exit=%s\\000\" \"$?\" >> \"$INCUS_TEST_QEMU_IMG_LOG\"' 0\n" +
		"fi\n" +
		"if [ \"$1\" = \"rebase\" ] && [ -n \"$INCUS_TEST_QEMU_IMG_FAIL_REBASE\" ]; then\n" +
		"  for target do :; done\n" +
		"  if [ \"$target\" = \"$INCUS_TEST_QEMU_IMG_FAIL_REBASE\" ]; then echo 'Injected rebase failure' >&2; exit 1; fi\n" +
		"fi\n" +
		"if [ \"$1\" = \"create\" ]; then touch \"$4\"; exit 0; fi\n" +
		"echo '{\"virtual-size\": 67108864, \"cluster-size\": 65536, \"format\": \"qcow2\", \"format-specific\": {\"type\": \"qcow2\", \"data\": {\"extended-l2\": false}}}'\n"

	err := os.WriteFile(filepath.Join(dir, "qemu-img"), []byte(script), 0o755)
	if err != nil {
		t.Fatal(err)
	}

	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
}

// issue64AttachRBDDataFile attaches the root disk as a metadata image with an RBD data file through the real attach hook.
func issue64AttachRBDDataFile(t *testing.T, d *qemu, model *bug107Monitor) {
	t.Helper()

	dir := t.TempDir()
	err := os.WriteFile(filepath.Join(dir, "ceph"), []byte("#!/bin/sh\nprintf '%s\\n' none\n"), 0o755)
	if err != nil {
		t.Fatal(err)
	}

	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))

	metadataPath := filepath.Join(dir, "root.qcow2")
	err = os.WriteFile(metadataPath, nil, 0o600)
	if err != nil {
		t.Fatal(err)
	}

	hook, err := d.addDriveConfig(nil, nil, deviceConfig.MountEntryItem{
		DevName:      "root",
		DevPath:      metadataPath,
		DataFilePath: serverDevice.DiskGetRBDFormat("ceph", "admin", "pool", "virtual-machine_v"),
		Qcow2:        true,
		TargetPath:   "/",
	})
	if err != nil {
		t.Fatal(err)
	}

	monitor, err := d.qmpConnect()
	if err != nil {
		t.Fatal(err)
	}

	err = hook(monitor)
	if err != nil {
		t.Fatal(err)
	}

	model.mu.Lock()
	defer model.mu.Unlock()
	root := d.blockNodeName("root")
	dataName := derivedBlockNodeName(root, "raw")
	for _, command := range model.commands {
		if command.Execute != "blockdev-add" || command.Arguments.NodeName != root {
			continue
		}

		dataFile := command.Arguments.DataFile
		if dataFile == nil || dataFile["driver"] != "rbd" || dataFile["node-name"] != dataName {
			t.Errorf("Root data file = %#v, want driver rbd and node name %q", dataFile, dataName)
		}

		return
	}

	t.Error("Root blockdev-add was not recorded")
}

// TestIssue64RBDDataChildRepair repairs the persistent dirty bitmaps of a metadata image whose data file is an RBD image.
func TestIssue64RBDDataChildRepair(t *testing.T) {
	bug107FakeQemuImg(t)

	ctx := context.Background()
	tx, cleanup := db.NewTestClusterTx(t)
	t.Cleanup(cleanup)
	globalConfig, err := clusterConfig.Load(ctx, tx)
	if err != nil {
		t.Fatal(err)
	}

	for _, operation := range []string{"storage-move", "merge"} {
		t.Run(operation, func(t *testing.T) {
			d, model := newBug107Fixture(t)
			d.state.GlobalConfig = globalConfig
			root := d.blockNodeName("root")
			overlay := ephemeralSnapshotName(root)

			err := os.MkdirAll(d.Path(), 0o700)
			if err != nil {
				t.Fatal(err)
			}

			issue64AttachRBDDataFile(t, d, model)

			model.mu.Lock()
			rootNode := model.nodes[root]
			rootNode.bitmap = true
			rootNode.persistent = true
			model.mu.Unlock()

			switch operation {
			case "storage-move":
				reached := errors.New("Storage transfer reached")
				pool := &bug107Pool{check: func() error {
					model.mu.Lock()
					defer model.mu.Unlock()

					_, exists := model.nodes[overlay]
					if !exists {
						return errors.New("No temporary snapshot before the storage transfer")
					}

					if rootNode.damaged {
						return errors.New("Storage transfer preceded the bitmap repair")
					}

					reopens := bug107Commands(model.commands, "blockdev-reopen")
					want := []map[string]any{bug107Options(root, rootNode.protocol, derivedBlockNodeName(root, "raw"))}
					if len(reopens) != 1 || !reflect.DeepEqual(reopens[0].Arguments.Options, want) {
						return fmt.Errorf("Reopens = %#v, want one reopen with %#v", reopens, want)
					}

					snapshots := bug107Commands(model.commands, "blockdev-snapshot")
					if len(snapshots) != 1 || snapshots[0].Arguments.Node != root || snapshots[0].Arguments.Overlay != overlay {
						return fmt.Errorf("Expected one snapshot of %q into %q: %#v", root, overlay, snapshots)
					}

					snapshotIndex := slices.IndexFunc(model.commands, func(command bug107Command) bool {
						return command.Execute == "blockdev-snapshot"
					})
					reopenIndex := slices.IndexFunc(model.commands, func(command bug107Command) bool {
						return command.Execute == "blockdev-reopen"
					})
					if snapshotIndex >= reopenIndex {
						return errors.New("Bitmap repair did not follow the temporary snapshot")
					}

					commits := bug107Commands(model.commands, "block-commit")
					if len(commits) != 0 {
						return fmt.Errorf("Commit preceded the storage transfer: %#v", commits)
					}

					return reached
				}}

				committed := false
				err = d.migrateSendLive(ctx, pool, "source", "other", 0, nil, nil, nil, []io.ReadWriteCloser{nil}, &localMigration.VolumeSourceArgs{}, true, &committed)
				if !errors.Is(err, reached) {
					t.Fatalf("Migration returned %v, want the storage-transfer sentinel", err)
				}

			case "merge":
				model.mu.Lock()
				model.addDisk(overlay, "file")
				model.mu.Unlock()

				monitor, err := d.qmpConnect()
				if err != nil {
					t.Fatal(err)
				}

				err = monitor.BlockDevSnapshot(root, overlay)
				if err != nil {
					t.Fatal(err)
				}

				model.mu.Lock()
				damaged := rootNode.damaged
				model.mu.Unlock()
				if !damaged {
					t.Fatal("Snapshot did not damage the persistent bitmap")
				}

				err = d.mergeEphemeralSnapshot(monitor, root, overlay, root)
				if err != nil {
					t.Fatal(err)
				}

				model.mu.Lock()
				defer model.mu.Unlock()
				reopens := bug107Commands(model.commands, "blockdev-reopen")
				want := []map[string]any{bug107Options(root, rootNode.protocol, derivedBlockNodeName(root, "raw"))}
				if len(reopens) != 1 || !reflect.DeepEqual(reopens[0].Arguments.Options, want) {
					t.Fatalf("Reopens = %#v, want one reopen with %#v", reopens, want)
				}

				commits := bug107Commands(model.commands, "block-commit")
				if len(commits) != 1 || commits[0].Arguments.Base != root || commits[0].Arguments.Top != "" {
					t.Fatalf("Expected an active commit into %q: %#v", root, commits)
				}

				reopenIndex := slices.IndexFunc(model.commands, func(command bug107Command) bool {
					return command.Execute == "blockdev-reopen"
				})
				commitIndex := slices.IndexFunc(model.commands, func(command bug107Command) bool {
					return command.Execute == "block-commit"
				})
				if reopenIndex >= commitIndex {
					t.Error("Reopen did not precede commit")
				}

				if rootNode.damaged {
					t.Error("Persistent bitmap was not repaired")
				}

				_, exists := model.nodes[overlay]
				if exists {
					t.Error("Successfully merged overlay was retained")
				}
			}
		})
	}
}

// TestBug107StorageMoveRepairsBitmapsBeforeTransfer checks bitmap repairs before a live storage move transfers data.
func TestBug107StorageMoveRepairsBitmapsBeforeTransfer(t *testing.T) {
	bug107FakeQemuImg(t)

	tx, cleanup := db.NewTestClusterTx(t)
	t.Cleanup(cleanup)
	globalConfig, err := clusterConfig.Load(context.Background(), tx)
	if err != nil {
		t.Fatal(err)
	}

	for _, layers := range []int{1, 2} {
		t.Run(fmt.Sprintf("layers-%d", layers), func(t *testing.T) {
			d, model := newBug107Fixture(t)
			d.state.GlobalConfig = globalConfig
			root := d.blockNodeName("root")
			snapshot := ephemeralSnapshotName(root)

			err := os.MkdirAll(d.Path(), 0o700)
			if err != nil {
				t.Fatal(err)
			}

			// The disk, or a disk with a qcow2 snapshot layer below its top, each layer holding a persistent bitmap.
			model.mu.Lock()
			chain := []*bug107Node{model.addDisk(root, "host_device")}
			if layers == 2 {
				chain[0].damaged = true
				top := model.addDisk(qcow2OverlayName(root, 1), "host_device")
				top.backing = root
				chain = append(chain, top)
			}

			for _, node := range chain {
				node.bitmap = true
				node.persistent = true
			}

			model.mu.Unlock()

			reached := errors.New("Storage transfer reached")
			pool := &bug107Pool{check: func() error {
				model.mu.Lock()
				defer model.mu.Unlock()

				_, exists := model.nodes[snapshot]
				if !exists {
					return errors.New("No temporary snapshot before the storage transfer")
				}

				want := []map[string]any{}
				for i, node := range chain {
					if node.damaged {
						return fmt.Errorf("Storage transfer preceded the repair of %q", node.name)
					}

					options := bug107Options(node.name, node.protocol, "")
					if i > 0 {
						options["backing"] = chain[i-1].name
					}

					want = append(want, options)
				}

				// All the layers get repaired in a single reopen.
				reopens := bug107Commands(model.commands, "blockdev-reopen")
				if len(reopens) != 1 || !reflect.DeepEqual(reopens[0].Arguments.Options, want) {
					return fmt.Errorf("Reopens = %#v, want one reopen with %#v", reopens, want)
				}

				return reached
			}}

			committed := false
			err = d.migrateSendLive(context.Background(), pool, "source", "other", 0, nil, nil, nil, []io.ReadWriteCloser{nil}, &localMigration.VolumeSourceArgs{}, true, &committed)
			if !errors.Is(err, reached) {
				t.Fatalf("Migration returned %v, want the storage-transfer sentinel", err)
			}
		})
	}
}

// TestBug107DataFileDiscovery checks that a repair names the data file of a metadata image, and no other disk's file.
func TestBug107DataFileDiscovery(t *testing.T) {
	cases := []struct {
		name          string
		fdsets        func(root string) []qmp.FdsetInfo
		duplicateNode bool
		repaired      bool
	}{
		{name: "current-name-beside-colliding-disk", repaired: true, fdsets: func(root string) []qmp.FdsetInfo {
			// The image of a disk named "root_raw" is sent under the older data file name of "root".
			return []qmp.FdsetInfo{
				{ID: 43, FDs: []qmp.FdsetFdInfo{{FD: 8, Opaque: "rdwr:" + root + "_raw"}}},
				{ID: 42, FDs: []qmp.FdsetFdInfo{{FD: 7, Opaque: "rdwr:" + derivedBlockNodeName(root, "raw")}}},
			}
		}},
		{name: "stale-current-name", repaired: true, fdsets: func(root string) []qmp.FdsetInfo {
			return []qmp.FdsetInfo{
				{ID: 44, FDs: []qmp.FdsetFdInfo{{FD: 9, Opaque: "rdwr:" + derivedBlockNodeName(root, "raw")}}},
				{ID: 42, FDs: []qmp.FdsetFdInfo{{FD: 7, Opaque: "rdwr:" + derivedBlockNodeName(root, "raw")}}},
			}
		}},
		{name: "older-name", repaired: true, fdsets: func(root string) []qmp.FdsetInfo {
			return []qmp.FdsetInfo{{ID: 42, FDs: []qmp.FdsetFdInfo{{FD: 7, Opaque: root + "_raw"}}}}
		}},
		{name: "ambiguous-older-name", fdsets: func(root string) []qmp.FdsetInfo {
			return []qmp.FdsetInfo{
				{ID: 43, FDs: []qmp.FdsetFdInfo{{FD: 8, Opaque: "rdwr:" + root + "_raw"}}},
				{ID: 42, FDs: []qmp.FdsetFdInfo{{FD: 7, Opaque: root + "_raw"}}},
			}
		}},
		{name: "ambiguous-node", duplicateNode: true, fdsets: func(root string) []qmp.FdsetInfo {
			return []qmp.FdsetInfo{{ID: 42, FDs: []qmp.FdsetFdInfo{{FD: 7, Opaque: "rdwr:" + derivedBlockNodeName(root, "raw")}}}}
		}},
	}

	for _, test := range cases {
		for _, reverse := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s-reverse-%t", test.name, reverse), func(t *testing.T) {
				testBug107DataFileDiscovery(t, test.fdsets, test.duplicateNode, test.repaired, reverse)
			})
		}
	}
}

// testBug107DataFileDiscovery merges a temporary snapshot of a metadata image whose data file is sent in the given fd sets.
func testBug107DataFileDiscovery(t *testing.T, fdsets func(root string) []qmp.FdsetInfo, duplicateNode bool, repaired bool, reverse bool) {
	t.Helper()

	d, model := newBug107Fixture(t)
	root := d.blockNodeName("root")
	overlay := ephemeralSnapshotName(root)

	model.mu.Lock()
	model.reverseNodeOrder = reverse
	base := model.addDisk(root, "file")
	base.bitmap = true
	base.persistent = true
	base.dataFile = "#block-data"
	model.nodes[base.dataFile] = &bug107Node{name: base.dataFile, driver: "host_device", file: "/dev/fdset/42"}
	model.nodes["#block-other"] = &bug107Node{name: "#block-other", driver: "host_device", file: "/dev/fdset/43"}
	if duplicateNode {
		model.nodes["#block-copy"] = &bug107Node{name: "#block-copy", driver: "host_device", file: "/dev/fdset/42"}
	}

	model.fdsets = fdsets(root)
	model.addDisk(overlay, "file")
	model.mu.Unlock()

	monitor, err := d.qmpConnect()
	if err != nil {
		t.Fatal(err)
	}

	err = monitor.BlockDevSnapshot(root, overlay)
	if err != nil {
		t.Fatal(err)
	}

	err = d.mergeEphemeralSnapshot(monitor, root, overlay, root)

	model.mu.Lock()
	defer model.mu.Unlock()

	commits := bug107Commands(model.commands, "block-commit")
	reopens := bug107Commands(model.commands, "blockdev-reopen")
	if !repaired {
		if err == nil || len(commits) != 0 || len(reopens) != 0 {
			t.Fatalf("Mutated without an unambiguous data file: err=%v, commits=%d, reopens=%d", err, len(commits), len(reopens))
		}

		return
	}

	if err != nil {
		t.Fatal(err)
	}

	want := []map[string]any{bug107Options(root, base.protocol, base.dataFile)}
	if len(reopens) != 1 || !reflect.DeepEqual(reopens[0].Arguments.Options, want) {
		t.Fatalf("Reopens = %#v, want one reopen with %#v", reopens, want)
	}
}

// TestBug107UnrelatedDiskCannotSupplyDataFile refuses a colliding disk name before merging or taking migration snapshots.
func TestBug107UnrelatedDiskCannotSupplyDataFile(t *testing.T) {
	bug107FakeQemuImg(t)

	tx, cleanup := db.NewTestClusterTx(t)
	t.Cleanup(cleanup)
	globalConfig, err := clusterConfig.Load(context.Background(), tx)
	if err != nil {
		t.Fatal(err)
	}

	for _, migration := range []bool{false, true} {
		t.Run(fmt.Sprintf("migration-%t", migration), func(t *testing.T) {
			d, model := newBug107Fixture(t)
			d.state.GlobalConfig = globalConfig
			d.expandedDevices["root_raw"] = deviceConfig.Device{"type": "disk", "path": "/other", "pool": "test"}
			root := d.blockNodeName("root")
			overlay := ephemeralSnapshotName(root)

			err := os.MkdirAll(d.Path(), 0o700)
			if err != nil {
				t.Fatal(err)
			}

			model.mu.Lock()
			base := model.addDisk(root, "file")
			base.bitmap = true
			base.persistent = true
			base.dataFile = "#block-rbd"
			model.nodes[base.dataFile] = &bug107Node{name: base.dataFile, driver: "rbd", file: "rbd:pool/volume"}
			other := model.addDisk(d.blockNodeName("root_raw"), "file")
			other.file = "/dev/fdset/43"
			model.nodes[other.protocol].file = other.file
			model.fdsets = []qmp.FdsetInfo{{ID: 43, FDs: []qmp.FdsetFdInfo{{FD: 8, Opaque: "rdwr:" + other.name}}}}
			if !migration {
				model.addDisk(overlay, "file")
			}

			model.mu.Unlock()

			poolReached := false
			if migration {
				pool := &bug107Pool{check: func() error {
					poolReached = true
					return errors.New("Storage transfer unexpectedly reached")
				}}
				committed := false
				err = d.migrateSendLive(context.Background(), pool, "source", "other", 0, nil, nil, nil, []io.ReadWriteCloser{nil}, &localMigration.VolumeSourceArgs{}, true, &committed)
			} else {
				monitor, connectErr := d.qmpConnect()
				if connectErr != nil {
					t.Fatal(connectErr)
				}

				err = monitor.BlockDevSnapshot(root, overlay)
				if err != nil {
					t.Fatal(err)
				}

				err = d.mergeEphemeralSnapshot(monitor, root, overlay, root)
			}

			if err == nil || !strings.Contains(err.Error(), "Failed identifying data-file") || !strings.Contains(err.Error(), root) {
				t.Errorf("Expected an unidentified data-file error for %q, got %v", root, err)
			}

			if poolReached {
				t.Error("Storage transfer started with an unidentified data file")
			}

			model.mu.Lock()
			defer model.mu.Unlock()
			forbidden := []string{"blockdev-reopen", "block-commit"}
			if migration {
				forbidden = append(forbidden, "blockdev-add", "blockdev-snapshot")
			}

			for _, command := range forbidden {
				sent := bug107Commands(model.commands, command)
				if len(sent) != 0 {
					t.Errorf("Sent %d %s commands with an unidentified data file", len(sent), command)
				}
			}
		})
	}
}

func TestBug107ReopenFailurePreventsCommit(t *testing.T) {
	for _, merge := range []bool{false, true} {
		for _, discovery := range []bool{false, true} {
			t.Run(fmt.Sprintf("merge-%t-discovery-%t", merge, discovery), func(t *testing.T) {
				d, model := newBug107Fixture(t)
				root := d.blockNodeName("root")
				overlay := qcow2OverlayName(root, 1)
				if merge {
					overlay = ephemeralSnapshotName(root)
				}

				model.mu.Lock()
				base := model.addDisk(root, "host_device")
				base.bitmap = true
				base.persistent = true
				base.damaged = true
				model.addDisk(overlay, "host_device").backing = root
				model.failReopen = !discovery
				if discovery {
					base.dataFile = "#unidentified-data-child"
				}

				model.mu.Unlock()

				var err error
				if merge {
					var monitor *qmp.Monitor
					monitor, err = d.qmpConnect()
					if err != nil {
						t.Fatal(err)
					}

					err = d.mergeEphemeralSnapshot(monitor, root, overlay, root)
				} else {
					err = d.DeleteQcow2Snapshot("root", 0, "", nil)
				}

				if err == nil {
					t.Fatal("Expected repair failure")
				}

				if discovery && (!strings.Contains(err.Error(), "data-file") || !strings.Contains(err.Error(), root)) {
					t.Errorf("Discovery error does not identify the disk/node: %v", err)
				}

				if !discovery && !strings.Contains(err.Error(), "Injected reopen failure") {
					t.Errorf("Reopen failure was not propagated: %v", err)
				}

				model.mu.Lock()
				defer model.mu.Unlock()
				commits := bug107Commands(model.commands, "block-commit")
				if len(commits) != 0 {
					t.Errorf("Issued %d commits after failed repair", len(commits))
				}

				_, exists := model.nodes[overlay]
				if !exists {
					t.Error("Failed repair removed the overlay")
				}

				wantReopens := 0
				if !discovery {
					wantReopens = 1
					if merge {
						wantReopens = 3
					}
				}

				reopens := bug107Commands(model.commands, "blockdev-reopen")
				if len(reopens) != wantReopens {
					t.Errorf("Reopen attempts = %d, want %d", len(reopens), wantReopens)
				}
			})
		}
	}
}
