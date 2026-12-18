//go:build linux

package drivers

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/lxc/incus/v7/internal/migration"
	"github.com/lxc/incus/v7/internal/rsync"
	"github.com/lxc/incus/v7/internal/server/auth"
	"github.com/lxc/incus/v7/internal/server/db"
	deviceConfig "github.com/lxc/incus/v7/internal/server/device/config"
	"github.com/lxc/incus/v7/internal/server/events"
	"github.com/lxc/incus/v7/internal/server/instance"
	"github.com/lxc/incus/v7/internal/server/instance/instancetype"
	"github.com/lxc/incus/v7/internal/server/instance/operationlock"
	"github.com/lxc/incus/v7/internal/server/operations"
	"github.com/lxc/incus/v7/internal/server/project"
	"github.com/lxc/incus/v7/internal/server/state"
	storagePools "github.com/lxc/incus/v7/internal/server/storage"
	storageDrivers "github.com/lxc/incus/v7/internal/server/storage/drivers"
	"github.com/lxc/incus/v7/internal/server/storage/memorypipe"
	"github.com/lxc/incus/v7/shared/api"
	"github.com/lxc/incus/v7/shared/logger"
	"github.com/lxc/incus/v7/shared/osarch"
)

const bug110CommittedText = "The instance may already have run on the migration target, so migration rollback was skipped and manual reconciliation is required"

var (
	errBug110FinalSend        = errors.New("bug110: success response lost")
	errBug110SourceDisconnect = errors.New("bug110: control closed")
	errBug110Start            = errors.New("bug110: start failed before execution")
)

type bug110ControlMessage struct {
	success bool
	message string
}

type bug110ReceiveObservation struct {
	recordExists    bool
	directoryExists bool
	data            []byte
	controls        []bug110ControlMessage
}

// bug110MigrateReceiveRow exercises receive finalization using the existing successful-start lock shortcut.
func bug110MigrateReceiveRow(t *testing.T, row string) (bug110ReceiveObservation, error) {
	t.Helper()

	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	t.Setenv("INCUS_DIR", t.TempDir())

	s, cleanup := state.NewTestState(t)
	t.Cleanup(cleanup)
	s.Events = events.NewServer(false, false, nil)
	s.OS.Architectures = []int{osarch.ARCH_64BIT_INTEL_X86}

	authorizer, err := auth.LoadAuthorizer(context.Background(), auth.DriverAllow, logger.Log, nil)
	require.NoError(t, err)
	s.Authorizer = authorizer

	previousRemoteDrivers := db.StorageRemoteDriverNames
	db.StorageRemoteDriverNames = func() []string { return nil }
	t.Cleanup(func() { db.StorageRemoteDriverNames = previousRemoteDrivers })

	previousWrapper := rsync.RunWrapper
	rsync.RunWrapper = func(cmd *exec.Cmd, source string, destination string) (func(), error) {
		cmd.Path = "/bin/sh"
		cmd.Args = []string{"sh", "-c", "cat > /dev/null"}
		cmd.Err = nil
		return func() {}, nil
	}

	t.Cleanup(func() { rsync.RunWrapper = previousWrapper })

	err = s.DB.Cluster.Transaction(context.Background(), func(ctx context.Context, tx *db.ClusterTx) error {
		_, err := tx.CreateStoragePool(ctx, "pool1", "", "dir", nil)
		if err != nil {
			return err
		}

		return tx.StoragePoolCreated("pool1")
	})
	require.NoError(t, err)

	s.OS.MockMode = false

	volPath := storageDrivers.GetVolumeMountPath("pool1", storageDrivers.VolumeTypeVM, project.Instance(api.ProjectDefaultName, "vm1"))
	require.NoError(t, os.MkdirAll(filepath.Dir(volPath), 0o711))
	require.NoError(t, os.MkdirAll(filepath.Dir(storagePools.InstancePath(instancetype.VM, api.ProjectDefaultName, "vm1", false)), 0o711))

	pool, err := storagePools.LoadByName(s, "pool1")
	require.NoError(t, err)

	rootDisk := deviceConfig.Devices{"root": {"type": "disk", "path": "/", "pool": "pool1"}}
	d := &qemu{common: common{
		state:           s,
		name:            "vm1",
		project:         api.Project{Name: api.ProjectDefaultName},
		dbType:          instancetype.VM,
		architecture:    osarch.ARCH_64BIT_INTEL_X86,
		localConfig:     map[string]string{"volatile.apply_template": "copy", "migration.stateful": "true"},
		expandedConfig:  map[string]string{"volatile.apply_template": "copy", "migration.stateful": "true"},
		localDevices:    rootDisk,
		expandedDevices: rootDisk.Clone(),
		logger:          logger.AddContext(logger.Ctx{"instance": "vm1"}),
		op:              &operations.Operation{},
		storagePool:     pool,
	}}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	controlRelease := make(chan struct{})
	releaseControl := sync.OnceFunc(func() { close(controlRelease) })
	defer releaseControl()

	disconnected := make(chan struct{})
	disconnect := sync.OnceFunc(func() {
		releaseControl()
		close(disconnected)
	})

	startLock, err := operationlock.Create(api.ProjectDefaultName, "vm1", nil, operationlock.ActionStart, false, false)
	require.NoError(t, err)
	defer startLock.Done(context.Canceled)

	newData := bytes.Repeat([]byte("N"), 8192)
	srcConn, dstConn := memorypipe.NewPipePair(ctx)

	senderDone := make(chan error, 1)
	go func() {
		sendErr := srcConn.Close()
		if sendErr == nil {
			_, sendErr = io.Copy(io.Discard, srcConn)
		}

		if sendErr == nil {
			_, sendErr = srcConn.Write(newData)
		}

		if sendErr == nil {
			sendErr = srcConn.Close()
		}

		senderDone <- sendErr
	}()

	observed := bug110ReceiveObservation{}
	args := instance.MigrateReceiveArgs{
		MigrateArgs: instance.MigrateArgs{
			ControlSend: func(m proto.Message) error {
				switch msg := m.(type) {
				case *migration.MigrationHeader:
					return nil

				case *migration.MigrationControl:
					observed.controls = append(observed.controls, bug110ControlMessage{
						success: msg.GetSuccess(),
						message: msg.GetMessage(),
					})
					if !msg.GetSuccess() {
						return nil
					}

					if row == "final-send" {
						return errBug110FinalSend
					}

					releaseControl()
					return nil

				default:
					return errors.New("Unexpected migration control message")
				}
			},
			ControlReceive: func(m proto.Message, handshake bool) error {
				if handshake {
					offer, ok := m.(*migration.MigrationHeader)
					if !ok {
						return errors.New("Unexpected migration handshake message")
					}

					offer.Fs = migration.MigrationFSType_BLOCK_AND_RSYNC.Enum()
					return nil
				}

				select {
				case <-controlRelease:
					return errBug110SourceDisconnect

				case <-ctx.Done():
					return ctx.Err()
				}
			},
			FilesystemConn: func(context.Context) (io.ReadWriteCloser, error) { return dstConn, nil },
			Disconnect:     disconnect,
			StoragePool:    "pool1",
			Live:           true,
		},
	}

	waiterDone := make(chan error, 1)
	go func() {
		defer startLock.Done(context.Canceled)

		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()

		stack := make([]byte, 1<<20)
		for {
			n := runtime.Stack(stack, true)
			if bytes.Contains(stack[:n], []byte("operationlock.CreateWaitGet(")) {
				if row == "source-disconnect" {
					releaseControl()

					select {
					case <-disconnected:
					case <-ctx.Done():
						waiterDone <- ctx.Err()
						return
					}
				}

				if row == "start-fails-before-release" {
					startLock.Done(errBug110Start)
				} else {
					startLock.Done(nil)
				}

				waiterDone <- nil
				return
			}

			select {
			case <-ticker.C:
			case <-ctx.Done():
				waiterDone <- fmt.Errorf("Did not observe the receive waiting on its start lock: %w", ctx.Err())
				return
			}
		}
	}()

	receiveErr := d.MigrateReceive(args)
	releaseControl()

	select {
	case waiterErr := <-waiterDone:
		require.NoError(t, waiterErr)

	case <-ctx.Done():
		t.Fatal("Start lock waiter did not finish")
	}

	select {
	case senderErr := <-senderDone:
		require.NoError(t, senderErr)

	case <-ctx.Done():
		t.Fatal("Source side did not finish")
	}

	select {
	case <-disconnected:
	case <-ctx.Done():
		t.Fatal("Receive control monitor did not finish")
	}

	observed.recordExists, observed.data = issue170Volume(t, s)

	info, statErr := os.Stat(volPath)
	if statErr == nil {
		require.True(t, info.IsDir())
		observed.directoryExists = true
	} else {
		require.ErrorIs(t, statErr, os.ErrNotExist)
	}

	return observed, receiveErr
}

func TestBug110MigrateReceiveCommittedFailure(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("Mounting requires root")
	}

	rows := []struct {
		name      string
		cause     error
		keep      bool
		committed bool
	}{
		{name: "final-send", cause: errBug110FinalSend, keep: true, committed: true},
		{name: "source-disconnect", cause: errBug110SourceDisconnect, keep: true, committed: true},
		{name: "start-fails-before-release", cause: errBug110Start},
		{name: "live-success", keep: true},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			observed, receiveErr := bug110MigrateReceiveRow(t, row.name)
			if row.cause == nil {
				require.NoError(t, receiveErr)
			} else {
				require.ErrorIs(t, receiveErr, row.cause)
			}

			require.Len(t, observed.controls, 1)
			require.Equal(t, row.name == "final-send" || row.name == "live-success", observed.controls[0].success)

			if row.keep {
				require.True(t, observed.recordExists, "Receive rollback deleted the root volume record")
				require.True(t, observed.directoryExists, "Receive rollback deleted the root volume directory")
				require.True(t, bytes.Equal(bytes.Repeat([]byte("N"), 8192), observed.data), "The kept root volume does not hold the received data")
			} else {
				require.False(t, observed.recordExists)
				require.False(t, observed.directoryExists)
				require.Nil(t, observed.data)
			}

			if row.committed {
				require.ErrorContains(t, receiveErr, bug110CommittedText)
			} else if receiveErr != nil {
				require.NotContains(t, receiveErr.Error(), bug110CommittedText)
			}

			if row.name == "source-disconnect" {
				require.Contains(t, observed.controls[0].message, bug110CommittedText)
				require.Contains(t, observed.controls[0].message, errBug110SourceDisconnect.Error())
			}

			if row.name == "start-fails-before-release" {
				require.ErrorContains(t, receiveErr, "Failed to create instance start operation")
				require.NotContains(t, observed.controls[0].message, bug110CommittedText)
			}
		})
	}
}
