---
myst:
  substitutions:
    type: "instance"
---

(instances-backup)=
# How to back up instances

There are different ways of backing up your instances:

- {ref}`instances-snapshots`
- {ref}`instances-backup-export`
- {ref}`instances-backup-copy`

% Include content from [storage_backup_volume.md](storage_backup_volume.md)
```{include} storage_backup_volume.md
    :start-after: <!-- Include start backup types -->
    :end-before: <!-- Include end backup types -->
```

```{note}
Custom storage volumes might be attached to an instance, but they are not part of the instance.
Therefore, the content of a custom storage volume is not stored when you back up your instance.
You must back up the data of your storage volume separately.
See {ref}`howto-storage-backup-volume` for instructions.
```

(instances-snapshots)=
## Use snapshots for instance backup

You can save your instance at a point in time by creating an instance snapshot, which makes it easy to restore the instance to a previous state.

Instance snapshots are stored in the same storage pool as the instance volume itself.

% Include content from [storage_backup_volume.md](storage_backup_volume.md)
```{include} storage_backup_volume.md
    :start-after: <!-- Include start optimized snapshots -->
    :end-before: <!-- Include end optimized snapshots -->
```

### Create a snapshot

Use the following command to create a snapshot of an instance:

    incus snapshot create <instance_name> [<snapshot name>]

% Include content from [storage_backup_volume.md](storage_backup_volume.md)
```{include} storage_backup_volume.md
    :start-after: <!-- Include start create snapshot options -->
    :end-before: <!-- Include end create snapshot options -->
```

For virtual machines, you can add the `--stateful` flag to capture not only the data included in the instance volume but also the running state of the instance.
Note that this feature is not fully supported for containers because of CRIU limitations.

### View, edit or delete snapshots

Use the following command to display the snapshots for an instance:

    incus info <instance_name>

You can view or modify snapshots in a similar way to instances, by referring to the snapshot with `<instance_name>/<snapshot_name>`.

To show configuration information about a snapshot, use the following command:

    incus config show <instance_name>/<snapshot_name>

To change the expiry date of a snapshot, use the following command:

    incus config edit <instance_name>/<snapshot_name>

```{note}
In general, snapshots cannot be edited, because they preserve the state of the instance.
The only exception is the expiry date.
Other changes to the configuration are silently ignored.
```

To delete a snapshot, use the following command:

    incus snapshot delete <instance_name> <snapshot_name>

While an instance is backed up, copied or moved, or another instance is refreshed from it, it can't be refreshed and its snapshots can't be deleted, renamed or restored on that cluster member; an expired snapshot is deleted by a later run of the expiry.
While an instance is refreshed (`incus copy --refresh`), its own snapshots can't be created, deleted, renamed or restored on that cluster member, and a refresh is refused during such a change.

### Schedule instance snapshots

You can configure an instance to automatically create snapshots at specific times (at most once every minute).
To do so, set the {config:option}`instance-snapshots:snapshots.schedule` instance option.

For example, to configure daily snapshots, use the following command:

    incus config set <instance_name> snapshots.schedule=@daily

To configure taking a snapshot every day at 6 am, use the following command:

    incus config set <instance_name> snapshots.schedule="0 6 * * *"

If the instance is busy at a scheduled time, for example because it is starting, being moved or having a snapshot deleted, the server puts the snapshot off and takes it once the instance is free.
It then takes one snapshot for several missed times and skips those already covered by another snapshot.
Scheduled times that pass while the server is down are skipped, and a restart of the server forgets the snapshots that it put off.

When scheduling regular snapshots, consider setting an automatic expiry ({config:option}`instance-snapshots:snapshots.expiry`) and a naming pattern for snapshots ({config:option}`instance-snapshots:snapshots.pattern`).
You should also configure whether you want to take snapshots of instances that are not running ({config:option}`instance-snapshots:snapshots.schedule.stopped`).

### Restore an instance snapshot

You can restore an instance to any of its snapshots.

To do so, use the following command:

    incus snapshot restore <instance_name> <snapshot_name>

If the snapshot is stateful (which means that it contains information about the running state of the instance), you can add the `--stateful` flag to restore the state.

If the root disk was resized after the snapshot was taken, restoring the snapshot also restores the size that was configured for it.
A size that comes from a profile isn't part of the snapshot, so the profile's current size applies.
If the disk cannot be changed to that size, the instance keeps its current size and a warning is logged.
This is the case on local LVM pools without a thin pool and for containers on clustered LVM pools, where a volume that has snapshots cannot be shrunk.
When you restore only the disk with the `--diskonly` flag, the instance keeps its current root disk size and the disk is resized to match it where possible.
In a project with limits, such a restore is checked with the instance's own configuration, but with the size of the snapshot's root disk if that is larger.

(instances-backup-export)=
## Use export files for instance backup

You can export the full content of your instance to a standalone file that can be stored at any location.
For highest reliability, store the backup file on a different file system to ensure that it does not get lost or corrupted.

### Export an instance

Use the following command to export an instance to a compressed file (for example, `/path/to/my-instance.tgz`):

    incus export <instance_name> [<file_path>]

If you do not specify a file path, the export file is saved as `<instance_name>.<extension>` in the working directory (for example, `my-container.tar.gz`).

% Include content from [storage_backup_volume.md](storage_backup_volume.md)
```{include} storage_backup_volume.md
    :start-after: <!-- Include start export info -->
    :end-before: <!-- Include end export info -->
```

`--instance-only`
: By default, the export file contains all snapshots of the instance.
  Add this flag to export the instance without its snapshots.

For a running virtual machine, the export reads its disks that use `block.type=qcow2` as they were at one moment (crash-consistent), while the guest keeps running; other disks, the UEFI variables and the TPM state are read as before, outside that moment.
Before the guest first overwrites a block of such a disk during the export, the block's old content is copied into temporary snapshot files on the server that runs the virtual machine.
Those files use the storage for backups, set with {config:option}`server-miscellaneous:storage.backups_volume`, when that is a separate file system with more free space than the file system holding `INCUS_DIR/virtual-machines-bitmaps`, and that file system otherwise (`INCUS_DIR` defaults to `/var/lib/incus`).
That storage needs room for all the blocks the guest overwrites during the export: the export is refused when too little space is free at its start, and fails if that space runs out before it has read the disks, without pausing or failing the guest.

While the export or a backup tool's NBD session reads those disks, Incus refuses requests to create, delete or restore snapshots of the virtual machine or its attached `qcow2` custom volumes and explains why.
Incus postpones scheduled snapshots and the deletion of expired snapshots until the export or session ends.

### Restore an instance from an export file

You can import an export file (for example, `/path/to/my-backup.tgz`) as a new instance.
To do so, use the following command:

    incus import <file_path> [<instance_name>]

If you do not specify an instance name, the original name of the exported instance is used for the new instance.
If an instance with that name already (or still) exists in the specified storage pool, the command returns an error.
In that case, either delete the existing instance before importing the backup or specify a different instance name for the import.

If another instance on this server or cluster has the UUID of the exported instance, the imported instance gets a new UUID, new generated MAC addresses and a new `cloud-init` instance ID, like a copy.
Otherwise, it keeps the exported ones.
In both cases, configuration overrides replace these values and project restrictions apply.

When you import a copy from another server and keep the original, use the following command to get new ones:

    incus import <file_path> [<instance_name>] -c volatile.uuid= -c volatile.cloud-init.instance-id= -c volatile.eth0.hwaddr=

Repeat the MAC address override for each NIC, and change any MAC address that is configured on a NIC device separately.

The export file contains the full configuration of the instance, including its devices.
When importing on a different server, some of that configuration might not be valid anymore.
A common example is a NIC device with a static IP address that is not part of the subnet of the local network, which fails with an error like:

    Error: Failed importing backup: Failed creating instance record: Failed initializing instance: Invalid devices: Device validation failed for "eth0": Device IP address "10.80.1.100" not within network "incusbr0" subnet

Use the `--config` (`-c`) and `--device` (`-d`) flags to override configuration keys and device options during the import.
For example, to set new static addresses on the `eth0` device:

    incus import <file_path> -d eth0,ipv4.address=<new_ipv4_address> -d eth0,ipv6.address=<new_ipv6_address>

Alternatively, remove the key entirely (`-d eth0,ipv4.address=`) to let the instance get an address from the local network instead.

If the device comes from a profile, the override starts from that profile device on the importing server and adds the result to the new instance as its own device; use an empty value to remove a profile key that conflicts with your settings.
An override with another device type, such as `-d eth0,type=none`, replaces the profile device instead.

Dependent volumes are imported under their original names and pools unless their disk devices are overridden.
If those volumes already exist, for example when importing next to the original instance, choose another name with `-d <device>,source=<new_name>` or another pool with `-d <device>,pool=<pool>`.

(instances-backup-copy)=
## Copy an instance to a backup server

You can copy an instance to a secondary backup server to back it up.

Use `incus copy --refresh` to update the copy.
On another server, the copy then takes over the UUID, the generated MAC addresses and the `cloud-init` instance ID of the original instance, as far as the restrictions of its project allow, so that it can replace it.
Don't run both on the same network at the same time.

On the same server or cluster, a copy has its own UUID, generated MAC addresses and `cloud-init` instance ID, and a refresh keeps them.
A copy that still shares them with the original instance, because an earlier version refreshed it, gets its own with the next refresh.
To let such a copy replace an original instance that is gone, for example with its cluster member, give the copy the MAC address of the original and start it:

    incus admin sql global "SELECT instances_config.value FROM instances_config JOIN instances ON instances.id = instances_config.instance_id JOIN projects ON projects.id = instances.project_id WHERE projects.name = '<project>' AND instances.name = '<original_name>' AND instances_config.key = 'volatile.eth0.hwaddr'"
    incus config device override <copy_name> eth0 hwaddr=<MAC_address>
    incus start <copy_name>

The first command reads the MAC address from the database, as the original's cluster member can't be asked.
If the copy has its own NIC device, use `incus config device set` instead of `incus config device override`.
Don't start the original again while the copy uses its MAC address.

See {ref}`move-instances` for instructions.
