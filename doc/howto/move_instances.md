(move-instances)=
# How to move existing Incus instances between servers

To move an instance from one Incus server to another, use the [`incus move`](incus_move.md) command:

    incus move [<source_remote>:]<source_instance_name> <target_remote>:[<target_instance_name>]

```{note}
When moving a container, you must stop it first.
See {ref}`live-migration-containers` for more information.

When moving a virtual machine, you must either enable {ref}`live-migration-vms` or stop it first.
```

Alternatively, you can use the [`incus copy`](incus_copy.md) command if you want to duplicate the instance:

    incus copy [<source_remote>:]<source_instance_name> <target_remote>:[<target_instance_name>]

In both cases, you don't need to specify the source remote if it is your default remote, and you can leave out the target instance name if you want to use the same instance name.
If you want to move the instance to a specific cluster member, specify it with the `--target` flag.
In this case, do not specify the source and target remote.

When a virtual machine moves to another cluster member, custom volumes on a local storage pool that have `migration.follow_instance` set to `true` are moved along with it.
Such a volume can only be attached to a single virtual machine.

You can add the `--mode` flag to choose a transfer mode, depending on your network setup:

`pull` (default)
: Instruct the target server to connect to the source server and pull the respective instance.

`push`
: Instruct the source server to connect to the target server and push the instance.

`relay`
: Instruct the client to connect to both the source and the target server and transfer the data through the client.

If you need to adapt the configuration for the instance to run on the target server, you can either specify the new configuration directly (using `--config`, `--device`, `--storage` or `--target-project`) or through profiles (using `--no-profiles` or `--profile`). See [`incus move --help`](incus_move.md) for all available flags.

Within a cluster, a move to another member in the same project (with the default `--mode`) keeps the instance's own configuration: apart from a new storage pool given with `--storage` and changes to its existing local `dependent` disks, it refuses `--config`, `--device`, `--profile` and `--no-profiles` changes, which you can make before or after the move.
A near-live move of a running instance (`--stateless --refresh`) on member-local storage applies such changes, while relocating an instance away from an offline cluster member accepts none of them.
When the root disk is on shared storage, a near-live move can't change the pool or volume of a `dependent` disk on member-local storage; stop the instance to move it with such a change.

When `incus move` uses a server-side copy within the same server or cluster and then deletes the source (for example, when `--mode push` or `--mode relay` is combined with `--target` and a new name, or with `--target-project` or `--storage`), the copy doesn't transfer the running state.
Therefore, `incus move` refuses to move a running instance this way unless you specify `--stateless`.
Stop the instance first, or use `--stateless` to start the target from the copy, accepting that changes made during the move are lost.

For cross-server moves and same-server moves that use the copy-then-delete fallback, `incus move` copies the instance and then deletes the source.
The copy doesn't include the stored backups of the instance (see [`incus info`](incus_info.md)), and deleting the source would delete them.
Therefore, `incus move` refuses to start this fallback while the source has stored backups.
Download the backups you want to keep (`GET /1.0/instances/<instance_name>/backups/<backup_name>/export`), then delete all stored backups from the source and retry, or use [`incus copy`](incus_copy.md) and keep the source instance.
After a successful copy, `incus move` checks the source's stored backups again before deleting it.
If this check finds backups or fails, the command reports an error and leaves both instances in place; either may be running.

The same applies to the stored backups of the instance's dependent volumes (disk devices with `dependent` set to `true`): deleting the source deletes these volumes and their stored backups.
`incus move` checks them at the same two points.
A server-side move also refuses to start while a dependent volume that it removes from the source has stored backups.
It removes a dependent volume that it copies under another name, into another pool or into another project, and a dependent volume on a local storage pool when the instance moves to another cluster member.
Dependent volumes on a shared storage pool that stay with the instance don't stop the move.
Download the backups you want to keep (`GET /1.0/storage-pools/<pool>/volumes/custom/<volume>/backups/<backup_name>/export`), then delete them from the volumes and retry.
If a dependent volume gets stored backups while the server moves the instance, the server keeps that volume on the source and logs a warning.

(live-migration)=
## Live migration

Live migration means migrating an instance while it is running.
This method is supported for virtual machines.
For containers, there is limited support.

(live-migration-vms)=
### Live migration for virtual machines

Virtual machines can be moved to another server while they are running.
The guest keeps running while most of its disks and memory are copied, and is then paused for the switchover: for the final storage synchronization, the transfer of `dependent` disk snapshots where applicable, and the completion of the state transfer.
The length of that pause varies with the guest's activity during the migration.

For disks copied using temporary migration snapshots, the guest's writes are redirected into snapshots on the source server.
Those snapshots use local storage of the source server: the storage for its backups, set with {config:option}`server-miscellaneous:storage.backups_volume`, when that is a separate file system with more free space than the file system holding `INCUS_DIR/virtual-machines-bitmaps`, and that file system otherwise (`INCUS_DIR` defaults to `/var/lib/incus`).
On HypervisorOS as shipped, the backups location is on the `local` storage pool, shared with stored backups.
The `size.state` of the root {ref}`disk device <devices-disk>` doesn't limit them: it only sets the size of the volume used for saving the virtual machine's runtime state.
Their budget is based on the free space of that storage when the migration starts: the larger of 10% of it or 32 MiB is kept for other writers, and half of the rest is kept free so that the snapshots can always be merged back into source disks on the same storage.
Free-space checks during the migration also keep room to merge the snapshots back at their current size.
This space isn't reserved: other writers, including concurrent migrations, share it and can cause an earlier abort.

Without other writers, the migration aborts when the snapshots reach about 40% of the free space it started with.
The snapshots grow with the new data the guest writes from their creation until the guest is paused for the switchover, through the storage and memory transfer; for a large disk that can take hours.
If that growth averages `W` MB/s over `T` hours, allow about `9 * W * T` GB of free space on the source server, plus room for other activity.
For example, copying 15 TB at 400 MB/s takes about 10.4 hours, so a sustained growth of 0.85 MB/s needs about 80 GB of free space.
When the root disk is transferred, its snapshot is merged back into the source disk during the switchover pause, so more snapshot data lengthens that pause.

When the snapshot budget is exhausted, source-local free space falls below what other writers such as concurrent migrations and merging the snapshots back need, or a free-space check fails, the migration is aborted and the guest is paused while its writes are merged back.
A guest that was running resumes after successful recovery.
If recovery fails, it remains paused with its writes retained, and the error identifies the affected snapshot.
A failed guest disk request during the migration aborts it the same way, so a guest that saw a disk error isn't handed over.
The source server logs a warning and records the first guest pause such an error causes in the metadata of the operation that sends the instance, as `live_migrate_instance_io_pause`, for as long as that operation exists.

When source-local free space is short, free space on the source server or retry with fewer concurrent migrations.
This protection requires that the source server's local storage for these snapshots has no quota of its own, as on HypervisorOS.
In particular, a backups volume that can hold them must not have a `size` set: the choice between the backups volume and the Incus directory only compares their free space and can't detect a quota.
Disks on the `nvme` bus can't be paused when such a snapshot fills up, so live migrations that copy them are refused: migrate such an instance while it is stopped.

To allow for live migration, you must enable support for stateful migration.
To do so, ensure the following configuration:

* Set {config:option}`instance-migration:migration.stateful` to `true` on the instance.

A live migration within a cluster can also move the instance to another project, by combining
`--target-project` with `--target`.
The instance must move to a different cluster member, and its devices must resolve to the same
set in the target project, because a running instance can't be given a different device set.
Attached custom volumes don't follow the instance and must be moved separately, except for those
marked `dependent`, which move with it.

When `incus move` live-migrates a virtual machine to another server, the source server stops the source instance as soon as its running state has been handed over to the target, instead of letting it run on, and `incus move` then deletes it.
An ephemeral source is left paused instead, until the forced stop of `incus move` deletes it.
If the move fails after that point, the source stays stopped or paused: this migration's handling doesn't automatically resume the source after hand-over.
This is not a durable fence against later startup or restore policies.
Before you start or resume the source, make sure the instance isn't running on the target server: a failed target doesn't prove that its copy stopped.
This needs a source server with the `fincus_instance_migration_move` API extension; with an older source server, `incus move` warns that the instance may run on both servers until the source is stopped.

(live-migration-containers)=
### Live migration for containers

For containers, there is limited support for live migration using [{abbr}`CRIU (Checkpoint/Restore in Userspace)`](https://criu.org/).
However, because of extensive kernel dependencies, only very basic containers (non-`systemd` containers without a network device) can be migrated reliably.
In most real-world scenarios, you should stop the container, move it over and then start it again.

If you want to use live migration for containers, you must first make sure that CRIU is installed on both systems.

To optimize the memory transfer for a container, set the {config:option}`instance-migration:migration.incremental.memory` property to `true` to make use of the pre-copy features in CRIU.
With this configuration, Incus instructs CRIU to perform a series of memory dumps for the container.
After each dump, Incus sends the memory dump to the specified remote.
In an ideal scenario, each memory dump will decrease the delta to the previous memory dump, thereby increasing the percentage of memory that is already synced.
When the percentage of synced memory is equal to or greater than the threshold specified via {config:option}`instance-migration:migration.incremental.memory.goal`, or the maximum number of allowed iterations specified via {config:option}`instance-migration:migration.incremental.memory.iterations` is reached, Incus instructs CRIU to perform a final memory dump and transfers it.
