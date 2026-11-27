(howto-storage-move-volume)=
# How to move or copy storage volumes

You can {ref}`copy <storage-copy-volume>` or {ref}`move <storage-move-volume>` custom storage volumes from one storage pool to another, or copy or rename them within the same storage pool.

To move instance storage volumes from one storage pool to another, {ref}`move the corresponding instance <storage-move-instance>` to another pool.

When copying or moving a volume between storage pools that use different drivers, the volume is automatically converted.

(storage-copy-volume)=
## Copy custom storage volumes

Use the following command to copy a custom storage volume:

    incus storage volume copy <source_pool_name>/<source_volume_name> <target_pool_name>/<target_volume_name>

Add the `--volume-only` flag to copy only the volume and skip any snapshots that the volume might have.
If the volume already exists in the target location, use the `--refresh` flag to update the copy.
A refresh is refused while an instance that uses the target volume is running.
On the same cluster member, it is also refused while such an instance is starting, and the instance can't be started until the refresh ends.
A refresh from a snapshot of a volume updates only the target volume and keeps its snapshots.
During the copy, the source volume can't be restored or refreshed and its snapshots can't be deleted or renamed on the same cluster member, as during a backup.

Specify the same pool as the source and target pool to copy the volume within the same storage pool.
You must specify different volume names for source and target in this case.

When copying from one storage pool to another, you can either use the same name for both volumes or rename the new volume.

(storage-move-volume)=
## Move or rename custom storage volumes

Before you can move or rename a custom storage volume, all instances that use it must be {ref}`stopped <instances-manage-stop>`.

Use the following command to move or rename a storage volume:

    incus storage volume move <source_pool_name>/<source_volume_name> <target_pool_name>/<target_volume_name>

Specify the same pool as the source and target pool to rename the volume while keeping it in the same storage pool.
You must specify different volume names for source and target in this case.

When moving from one storage pool to another, you can either use the same name for both volumes or rename the new volume.

A move to another storage pool, project or cluster member ends with the deletion of the source volume.
The move fails and keeps the source volume if the volume is being backed up or copied, or if a snapshot of it was created during the move.
While a server moves a volume, it refuses new backups and snapshots of it, and a scheduled snapshot that is due then can be skipped.

## Copy or move between cluster members

For storage drivers other than `ceph`, `cephfs`, `lvmcluster`, `linstor` and `truenas`, storage volumes exist only on the cluster member for which they were created.

To copy or move a custom storage volume from one cluster member to another, add the `--target` and `--destination-target` flags to specify the source cluster member and the target cluster member, respectively.

A copy or refresh of an attached custom volume on shared storage may be served by the instance's cluster member, which must then be reachable.

## Copy or move between projects

Add the `--target-project` to copy or move a custom storage volume to a different project.
Before you can move a custom storage volume to a different project, it must be detached from all instances and profiles that use it.

## Copy or move between Incus servers

You can copy or move custom storage volumes between different Incus servers by specifying the remote for each pool:

    incus storage volume copy <source_remote>:<source_pool_name>/<source_volume_name> <target_remote>:<target_pool_name>/<target_volume_name>
    incus storage volume move <source_remote>:<source_pool_name>/<source_volume_name> <target_remote>:<target_pool_name>/<target_volume_name>

You can add the `--mode` flag to choose a transfer mode, depending on your network setup:

`pull` (default)
: Instruct the target server to pull the respective storage volume.

`push`
: Push the storage volume from the source server to the target server.

`relay`
: Pull the storage volume from the source server to the local client, and then push it to the target server.

(storage-move-instance)=
## Move instance storage volumes to another pool

To move an instance storage volume to another storage pool, make sure the instance is stopped.
Then use the following command to move the instance to a different pool:

    incus move <instance_name> --storage <target_pool_name>

Moving a stopped instance to another storage pool on the same member and in the same project preserves its stored backups.
Wait for stored-backup creation to finish before starting the move.
This doesn't cover the stored backups of the instance's dependent volumes: a move that copies such a volume into another pool or under another name refuses to start while the volume has stored backups (see {ref}`move-instances`).
