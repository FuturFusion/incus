(cluster-manage-instance)=
# How to manage instances in a cluster

In a cluster setup, each instance lives on one of the cluster members.
You can operate each instance from any cluster member, so you do not need to log on to the cluster member on which the instance is located.

(cluster-target-instance)=
## Launch an instance on a specific cluster member

When you launch an instance, you can target it to run on a specific cluster member.
You can do this from any cluster member.

For example, to launch an instance named `c1` on the cluster member `server2`, use the following command:

    incus launch images:debian/12 c1 --target server2

You can launch instances on specific cluster members or on specific {ref}`cluster groups <howto-cluster-groups>`.

If you do not specify a target, the instance is assigned to a cluster member automatically.
See {ref}`clustering-instance-placement` for more information.

## Check where an instance is located

To check on which member an instance is located, list all instances in the cluster:

    incus list

The location column indicates the member on which each instance is running.

## Move an instance

You can move an existing instance to another cluster member.
For example, to move the instance `c1` to the cluster member `server1`, use the following commands:

    incus stop c1
    incus move c1 --target server1
    incus start c1

See {ref}`move-instances` for more information.

To move an instance to a member of a cluster group, use the group name prefixed with `@` for the `--target` flag.
For example:

    incus move c1 --target @group1

(cluster-move-memory)=
### Refuse a move when the target has too little memory

By default, Incus moves a running virtual machine to another cluster member without checking whether that member has enough memory for it.
To refuse such moves, set {config:option}`server-miscellaneous:instances.memory.reserve` to the memory of each cluster member that the instances must leave to the host.
For example, to keep 10% of the memory of each member free:

    incus config set instances.memory.reserve=10%

The reserve must cover the host itself, the overhead of each virtual machine and, with ZFS storage pools, the ZFS cache.

Incus then adds up the {config:option}`instance-resource-limits:limits.memory` of all instances that run on the target or are on their way there from the same cluster member.
It refuses the move if the memory that is left after the reserve is smaller than the limit of the virtual machine.
It counts the limits, not the memory in use, because a virtual machine that was started recently has used only a part of its memory yet.
A percentage is taken of the memory of the cluster member on which the instance runs.
A virtual machine without a limit counts with its default of 1GiB, and a container without a limit isn't counted.

With `--target @<group>`, cluster members without enough memory are skipped.
If an {ref}`instance placement scriptlet <clustering-instance-placement-scriptlet>` selects the member, only that member is checked.
If the target doesn't answer, the move is refused.
The error message shows the numbers to users who may view sensitive information of the server, usually the administrators.
Other users only learn that no target has enough memory or that it couldn't be checked.

The check covers live moves of virtual machines that are requested by a user, including automatic {ref}`balancing <cluster-automatic-balancing>` and the return of an instance after an evacuation.
It doesn't cover evacuations, the healing of an offline cluster member, containers, or the creation and start of instances.
Two moves to the same target that start at the same time on two different cluster members don't see each other.
