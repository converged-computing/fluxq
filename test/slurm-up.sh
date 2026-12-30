#!/bin/bash
# A Slurm of one node on this machine, for `make slurm-test`: CI and the
# development container. It installs Debian's or Ubuntu's Slurm, writes a
# configuration without accounting or cgroups, and starts munge, slurmctld
# and slurmd as root. It is not how a site runs Slurm; it is the smallest
# real one. Needs sudo. Run it again to restart the daemons.
set -euo pipefail

if ! command -v slurmctld >/dev/null || ! command -v slurmd >/dev/null || ! command -v sbatch >/dev/null; then
    sudo apt-get update -qq
    sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends munge slurmctld slurmd slurm-client
fi

host=$(hostname -s)
# Releases before 23.02 cannot turn the cgroup plugin off; v1 loads there
# without touching a cgroup when nothing else asks for one.
cgroup=disabled
version=$(slurmd -V | grep -o '[0-9]*\.[0-9]*' | head -n 1)
if [ "$(printf '%s\n23.02\n' "$version" | sort -V | head -n 1)" != 23.02 ]; then
    cgroup=cgroup/v1
fi
sudo mkdir -p /etc/slurm /var/spool/slurmctld /var/spool/slurmd /var/log/slurm
echo "CgroupPlugin=$cgroup" | sudo tee /etc/slurm/cgroup.conf >/dev/null
sudo tee /etc/slurm/slurm.conf >/dev/null <<CONF
ClusterName=test
SlurmctldHost=$host
AuthType=auth/munge
SlurmUser=root
SlurmctldPidFile=/run/slurmctld.pid
SlurmdPidFile=/run/slurmd.pid
StateSaveLocation=/var/spool/slurmctld
SlurmdSpoolDir=/var/spool/slurmd
SlurmctldLogFile=/var/log/slurm/slurmctld.log
SlurmdLogFile=/var/log/slurm/slurmd.log
ProctrackType=proctrack/linuxproc
TaskPlugin=task/none
SelectType=select/cons_tres
SelectTypeParameters=CR_Core
ReturnToService=2
MinJobAge=60
MpiDefault=none
AccountingStorageType=accounting_storage/none
JobAcctGatherType=jobacct_gather/none
NodeName=$host CPUs=$(nproc) State=UNKNOWN
PartitionName=debug Nodes=ALL Default=YES MaxTime=INFINITE State=UP
CONF

sudo pkill -x slurmd 2>/dev/null || true
sudo pkill -x slurmctld 2>/dev/null || true
if ! pgrep -x munged >/dev/null; then
    sudo test -s /etc/munge/munge.key || sudo -u munge /usr/sbin/mungekey --create 2>/dev/null \
        || sudo -u munge sh -c 'umask 077; head -c 1024 /dev/urandom > /etc/munge/munge.key'
    sudo mkdir -p /run/munge && sudo chown munge:munge /run/munge
    sudo -u munge /usr/sbin/munged
fi
sleep 1
sudo slurmctld -c    # -c: start clean; jobs of an earlier run are not kept
sudo slurmd

for _ in $(seq 60); do
    if [ "$(sinfo --noheader --format=%t 2>/dev/null)" = idle ]; then
        sinfo
        exit 0
    fi
    sleep 1
done
echo "the node did not come up" >&2
sinfo >&2 || true
sudo tail -n 20 /var/log/slurm/slurmd.log /var/log/slurm/slurmctld.log >&2 || true
exit 1
