#!/bin/bash

SLURM_CONF=/gpfs/projects/bsc21/bsc21334/dmr/slurm-confdir/slurm.conf

if [[ $(hostname) == s13r1b49 ]]; then
	echo "# Management: $(hostname) $(taskset -c -p $$)"
	/gpfs/projects/bsc21/bsc21334/dmr/slurm-install/sbin/slurmctld -cDv
else
	echo "# Compute: ${PMI_RANK} $(hostname) $(taskset -c -p $$)"
	/gpfs/projects/bsc21/bsc21334/dmr/slurm-install/sbin/slurmd -cDv
fi