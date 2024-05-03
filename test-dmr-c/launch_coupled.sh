#!/bin/bash

##SBATCH --job-name=dmr
#SBATCH --output=slurm-dmr_%j.out
##SBATCH --error=slurm-dmr_%j.err

export PATH=$SLURM_ROOT/bin:$PATH
if [ $SLURM_JOB_NUM_NODES -lt 2 ]; then
	echo "ERROR in launch.sh: MPMD needs at least 2 nodes to run"
	exit
fi
NODELIST="$(scontrol show hostname $SLURM_JOB_NODELIST | paste -d, -s)"
echo $NODELIST
HALF=$(expr $SLURM_JOB_NUM_NODES / 2)
#L1=$(echo $NODELIST | cut -d"," -f1-$HALF)
#L2=$(echo $NODELIST | cut -d"," -f$(expr $HALF + 1)-$SLURM_JOB_NUM_NODES)
#echo $L1
#echo $L2
#CMD="mpirun -iface ib0 -n $HALF -hosts $L1 ./sleepOf sergio1 sergio2 : -n $HALF -hosts $L2 ./sleepOf coupled1"
CMD="mpirun -iface ib0 -hosts $NODELIST -n $HALF ./sleepOf sergio1 sergio2 : -n $HALF ./sleepOf_coupled coupled1"
echo $CMD
$CMD
