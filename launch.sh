#!/bin/bash

##SBATCH --job-name=dmr
#SBATCH --output=slurm-dmr_%j.out
##SBATCH --error=slurm-dmr_%j.err

export PATH=$INSTALL_PATH/slurm/bin:$PATH
NODELIST="$(scontrol show hostname $SLURM_JOB_NODELIST | paste -d, -s)"
#echo $NODELIST
export DLB_ARGS="--talp"
#LD_PRELOAD="$DLB_HOME/lib/libdlb_mpi.so" DLB_ARGS="--talp --talp-external-profiler" mpirun -n $SLURM_JOB_NUM_NODES -hosts $NODELIST ./sleepOf
#mpirun -n $SLURM_JOB_NUM_NODES -hosts $NODELIST env LD_PRELOAD="$DLB_HOME/lib/libdlb_mpi.so" ./sleepOf
mpirun -n $SLURM_JOB_NUM_NODES -hosts $NODELIST ./sleepOf
#DLB_ARGS="--talp --talp-external-profiler" mpirun -n $SLURM_JOB_NUM_NODES -hosts $NODELIST ./sleepOf
#mpirun -n $SLURM_JOB_NUM_NODES -hosts $NODELIST ./sleepOf
