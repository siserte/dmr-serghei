#!/bin/bash

##SBATCH --job-name=dmr
#SBATCH --output=slurm-dmr_%j.out
#SBATCH --error=slurm-dmr_%j.err

#echo $SLURM_NNODES
#echo $SLURM_NODELIST
#echo $SLURM_JOBID

export LD_LIBRARY_PATH=/home/bsc21/bsc21334/apps/install/slurm/lib:/home/bsc21/bsc21334/apps/install/mpich-3.2/lib:/home/bsc21/bsc21334/apps/source/DMR:$LD_LIBRARY_PATH
export PATH=/home/bsc21/bsc21334/apps/install/slurm/bin:$PATH

NODELIST="$(scontrol show hostname $SLURM_JOB_NODELIST | paste -d, -s)"
#echo $NODELIST

#mpiexec -n $SLURM_JOB_NUM_NODES -hosts $NODELIST hostname
#mpiexec -iface eth0 -n $SLURM_JOB_NUM_NODES -hosts $NODELIST ./sleepOf
mpiexec -n $SLURM_JOB_NUM_NODES -hosts $NODELIST ./sleepOf

#multiprocs
#NODELIST="$(python parseCpusPerNode.py)"
#mpiexec -iface eth0 -n $SLURM_NPROCS -hosts $NODELIST ./sleepOf.INTEL64

