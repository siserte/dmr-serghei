#!/bin/bash
#SBATCH --time=02:00:00
##SBATCH --gres=gpu:1
##SBATCH --constraint=k80
##SBATCH --constraint=m2090
#SBATCH --exclusive

SLURM_BIN=$HOME/apps/install/slurm/bin
SLURM_SBIN=$HOME/apps/install/slurm/sbin
SLURM_CONF_DIR=$HOME/slurm-confdir
SLURM_CONF_FILE=$SLURM_CONF_DIR/slurm.conf

i=0;
nodes=""
coma=","
cp $SLURM_CONF_DIR/slurm.conf.base $SLURM_CONF_FILE
rm -rf $HOME/apps/install/slurm/var/slurm*
rm -rf $HOME/apps/install/slurm/lock/resize
rm hostfile.txt
rm slurm-*

echo "" >  $HOME/apps/install/slurm/var/accounting

NODELIST="$(scontrol show hostname $SLURM_JOB_NODELIST | paste -d -s)"
for node in $NODELIST; do
	#echo "$node - $(hostname)"
	if [ "$node" == "$(hostname)" ]; then
		echo "ControlMachine=$(hostname)" >> $SLURM_CONF_FILE
		#echo "Controller $(hostname)"
	else
		echo $node >> hostfile.txt
		echo "NodeName=$node CPUs=12 CoresPerSocket=6 ThreadsPerCore=1 State=Idle Port=7009" >> $SLURM_CONF_FILE
		nodes=$node$coma$nodes
	fi
done;

echo "PartitionName=dmrTest Nodes=$(echo $nodes | sed 's/.$//') Default=YES MaxTime=INFINITE State=UP" >> $SLURM_CONF_FILE

NNODES=$(($SLURM_NNODES-1))
NODELIST="$(scontrol show hostname $SLURM_JOB_NODELIST | paste -d, -s)"

#mpiexec -n $NNODES --hosts=$NODELIST hostname
#mpiexec -n $NNODES --hosts=$NODELIST $SLURM_SBIN/slurmd -C

$SLURM_SBIN/slurmctld -cDv  &
mpiexec -n $NNODES --hostfile hostfile.txt $SLURM_SBIN/slurmd -cDv &
$SLURM_BIN/sinfo

#$SLURM_BIN/sbatch -Jscal$NNODES -N$NNODES ./jobOf.sh &
#./execExperimentOf.sh data-N$NNODES-M11_9_6-J 10 0

#POWERNODE=$(tail -n1 hostfile.txt)
#ssh $POWERNODE nvidia-smi -q -d POWER -f power-"$POWERNODE".txt -l -lms 1 &

$SLURM_BIN/sbatch -JsergioJob1 -N1 ./launch.sh &
#sleep 10
#$SLURM_BIN/sbatch -JsergioJob2 -N2 ./lanza.sh &
#$SLURM_BIN/sbatch -JsergioJob3 -N4 ./lanza.sh &
#$SLURM_BIN/sbatch -JsergioJob4 -N1 ./lanza.sh &

#sleep 30
#$SLURM_BIN/squeue
$SLURM_BIN/sinfo

aux=$( $SLURM_BIN/squeue | wc -l );
while [ $aux -gt 1 ]; do
	aux=$( $SLURM_BIN/squeue | wc -l );
	echo "$aux jobs remaining...";
	sleep 10;
done
sleep 10
echo "Finishing...";