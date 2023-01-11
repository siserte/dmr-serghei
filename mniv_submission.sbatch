#!/bin/bash
#SBATCH --time=02:00:00
#SBATCH --exclusive
#SBATCH --qos=debug
#SBATCH -N9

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
touch hostfile.txt

echo "" >  $HOME/apps/install/slurm/var/accounting

NODELIST="$(scontrol show hostname $SLURM_JOB_NODELIST | paste -d -s)"
for node in $NODELIST; do
	#echo "$node - $(hostname)"
	if [ "$node" == "$(hostname)" ]; then
		echo "ControlMachine=$(hostname)" >> $SLURM_CONF_FILE
		#echo "Controller $(hostname)"
	else
		echo $node >> hostfile.txt
		echo "NodeName=$node CPUs=48 CoresPerSocket=24 ThreadsPerCore=1 State=Idle Port=7009" >> $SLURM_CONF_FILE
		nodes=$node$coma$nodes
	fi
done;

echo "PartitionName=dmrTest Nodes=$(echo $nodes | sed 's/.$//') Default=YES MaxTime=INFINITE State=UP" >> $SLURM_CONF_FILE

NNODES=$(($SLURM_NNODES-1))
NODELIST="$(scontrol show hostname $SLURM_JOB_NODELIST | paste -d, -s)"
mpiexec -n $NNODES --hosts=$NODELIST hostname


MYSLURM_ROOT=${HOME}/apps/install/slurm
MYSLURM_USER=${USER}
MYSLURM_CONF_DIR=$SLURM_CONF_DIR

# Get system info ====================================================
MYSLURM_MASTER=$(hostname)                     # Master node
MYSLURM_IP=$(hostname -i)                      # Master ip
NODELIST=$(scontrol show hostname | paste -d" " -s)

REMOTE_LIST=(${NODELIST/"${MYSLURM_MASTER}"})  # List of remote nodes (removing master)
_SLURM_SLAVES=${REMOTE_LIST[*]}                # "node1 node2 node3"

MYSLURM_SLAVES=${_SLURM_SLAVES// /,}           # "node1,node2,node3"
MYSLURM_NSLAVES=${#REMOTE_LIST[@]}             # number of slaves

if ((MYSLURM_NSLAVES == 0)); then
	echo "Error: MYSLURM_NSLAVES is zero (are you in the login node?)" >&2
	return 1
fi

echo "# Generating wrapper: mywrapper.sh"
sed -e "s|@MYSLURM_MASTER@|${MYSLURM_MASTER}|g" \
	-e "s|@MYSLURM_USER@|${MYSLURM_USER}|g" \
	-e "s|@MYSLURM_ROOT@|${MYSLURM_ROOT}|g" \
	-e "s|@MYSLURM_CONF_DIR@|${MYSLURM_CONF_DIR}|g" \
	mywrapper.sh.base > mywrapper.sh

chmod a+x mywrapper.sh

###Remove & for interative use!!!
srun -n 9 /home/bsc21/bsc21334/apps/source/DMR/mywrapper.sh &
###

sleep 10

export SLURM_CONF=$SLURM_CONF_FILE
$SLURM_BIN/sinfo

$SLURM_BIN/sbatch -JsergioJob1 -N1 launch.sh &

$SLURM_BIN/squeue
$SLURM_BIN/sinfo

aux=$( $SLURM_BIN/squeue | wc -l );
while [ $aux -gt 1 ]; do
	aux=$( $SLURM_BIN/squeue | wc -l );
	echo "$aux jobs remaining...";
	sleep 10;
done

echo "Finishing...";
$SLURM_BIN/sacct
rm mywrapper.sh

#SLURM_CONF=$SLURM_CONF_FILE

#export PATH=$SLURM_BIN:$SLURM_SBIN:$PATH
#$SLURM_SBIN/slurmctld -cDv  &
#env SLURM_CONF=/home/bsc21/bsc21334/slurm-confdir/slurm.conf mpirun -n $NNODES --hostfile hostfile.txt $SLURM_SBIN/slurmd -f /home/bsc21/bsc21334/slurm-confdir/slurm.conf -cDv &
#$SLURM_BIN/sinfo