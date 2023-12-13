DMRFLAGS 	= -I${DMR_PATH} -L${DMR_PATH} -ldmr
FLAGS  		= -O3 -Wall
MPIFLAGS    = -I/apps/dmr/mpich-3.2/include -L/apps/dmr/mpich-3.2/lib -lmpi
SLURMFLAGS  = -I${DMR_PATH}/slurm-install/include -L${DMR_PATH}/slurm-install/lib -lslurm

sleep: sleepOf.c
	mpic++ $(FLAGS) $(DMRFLAGS) $(SLURMFLAGS) sleepOf.c -o sleepOf

clean:
	rm -f *.out *.o core.* *.err *.so tmp hostfile.txt sleepOf
