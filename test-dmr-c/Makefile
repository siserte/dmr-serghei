DMRFLAGS 	= -I${DMR_PATH} -L${DMR_PATH} -ldmr
FLAGS  		= -O3 -Wall
MPIFLAGS    = -I${MPI_PATH}/include -L${MPI_PATH]}/lib -lmpi
SLURMFLAGS  = -I${SLURM_ROOT}/include -L${SLURM_ROOT}/lib -lslurm
DLBFLAGS 	= -I${DLB_HOME}/include -L${DLB_HOME}/lib -ldlb_mpi

all: sleep sleep_coupled

sleep: sleepOf.c
	mpic++ $(FLAGS) $(DMRFLAGS) $(SLURMFLAGS) $(DLBFLAGS) sleepOf.c -o sleepOf

sleep_coupled: sleepOf_coupled.c
	mpic++ $(FLAGS) $(DMRFLAGS) $(SLURMFLAGS) $(DLBFLAGS) sleepOf_coupled.c -o sleepOf_coupled

clean:
	rm -f *.out *.o core.* *.err *.so tmp hostfile.txt sleepOf sleepOf_coupled
