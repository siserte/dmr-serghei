DMRFLAGS 	= -I${DMR_PATH} -L${DMR_PATH} -ldmr
FLAGS  		= -O3 -Wall
MPIFLAGS    = -I${MPICH_PATH}/include -L${MPICH_PATH]}/lib -lmpi
SLURMFLAGS  = -I${SLURM_ROOT}/include -L${SLURM_ROOT}/lib -lslurm
DLBFLAGS 	= -I${DLB_HOME}/include -L${DLB_HOME}/lib -ldlb_mpi

sleep: sleepOf.c
	mpic++ $(FLAGS) $(DMRFLAGS) $(SLURMFLAGS) $(DLBFLAGS) sleepOf.c -o sleepOf

clean:
	rm -f *.out *.o core.* *.err *.so tmp hostfile.txt sleepOf
