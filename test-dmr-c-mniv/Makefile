DIR			=	${DMR_PATH}
DMRFLAGS 	= -I$(DIR) -L$(DIR) -ldmr
FLAGS  		= -O3 -Wall 
MPIFLAGS    = -I/apps/dmr/mpich-3.2/include -L/apps/dmr/mpich-3.2/lib -lmpi
SLURMFLAGS  = -I$(DIR)/slurm-install/include -L$(DIR)/slurm-install/lib -lslurm

all:  clean sleep

sleep: sleepOf.c
	mpicc $(FLAGS) $(DMRFLAGS) $(SLURMFLAGS) sleepOf.c -o sleepOf

clean:
	rm -f *.out *.o core.* *.err *.so tmp sleepOf hostfile.txt
