DIR	=	/home/bsc21/bsc21334/apps
APP = 	source/DMR
DMRFLAGS = -I$(DIR)/$(APP) -L$(DIR)/$(APP) -ldmr
FLAGS  = -O3 -Wall 
MPIFLAGS    = -I$(DIR)/install/mpich-3.2/include -L$(DIR)/install/mpich-3.2/lib -lmpi
SLURMFLAGS  = -I/home/bsc21/bsc21334/apps/install/slurm/include -L/home/bsc21/bsc21334/apps/install/slurm/lib -lslurm

all:  clean lib sleep

lib: dmr.c
	g++ $(MPIFLAGS) $(SLURMFLAGS) -c -fPIC dmr.c -o dmr.o
	g++ dmr.o -shared -o libdmr.so 

sleep: sleepOf.c
	mpic++ $(MPIFLAGS) $(FLAGS) $(DMRFLAGS) $(SLURMFLAGS) sleepOf.c -o sleepOf

clean:
	rm -f *.out *.o core.* *.err *.so tmp sleepOf hostfile.txt
