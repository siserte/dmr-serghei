DIR			=	/home/bsc21/bsc21334/apps
INSTALL_DIR = $(DIR)/install-mpich
APP 		= source/DMR
DMRFLAGS 	= -I$(DIR)/$(APP) -L$(DIR)/$(APP) -ldmr
FLAGS  		= -O3 -Wall 
MPIFLAGS    = -I$(INSTALL_DIR)/mpich-3.2/include -L$(INSTALL_DIR)/mpich-3.2/lib -lmpi
SLURMFLAGS  = -I$(INSTALL_DIR)/slurm/include -L$(INSTALL_DIR)/slurm/lib -lslurm
DLB_HOME 	= /apps/PM/dlb/git/mpich
DLBFLAGS 	= -I$(DLB_HOME)/include -L$(DLB_HOME)/lib -ldlb -ldlb_mpi

all:  clean lib sleep

lib: dmr.c
	g++ $(MPIFLAGS) $(SLURMFLAGS) $(DLBFLAGS) -c -fPIC dmr.c -o dmr.o
	g++ dmr.o -shared -o libdmr.so 

sleep: sleepOf.c
	mpic++ $(MPIFLAGS) $(FLAGS) $(DMRFLAGS) $(SLURMFLAGS) $(DLBFLAGS) sleepOf.c -o sleepOf

clean:
	rm -f *.out *.o core.* *.err *.so tmp sleepOf hostfile.txt
