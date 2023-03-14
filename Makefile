DIR			=	/apps/dmr
INSTALL_DIR = $(DIR)
APP 		= DMR
DMRFLAGS 	= -I$(DIR)/$(APP) -L$(DIR)/$(APP) -ldmr
FLAGS  		= -O3 -Wall 
MPIFLAGS    = -I$(INSTALL_DIR)/mpich-3.2/include -L$(INSTALL_DIR)/mpich-3.2/lib -lmpi
SLURMFLAGS  = -I$(INSTALL_DIR)/slurm/include -L$(INSTALL_DIR)/slurm/lib -lslurm

all:  clean lib

lib: dmr.c
	gcc $(MPIFLAGS) $(SLURMFLAGS) -c -fPIC dmr.c -o dmr.o
	gcc dmr.o -shared -o libdmr.so 

clean:
	rm -f *.out *.o core.* *.err *.so tmp 
