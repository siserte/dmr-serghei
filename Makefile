INSTALL_DIR = /opt/hpc/install
APP 		= /opt/hpc/build/dmr-alya
DMRFLAGS 	= -I$(APP) -L$(APP) -ldmr
FLAGS  		= -O3 -Wall 
MPIFLAGS    = -I$(INSTALL_DIR)/mpich-3.2/include -L$(INSTALL_DIR)/mpich-3.2/lib -lmpi
SLURMFLAGS  = -I$(INSTALL_DIR)/slurm-dmr/include -L$(INSTALL_DIR)/slurm-dmr/lib -lslurm

all:  clean lib

lib: dmr.c
	gcc $(MPIFLAGS) $(SLURMFLAGS) -c -fPIC dmr.c -o dmr.o
	gcc dmr.o -shared -o libdmr.so 

clean:
	rm -f *.out *.o core.* *.err *.so tmp sleepOf hostfile.txt
