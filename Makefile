DMRFLAGS        = -I${DMR_PATH} -L${DMR_PATH} -ldmr
FLAGS           = -O3 -Wall
MPIFLAGS    = -I/apps/dmr/mpich-3.2/include -L/apps/dmr/mpich-3.2/lib -lmpi
SLURMFLAGS  = -I${DMR_PATH}/slurm-install/include -L${DMR_PATH}/slurm-install/lib -lslurm
DLB_HOME 	= /apps/PM/dlb/git/mpich
DLBFLAGS 	= -I$(DLB_HOME)/include -L$(DLB_HOME)/lib -ldlb_mpi

lib: dmr.c
	g++ $(MPIFLAGS) $(SLURMFLAGS) $(DLBFLAGS) -c -fPIC dmr.c -o dmr.o
	g++ dmr.o -shared -o libdmr.so 
	cd slurm-spawn/src/plugins/select/linear && $(MAKE) install

clean:
	rm -f *.out *.o core.* *.err *.so tmp 
