DMRFLAGS        = -I${DMR_PATH} -L${DMR_PATH} -ldmr
FLAGS           = -O3 -Wall
MPIFLAGS    = -I/apps/dmr/mpich-3.2/include -L/apps/dmr/mpich-3.2/lib -lmpi
SLURMFLAGS  = -I${DMR_PATH}/slurm-install/include -L${DMR_PATH}/slurm-install/lib -lslurm

lib: dmr.c
	g++ $(MPIFLAGS) $(SLURMFLAGS) -c -fPIC dmr.c -o dmr.o
	g++ dmr.o -shared -o libdmr.so 

clean:
	rm -f *.out *.o core.* *.err *.so tmp 
