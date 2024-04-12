DMRFLAGS        = -I${DMR_PATH} -L${DMR_PATH} -ldmr
FLAGS           = -O3 -Wall
MPIFLAGS    = -I${MPI_PATH}/include -L${MPI_PATH}/lib -lmpi
SLURMFLAGS  = -I${SLURM_ROOT}/include -L${SLURM_ROOT}/lib -lslurm
DLBFLAGS 	= -I${DLB_HOME}/include -L${DLB_HOME}/lib -ldlb_mpi -DTALP

lib: dmr.c
	g++ $(MPIFLAGS) $(SLURMFLAGS) $(DLBFLAGS) -c -fPIC dmr.c -o dmr.o
	g++ dmr.o -shared -o libdmr.so 
	cd slurm-spawn/src/plugins/select/linear && $(MAKE) install

clean:
	rm -f *.out *.o core.* *.err *.so tmp 
