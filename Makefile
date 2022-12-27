MPIFLAGS    = -I/home/bsc21/bsc21334/apps/install/mpich-3.2/include -L/home/bsc21/bsc21334/apps/install/mpich-3.2/lib -lmpi
#MPIFLAGS    = -I/apps/INTEL/2017.4/impi/2017.3.196/include64 -L/apps/INTEL/2017.4/impi/2017.3.196/lib64 -lmpi

SLURMFLAGS  = -I/home/bsc21/bsc21334/apps/install/slurm/include -L/home/bsc21/bsc21334/apps/install/slurm/lib -lslurm
NANOSFLAGS  = -I/home/bsc21/bsc21334/apps/install/ompss/include/nanox
FLAGS  = -std=gnu99 -lpthread -pedantic -Wall -Wextra
FLAGS++  = -lpthread -pedantic -Wall -Wextra

DLBFLAGS = -I$(DLB_HOME)/include -L$(DLB_HOME)/lib -ldlb -Wl,-rpath,$(DLB_HOME)/lib

#all: dmr_libso dmr_libso++ 
all: dmr_libso

dmr_libso++: dmr.cpp
	g++ $(FLAGS++) $(NANOSFLAGS) $(MPIFLAGS) $(SLURMFLAGS) -c -fPIC dmr.cpp -o dmr++.o 
	g++ dmr++.o -shared -o libdmr++.so  	

dmr_libso: dmr.c
	gcc $(FLAGS) $(NANOSFLAGS) $(MPIFLAGS) $(SLURMFLAGS) $(DLBFLAGS) -c -fPIC dmr.c -o dmr.o
	gcc dmr.o -shared -o libdmr.so  	

dmr_liba: dmr.c dmr.h
	gcc $(FLAGS) $(NANOSFLAGS) $(MPIFLAGS) $(SLURMFLAGS) -c dmr.c -o dmr.o
	ar rcs libdmr.a dmr.o

clean:
	rm *.so *.o
