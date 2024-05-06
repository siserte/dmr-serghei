#include <stdio.h>
#include <stdlib.h>
#include <assert.h>
#include <unistd.h>
#include <math.h>
#include <string.h>
#include "dmr.h"

#define DURATION 8
#define STEPS 5
#define SIZE 1024
//#define SIZE 131072
//#define SIZE 268435456 // 2^28
// #define SIZE 4294967296 //2^32 ->  MPI_Send(174)................: MPI_Send(buf=0x2af34c9e3860, count=1, dtype=USER<struct>, dest=12, tag=1200, comm=0x84000000) failed

#define BLOCKSIZE 128
#define NBLOCKS SIZE / BLOCKSIZE

void send_shrink(double *data, int size)
{
    // printf("(sergio): %s(%s,%d)\n", __FILE__, __func__, __LINE__);
    int my_rank, comm_size, intercomm_size, factor, dst;
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &comm_size);
    MPI_Comm_remote_size(DMR_INTERCOMM, &intercomm_size);
    factor = comm_size / intercomm_size;
    dst = my_rank / factor;
    int localSize = size / comm_size;
    MPI_Ssend(data, localSize, MPI_DOUBLE, dst, 0, DMR_INTERCOMM);
    // printf("(sergio): %s(%s,%d): %d send to %d (%d)\n", __FILE__, __func__, __LINE__, my_rank, dst, localSize);
}

void recv_shrink(double **data, int size)
{
    // printf("(sergio): %s(%s,%d)\n", __FILE__, __func__, __LINE__);
    int my_rank, comm_size, parent_size, src, factor, iniPart, i;
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &comm_size);
    MPI_Comm_remote_size(DMR_INTERCOMM, &parent_size);
    factor = parent_size / comm_size;
    int localSize = size / comm_size;
    int remoteSize = size / parent_size;
    *data = (double *)malloc(localSize * sizeof(double));
    for (i = 0; i < factor; i++)
    {
        src = my_rank * factor + i;
        iniPart = remoteSize * i;
        MPI_Recv((*data) + iniPart, remoteSize, MPI_DOUBLE, src, 0, DMR_INTERCOMM, MPI_STATUS_IGNORE);
        // printf("(sergio): %s(%s,%d): %d recv from %d (%d)\n", __FILE__, __func__, __LINE__, my_rank, src, remoteSize);
    }
}

void send_expand(double *data, int size)
{
    // printf("(sergio): %s(%s,%d): %d\n", __FILE__, __func__, __LINE__, size);
    int my_rank, comm_size, intercomm_size, factor, dst, iniPart;
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &comm_size);
    MPI_Comm_remote_size(DMR_INTERCOMM, &intercomm_size);
    factor = intercomm_size / comm_size;
    int remoteSize = size / intercomm_size;
    for (int i = 0; i < factor; i++)
    {
        dst = my_rank * factor + i;
        iniPart = remoteSize * i;
        // printf("(sergio): %s(%s,%d): %d send to %d (%d)\n", __FILE__, __func__, __LINE__, my_rank, dst, remoteSize);
        MPI_Ssend(data + iniPart, remoteSize, MPI_DOUBLE, dst, 0, DMR_INTERCOMM);
        // printf("(sergio): %s(%s,%d): %d send to %d (%d)\n", __FILE__, __func__, __LINE__, my_rank, dst, remoteSize);
    }
}

void recv_expand(double **data, int size)
{
    // printf("(sergio): %s(%s,%d): %d\n", __FILE__, __func__, __LINE__, *size);
    int my_rank, comm_size, parent_size, src, factor;
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &comm_size);
    MPI_Comm_remote_size(DMR_INTERCOMM, &parent_size);
    factor = comm_size / parent_size;
    int localSize = size / comm_size;
    (*data) = (double *)malloc(localSize * sizeof(double));
    src = my_rank / factor;
    // printf("(sergio): %s(%s,%d): %d recv from %d (%d)\n", __FILE__, __func__, __LINE__, my_rank, src, localSize);
    MPI_Recv((*data), localSize, MPI_DOUBLE, src, 0, DMR_INTERCOMM, MPI_STATUS_IGNORE);
    // printf("(sergio): %s(%s,%d): %d recv from %d (%d)\n", __FILE__, __func__, __LINE__, my_rank, src, localSize);
}

void initialize_data(double **vector, int world_size, int world_rank)
{
    int size = SIZE / world_size;
    (*vector) = (double *)malloc(size * sizeof(double));
    for (int i = 0; i < size; i++)
    {
        (*vector)[i] = i * 2;
    }
}

void compute(int i, int world_size, int world_rank)
{
    int durStep = DURATION / world_size;
    int bytesStep = SIZE / world_size;
    //if (world_rank == 0)
    //    printf("[%d/%d] COMPUTE: %s(%s,%d) - Step %d doing a sleep of %d seconds (bytes per rank %d)\n", world_rank, world_size, __FILE__, __func__, __LINE__, i, durStep, bytesStep);
    // sleep(durStep);
    sleep(durStep);
}

void finalize(double *vector)
{
    free(vector);
}

// USAGE ./sleepOf
int main(int argc, char **argv)
{
    // printf("(sergio): %s(%s,%d)  USAGE mpirun -n <np> ./sleepOf\n", __FILE__, __func__, __LINE__);
    MPI_Init(&argc, &argv);
    //int provided;
    //MPI_Init_thread(0, 0, MPI_THREAD_MULTIPLE, &provided);

    MPI_Comm appcomm;
    int *appnum, present;
    MPI_Comm_get_attr(MPI_COMM_WORLD, MPI_APPNUM, &appnum, &present);
    if (!present) {
        printf("MPI_APPNUM is not provided!\n");
        MPI_Abort(MPI_COMM_WORLD, 0);
    }
    MPI_Comm_split(MPI_COMM_WORLD, 2, 0, &appcomm);
    int app_size;
    MPI_Comm_size(appcomm, &app_size);
    printf("(sergio): %s(%s,%d)  APP SIZE %d\n", __FILE__, __func__, __LINE__, app_size);

    int world_rank, world_size;
    MPI_Comm_rank(MPI_COMM_WORLD, &world_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &world_size);

    int len;
    char name[MPI_MAX_PROCESSOR_NAME];
    MPI_Get_processor_name(name, &len);
    fflush(stdout);

    double *vector;

    // int STEPS = world_size * 10;
    DMR_INIT(initialize_data(&vector, world_size, world_rank), recv_expand(&vector, SIZE), recv_shrink(&vector, SIZE));
    //DMR_Inhibit_iter(2);
    DMR_Set_parameters(1, 8, 0, 2);
    while (DMR_it < STEPS)
    {
    	printf("(sergio): %s(%s,%d)  %d/%d in %s - Iteration: %d\n", __FILE__, __func__, __LINE__, world_rank, world_size, name, DMR_it);
        compute(DMR_it, world_size, world_rank);
        DMR_RECONFIGURATION(send_expand(vector, SIZE), send_shrink(vector, SIZE));
        DMR_it++;
    }
    DMR_FINALIZE(finalize(vector));
    MPI_Finalize();
    return 0;
}
