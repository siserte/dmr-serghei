#include "dmr.h"

void DMR_Send_shrink(double* data, int size, MPI_Comm DMR_INTERCOMM) {
    //printf("(sergio): %s(%s,%d)\n", __FILE__, __func__, __LINE__);
    int my_rank, comm_size, intercomm_size, factor, dst;
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &comm_size);
    MPI_Comm_remote_size(DMR_INTERCOMM, &intercomm_size);
    factor = comm_size / intercomm_size;
    dst = my_rank / factor;
    MPI_Send(data, size, MPI_DOUBLE, dst, 0, DMR_INTERCOMM);
}

void DMR_Recv_shrink(double** data, int *size, MPI_Comm DMR_INTERCOMM) {
    //printf("(sergio): %s(%s,%d)\n", __FILE__, __func__, __LINE__);
    int my_rank, comm_size, parent_size, src, factor, iniPart, i, parent_data_size;
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &comm_size);
    MPI_Comm_remote_size(DMR_INTERCOMM, &parent_size);
    MPI_Status status;
    factor = parent_size / comm_size;
    *data = (double *) malloc((*size) * sizeof (double));
    for (i = 0; i < factor; i++) {
        src = my_rank * factor + i;
        iniPart = parent_data_size * i;
        MPI_Recv((*data) + iniPart, (*size), MPI_DOUBLE, src, 0, DMR_INTERCOMM, &status);
    }
}

void DMR_Send_expand(double *data, int size, MPI_Comm DMR_INTERCOMM) {
    // printf("(sergio): %s(%s,%d): %d\n", __FILE__, __func__, __LINE__, size);
    int my_rank, comm_size, intercomm_size, localSize, factor, dst;
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &comm_size);
    MPI_Comm_remote_size(DMR_INTERCOMM, &intercomm_size);
    factor = intercomm_size / comm_size;
    localSize = size / factor;
    for (int i = 0; i < factor; i++) {
        dst = my_rank * factor + i;
        int iniPart = localSize * i;
        // printf("(sergio): %s(%s,%d): %d send to %d (%d)\n", __FILE__, __func__, __LINE__, my_rank, dst, localSize);
        MPI_Send(data + iniPart, localSize, MPI_DOUBLE, dst, 0, DMR_INTERCOMM);
    }
}

void DMR_Recv_expand(double **data, int *size, MPI_Comm DMR_INTERCOMM) {
    //printf("(sergio): %s(%s,%d): %d\n", __FILE__, __func__, __LINE__, *size);
    int my_rank, comm_size, parent_size, src, factor;
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &comm_size);
    MPI_Comm_remote_size(DMR_INTERCOMM, &parent_size);
    MPI_Status status;
    factor = comm_size / parent_size;
    *data = (double *)malloc((*size) * sizeof(double));
    src = my_rank / factor;
    // printf("(sergio): %s(%s,%d): %d recv from %d (%d)\n", __FILE__, __func__, __LINE__, my_rank, src, *size);
    MPI_Recv(*data, *size, MPI_DOUBLE, src, 0, DMR_INTERCOMM, &status);
}

int DMR_Reconfiguration(char *argv[], MPI_Comm *DMR_INTERCOMM) {
	int world_size, world_rank, name_len;
    MPI_Comm_size(MPI_COMM_WORLD, &world_size);
    MPI_Comm_rank(MPI_COMM_WORLD, &world_rank);
    char processor_name[MPI_MAX_PROCESSOR_NAME];
    MPI_Get_processor_name(processor_name, &name_len);
    int action=0, nc=world_size;

    if (world_rank == 0) {
        //int curr_it = atoi(argv[0]);
        int curr_it = read_state();
        get_action(&action, &nc, curr_it);
        //printf("[%d]-> %s(%s,%d) || Action: %d - From %d to %d processes\n", getpid(), __func__, __FILE__, __LINE__, action, world_size, nc);
    }
    MPI_Bcast(&action, 1, MPI_INT, 0, MPI_COMM_WORLD);
    MPI_Bcast(&nc, 1, MPI_INT, 0, MPI_COMM_WORLD);

    switch (action) {
        case 0:
        {
            break;
        }
        case 1:
        {//expand
    	    //printf("(sergio): %s(%s,%d)\n", __FILE__, __func__, __LINE__);
            int *errcodes = malloc(sizeof(int)*nc);
            MPI_Comm_spawn(argv[0], &argv[1], nc, MPI_INFO_NULL, 0, MPI_COMM_WORLD, DMR_INTERCOMM, errcodes);
            //printf("(sergio): %s(%s,%d)\n", __FILE__, __func__, __LINE__);
	        break;
        }
        case 2:
        {//shrink
            int *errcodes = malloc(sizeof(int)*nc);
            MPI_Comm_spawn(argv[0], &argv[1], nc, MPI_INFO_NULL, 0, MPI_COMM_WORLD, DMR_INTERCOMM, errcodes);
            //nanosShrinkJob(MPI_COMM_WORLD, *nnodes, 1, intercomm, true, NULL, 0, NULL);
            break;
        }
    }
    //printf("[%d/%d](sergio): %s(%s,%d) %lu %d\n", world_rank, world_size, __FILE__, __func__, __LINE__, (unsigned long int) *socketThread, *nnodes);
    return action;
}