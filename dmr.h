#include <stdio.h>
#include <stdlib.h>
#include "mpi.h"
#include <unistd.h>
#include "slurm/slurm.h"

#define DMR_filename "tmp"

#define DMR_RECONFIGURATION(DMR_ts, DMR_initialize, DMR_compute) {\
    int DMR_comm_size, DMR_parent_size, DMR_it, DMR_action;\
    MPI_Comm DMR_INTERCOMM;\
    if (access(DMR_filename, F_OK) == 0) {\
        DMR_it = read_state();\
    } else { \
        DMR_it = 0;\
        DMR_initialize;\
    }\
    MPI_Comm_size(MPI_COMM_WORLD, &DMR_comm_size);\
    MPI_Comm_get_parent(&DMR_INTERCOMM);\
    if (DMR_INTERCOMM != MPI_COMM_NULL) {\
        MPI_Comm_remote_size(DMR_INTERCOMM, &DMR_parent_size);\
        if (DMR_comm_size > DMR_parent_size) DMR_Recv_expand(&vector, &localSize, DMR_INTERCOMM);\
        else DMR_Recv_shrink(&vector, &localSize, DMR_INTERCOMM);\
        MPI_Comm_disconnect(&DMR_INTERCOMM);\
    }\
    for (int i = DMR_it; i < DMR_ts; i++){\
        DMR_compute;\
        if(world_rank == 0){\
            save_state(i);\
        }\
        DMR_action = DMR_Reconfiguration(argv, &DMR_INTERCOMM);\
        if (DMR_action){\
            if (DMR_action == 1) DMR_Send_expand(vector, localSize, DMR_INTERCOMM);\
            else if (DMR_action == 2) DMR_Send_shrink(vector, localSize, DMR_INTERCOMM);\
            MPI_Barrier(MPI_COMM_WORLD);\
            exit(0);\
        }\
    }\
    if (world_rank == 0) remove(DMR_filename);\
}\

int read_state(){
    int i;
    FILE *DMR_file = fopen (DMR_filename, "r");
    fscanf(DMR_file, "%d", &i);
    fclose(DMR_file);
    return(i);
}

void save_state(int i){
    FILE *DMR_file = fopen (DMR_filename, "w");
    fprintf(DMR_file, "%d", i+1);
    fclose(DMR_file);
}

int get_action(int *action, int *nc, int it){
    if (it%3==1){
        if ((*nc)==128) {//shrink
            *action = 2;
            //*nc = *nc/2;
            *nc=1;    
        } else { //expand
            *action = 1;
            *nc = *nc*2;
        }
    }
    return 0;
}

MPI_Comm DMR_INTERCOMM;

int DMR_Reconfiguration(char *argv[], MPI_Comm *DMR_INTERCOMM);
void DMR_Send_expand(double *data, int size, MPI_Comm DMR_INTERCOM);
void DMR_Recv_expand(double **data, int *size, MPI_Comm DMR_INTERCOM);
void DMR_Send_shrink(double *data, int size, MPI_Comm DMR_INTERCOM);
void DMR_Recv_shrink(double **data, int *size, MPI_Comm DMR_INTERCOM);