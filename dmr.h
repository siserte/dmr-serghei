#include <stdio.h>
#include <stdlib.h>
#include "mpi.h"
#include <unistd.h>
#include "slurm/slurm.h"
#include <string>
#include <vector>
#include <sys/types.h>
#include <signal.h>
#include <iostream>
#include <netdb.h>
#include <strings.h>
#include <string.h>

#include "dlb_talp.h"
#include "dlb.h"

#define STR_SIZE 2048    /**< @brief Standard size for strings. **/
#define PORT 8262        /**< @brief Communication port for sockets when shrinking. */
#undef SO_REUSEPORT      /**< @brief Clear the macro because it may be already defined. */
#define SO_REUSEPORT 256 /**< @brief Number of connections accepted by the sockets. */
#define DMR_TAG 7282

/**
 * @brief Struct to send/receive information with Slurm.
 */
typedef struct select_jobinfo
{
    uint32_t job_id;         /**< @brief IN Job identifier. */
    uint32_t action;         /**< @brief OUT Action identifier. */
    uint32_t min;            /**< @brief IN Minimum number of processes. */
    uint32_t max;            /**< @brief IN Maximum number of processes. */
    uint32_t preference;     /**< @brief IN Preferred number of processes. */
    uint32_t step;           /**< @brief IN Multiple of number of processes. */
    uint32_t currentNodes;   /**< @brief IN Current number or processes. */
    uint32_t resultantNodes; /**< @brief OUT Resultant number of processes. */
    char hostlist[STR_SIZE]; /**< @brief IN List of hosts currently allocated. This is used to select the manager host for shrinking. */
    int64_t talp_etime;
	float talp_pe;
	float talp_lb;
} _dmr_slurm_jobinfo_t;

#define DMR_INIT(DMR_initialize)                                                             \
    {                                                                                        \
        MPI_Comm_size(MPI_COMM_WORLD, &DMR_comm_size);                                       \
        MPI_Comm_rank(MPI_COMM_WORLD, &DMR_comm_rank);                                       \
        MPI_Comm_get_parent(&DMR_INTERCOMM);                                                 \
        if (DMR_INTERCOMM != MPI_COMM_NULL)                                                  \
        {                                                                                    \
            if (DMR_comm_rank == 0)                                                          \
                MPI_Recv(&DMR_it, 1, MPI_INT, 0, DMR_TAG, DMR_INTERCOMM, MPI_STATUS_IGNORE); \
            MPI_Bcast(&DMR_it, 1, MPI_INT, 0, MPI_COMM_WORLD);                               \
            MPI_Comm_remote_size(DMR_INTERCOMM, &DMR_parent_size);                           \
            if (DMR_comm_size > DMR_parent_size)                                             \
                DMR_Recv_expand(&vector, SIZE, DMR_INTERCOMM);                               \
            else                                                                             \
                DMR_Recv_shrink(&vector, SIZE, DMR_INTERCOMM);                               \
            MPI_Comm_disconnect(&DMR_INTERCOMM);                                             \
        }                                                                                    \
        else                                                                                 \
        {                                                                                    \
            DMR_it = 0;                                                                      \
            DMR_initialize;                                                                  \
        }                                                                                    \
    }

#define DMR_RECONFIGURATION()                                                                                                                                                   \
    {                                                                                                                                                                           \
        DMR_action = DMR_Reconfiguration(argv, DMR_min, DMR_max, DMR_step, DMR_pref, &DMR_nprocs, &DMR_INTERCOMM, &DMR_socketThread, &DMR_managementHost, &DMR_dependentJobId); \
        if (DMR_action > 0 && DMR_comm_rank == 0)                                                                                                                               \
            MPI_Ssend(&DMR_it, 1, MPI_INT, 0, DMR_TAG, DMR_INTERCOMM);                                                                                                          \
        if (DMR_action == 1)                                                                                                                                                    \
            DMR_Send_expand(vector, SIZE, DMR_INTERCOMM);                                                                                                                       \
        else if (DMR_action == 2)                                                                                                                                               \
            DMR_Send_shrink(vector, SIZE, DMR_INTERCOMM);                                                                                                                       \
        DMR_Detach(DMR_action, DMR_nprocs, DMR_managementHost, DMR_dependentJobId, DMR_socketThread);                                                                           \
    }

#define DMR_FINALIZE() \
    {                  \
    }

int get_action(int *action, int *nc, int it)
{
    if (it % 3 == 1)
    {
        if ((*nc) == 128)
        { // shrink
            *action = 2;
            //*nc = *nc/2;
            *nc = 1;
        }
        else
        { // expand
            *action = 1;
            *nc = *nc * 2;
        }
    }
    return 0;
}

// Return a comma-separated string of the first "counter" hosts.
void readableHostlistTruncated(char *nameExp, char *readableNames, int counter)
{
    int cnt = 0;
    hostlist_t hl = slurm_hostlist_create(nameExp);
    char *host = slurm_hostlist_shift(hl);
    sprintf(readableNames, "%s", host);
    host = slurm_hostlist_shift(hl);
    while (cnt < counter - 1 && host != NULL)
    {
        sprintf(readableNames, "%s,%s", readableNames, host);
        host = slurm_hostlist_shift(hl);
        cnt++;
    }
    slurm_hostlist_destroy(hl);
}

void readableHostlist(char *nameExp, char *readableNames)
{
    hostlist_t hl = slurm_hostlist_create(nameExp);
    char *host = slurm_hostlist_shift(hl);
    sprintf(readableNames, "%s", host);
    host = slurm_hostlist_shift(hl);
    while (host != NULL)
    {

        sprintf(readableNames, "%s,%s", readableNames, host);
        host = slurm_hostlist_shift(hl);
    }
    slurm_hostlist_destroy(hl);
}

void SLURMbuildHostLists(hostlist_t hl, std::vector<std::string> &tokensParams, std::vector<std::string> &tokensHost, std::vector<int> &hostInstances)
{
    std::string params = "none";

    char *host = slurm_hostlist_shift(hl);

    while (host != NULL)
    {
        hostInstances.push_back(1);
        tokensHost.push_back(host);
        tokensParams.push_back(params);
        host = slurm_hostlist_shift(hl);
    }
}

void talp_print(dlb_pop_metrics_t *pop_metrics, int rank, int size)
{
    printf(
        "[%d/%d]: %s(%s,%d) "
        "name: %s\n"
        "total_cpus: %d\n"
        "total_nodes: %d\n"
        "elapsed_time: %" PRId64 "\n"
        "elapsed_useful: %" PRId64 "\n"
        "app_sum_useful: %" PRId64 "\n"
        "node_sum_useful: %" PRId64 "\n"
        "parallel_efficiency: %f\n"
        "communication_efficiency: %f\n"
        "lb: %f\n"
        "lb_in: %f\n"
        "lb_out: %f\n"
        "-------------------------------------------\n",
        rank, size, __FILE__, __func__, __LINE__,
        pop_metrics->name,
        pop_metrics->total_cpus,
        pop_metrics->total_nodes,
        pop_metrics->elapsed_time,
        pop_metrics->elapsed_useful,
        pop_metrics->app_sum_useful,
        pop_metrics->node_sum_useful,
        pop_metrics->parallel_efficiency,
        pop_metrics->communication_efficiency,
        pop_metrics->lb,
        pop_metrics->lb_in,
        pop_metrics->lb_out);
}

MPI_Comm DMR_INTERCOMM;
int DMR_comm_size, DMR_comm_rank, DMR_parent_size, DMR_it, DMR_action, DMR_nprocs, DMR_dependentJobId;
char *DMR_managementHost;
pthread_t DMR_socketThread;
int DMR_min = 1, DMR_max = 8, DMR_step = 2, DMR_pref = 0;
int DMR_Reconfiguration(char *argv[], int min, int max, int step, int pref, int *nnodes, MPI_Comm *intercomm,
                        pthread_t *socketThread, char **managementHost, int *dependentJobId);
void DMR_Detach(int action, int currNodes, char *managementHost, int dependentJobId, pthread_t socketThread);
void DMR_Send_expand(double *data, int size, MPI_Comm DMR_INTERCOM);
void DMR_Recv_expand(double **data, int size, MPI_Comm DMR_INTERCOM);
void DMR_Send_shrink(double *data, int size, MPI_Comm DMR_INTERCOM);
void DMR_Recv_shrink(double **data, int size, MPI_Comm DMR_INTERCOM);