#include "dmr.h"

void DMR_Send_shrink(double *data, int size, MPI_Comm DMR_INTERCOMM)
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

void DMR_Recv_shrink(double **data, int size, MPI_Comm DMR_INTERCOMM)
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

void DMR_Send_expand(double *data, int size, MPI_Comm DMR_INTERCOMM)
{
    // printf("(sergio): %s(%s,%d): %d\n", __FILE__, __func__, __LINE__, size);
    int my_rank, comm_size, intercomm_size, factor, dst, iniPart;
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &comm_size);
    MPI_Comm_remote_size(DMR_INTERCOMM, &intercomm_size);
    factor = intercomm_size / comm_size;
    int localSize = size / comm_size;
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

void DMR_Recv_expand(double **data, int size, MPI_Comm DMR_INTERCOMM)
{
    // printf("(sergio): %s(%s,%d): %d\n", __FILE__, __func__, __LINE__, *size);
    int my_rank, comm_size, parent_size, src, factor;
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);
    MPI_Comm_size(MPI_COMM_WORLD, &comm_size);
    MPI_Comm_remote_size(DMR_INTERCOMM, &parent_size);
    factor = comm_size / parent_size;
    int localSize = size / comm_size;
    int remoteSize = size / parent_size;
    (*data) = (double *)malloc(localSize * sizeof(double));
    src = my_rank / factor;
    // printf("(sergio): %s(%s,%d): %d recv from %d (%d)\n", __FILE__, __func__, __LINE__, my_rank, src, localSize);
    MPI_Recv((*data), localSize, MPI_DOUBLE, src, 0, DMR_INTERCOMM, MPI_STATUS_IGNORE);
    // printf("(sergio): %s(%s,%d): %d recv from %d (%d)\n", __FILE__, __func__, __LINE__, my_rank, src, localSize);
}

void DMR_Detach(int action, int currNodes, char *managementHost, int dependentJobId, pthread_t socketThread)
{
    int world_size, world_rank, name_len;
    MPI_Comm_size(MPI_COMM_WORLD, &world_size);
    MPI_Comm_rank(MPI_COMM_WORLD, &world_rank);
    char processor_name[MPI_MAX_PROCESSOR_NAME];
    MPI_Get_processor_name(processor_name, &name_len);

    MPI_Barrier(MPI_COMM_WORLD);

    if (action > 0)
    {
        switch (action)
        {
        case 1:
        {
            break;
        }
        case 2:
        {
            // printf("(sergio)[%d]: %s(%s,%d) - proc: %s world: %d - current: %d - %s\n", getpid(), __FILE__, __func__, __LINE__, processor_name, world_rank, currNodes, managementHost);
            if (world_rank >= currNodes)
            {
                pid_t pid = fork();
                if (pid == -1)
                {
                    fprintf(stderr, "Fork error\n");
                    exit(-1);
                }
                else if (pid == 0)
                { // forked processes in the rest of the ranks are clients
                    // printf("\t(sergio): %s(%s,%d) - %s %d\n", __FILE__, __func__, __LINE__, processor_name, world_rank);
                    int sockfd;
                    struct sockaddr_in serv_addr;
                    struct hostent *server;
                    sockfd = socket(AF_INET, SOCK_STREAM, 0);
                    if (sockfd < 0)
                    {
                        printf("ERROR opening socket");
                        exit(-1);
                    }
                    server = gethostbyname(managementHost); // managementHost);
                    if (server == NULL)
                    {
                        fprintf(stderr, "ERROR, no such host (%s)\n", managementHost);
                        exit(-1);
                    }
                    bzero((char *)&serv_addr, sizeof(serv_addr));
                    // memset(&serv_addr, '\0', sizeof(serv_addr));
                    serv_addr.sin_family = AF_INET;
                    bcopy((char *)server->h_addr, (char *)&serv_addr.sin_addr.s_addr, server->h_length);
                    serv_addr.sin_port = htons(PORT);
                    while (getppid() != 1)
                    {
                        // printf("\t(sergio): %s(%s,%d) - %s %d - pid %d, ppid %d\n", __FILE__, __func__, __LINE__, processor_name, world_rank, getpid(), getppid());
                        sleep(1);
                    }
                    // printf("Before connecting from %s to %s - Socket: %d, size: %lu\n", processor_name, managementHost, sockfd, sizeof(serv_addr));
                    //  printf("PID: %d [%d/%d] PPID: %d - Before connecting From %s to %s (on socket %d - %lu len - (fam %i, addr %d, port %i)\n", getpid(), world_rank, world_size, getppid(), processor_name, _managementHost, sockfd, sizeof (serv_addr), serv_addr.sin_family, serv_addr.sin_addr.s_addr, serv_addr.sin_port);
                    int newconnect = connect(sockfd, (struct sockaddr *)&serv_addr, sizeof(serv_addr));
                    // printf("PID: %d [%d/%d] PPID: %d - After connecting (return %d) From %s to %s (on socket %d - %lu len - (fam %i, addr %d, port %i)\n", getpid(), world_rank, world_size, getppid(), newconnect, processor_name, managementHost, sockfd, sizeof(serv_addr), serv_addr.sin_family, serv_addr.sin_addr.s_addr, serv_addr.sin_port);
                    if (newconnect < 0)
                    {
                        fprintf(stderr, "PID: %d [%d/%d] ERROR connecting (return %d) From %s to %s (on socket %d - %lu len - (fam %i, addr %d, port %i)", getpid(), world_rank, world_size, newconnect, processor_name, managementHost, sockfd, sizeof(serv_addr), serv_addr.sin_family, serv_addr.sin_addr.s_addr, serv_addr.sin_port);
                        exit(-1);
                    }
                    // printf("After connecting from %s to %s - Socket: %d, size: %lu\n", processor_name, managementHost, sockfd, sizeof(serv_addr));
                    close(sockfd);
                    _exit(0);
                }
            }
            else if (world_rank == 0)
            {
                pthread_join(socketThread, NULL);
                job_desc_msg_t job_update;
                slurm_init_job_desc_msg(&job_update);
                job_update.job_id = dependentJobId;
                job_update.min_nodes = currNodes;
                // printf("¿?¿?¿?¿?¿?[%d/%d] Deallocate last %d hosts (expand job %d, min_nodes %d)\n", world_rank, world_size, world_size - currNodes, job_update.job_id, job_update.min_nodes);
                sleep(1); // auxiliary wait for marenostrum (con 2 segundos funciona bien)
                slurm_update_job(&job_update);
                // printf("¿?¿?¿?¿?¿?[%d/%d] finish update\n", world_rank, world_size);
            }
        }
        }
        // printf("### [%d]-> %s(%s,%d) || Exiting... rank %d/%d from %s\n", getpid(), __func__, __FILE__, __LINE__, world_rank, world_size, processor_name);
        exit(0);
    }
}

/**
 * @brief Pthread function for synchronizing processes using sockets during a
 * shrink action. When shrinking Slurm kill all job's processes, so that, the
 * runtime must wait for the processes being terminated before Slurm's cleanup.
 * Processes in nodes to be deallocated, must be ended. The thread in charge of
 * that operation will wait for the all its sockets acceptance.
 * @param n_deallocs Number of processes that must connect to the created
 * sockets (processes in the deallocated nodes).
 * @see dmr_reconfiguration
 */
void *listener(void *n_deallocs)
{
    int world_size, world_rank;
    MPI_Comm_size(MPI_COMM_WORLD, &world_size);
    MPI_Comm_rank(MPI_COMM_WORLD, &world_rank);
    int sockfd;
    socklen_t clilen;
    struct sockaddr_in serv_addr, cli_addr;
    int n = *((int *)n_deallocs);

    sockfd = socket(AF_INET, SOCK_STREAM, 0);
    if (sockfd < 0)
    {
        fprintf(stderr, "ERROR opening socket");
        exit(-1);
    }
    int option = 1;
    setsockopt(sockfd, SOL_SOCKET, (SO_REUSEPORT | SO_REUSEADDR), (char *)&option, sizeof(option));
    bzero((char *)&serv_addr, sizeof(serv_addr));
    serv_addr.sin_family = AF_INET;
    serv_addr.sin_addr.s_addr = INADDR_ANY;
    serv_addr.sin_port = htons(PORT);
    if (bind(sockfd, (struct sockaddr *)&serv_addr, sizeof(serv_addr)) < 0)
    {
        fprintf(stderr, "ERROR binding socket");
        exit(-1);
    }
    if (listen(sockfd, n) < 0)
    {
        fprintf(stderr, "ERROR listening socket");
        exit(-1);
    }

    clilen = sizeof(cli_addr);
    int cnt = 0;
    while (cnt < n)
    {
        // printf("(sergio): %s(%s,%d) - start accept %d/%d on socket %d (%i len - (fam %i, addr %i, port %i)\n", __FILE__, __func__, __LINE__, cnt + 1, n, sockfd, clilen, serv_addr.sin_family, serv_addr.sin_addr.s_addr, serv_addr.sin_port);
        int newsockfd = accept(sockfd, (struct sockaddr *)&cli_addr, &clilen);
        // printf("(sergio): %s(%s,%d) - end accept (return %d) %d/%d on socket %d (%i len - (fam %i, addr %i, port %i)\n", __FILE__, __func__, __LINE__, newsockfd, cnt + 1, n, sockfd, clilen, serv_addr.sin_family, serv_addr.sin_addr.s_addr, serv_addr.sin_port);
        if (newsockfd < 0)
        {
            fprintf(stderr, "PID: %d [%d/%d] ERROR accepting (return %d)", getpid(), world_rank, world_size, newsockfd);
            exit(-1);
        }
        cnt++;
    }

    return 0;
}

int DMR_Reconfiguration(char *argv[], int min, int max, int step, int pref, int *nc, MPI_Comm *intercomm,
                        pthread_t *socketThread, char **managementHost, int *dependentJobId)
{
    int world_size, world_rank, name_len;
    MPI_Comm_size(MPI_COMM_WORLD, &world_size);
    MPI_Comm_rank(MPI_COMM_WORLD, &world_rank);
    char processor_name[MPI_MAX_PROCESSOR_NAME];
    MPI_Get_processor_name(processor_name, &name_len);
    std::vector<int> hostInstances;
    std::vector<std::string> tokensParams;
    std::vector<std::string> tokensHost;
    int action = 0, counter = 0;

    dlb_pop_metrics_t pop_metrics = {};
    //printf("(sergio): %s(%s,%d) \n", __FILE__, __func__, __LINE__);
    int err = DLB_TALP_CollectPOPMetrics(DLB_MPI_REGION, &pop_metrics);
    //printf("(sergio): %s(%s,%d) \n", __FILE__, __func__, __LINE__);

    if (world_rank == 0)
    {
        char *pID = getenv("SLURM_JOBID");
        uint32_t procID = atoi(pID);
        *dependentJobId = procID;
        job_info_msg_t *MasterInfo;
        slurm_load_job(&MasterInfo, procID, 0);
        // Waiting for stabilisation version without sincronous sockets
        while (world_size != (int)MasterInfo->job_array->num_nodes)
        {
            printf("waiting for stabilization... (current %d - slurm %d)\n", world_size, MasterInfo->job_array->num_nodes);
            sleep(5);
            slurm_free_job_info_msg(MasterInfo);
            slurm_load_job(&MasterInfo, procID, 0);
        }
        
        if (err == DLB_SUCCESS){
            talp_print(&pop_metrics, world_rank, world_size);
       		printf("(sergio): %s(%s,%d) TALP: elapsed time %f, parallel efficiency %f, load balance %f\n", __FILE__, __func__, __LINE__, pop_metrics.elapsed_time, pop_metrics.parallel_efficiency, pop_metrics.lb);
        }else{
            fprintf(stderr, "ERROR collecting POP metrics (errcode %d)\n", err);
        }

        // Slurm chooses the action in the selection policy
        _dmr_slurm_jobinfo_t *jobinfo = (_dmr_slurm_jobinfo_t *)malloc(sizeof(_dmr_slurm_jobinfo_t));
        MasterInfo->job_array->select_jobinfo->data = jobinfo;
        jobinfo->job_id = (uint32_t)procID;
        jobinfo->min = (uint32_t)min;
        jobinfo->max = (uint32_t)max;
        jobinfo->preference = (uint32_t)pref;
        jobinfo->step = (uint32_t)step;
        jobinfo->currentNodes = (uint32_t)world_size;
        jobinfo->talp_etime = (int64_t)pop_metrics.elapsed_time;
        jobinfo->talp_pe = (float)pop_metrics.parallel_efficiency;
        jobinfo->talp_lb = (float)pop_metrics.lb;
        slurm_get_select_jobinfo(MasterInfo->job_array->select_jobinfo, SELECT_JOBDATA_ACTION, NULL);

        action = jobinfo->action;
        *nc = jobinfo->resultantNodes;

        printf("[%d]-> %s(%s,%d) || Action: %d to result in %d nodes - Current nodes %d, while in slurm %d\n", getpid(), __func__, __FILE__, __LINE__, jobinfo->action, jobinfo->resultantNodes, world_size, MasterInfo->job_array->num_nodes);

        if (action == 2)
        {
            *socketThread = (pthread_t)0;
            *managementHost = (char *)malloc(sizeof(char) * MPI_MAX_PROCESSOR_NAME);
            strcpy(*managementHost, processor_name);
        }

        free(jobinfo);
        slurm_free_job_info_msg(MasterInfo);

        switch (action)
        {
        case 0:
        {
            break;
        }
        case 1:
        { // expand
            job_desc_msg_t job_desc;
            job_info_msg_t *jobAux;
            resource_allocation_response_msg_t *slurm_alloc_msg_ptr;
            slurm_init_job_desc_msg(&job_desc);
            job_desc.name = (char *)"resizer";
            job_desc.dependency = (char *)malloc(sizeof(char) * 64);
            sprintf(job_desc.dependency, (char *)"expand:%d", *dependentJobId);
            job_desc.user_id = getuid();
            job_desc.priority = 1000000;
            job_desc.min_nodes = *nc - world_size;

            if (slurm_allocate_resources(&job_desc, &slurm_alloc_msg_ptr))
            {
                slurm_perror((char *)"slurm_allocate_resources error (DMRCheckStatus)");
                exit(1);
            }
            free(job_desc.dependency);
            *dependentJobId = slurm_alloc_msg_ptr->job_id;
            if (slurm_alloc_msg_ptr->node_list == NULL)
            {
                slurm_load_job(&jobAux, *dependentJobId, 0);
                // printf("(sergio): %s(%s,%d) - %d %s\n", __FILE__, __func__, __LINE__, dependentJobId, jobAux->job_array->nodes);
                while (jobAux->job_array->nodes == NULL)
                {
                    slurm_free_job_info_msg(jobAux);
                    printf("Waiting for backfilling (check sinfo or priorities)\n");
                    counter++;
                    sleep(5);
                    if (counter == 10)
                    {
                        printf("Backfilling not completed\n");
                        action = 0;
                        slurm_kill_job(*dependentJobId, SIGKILL, 0);
                        slurm_free_resource_allocation_response_msg(slurm_alloc_msg_ptr);
                        *dependentJobId = -1;
                        break;
                    }
                    slurm_load_job(&jobAux, *dependentJobId, 0);
                }
                if (action != 0)
                    slurm_free_job_info_msg(jobAux);
            }
            break;
        }
        case 2:
        { // shrink
            int n = world_size - *nc;
            // printf("(sergio)[%d]: %s(%s,%d) - %d %d %d\n", getpid(), __FILE__, __func__, __LINE__, world_size, *nnodes, n);
            if (pthread_create(socketThread, NULL, listener, (void *)&n) < 0)
            {
                fprintf(stderr, "could not create thread");
                exit(-1);
            }
            break;
        }
        }
    }
    MPI_Bcast(&action, 1, MPI_INT, 0, MPI_COMM_WORLD);
    MPI_Bcast(nc, 1, MPI_INT, 0, MPI_COMM_WORLD);
    if (action == 2)
    {
        if (world_rank > 0)
            *managementHost = (char *)malloc(sizeof(char) * MPI_MAX_PROCESSOR_NAME);
        MPI_Bcast(*managementHost, MPI_MAX_PROCESSOR_NAME, MPI_CHAR, 0, MPI_COMM_WORLD);
    }
    int *errcodes = (int *)malloc(sizeof(int) * (*nc));

    if (action > 0)
    {
        job_desc_msg_t job_update;
        job_info_msg_t *MasterInfo, *ExpandInfo;
        char *jID = getenv("SLURM_JOBID");
        uint32_t jobID = atoi(jID);
        char *finalNodelist = (char *)malloc(sizeof(char) * STR_SIZE);

        if (world_rank == 0)
        {
            if (action == 1)
            {
                // printf("@@@[%d]-> %s(%s,%d)\n", getpid(), __func__, __FILE__, __LINE__);
                slurm_load_job(&MasterInfo, jobID, 0);
                if (MasterInfo == NULL || MasterInfo->record_count == 0)
                {
                    slurm_perror((char *)"%%%%%% No info %%%%%%");
                    exit(1);
                }
                slurm_load_job(&ExpandInfo, *dependentJobId, 0);
                if (ExpandInfo == NULL || ExpandInfo->record_count == 0)
                {
                    slurm_perror((char *)"%%%%%% No info %%%%%%");
                    exit(1);
                }

                char currHostnames[STR_SIZE], appendHostnames[STR_SIZE];
                readableHostlist(MasterInfo->job_array[0].nodes, currHostnames);
                readableHostlist(ExpandInfo->job_array[0].nodes, appendHostnames);
                sprintf(finalNodelist, "%s,%s", currHostnames, appendHostnames);
                slurm_free_job_info_msg(ExpandInfo);
                slurm_free_job_info_msg(MasterInfo);

                //$ scontrol update jobid=$SLURM_JOBID NumNodes=0
                slurm_init_job_desc_msg(&job_update);
                job_update.job_id = *dependentJobId;
                job_update.min_nodes = 0;
                if (slurm_update_job(&job_update))
                {
                    slurm_perror((char *)"slurm_update_job error");
                    exit(1);
                }
                // exit
                if (slurm_kill_job(*dependentJobId, SIGKILL, 0))
                {
                    slurm_perror((char *)"slurm_kill_job error");
                    exit(1);
                }
                //$ scontrol update jobid=$SLURM_JOBID NumNodes=ALL
                // printf("[%d]-> %s(%s,%d) || %d\n", getpid(), __func__, __FILE__, __LINE__, job.min_nodes);
                slurm_init_job_desc_msg(&job_update);
                job_update.job_id = jobID;
                job_update.min_nodes = INFINITE;
                if (slurm_update_job(&job_update))
                {
                    slurm_perror((char *)"slurm_update_job error");
                    exit(1);
                }
                // printf("(sergio): %s(%s,%d) %s\n", __FILE__, __func__, __LINE__, finalNodelist);
            }
            else if (action == 2)
            {
                slurm_load_job(&MasterInfo, jobID, 0);
                if (MasterInfo == NULL || MasterInfo->record_count == 0)
                {
                    slurm_perror((char *)"%%%%%% No info %%%%%%");
                    exit(1);
                }
                readableHostlistTruncated(MasterInfo->job_array[0].nodes, finalNodelist, *nc);
                // printf("[%d]-> %s(%s,%d) || %s - %s\n", getpid(), __func__, __FILE__, __LINE__, finalNodelist, MasterInfo->job_array[0].nodes);
                slurm_free_job_info_msg(MasterInfo);
            }
        }

        MPI_Bcast(finalNodelist, STR_SIZE + 1, MPI_CHAR, 0, MPI_COMM_WORLD);

        hostlist_t hl = slurm_hostlist_create(finalNodelist);
        SLURMbuildHostLists(hl, tokensParams, tokensHost, hostInstances);
        slurm_hostlist_destroy(hl);

        std::vector<char *> commands(*nc, argv[0]);
        std::vector<int> num_processes(*nc, 1);
        std::vector<char **> argvs(*nc);
        MPI_Info *host_info = (MPI_Info *)malloc(sizeof(MPI_Info) * (*nc));
        std::string host;

        for (int i = 0; i < (*nc); i++)
        {
            MPI_Info_create(&host_info[i]);
            host = tokensHost.at(i);
            MPI_Info_set(host_info[i], "host", host.c_str());
        }

        /*char value[MPI_MAX_INFO_VAL+1];
        int vallen = MPI_MAX_INFO_VAL;
        int  flag;
        for (int i = 0; i < nc; i++){
            MPI_Info_get(host_info[i], "host", vallen, value, &flag);
            std::cout << value << "\n";
        }*/

        // printf("(sergio): %s(%s,%d) nc %d %s\n", __FILE__, __func__, __LINE__, nc, finalNodelist);
        DLB_Finalize();
        MPI_Comm_spawn_multiple(*nc, &commands.front(), &argvs.front(), &num_processes.front(), host_info, 0, MPI_COMM_WORLD, intercomm, errcodes);
        // MPI_Comm_spawn(argv[0], &argv[1], nc, MPI_INFO_NULL, 0, MPI_COMM_WORLD, DMR_INTERCOMM, errcodes);
        //  printf("(sergio): %s(%s,%d)\n", __FILE__, __func__, __LINE__);
    }

    /*
        switch (action)
        {
        case 0:
        {
            break;
        }
        case 1:
        { // expand
            job_desc_msg_t job_update;
            job_info_msg_t *MasterInfo, *ExpandInfo;
            char *jID = getenv("SLURM_JOBID");
            uint32_t jobID = atoi(jID);
            char *finalNodelist = (char *)malloc(sizeof(char) * STR_SIZE);

            if (world_rank == 0)
            {
                // printf("@@@[%d]-> %s(%s,%d)\n", getpid(), __func__, __FILE__, __LINE__);
                slurm_load_job(&MasterInfo, jobID, 0);
                if (MasterInfo == NULL || MasterInfo->record_count == 0)
                {
                    slurm_perror((char *)"%%%%%% No info %%%%%%");
                    exit(1);
                }
                slurm_load_job(&ExpandInfo, *dependentJobId, 0);
                if (ExpandInfo == NULL || ExpandInfo->record_count == 0)
                {
                    slurm_perror((char *)"%%%%%% No info %%%%%%");
                    exit(1);
                }

                char currHostnames[2048], appendHostnames[2048];
                readableHostlist(MasterInfo->job_array[0].nodes, currHostnames);
                readableHostlist(ExpandInfo->job_array[0].nodes, appendHostnames);
                sprintf(finalNodelist, "%s,%s", currHostnames, appendHostnames);
                slurm_free_job_info_msg(ExpandInfo);
                slurm_free_job_info_msg(MasterInfo);

                //$ scontrol update jobid=$SLURM_JOBID NumNodes=0
                slurm_init_job_desc_msg(&job_update);
                job_update.job_id = *dependentJobId;
                job_update.min_nodes = 0;
                if (slurm_update_job(&job_update))
                {
                    slurm_perror((char *)"slurm_update_job error");
                    exit(1);
                }
                // exit
                if (slurm_kill_job(*dependentJobId, SIGKILL, 0))
                {
                    slurm_perror((char *)"slurm_kill_job error");
                    exit(1);
                }
                //$ scontrol update jobid=$SLURM_JOBID NumNodes=ALL
                // printf("[%d]-> %s(%s,%d) || %d\n", getpid(), __func__, __FILE__, __LINE__, job.min_nodes);
                slurm_init_job_desc_msg(&job_update);
                job_update.job_id = jobID;
                job_update.min_nodes = INFINITE;
                if (slurm_update_job(&job_update))
                {
                    slurm_perror((char *)"slurm_update_job error");
                    exit(1);
                }
                // printf("(sergio): %s(%s,%d) %s\n", __FILE__, __func__, __LINE__, finalNodelist);
            }

            MPI_Bcast(finalNodelist, STR_SIZE + 1, MPI_CHAR, 0, MPI_COMM_WORLD);

            hostlist_t hl = slurm_hostlist_create(finalNodelist);
            SLURMbuildHostLists(hl, tokensParams, tokensHost, hostInstances);
            slurm_hostlist_destroy(hl);

            std::vector<char *> commands(*nc, argv[0]);
            std::vector<int> num_processes(*nc, 1);
            std::vector<char **> argvs(*nc);
            MPI_Info *host_info = (MPI_Info *)malloc(sizeof(MPI_Info) * (*nc));
            std::string host;

            for (int i = 0; i < (*nc); i++)
            {
                MPI_Info_create(&host_info[i]);
                host = tokensHost.at(i);
                MPI_Info_set(host_info[i], "host", host.c_str());
            }


    // instead of slurm, we can query the runtime for getting the operation

    // query pset_op:
    // It returns de operations (that we are going to ignore because we already know it)
    //  and the new pset.

    // MPI_Sessions_set_pset_data (an A process publishes the inter_pset_name in the dictionary of B pset)

    // MPI_Session_group_from_pset (interpset)
    // MPI_Comm_from_group (intergroup)

    // printf("(sergio): %s(%s,%d) nc %d %s\n", __FILE__, __func__, __LINE__, nc, finalNodelist);
    // DLB_Finalize();
    MPI_Comm_spawn_multiple(*nc, &commands.front(), &argvs.front(), &num_processes.front(), host_info, 0, MPI_COMM_WORLD, intercomm, errcodes);
    // MPI_Comm_spawn(argv[0], &argv[1], nc, MPI_INFO_NULL, 0, MPI_COMM_WORLD, DMR_INTERCOMM, errcodes);
    //  printf("(sergio): %s(%s,%d)\n", __FILE__, __func__, __LINE__);
    break;
    }
    case 2:
    { // shrink
        job_info_msg_t *MasterInfo;
        char *pID = getenv("SLURM_JOBID");
        uint32_t procID = atoi(pID);
        char currHostnames[2048];

        if (world_rank == 0)
        {
            slurm_load_job(&MasterInfo, procID, 0);
            if (MasterInfo == NULL || MasterInfo->record_count == 0)
            {
                slurm_perror((char *)"%%%%%% No info %%%%%%");
                exit(1);
            }
            readableHostlistTruncated(MasterInfo->job_array[0].nodes, currHostnames, *nc);
            // printf("[%d]-> %s(%s,%d) || %s - %s\n", getpid(), __func__, __FILE__, __LINE__, currHostnames, MasterInfo->job_array[0].nodes);
            slurm_free_job_info_msg(MasterInfo);
        }
        MPI_Bcast(currHostnames, STR_SIZE + 1, MPI_CHAR, 0, MPI_COMM_WORLD);

        hostlist_t hl = slurm_hostlist_create(currHostnames);
        SLURMbuildHostLists(hl, tokensParams, tokensHost, hostInstances);
        slurm_hostlist_destroy(hl);

        std::vector<char *> commands(*nc, argv[0]);
        std::vector<int> num_processes(*nc, 1);
        std::vector<char **> argvs(*nc);
        MPI_Info *host_info = (MPI_Info *)malloc(sizeof(MPI_Info) * (*nc));
        std::string host;

        for (int i = 0; i < (*nc); i++)
        {
            MPI_Info_create(&host_info[i]);
            host = tokensHost.at(i);
            MPI_Info_set(host_info[i], "host", host.c_str());
        }
        // DLB_Finalize();
        MPI_Comm_spawn_multiple(*nc, &commands.front(), &argvs.front(), &num_processes.front(), host_info, 0, MPI_COMM_WORLD, intercomm, errcodes);
        break;
    }
    */

    // printf("[%d/%d](sergio): %s(%s,%d) %lu %d\n", world_rank, world_size, __FILE__, __func__, __LINE__, (unsigned long int) *socketThread, *nnodes);
    return action;
}
