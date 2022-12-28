#include <stdlib.h>
#include <iostream>
#include <fstream>
#include <unistd.h>
#include "mpi.h"
#include <iostream>
#include <sstream>
#include <iterator>
#include <string>
#include <sstream>
#include <vector>

int main(int argc, char*argv[]){
    MPI_Init(&argc, &argv);
    printf("(sergio): %s(%s,%d)  %d %s\n", __FILE__, __func__, __LINE__, argc, argv[0]);
    int availableHosts = 8;
    char *hosts = "nvb5,nvb6,nvb7,nvb8,nvb9,nvb10,nvb12,nvb13";
    
    std::vector<char *> commands(availableHosts, argv[0]);
    std::vector<int> num_processes(availableHosts, 1);
    std::vector<char **> argvs(availableHosts);
    //std::vector<MPI_Info> host_info(availableHosts);
    MPI_Info *host_info = (MPI_Info*) malloc(sizeof(MPI_Info) * availableHosts);


    for (int i = 0; i < availableHosts; i++){
        MPI_Info_create(&host_info[i]);
        MPI_Info_set(host_info[i],"host","node1");
    }

    char value[MPI_MAX_INFO_VAL+1];
    int vallen = MPI_MAX_INFO_VAL;
    int  flag;
    for (int i = 0; i < 2; i++){
        MPI_Info_get(host_info[i], "host", vallen, value, &flag);
        std::cout << value << "\n";
    }

    for (auto i: commands) {
        std::cout << i << "\n";
    }

    MPI_Finalize(); 
}