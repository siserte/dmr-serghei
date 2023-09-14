#[[ rm -rf build && mkdir build && cd build ]]
#[[ cmake -DMPI_C_COMPILER=/opt/hpc/install/mpich-3.2 .. ]]
cmake_minimum_required(VERSION 3.9)
project(dmr VERSION 1.0.1 DESCRIPTION "The Dynamic Management of Resources Library")
include(GNUInstallDirs)

#### MPI
find_package(MPI REQUIRED)
if (MPI_FOUND)
    include_directories(SYSTEM ${MPI_INCLUDE_PATH})
else (MPI_FOUND)
    message(SEND_ERROR "This library cannot compile without MPI")
endif (MPI_FOUND)

add_library(${PROJECT_NAME} SHARED dmr.c)
target_link_libraries(${PROJECT_NAME} ${MPI_LIBRARIES})
target_include_directories(${PROJECT_NAME} PRIVATE $ENV{SLURM_ROOT}/include)

install(TARGETS ${PROJECT_NAME}
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    PUBLIC_HEADER DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})