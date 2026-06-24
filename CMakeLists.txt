cmake_minimum_required(VERSION 3.16)
project(raftlsm CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wall -Wextra")
set(CMAKE_CXX_FLAGS_RELEASE "-O2")

find_package(Threads REQUIRED)

include_directories(include third_party)

# LSM storage engine (no external deps)
set(LSM_SRCS src/sstable.cpp src/lsm_tree.cpp)
# Raft + transport + KV layer
set(NODE_SRCS src/utils.cpp src/httpserver.cpp src/raft.cpp src/kvstore.cpp)

add_executable(server   src/server.cpp ${NODE_SRCS} ${LSM_SRCS})
add_executable(client   src/client.cpp src/utils.cpp)
add_executable(integration_test tests/integration_test.cpp ${NODE_SRCS} ${LSM_SRCS})
add_executable(test_lsm  tests/test_lsm.cpp ${LSM_SRCS})
add_executable(lsm_bench bench/lsm_bench.cpp ${LSM_SRCS})

foreach(t server client integration_test test_lsm lsm_bench)
  target_link_libraries(${t} PRIVATE Threads::Threads)
endforeach()

enable_testing()
add_test(NAME lsm_unit     COMMAND test_lsm)
add_test(NAME integration  COMMAND integration_test)
