# Plain Makefile (use if you don't have cmake).
#   make                 build everything
#   make test            build + run BOTH test suites (LSM unit + integration)
#   make bench           build + run the LSM benchmark
#   make run-cluster     start a 3-node cluster (then use ./client or curl)
#   make stop-cluster    stop it
#   make clean
CXX      ?= g++
CXXFLAGS ?= -std=c++17 -O2 -Wall -Wextra -Iinclude -Ithird_party
LDFLAGS  ?= -lpthread

LSM   = src/sstable.cpp src/lsm_tree.cpp
NODE  = src/utils.cpp src/httpserver.cpp src/raft.cpp src/kvstore.cpp

all: server client integration_test test_lsm lsm_bench

server: src/server.cpp $(NODE) $(LSM)
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

client: src/client.cpp src/utils.cpp
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

integration_test: tests/integration_test.cpp $(NODE) $(LSM)
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

test_lsm: tests/test_lsm.cpp $(LSM)
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

lsm_bench: bench/lsm_bench.cpp $(LSM)
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

test: test_lsm integration_test
	@echo "===== LSM unit tests ====="     && ./test_lsm
	@echo "===== Integration test ====="   && ./integration_test 2>/dev/null

bench: lsm_bench
	./lsm_bench

run-cluster: server
	bash scripts/start_cluster.sh

stop-cluster:
	bash scripts/stop_cluster.sh

clean:
	rm -f server client integration_test test_lsm lsm_bench
	rm -f raft_state_*.json
	rm -rf kvdata_* logs /tmp/lsm_*

.PHONY: all test bench run-cluster stop-cluster clean
