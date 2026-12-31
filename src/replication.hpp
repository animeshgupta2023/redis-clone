#pragma once

#include <cstddef>
#include <string>
#include <vector>

#include "types.hpp"

const unsigned char *empty_rdb_data();
size_t empty_rdb_size();

void propagate_to_replicas(ReplicationState &repl, const std::vector<std::string> &args);
int count_acked_replicas(const ReplicationState &repl, long long target_offset);
void check_blocked_waits(const ReplicationState &repl, BlockedWaitMap &blocked_wait_clients);
void process_wait_timeouts(const ReplicationState &repl, BlockedWaitMap &blocked_wait_clients);
int connect_and_handshake_master(const ReplicationState &repl,
                                 int listening_port,
                                 std::string &master_buffer);
