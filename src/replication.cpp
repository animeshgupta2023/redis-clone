#include "replication.hpp"

#include <chrono>
#include <iostream>
#include <netdb.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#include "resp.hpp"

namespace {

const unsigned char EMPTY_RDB[] = {
    0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, 0xfa, 0x09, 0x72, 0x65, 0x64, 0x69, 0x73,
    0x2d, 0x76, 0x65, 0x72, 0x05, 0x37, 0x2e, 0x32, 0x2e, 0x30, 0xfa, 0x0a, 0x72, 0x65, 0x64, 0x69,
    0x73, 0x2d, 0x62, 0x69, 0x74, 0x73, 0xc0, 0x40, 0xfa, 0x05, 0x63, 0x74, 0x69, 0x6d, 0x65, 0xc2,
    0x6d, 0x08, 0xbc, 0x65, 0xfa, 0x08, 0x75, 0x73, 0x65, 0x64, 0x2d, 0x6d, 0x65, 0x6d, 0xc2, 0xb0,
    0xc4, 0x10, 0x00, 0xfa, 0x08, 0x61, 0x6f, 0x66, 0x2d, 0x62, 0x61, 0x73, 0x65, 0xc0, 0x00, 0xff,
    0xf0, 0x6e, 0x3b, 0xfe, 0xc0, 0xff, 0x5a, 0xa2
};

} // namespace

const unsigned char *empty_rdb_data() {
  return EMPTY_RDB;
}

size_t empty_rdb_size() {
  return sizeof(EMPTY_RDB);
}

void propagate_to_replicas(ReplicationState &repl, const std::vector<std::string> &args) {
  if (repl.role != "master" || repl.replica_id.empty()) return;

  std::string encoded = encode_resp_array(args);
  repl.master_repl_offset += static_cast<long long>(encoded.size());

  for (int replica_fd : repl.replica_id) {
    send(replica_fd, encoded.data(), encoded.size(), 0);
  }
}

int count_acked_replicas(const ReplicationState &repl, long long target_offset) {
  int count = 0;
  for (int rep_fd : repl.replica_id) {
    auto it = repl.replica_ack_offsets.find(rep_fd);
    long long acked = (it != repl.replica_ack_offsets.end()) ? it->second : 0;
    if (acked >= target_offset) {
      count++;
    }
  }
  return count;
}

void check_blocked_waits(const ReplicationState &repl, BlockedWaitMap &blocked_wait_clients) {
  std::vector<int> ready_fds;

  for (const auto &[fd, bw] : blocked_wait_clients) {
    int acked = count_acked_replicas(repl, bw.target_offset);
    if (acked >= bw.num_replicas) {
      ready_fds.push_back(fd);
    }
  }

  for (int fd : ready_fds) {
    int acked = count_acked_replicas(repl, blocked_wait_clients[fd].target_offset);
    blocked_wait_clients.erase(fd);
    std::string reply = ":" + std::to_string(acked) + "\r\n";
    send(fd, reply.data(), reply.size(), 0);
  }
}

void process_wait_timeouts(const ReplicationState &repl, BlockedWaitMap &blocked_wait_clients) {
  auto now = std::chrono::steady_clock::now();
  std::vector<int> expired_fds;

  for (const auto &[fd, info] : blocked_wait_clients) {
    if (info.has_timeout && now >= info.deadline) {
      expired_fds.push_back(fd);
    }
  }

  for (int fd : expired_fds) {
    int acked = count_acked_replicas(repl, blocked_wait_clients[fd].target_offset);
    blocked_wait_clients.erase(fd);
    std::string reply = ":" + std::to_string(acked) + "\r\n";
    send(fd, reply.data(), reply.size(), 0);
  }
}

int connect_and_handshake_master(const ReplicationState &repl,
                                 int listening_port,
                                 std::string &master_buffer) {
  struct addrinfo hints{}, *res = nullptr;
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;

  std::string port_str = std::to_string(repl.master_port);
  if (getaddrinfo(repl.master_host.c_str(), port_str.c_str(), &hints, &res) != 0) {
    std::cerr << "Failed to resolve master host\r\n";
    return -1;
  }

  int master_fd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
  if (master_fd < 0 || connect(master_fd, res->ai_addr, res->ai_addrlen) < 0) {
    std::cerr << "Failed to connect to master\n";
    if (master_fd >= 0) close(master_fd);
    freeaddrinfo(res);
    return -1;
  }
  freeaddrinfo(res);

  std::string line;

  // Step 1: PING
  std::string ping_cmd = encode_resp_array({"PING"});
  send(master_fd, ping_cmd.data(), ping_cmd.size(), 0);
  if (!read_resp_line(master_fd, master_buffer, line)) return -1;

  // Step 2a: REPLCONF listening-port <port>
  std::string replconf_port = encode_resp_array({"REPLCONF", "listening-port", std::to_string(listening_port)});
  send(master_fd, replconf_port.data(), replconf_port.size(), 0);
  if (!read_resp_line(master_fd, master_buffer, line)) return -1;

  // Step 2b: REPLCONF capa psync2
  std::string replconf_capa = encode_resp_array({"REPLCONF", "capa", "psync2"});
  send(master_fd, replconf_capa.data(), replconf_capa.size(), 0);
  if (!read_resp_line(master_fd, master_buffer, line)) return -1;

  // Step 3: PSYNC ? -1
  std::string psync_cmd = encode_resp_array({"PSYNC", "?", "-1"});
  send(master_fd, psync_cmd.data(), psync_cmd.size(), 0);
  if (!read_resp_line(master_fd, master_buffer, line)) return -1; // +FULLRESYNC <id> 0\r\n

  if (!consume_rdb_payload(master_fd, master_buffer)) return -1;

  return master_fd;
}
