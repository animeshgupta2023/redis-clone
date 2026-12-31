#pragma once

#include <chrono>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

struct Entry {
  std::string value;
  bool has_expiry = false;
  std::chrono::steady_clock::time_point expires_at;
};

struct StreamID {
  uint64_t ms = 0;
  uint64_t seq = 0;

  bool operator==(const StreamID &o) const { return ms == o.ms && seq == o.seq; }
  bool operator<=(const StreamID &o) const { return (ms < o.ms) || (ms == o.ms && seq <= o.seq); }
  bool operator<(const StreamID &o) const { return (ms < o.ms) || (ms == o.ms && seq < o.seq); }

  std::string to_string() const {
    return std::to_string(ms) + "-" + std::to_string(seq);
  }
};

struct StreamEntry {
  StreamID id;
  std::vector<std::pair<std::string, std::string>> fields;
};

struct BlockedClient {
  int client_fd;
  std::vector<std::string> keys;
  bool has_timeout = false;
  std::chrono::steady_clock::time_point deadline;
};

struct BlockedStreamClient {
  int client_fd;
  std::vector<std::pair<std::string, StreamID>> watches; // (stream_key, exclusive_min_id)
  bool has_timeout = false;
  std::chrono::steady_clock::time_point deadline;
};

struct ClientTxState {
  bool in_multi = false;
  bool dirty = false;
  std::vector<std::vector<std::string>> queue;  // queued commands
  std::unordered_set<std::string> watched_keys; // keys client is watching
};

struct ReplicationState {
  std::string role = "master"; // master or slave
  std::string master_host;
  int master_port = 0;
  int master_fd = -1;

  std::string master_replid = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
  long long master_repl_offset = 0;
  long long slave_repl_offset = 0;

  std::unordered_set<int> replica_id;                   // connected replicas promoted after PSYNC
  std::unordered_map<int, long long> replica_ack_offsets; // replica fd -> last acked byte offset
};

struct PubSubState {
  std::unordered_map<std::string, std::unordered_set<int>> channel_subscriber;
  std::unordered_map<int, std::unordered_set<std::string>> client_channel;
  std::unordered_set<int> sub_mode;
};

struct BlockedWaitClient {
  int client_fd;
  int num_replicas;
  long long target_offset;
  bool has_timeout = false;
  std::chrono::steady_clock::time_point deadline;
};

struct Config {
  std::string dir = "/app";
  std::string dbfilename;
  std::string appendonly = "no";
  std::string appenddirname = "appendonlydir";
  std::string appendfilename = "appendonly.aof";
  std::string appendfsync = "everysec";
};

struct AofState {
  bool enabled = false;
  std::string fsync_policy = "EVERYSEC";
  int fd = -1;
  std::filesystem::path active_path;
};

using KVStore = std::unordered_map<std::string, Entry>;
using StreamStore = std::unordered_map<std::string, std::vector<StreamEntry>>;
using ListStore = std::unordered_map<std::string, std::deque<std::string>>;
using WaitQueues = std::unordered_map<std::string, std::deque<int>>;       // key -> waiting client fds
using BlockedMap = std::unordered_map<int, BlockedClient>;                 // client_fd -> blocked list state
using StreamWaitQueues = std::unordered_map<std::string, std::deque<int>>; // stream_key -> waiting fds
using BlockedStreamMap = std::unordered_map<int, BlockedStreamClient>;     // client_fd -> blocked stream state
using TxMap = std::unordered_map<int, ClientTxState>;                      // client_fd -> transaction state
using WatchIndex = std::unordered_map<std::string, std::unordered_set<int>>; // key -> watching client fds
using BlockedWaitMap = std::unordered_map<int, BlockedWaitClient>;         // client_fd -> blocked WAIT state

struct ServerState {
  KVStore kv_store;
  StreamStore stream_store;
  ListStore list_store;
  WaitQueues wait_queues;
  BlockedMap blocked_clients;
  StreamWaitQueues stream_wait_queues;
  BlockedStreamMap blocked_stream_clients;
  TxMap tx_states;
  WatchIndex watch_index;
  ReplicationState repl;
  PubSubState pubsub;
  BlockedWaitMap blocked_wait_clients;
  Config config;
  AofState aof;
};
