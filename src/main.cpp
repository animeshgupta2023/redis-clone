#include <iostream>
#include <cstdlib>
#include <string>
#include <cstring>
#include <deque>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <vector>
#include <poll.h>
#include <unordered_map>
#include <unordered_set>
#include <cctype>
#include <cmath>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <charconv>
#include <string_view>
#include <fstream>
#include <filesystem>
#include <cerrno>
#include <fcntl.h>
#include <sstream>

struct Entry{
  std::string value;
  bool has_expiry = false;
  std::chrono::steady_clock::time_point expires_at;
};

struct StreamID{
  uint64_t ms = 0;
  uint64_t seq = 0;

  bool operator == (const StreamID &o) const {return ms == o.ms && seq == o.seq;}
  bool operator<=(const StreamID &o) const { return (ms < o.ms) || (ms == o.ms && seq <= o.seq); }
  bool operator<(const StreamID &o) const  { return (ms < o.ms) || (ms == o.ms && seq < o.seq); }

  std::string to_string() const{
    return std::to_string(ms) + "-" + std::to_string(seq);
  }
};

struct StreamEntry{
  StreamID id;
  std::vector<std::pair<std::string, std::string>> fields;
};

struct BlockedClient{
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

struct ClientTxState{
  bool in_multi = false;
  bool dirty = false;
  std::vector<std::vector<std::string>> queue;  // queued commands
  std::unordered_set<std::string> watched_keys; // keys client is watching 
};

struct ReplicationState{
  std::string role = "master";                  // master or slave 
  std::string master_host;
  int master_port = 0;
  int master_fd = -1;

  std::string master_replid = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
  long long master_repl_offset = 0;
  long long slave_repl_offset = 0;

  std::unordered_set<int> replica_id; // connected replicas promoted after PSYNC
  std::unordered_map<int, long long> replica_ack_offsets; // replica fd -> last acked byte offset
};

struct PubSubState{
  std::unordered_map<std::string, std::unordered_set<int>> channel_subscriber;
  std::unordered_map<int, std::unordered_set<std::string>> client_channel;
  std::unordered_set<int> sub_mode; 
};

struct BlockedWaitClient{
  int client_fd;
  int num_replicas;
  long long target_offset;
  bool has_timeout = false;
  std::chrono::steady_clock::time_point deadline;
};

struct Config{
  std::string dir = "/app";
  std::string dbfilename = "";
  // default values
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
using WaitQueues = std::unordered_map<std::string, std::deque<int>>;      // key -> client fds waiting on that key 
using BlockedMap = std::unordered_map<int, BlockedClient>;                // client_fd -> active blocked state
using StreamWaitQueues = std::unordered_map<std::string, std::deque<int>>;
using BlockedStreamMap = std::unordered_map<int, BlockedStreamClient>;
using TxMap = std::unordered_map<int, ClientTxState>;                     // client fd and its queued details
using WatchIndex = std::unordered_map<std::string, std::unordered_set<int>>; // key -> client fd watcing 
using BlockedWaitMap = std::unordered_map<int, BlockedWaitClient>;

std::string to_upper(std::string s){
  std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c){
    return std::toupper(c);
  });
  return s;
}

bool parse_u64(const std::string &s, uint64_t &out) {
  if (s.empty()) return false;
  auto [ptr, ec] = std::from_chars(s.data(), s.data() + s.size(), out);
  return ec == std::errc{} && ptr == s.data() + s.size();
}

bool parse_stream_id(const std::string &raw, bool is_range_end, StreamID &out){
  if(raw == "-"){
    out = {0, 0};
    return true;
  }

  if(raw == "+"){
    out = {UINT64_MAX, UINT64_MAX};
    return true;
  }
  size_t dash = raw.find("-");

  if(dash == std::string::npos){
    std::string ms_part = raw.substr(0);
    uint64_t ms = 0;
    if(!parse_u64(ms_part, ms)) return false;

    out.ms = ms;
    out.seq = is_range_end ? UINT64_MAX : 0;
    return true; 
  }

  out.ms = std::stoull(raw.substr(0, dash));
  out.seq = std::stoull(raw.substr(dash+1));
  return true;
}

std::string encode_bulk_string(const std::string &s) {
  return "$" + std::to_string(s.size()) + "\r\n" + s + "\r\n";
}

std::string encode_blpop_reply(const std::string &key, const std::string &val){
  return "*2\r\n" + encode_bulk_string(key) + encode_bulk_string(val);
}

std::string encode_stream_entries(const std::vector<StreamEntry> &entries){
  std::string out = "*" + std::to_string(entries.size()) + "\r\n";
  for(auto &e: entries){
    out += "*2\r\n";
    out += encode_bulk_string(e.id.to_string());
    out += "*" + std::to_string(e.fields.size() * 2) + "\r\n";
    for(const auto &[k, v]: e.fields){
      out += encode_bulk_string(k);
      out += encode_bulk_string(v);
    }
  }
  return out;
}

std::string encode_resp_array(const std::vector<std::string> &items){
  std::string out = "*" + std::to_string(items.size()) + "\r\n";
  for(const auto &item: items){
    out += encode_bulk_string(item);
  }
  return out;
}

bool try_parse_resp(std::string &buffer, std::vector<std::string> &args, size_t *bytes_consumed = nullptr){
  if(buffer.empty() || buffer[0] != '*') return false;

  size_t line_end = buffer.find("\r\n");
  if(line_end == std::string::npos) return false;

  int array_len = std::stoi(buffer.substr(1, line_end-1));
  size_t pos = line_end + 2;

  std::vector<std::string> parsed;
  parsed.reserve(array_len);

  for(int i=0; i<array_len; i++){
    if(pos >= buffer.size() || buffer[pos] != '$') return false;

    size_t len_end = buffer.find("\r\n", pos);
    if(len_end == std::string::npos) return false;

    size_t str_len = std::stoul(buffer.substr(pos+1, len_end - (pos +1)));
    size_t data_start = len_end+2;

    if(data_start + str_len + 2 > buffer.size()) return false;

    parsed.push_back(buffer.substr(data_start, str_len));
    pos = data_start + str_len + 2;
  }

  if(bytes_consumed) *bytes_consumed = pos;
  buffer.erase(0, pos);
  args = std::move(parsed);
  return true;
}

void touch_watched_key(const std::string &key, const WatchIndex &watch_index, TxMap &tx_states) {
  auto it = watch_index.find(key);
  if (it == watch_index.end()) return;

  for (int watching_fd : it->second) {
    auto tx_it = tx_states.find(watching_fd);
    if (tx_it != tx_states.end()) {
      tx_it->second.dirty = true;
    }
  }
}


bool string_key_exist(const std::string &key,
                      KVStore &kv_store,
                      const WatchIndex &watch_index,
                      TxMap &tx_states) {
  auto it = kv_store.find(key);
  if (it == kv_store.end()) return false;

  if (it->second.has_expiry && it->second.expires_at <= std::chrono::steady_clock::now()) {
    kv_store.erase(it);
    touch_watched_key(key, watch_index, tx_states); 
    return false;
  }
  return true;
}

void unblock_client(int client_fd, WaitQueues &wait_queues, BlockedMap &blocked_clients){
  auto it = blocked_clients.find(client_fd);
  if(it == blocked_clients.end()) return;

  for(const auto &k : it->second.keys){
    auto q_it = wait_queues.find(k);
    if(q_it != wait_queues.end()){
      auto &q = q_it->second;
      q.erase(std::remove(q.begin(), q.end(), client_fd), q.end());
      if(q.empty()) wait_queues.erase(q_it);
    }
  }
  blocked_clients.erase(it);
}

void wake_blocked_client(const std::string key,
                        ListStore &list_store,
                        WaitQueues &wait_queues,
                        BlockedMap &blocked_clients){
    
  auto q_it = wait_queues.find(key);
  auto l_it = list_store.find(key);
  if(q_it == wait_queues.end() || l_it == list_store.end()) return;

  while (!q_it->second.empty() && !l_it->second.empty()){
    int target_fd = q_it->second.front();
    std::string popped_val = std::move(l_it->second.front());
    l_it->second.pop_front();

    unblock_client(target_fd, wait_queues, blocked_clients);
    
    std::string reply = encode_blpop_reply(key, popped_val);
    send(target_fd, reply.data(), reply.size(), 0);

    q_it = wait_queues.find(key);
    if(q_it == wait_queues.end()) break;
  }
  if(l_it->second.empty()){
    list_store.erase(l_it);
  }
}

// Computes the milliseconds until the next BLPOP deadline (-1 if none)
int compute_poll_timeout_ms(const BlockedMap& blocked_clients,
                            const BlockedStreamMap &blocked_stream_clients,
                            const BlockedWaitMap &blocked_wait_clients){
  bool found_deadline = false;
  std::chrono::steady_clock::time_point earlist;
  
  for(const auto &[fd, info]: blocked_clients){
    if(info.has_timeout){
      if(!found_deadline || info.deadline < earlist){
        earlist = info.deadline;
        found_deadline = true;
      }
    }
  }

  for(const auto &[fd, info]: blocked_stream_clients){
    if(info.has_timeout && (!found_deadline || info.deadline < earlist)){
      earlist = info.deadline;
      found_deadline = true;
    }
  }

  for (const auto &[fd, info] : blocked_wait_clients) {
  if (info.has_timeout && (!found_deadline || info.deadline < earlist)) {
    earlist = info.deadline;
    found_deadline = true;
  }
}

  if(!found_deadline) return -1;

  auto now = std::chrono::steady_clock::now();
  if(earlist <= now){
    return 0;
  }

  auto diff = std::chrono::duration_cast<std::chrono::milliseconds>(earlist - now).count();
  return static_cast<int>(diff);
}

// Expires any BLPOP clients whose deadline has passed and sends "*-1\r\n"
void process_blpop_timeouts(WaitQueues &wait_queues, BlockedMap &blocked_clients){
  auto now = std::chrono::steady_clock::now();
  std::vector<int> expired_fds;

  for(const auto &[fd, info]: blocked_clients){
    if(info.has_timeout && now >= info.deadline){
      expired_fds.push_back(fd);
    }
  }

  for(int fd: expired_fds){
    unblock_client(fd, wait_queues, blocked_clients);
    const char *null_array = "*-1\r\n";
    send(fd, null_array, strlen(null_array), 0);
  }
}



bool resolve_xadd_id(const std::string &raw_id,
                     const std::vector<StreamEntry> *stream,
                     StreamID &out_id,
                     std::string &err_response){

  const bool has_last = (stream != nullptr && !stream->empty());
  const StreamID last = has_last ? stream->back().id : StreamID{0, 0};
  
  if(raw_id == "*"){
    auto now_ms = static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count());

    out_id.ms = now_ms;
    out_id.seq = now_ms == 0 ? 1 : 0;

    if(has_last && out_id.ms <= last.ms){
      out_id.ms = last.ms;
      out_id.seq = last.seq + 1;
    }
    return true;
  }

  size_t dash = raw_id.find("-");
  if(dash == std::string::npos || raw_id.find('-', dash+1) != std::string::npos){
    err_response = "-ERR Invalid stream ID specified as stream command argument\r\n";
    return false;
  }

  std::string ms_part = raw_id.substr(0, dash);
  std::string seq_part = raw_id.substr(dash + 1);

  uint64_t ms = 0;
  if (!parse_u64(ms_part, ms)) {
    err_response = "-ERR Invalid stream ID specified as stream command argument\r\n";
    return false;
  }

  if(seq_part == "*"){
    if(has_last){
      if(ms < last.ms){
        err_response = "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
        return false;
      }
      out_id.ms = ms;
      out_id.seq = (ms == last.ms) ? last.seq + 1: 0;
    } else {
      out_id.ms = ms;
      out_id.seq = (ms == 0) ? 1: 0;
    }
    return true;
  }

  uint64_t seq = 0;
  if(!parse_u64(seq_part, seq)){
    err_response = "-ERR Invalid stream ID specified as stream command argument\r\n";
    return false;
  }

  if (ms == 0 && seq == 0) {
    err_response = "-ERR The ID specified in XADD must be greater than 0-0\r\n";
    return false;
  }

  StreamID candidate{ms, seq};
  if (has_last && candidate <= last) {
    err_response = "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
    return false;
  }

  out_id = candidate;
  return true;
}

std::string build_xread_response(const std::vector<std::pair<std::string, StreamID>> &watches,
                                 const StreamStore &stream_store){
  std::vector<std::pair<std::string, std::vector<StreamEntry>>> matched;

  for(const auto &[key, start_id] : watches){
    auto it = stream_store.find(key);
    if(it == stream_store.end() || it->second.empty()) continue;

    auto low = std::upper_bound(
      it->second.begin(), it->second.end(), start_id,
      [](const StreamID &target, const StreamEntry &entry){
        return target < entry.id;
      }
    );

    if(low != it->second.end()){
      matched.emplace_back(key, std::vector<StreamEntry>(low, it->second.end()));
    }
  }

  if(matched.empty()) return "";

  std::string out = "*" + std::to_string(matched.size()) + "\r\n";
  for(const auto &[key, slice]: matched){
    out += "*2\r\n";
    out += encode_bulk_string(key);
    out += encode_stream_entries(slice);
  }

  return out;
}

void unblock_stream_client(int client_fd,
                           StreamWaitQueues &stream_wait_queues,
                           BlockedStreamMap &blocked_stream_clients) {
  auto it = blocked_stream_clients.find(client_fd);
  if (it == blocked_stream_clients.end()) return;

  for (const auto &[k, _] : it->second.watches) {
    auto q_it = stream_wait_queues.find(k);
    if (q_it != stream_wait_queues.end()) {
      auto &q = q_it->second;
      q.erase(std::remove(q.begin(), q.end(), client_fd), q.end());
      if (q.empty()) stream_wait_queues.erase(q_it);
    }
  }
  blocked_stream_clients.erase(it);
}

void wake_blocked_stream_clients(const std::string &key, 
                                 const StreamStore &stream_store,
                                 StreamWaitQueues &stream_wait_queues,
                                 BlockedStreamMap &blocked_stream_clients){
  auto q_it = stream_wait_queues.find(key);
  if(q_it == stream_wait_queues.end()) return;

  std::vector<int> candidates(q_it->second.begin(), q_it->second.end());
  for(int fd: candidates){
    auto b_it = blocked_stream_clients.find(fd);
    if(b_it == blocked_stream_clients.end()) continue; 

    std::string reply = build_xread_response(b_it->second.watches, stream_store);
    if (!reply.empty()) {
      unblock_stream_client(fd, stream_wait_queues, blocked_stream_clients);
      send(fd, reply.data(), reply.size(), 0);
    }
  }
}

void process_stream_timeouts(StreamWaitQueues &stream_wait_queues,
                             BlockedStreamMap &blocked_stream_clients){
  auto now  = std::chrono::steady_clock::now();
  std::vector<int> expired_fd;

  for(const auto &[fd, info]: blocked_stream_clients){
    if(info.has_timeout && now >= info.deadline){
      expired_fd.push_back(fd);
    }
  }

  for(int fd: expired_fd){
    unblock_stream_client(fd, stream_wait_queues, blocked_stream_clients);
    const char *null_array = "*-1\r\n";
    send(fd, null_array, strlen(null_array), 0);
  }
}

void unwatch_all(int client_fd, WatchIndex &watch_index, TxMap &tx_states) {
  auto it = tx_states.find(client_fd);
  if (it == tx_states.end()) return;

  for (const auto &key : it->second.watched_keys) {
    auto w_it = watch_index.find(key);
    if (w_it != watch_index.end()) {
      w_it->second.erase(client_fd);
      if (w_it->second.empty()) {
        watch_index.erase(w_it);
      }
    }
  }
  it->second.watched_keys.clear();
  it->second.dirty = false;
}

void unsubscribe_all(int client_fd, PubSubState &pubsub){
  auto it = pubsub.client_channel.find(client_fd);
  if(it == pubsub.client_channel.end()) return;

  for(const auto &channel: it->second){
    auto c_it = pubsub.channel_subscriber.find(channel);
    if(c_it != pubsub.channel_subscriber.end()){
      c_it->second.erase(client_fd);
      if(c_it->second.empty()){
        pubsub.channel_subscriber.erase(c_it);
      }
    }
  }
  it->second.clear();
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

bool append_aof(const AofState &aof, const std::vector<std::string> &args){
  if(!aof.enabled || aof.fd < 0){
    return false;
  }

  std::string payload = encode_resp_array(args);
  const char *data = payload.data();
  size_t remaining = payload.size();

  while(remaining > 0){
    ssize_t written = write(aof.fd, data, remaining);
    if(written < 0){
      if (errno == EINTR) continue;
      std::cerr << "Failed to write to AOF file: " << std::strerror(errno) << "\n";
      return false;
    }
    data += written;
    remaining -= static_cast<size_t>(written);
  }

  if(aof.fsync_policy == "ALWAYS"){
    while (fsync(aof.fd) < 0) {
      if (errno == EINTR) continue;
      std::cerr << "Failed to fsync AOF file: " << std::strerror(errno) << "\n";
      return false;
    }
  }
  return true;
}

bool execute_command(int client_fd,
                    const std::vector<std::string> &args, 
                    KVStore &kv_store, 
                    StreamStore &stream_store,
                    ListStore &list_store,
                    WaitQueues &wait_queues,
                    BlockedMap &blocked_clients,
                    StreamWaitQueues &stream_wait_queues,
                    BlockedStreamMap &blocked_stream_clients,
                    TxMap &tx_states,
                    WatchIndex &watch_index,
                    ReplicationState &repl,
                    PubSubState &pubsub,
                    BlockedWaitMap &blocked_wait_clients,
                    const Config &config,
                    AofState &aof,
                    std::string &response){
  if(args.empty()) {
    response = "-ERR empty command\r\n";
    return true;
  }

  std::string cmd = to_upper(args[0]);
  const std::string wrong_type = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
  static const unsigned char EMPTY_RDB[] = {
    0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, 0xfa, 0x09, 0x72, 0x65, 0x64, 0x69, 0x73,
    0x2d, 0x76, 0x65, 0x72, 0x05, 0x37, 0x2e, 0x32, 0x2e, 0x30, 0xfa, 0x0a, 0x72, 0x65, 0x64, 0x69,
    0x73, 0x2d, 0x62, 0x69, 0x74, 0x73, 0xc0, 0x40, 0xfa, 0x05, 0x63, 0x74, 0x69, 0x6d, 0x65, 0xc2,
    0x6d, 0x08, 0xbc, 0x65, 0xfa, 0x08, 0x75, 0x73, 0x65, 0x64, 0x2d, 0x6d, 0x65, 0x6d, 0xc2, 0xb0,
    0xc4, 0x10, 0x00, 0xfa, 0x08, 0x61, 0x6f, 0x66, 0x2d, 0x62, 0x61, 0x73, 0x65, 0xc0, 0x00, 0xff,
    0xf0, 0x6e, 0x3b, 0xfe, 0xc0, 0xff, 0x5a, 0xa2
  };

  auto send_to_all_replicas = [&](){
    if(repl.role == "master" && !repl.replica_id.empty()){

      std::string encoded = encode_resp_array(args);
      repl.master_repl_offset += static_cast<long long> (encoded.size());

      for(auto replica_id: repl.replica_id){
        send(replica_id, encoded.data(), encoded.size(), 0);
      }
    }
  };

  if(cmd == "PING"){
    if(args.size() > 1){
      response = encode_bulk_string(args[1]);
      return true;
    }
    if(pubsub.sub_mode.find(client_fd) != pubsub.sub_mode.end()){
      response = encode_resp_array({"pong", ""});
      return true;
    }
    response = "+PONG\r\n";
    return true;
  }

  else if(cmd == "ECHO"){
    if(args.size() < 2){
      response = "-ERR wrong number of arguments for 'echo' command\r\n";
      return true;
    } 
    response = encode_bulk_string(args[1]);
    return true;
  }

  else if(cmd == "SET"){
    if(args.size() < 3){
      response = "-ERR wrong number of arguments for 'set' command\r\n";
      return true;
    }

    Entry entry;
    entry.value = args[2];

    for(size_t i=3; i<args.size(); i++){
      std::string opt = to_upper(args[i]);
      if(opt == "PX" && i+1 <args.size()){
        long long ms = std::stoll(args[++i]);
        entry.has_expiry = true;
        entry.expires_at = std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
      } else if(opt == "EX" && i+1 < args.size()){
        long long sec = std::stoll(args[++i]);
        entry.has_expiry = true;
        entry.expires_at = std::chrono::steady_clock::now() + std::chrono::seconds(sec);
      }else{
        response = "-ERR syntax Error\r\n";
        return true;
      }
    }

    list_store.erase(args[1]);
    kv_store[args[1]] = std::move(entry);
    touch_watched_key(args[1], watch_index, tx_states);
    send_to_all_replicas();
    append_aof(aof, args);
    response = "+OK\r\n";
    return true;
  }

  else if(cmd == "GET"){
    if(args.size() < 2){
      response = "-ERR wrong number of arguments for 'get' command\r\n";
      return true;
    }
    if (list_store.count(args[1])) {
      response = wrong_type; return true;
    }
    if(!string_key_exist(args[1], kv_store, watch_index, tx_states)) {
      response = "$-1\r\n";
      return true;
    }

    auto it = kv_store.find(args[1]);
    if(it->second.has_expiry && std::chrono::steady_clock::now() >= it->second.expires_at){
      kv_store.erase(it);
      response =  "$-1\r\n";
      return true;
    }
    response =  encode_bulk_string(it->second.value);
    return true;
  }

  else if(cmd == "RPUSH" || cmd == "LPUSH"){
    if(args.size() < 3){
      response = "-ERR wrong number of arguments for 'rpush' command\r\n";
      return true;
    }
    const std::string key = args[1];
    if(string_key_exist(key, kv_store, watch_index, tx_states)){
      response = wrong_type;
      return true;
    }
    std::deque<std::string> &lst = list_store[key];
    touch_watched_key(key, watch_index, tx_states);
    for(size_t i=2; i<args.size(); i++){
      if(cmd == "RPUSH")lst.push_back(args[i]);
      else lst.push_front(args[i]);
    }

    response = ":" + std::to_string(lst.size()) + "\r\n";
    send_to_all_replicas();
    wake_blocked_client(args[1], list_store, wait_queues, blocked_clients);
    return true;
  }

  if(cmd == "LLEN"){
    if(args.size() < 2) {
      response =  "-ERR wrong number of arguments for 'llen' command\r\n";
      return true;
    }
    if(string_key_exist(args[1], kv_store, watch_index, tx_states)){
      response = wrong_type;
      return true;
    }

    auto it = list_store.find(args[1]);
    size_t len = (it == list_store.end()) ? 0 : it->second.size();
    response = ":" + std::to_string(len) + "\r\n";
    return true;
  }

  if(cmd == "LPOP"){
    if(args.size() < 2 || args.size() > 3) {
      response =  "-ERR wrong number of arguments for 'lpop' command\r\n";
      return true;
    }
    if(string_key_exist(args[1], kv_store, watch_index, tx_states)) {
      response = wrong_type;
      return true;
    }
    
    auto it = list_store.find(args[1]);
    if(it == list_store.end() || it->second.empty()){
      response = (args.size() == 3) ? "*0\r\n" : "$-1\r\n";
      return true;
    }

    if(args.size() == 2){
      std::string val = std::move(it->second.front());
      it->second.pop_front();
      touch_watched_key(args[1], watch_index, tx_states);
      if(it->second.empty()) list_store.erase(it);
      response = encode_bulk_string(val);
      return true;
    }

    long long count = std::stoll(args[2]);
    if(count < 0) {
      response = "-ERR value is out of range, must be positive\r\n";
      return true;
    }

    size_t pop_n = std::min(static_cast<size_t>(count), it->second.size());
    response = "*" + std::to_string(pop_n) + "\r\n";

    for(size_t i=0; i<pop_n; i++){
      response += encode_bulk_string(it->second.front());
      it->second.pop_front();
    }
    touch_watched_key(args[1], watch_index, tx_states);
    send_to_all_replicas();

    if(it->second.empty()) list_store.erase(it);
    return true;
  }

  else if(cmd == "LRANGE"){
    if(args.size() < 4){
      response =  "-ERR wrong number of arguments for 'lrange' command\r\n";
      return true;
    }
    std::string key = args[1];
    if(string_key_exist(key, kv_store, watch_index, tx_states)){
      response =  wrong_type;
      return true;
    }

    auto it = list_store.find(key);
    if(it == list_store.end() || it->second.empty()){
      response =  "*0\r\n";
      return true;
    }

    long long len = static_cast<long long>(it->second.size());
    long long start = std::stoll(args[2]);
    long long stop = std::stoll(args[3]);

    if(start < 0) start = start + len;
    if(stop < 0) stop = stop + len;  
    if(start < 0) start = 0;
    if(stop >= len) stop = len - 1;

    if(start >= len || start > stop || stop < 0){
      response = "*0\r\n";
      return true;
    }

    long long count = stop - start + 1;
    response = "*" + std::to_string(count) + "\r\n";
    for(long long idx = start; idx <= stop; idx++){
      response += encode_bulk_string(it->second[idx]);
    }
    return true;
  }

  if(cmd == "XADD"){
    if(args.size() < 5 || (args.size() - 3) % 2 != 0){
      response = "-ERR wrong number of arguments for 'xadd' command\r\n";
      return true;
    }
    const std::string &key = args[1];
    if (string_key_exist(key, kv_store, watch_index, tx_states) || list_store.count(key)) {
      response = wrong_type;
      return true;
    }

    auto it = stream_store.find(key);
    const std::vector<StreamEntry> *existing = (it != stream_store.end()) ? &it->second : nullptr;
    
    StreamID new_id;
    if(!resolve_xadd_id(args[2], existing, new_id, response)){
      return true;
    }

    StreamEntry entry;
    entry.id = new_id;
    entry.fields.reserve((args.size() - 3)/2); 
    for (size_t i = 3; i < args.size(); i += 2) {
      entry.fields.emplace_back(args[i], args[i + 1]);
    }

    stream_store[key].push_back(std::move(entry));
    touch_watched_key(key, watch_index, tx_states);
    response = encode_bulk_string(new_id.to_string());
    wake_blocked_stream_clients(key, stream_store, stream_wait_queues, blocked_stream_clients);
    send_to_all_replicas();
    return true;
  }

  if(cmd == "XRANGE"){
    if(args.size() < 4){
      response = "-ERR wrong number of arguments for 'xrange' command\r\n";
      return true;
    }

    if(string_key_exist(args[1], kv_store, watch_index, tx_states) || list_store.count(args[1])){
      response = wrong_type;
      return true;
    }
    
    auto it = stream_store.find(args[1]);
    if (it == stream_store.end() || it->second.empty()) {
      response = "*0\r\n";
      return true;
    }

    StreamID startId{}, endId{};
    if(!parse_stream_id(args[2], false, startId) || !parse_stream_id(args[3], true, endId)){
      response = "-ERR Invalid stream ID specified as stream command argument\r\n";
      return true;
    }

    auto low = std::lower_bound(
      it->second.begin(), it->second.end(), startId,
      [](const StreamEntry &entry, const StreamID &target) { return entry.id < target; }
    );
    auto high = std::upper_bound(
      low, it->second.end(), endId,
      [](const StreamID &target, const StreamEntry &entry) { return target < entry.id; }
    );

    std::vector<StreamEntry> slice(low, high);
    response = encode_stream_entries(slice);
    return true;
  }

  if(cmd == "XREAD"){
    size_t idx = 1;
    bool is_blocking = false;
    long long block_ms = 0;

    if(idx < args.size() && to_upper(args[1]) == "BLOCK"){
      if(idx +1  >= args.size()){
        response = "-ERR syntax error\r\n";
        return true;
      }
      is_blocking = true;
      block_ms = std::stoll(args[idx+1]);
      if(block_ms < 0){
        response = "-ERR timeout is negative\r\n";
        return true;
      }
      idx+=2;
    }
    if (idx >= args.size() || to_upper(args[idx]) != "STREAMS") {
      response = "-ERR syntax error\r\n";
      return true;
    }

    idx++;

    size_t remaining = args.size() - idx;
    if(remaining % 2 != 0){
      response = "-ERR Unbalanced 'xread' list of streams: for each stream key and ID.\r\n";
      return true;
    }

    size_t num_streams = remaining / 2;
    std::vector<std::pair<std::string, StreamID>> watches;
    watches.reserve(num_streams);

    for(size_t i=0; i<num_streams; i++){
      const std::string &key = args[idx + i];
      const std::string &id = args[idx + num_streams + i];

      if(string_key_exist(key, kv_store, watch_index, tx_states) || list_store.count(key)){
        response = wrong_type;
        return true;
      }

      StreamID startId{};
      if(id == "$"){
        auto s_it = stream_store.find(key);
        startId = (s_it != stream_store.end() && !s_it->second.empty())
                      ? s_it->second.back().id
                      : StreamID{0, 0};
      }
      else if(!parse_stream_id(id, false, startId)){
        response = "-ERR Invalid stream ID specified as stream command argument\r\n";
        return true;
      }

      watches.emplace_back(key, startId);
    }

    std::string immediate = build_xread_response(watches, stream_store);
    if(!immediate.empty()){
      response = std::move(immediate);
      return true;
    }

    if (!is_blocking) {
      response = "*-1\r\n";
      return true;
    }

    BlockedStreamClient bsc;
    bsc.client_fd = client_fd;
    bsc.watches = watches;
    if (block_ms > 0) {
      bsc.has_timeout = true;
      bsc.deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(block_ms);
    }
    std::unordered_set<std::string> seen;
    for (const auto &[k, _] : watches) {
      if (seen.insert(k).second) {
        stream_wait_queues[k].push_back(client_fd);
      }
    }
    blocked_stream_clients[client_fd] = std::move(bsc);
    return false;
  }

  if(cmd == "BLPOP"){
    if (args.size() < 3) {
      response = "-ERR wrong number of arguments for 'blpop' command\r\n";
      return true;
    }
    double timeout_sec = std::stod(args.back());
    if(timeout_sec < 0){
      response = "-ERR timeout is negative\r\n";
      return true;
    }

    for(size_t i=1; i<args.size()-1; i++){
      const std::string &key = args[i];
      if(string_key_exist(key, kv_store, watch_index, tx_states)){
        response = wrong_type;
        return true;
      }

      auto it = list_store.find(key);
      if(it != list_store.end() && !it->second.empty()){
        std::string val = std::move(it->second.front());
        it->second.pop_front();
        touch_watched_key(key, watch_index, tx_states);

        if(it->second.empty()) list_store.erase(it);
        response = encode_blpop_reply(key, val);
        return true;
      }
    }

    // all the watched list are empty so we block this client
    BlockedClient bc;
    bc.client_fd = client_fd;
    if(timeout_sec > 0.0){
      bc.has_timeout = true;
      auto ms = static_cast<long long>(std::llround(timeout_sec*1000.0));
      bc.deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
    }

    std::unordered_set<std::string> seen;
    for(size_t i=1; i<args.size()-1; i++){
      if(seen.insert(args[i]).second){
        bc.keys.push_back(args[i]);
        wait_queues[args[i]].push_back(client_fd);
      }
    } 

    blocked_clients[client_fd] = std::move(bc);
    return false;
  }

  if(cmd == "INCR"){
    if(args.size() < 2){
      response = "-ERR wrong number of arguments for 'incr' command\r\n";
      return true;
    }
    std::string key = args[1];

    if(list_store.count(key) || stream_store.count(key)){
      response = wrong_type;
      return true;
    }

    // key does not exist
    if(!string_key_exist(key, kv_store, watch_index, tx_states)){
      Entry entry;
      entry.value = "1";
      kv_store[key] = std::move(entry);
      touch_watched_key(key, watch_index, tx_states);
      response = ":1\r\n";
      return true;
    }

    uint64_t val = 0;
    if(!parse_u64(kv_store[key].value, val) || val == UINT64_MAX){
      response = "-ERR value is not an integer or out of range\r\n";
      return true;
    }
    val += 1;
    kv_store[key].value = std::to_string(val);
    touch_watched_key(key, watch_index, tx_states);
    response = ":" + std::to_string(val) + "\r\n";
    send_to_all_replicas();
    return true;

  }

  if (cmd == "UNWATCH") {
    unwatch_all(client_fd, watch_index, tx_states);
    response = "+OK\r\n";
    return true;
  }

  if(cmd == "INFO"){
    std::string info;
    info += "# Replication\r\n";
    info += "role:" + repl.role + "\r\n";
    info += "master_replid:" + repl.master_replid + "\r\n";
    info += "master_repl_offset:" + std::to_string(repl.master_repl_offset) + "\r\n"; 

    response = encode_bulk_string(info);
    return true;
  }

  if(cmd == "REPLCONF"){
    if(args.size() < 3){
      response = "-ERR wrong number of arguments for 'replconf' command\r\n";
      return true;
    }
    std::string sub = to_upper(args[1]);

    if (sub == "GETACK") {
      response = encode_resp_array({"REPLCONF", "ACK", std::to_string(repl.slave_repl_offset)});
      return true;
    }

    if(sub == "ACK"){
      long long ack_offset = std::stoll(args[2]);
      repl.replica_ack_offsets[client_fd] = ack_offset;
      check_blocked_waits(repl, blocked_wait_clients);
      return false;
    }

    response = "+OK\r\n";
    return true;
  }

  if(cmd == "PSYNC"){
    if(args.size() < 3){
      response = "-ERR wrong number of arguments for 'psync' command\r\n";
      return true;
    }

    std::string fullresync = "+FULLRESYNC " + repl.master_replid + " " + 
                              std::to_string(repl.master_repl_offset) + "\r\n";

    size_t rdb_len = sizeof(EMPTY_RDB);
    fullresync += "$" + std::to_string(rdb_len) + "\r\n";
    fullresync.append(reinterpret_cast<const char*>(EMPTY_RDB), rdb_len);

    repl.replica_id.insert(client_fd);
    repl.replica_ack_offsets[client_fd] = 0;
    response = std::move(fullresync);
    return true;
  }

  if(cmd == "WAIT"){
    if (args.size() != 3) {
      response = "-ERR wrong number of arguments for 'wait' command\r\n";
      return true;
    }

    ssize_t num_replicas = std::stoull(args[1]);
    long long timeout_ms = std::stoull(args[2]);

    if(num_replicas == 0 || repl.master_replid.size() == 0) {
      response = ":0\r\n";
      return true;
    }

    long long target_offset = repl.master_repl_offset;
    int already_acked = count_acked_replicas(repl, target_offset);
    if (already_acked >= num_replicas) {
      response = ":" + std::to_string(already_acked) + "\r\n";
      return true;
    }

    std::string ack_cmd = encode_resp_array({"REPLCONF", "GETACK", "*"});
    for(auto replica_id: repl.replica_id){
      send(replica_id, ack_cmd.data(), ack_cmd.size(), 0);
    }

    // register the client fd
    BlockedWaitClient bw;
    bw.client_fd = client_fd;
    bw.num_replicas = num_replicas;
    bw.target_offset = target_offset;
    if (timeout_ms > 0) {
      bw.has_timeout = true;
      bw.deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    }
    blocked_wait_clients[client_fd] = bw;
    return false;
  }

  if(cmd == "TYPE"){
    if(args.size()<2){
      response = "-ERR wrong number of arguments for 'type' command\r\n";
      return true;
    }
    if(string_key_exist(args[1], kv_store, watch_index, tx_states)){
      response = "+string\r\n";
      return true;
    }
    if(list_store.find(args[1]) != list_store.end()){
      response = "+list\r\n";
      return true;
    }
    else if(stream_store.find(args[1]) != stream_store.end()){
      response = "+stream\r\n";
      return true;
    }
    
    response = "+none\r\n";
    return true;
  } 

  if(cmd == "CONFIG"){
    if(args.size() < 3) {
      response = "-ERR wrong number of arguments for 'config' command\r\n";
      return true;
    }
    std::string sub_cmd = to_upper(args[1]);
    if(sub_cmd == "GET"){
      std::string param = to_upper(args[2]);
      if (param == "DIR") {
        response = encode_resp_array({"dir", config.dir});
        return true;
      } else if(param == "APPENDONLY"){
        response = encode_resp_array({"appendonly", config.appendonly});
        return true;
      } else if(param == "APPENDDIRNAME"){
        response = encode_resp_array({"appenddirname", config.appenddirname});
        return true;
      } else if(param == "APPENDFILENAME"){
        response = encode_resp_array({"appendfilename", config.appendfilename});
        return true;
      } else if(param == "APPENDFSYNC"){
        response = encode_resp_array({"appendfsync", config.appendfsync});
        return true;
      } else if (param == "DBFILENAME") {
        response = encode_resp_array({args[2], config.dbfilename});
        return true;
      }
    }
    response = "*0\r\n";
    return true;
  }

  if(cmd == "KEYS"){
    if(args.size() < 2) {
      response = "-ERR wrong number of arguments for 'keys' command\r\n";
      return true;
    }

    const std::string &pattern = args[1];
    size_t star = pattern.find('*');
    std::string prefix = (star == std::string::npos) ? pattern : pattern.substr(0, star);
    auto now = std::chrono::steady_clock::now();

    std::vector<std::string> keys;
    for (auto it = kv_store.begin(); it != kv_store.end(); ) {
      if (it->second.has_expiry && it->second.expires_at <= now) {
        touch_watched_key(it->first, watch_index, tx_states);
        it = kv_store.erase(it);
        continue;
      }
      bool match = (pattern == "*") ||
                   (star == std::string::npos
                      ? it->first == pattern
                      : it->first.compare(0, prefix.size(), prefix) == 0);
      if (match) {
        keys.push_back(it->first);
      }
      ++it;
    }

    response = encode_resp_array(keys);
    return true;    
  }

  if(cmd == "SUBSCRIBE"){
    if(args.size() < 2) {
      response = "-ERR wrong number of arguments for 'SUBSCRIBE' command\r\n";
      return true;
    }
    pubsub.sub_mode.insert(client_fd);
    std::string channel = args[1];
    pubsub.channel_subscriber[channel].insert(client_fd);
    pubsub.client_channel[client_fd].insert(channel);
    size_t count = pubsub.client_channel[client_fd].size();

    response = "*3\r\n" + encode_bulk_string("subscribe") + encode_bulk_string(channel)+ ":"+ std::to_string(count)+ "\r\n";
    return true;
  }

  if(cmd == "PUBLISH"){
    if(args.size() < 3) {
      response = "-ERR wrong number of arguments for 'PUBLISH' command\r\n";
      return true;
    }
    auto it = pubsub.channel_subscriber.find(args[1]);
    if(it == pubsub.channel_subscriber.end()){
      response = "-ERR channel does not exist\r\n";
      return true;
    }
    std::string message = encode_resp_array({"message", args[1], args[2]});
    for(auto client: it->second){
      send(client, message.data(), message.size(), 0);
    }

    response = ":" + std::to_string(it->second.size()) + "\r\n";
    return true; 
  }

  if(cmd == "UNSUBSCRIBE"){
    if(args.size() < 2) {
      response = "-ERR wrong number of arguments for 'unsubscribe' command\r\n";
      return true;
    }
    auto c_it = pubsub.client_channel.find(client_fd);
    if(c_it != pubsub.client_channel.end()){
      c_it->second.erase(args[1]);
      if(c_it->second.empty()) pubsub.client_channel.erase(c_it);
      pubsub.channel_subscriber[args[1]].erase(client_fd); 
    }
    response = "*3\r\n" + encode_bulk_string("unsubscribe") + encode_bulk_string(args[1]) + ":" + std::to_string(pubsub.client_channel[client_fd].size()) + "\r\n";
    return true;

  }

  response = "-ERR unknown command '" + args[0] + "'\r\n";
  return true;
}

bool process_command(int client_fd,
                    const std::vector<std::string> &args, 
                    KVStore &kv_store, 
                    StreamStore &stream_store,
                    ListStore &list_store,
                    WaitQueues &wait_queues,
                    BlockedMap &blocked_clients,
                    StreamWaitQueues &stream_wait_queues,
                    BlockedStreamMap &blocked_stream_clients,
                    TxMap &tx_states,
                    WatchIndex &watch_index,
                    ReplicationState &repl,
                    PubSubState &pubsub,
                    BlockedWaitMap &blocked_wait_clients,
                    const Config &config,
                    AofState &aof,
                    std::string &response){
  if(args.empty()){
    response = "-ERR empty command\r\n";
    return true;
  }

  std::string cmd = to_upper(args[0]);
  ClientTxState &tx = tx_states[client_fd];

  if(pubsub.sub_mode.find(client_fd) != pubsub.sub_mode.end()){
    if(cmd != "SUBSCRIBE" && cmd != "UNSUBSCRIBE" && cmd != "PSUBSCRIBE" && cmd != "PUNSUBSCRIBE" && cmd != "PING" && cmd != "QUIT"){
      response = "-ERR Can't execute '" + cmd + "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context\r\n"; 
      return true;
    }
  }

  if(cmd == "WATCH"){
    if(tx.in_multi){
      response = "-ERR WATCH inside MULTI is not allowed\r\n";
      return true;
    }
    if(args.size() < 2) {
      response = "-ERR wrong number of arguments for 'watch' command\r\n";
      return true;
    }

    for(size_t i=1; i<args.size(); i++){
      tx.watched_keys.insert(args[i]);
      watch_index[args[i]].insert(client_fd);
    }

    response = "+OK\r\n";
    return true;
  }

  if(cmd == "MULTI"){
    if(tx.in_multi){
      response = "-ERR MULTI calls can not be nested\r\n";
      return true;
    }

    tx.in_multi = true;
    tx.queue.clear();
    response = "+OK\r\n";
    return true;
  }

  if(cmd == "DISCARD"){
    if(!tx.in_multi){
      response = "-ERR DISCARD without MULTI\r\n";
      return true;
    }

    tx.in_multi = false;
    tx.queue.clear();
    unwatch_all(client_fd, watch_index, tx_states);
    response = "+OK\r\n";
    return true;
  }

  if(cmd == "EXEC"){
    if(!tx.in_multi){
      response = "-ERR EXEC without MULTI\r\n";
      return true;
    }

    for (const auto &wk : tx.watched_keys) {
      string_key_exist(wk, kv_store, watch_index, tx_states);
    }

    auto queued = std::move(tx.queue);
    bool aborted = tx.dirty;
    tx.in_multi = false;
    tx.queue.clear();
    unwatch_all(client_fd, watch_index, tx_states);

    if(aborted){
      response = "*-1\r\n";
      return true;
    }

    response = "*" + std::to_string(queued.size()) + "\r\n";
    for(auto &queued_args: queued){
      std::string cmd_reply;
      if(execute_command(client_fd, queued_args, kv_store, stream_store, list_store,
                        wait_queues, blocked_clients, stream_wait_queues,
                        blocked_stream_clients,tx_states, watch_index, repl, pubsub,
                        blocked_wait_clients, config, aof, cmd_reply)){
        response += cmd_reply;
      }else{
        response += "*-1\r\n";
      }
    }
    return true;
  }

  if(tx.in_multi){
    tx.queue.push_back(args);
    response = "+QUEUED\r\n";
    return true;
  }

  return execute_command(client_fd, args, kv_store, stream_store, list_store,
                         wait_queues, blocked_clients, stream_wait_queues,
                         blocked_stream_clients, tx_states, watch_index, 
                         repl, pubsub, blocked_wait_clients, config, aof, response);
}

bool read_resp_line(int fd, std::string &buf, std::string &line) {
  while (true) {
    size_t end = buf.find("\r\n");
    if (end != std::string::npos) {
      line = buf.substr(0, end + 2);
      buf.erase(0, end + 2);
      return true;
    }
    char tmp[1024];
    ssize_t n = recv(fd, tmp, sizeof(tmp), 0);
    if (n <= 0) return false;
    buf.append(tmp, n);
  }
}

// reading the empty rdb file
bool consume_rdb_payload(int fd, std::string &buf) {
  std::string header;
  if (!read_resp_line(fd, buf, header)) return false;
  if (header.size() < 4 || header[0] != '$') return false;

  uint64_t rdb_len = 0;
  if (!parse_u64(header.substr(1, header.size() - 3), rdb_len)) return false;

  while (buf.size() < rdb_len) {
    char tmp[1024];
    ssize_t n = recv(fd, tmp, sizeof(tmp), 0);
    if (n <= 0) return false;
    buf.append(tmp, n);
  }
  buf.erase(0, rdb_len);
  return true;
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

// send handshake to master
int connect_and_handshake_master(const ReplicationState &repl,
                                 int listening_port,
                                 std::string &master_buffer){
  struct addrinfo hints{}, *res = nullptr;
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;

  std::string port_str = std::to_string(repl.master_port);
  if(getaddrinfo(repl.master_host.c_str(), port_str.c_str(), &hints, &res) != 0){
    std::cerr << "Failed to resolve master host\r\n";
    return -1;
  }

  int master_fd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
  if(master_fd < 0 || connect(master_fd, res->ai_addr, res->ai_addrlen) < 0){
    std::cerr<<"Failed to connect to master\n";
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

  if(!consume_rdb_payload(master_fd, master_buffer)) return -1;

  return master_fd;
}

bool read_le_u32(std::ifstream &in, uint32_t &out) {
  unsigned char buf[4];
  if (!in.read(reinterpret_cast<char*>(buf), 4)) return false;
  out = uint32_t(buf[0]) |
        (uint32_t(buf[1]) << 8) |
        (uint32_t(buf[2]) << 16) |
        (uint32_t(buf[3]) << 24);
  return true;
}

bool read_le_u64(std::ifstream &in, uint64_t &out) {
  unsigned char buf[8];
  if (!in.read(reinterpret_cast<char*>(buf), 8)) return false;
  out = 0;
  for (int i = 0; i < 8; i++) {
    out |= (uint64_t(buf[i]) << (i * 8));
  }
  return true;
}

bool read_rdb_length(std::ifstream &in, uint64_t &out, bool *is_encoded = nullptr){
  unsigned char first;
  if(!in.read(reinterpret_cast<char*>(&first), 1)) return false;

  if (is_encoded) *is_encoded = false;
  unsigned char type = (first >> 6) & 0x03;

  if(type == 0){
    out = first & 0x3F;
    return true;
  }
  if(type == 1){
    unsigned char second;
    if(!in.read(reinterpret_cast<char*>(&second), 1)) return false;
    out = (uint64_t(first & 0x3F) << 8) | uint64_t(second);
    return true;
  }
  if(type == 2){
    if (first == 0x80) {
      unsigned char buf[4];
      if (!in.read(reinterpret_cast<char*>(buf), 4)) return false;
      out = (uint64_t(buf[0]) << 24) |
            (uint64_t(buf[1]) << 16) |
            (uint64_t(buf[2]) << 8)  |
            uint64_t(buf[3]);
      return true;
    }
    if (first == 0x81) {
      unsigned char buf[8];
      if (!in.read(reinterpret_cast<char*>(buf), 8)) return false;
      out = 0;
      for (int i = 0; i < 8; i++) {
        out = (out << 8) | uint64_t(buf[i]);
      }
      return true;
    }
    return false;
  }

  if (!is_encoded) return false;
  *is_encoded = true;
  out = first & 0x3F;
  return true;
}

bool read_rdb_string(std::ifstream &in, std::string &out){
  uint64_t val = 0;
  bool is_encoded = false;
  if(!read_rdb_length(in, val, &is_encoded)) return false;

  if(!is_encoded){
    out.resize(val);
    if(val > 0 && !in.read(&out[0], val)) return false;
    return true;
  }

  if (val == 0) { // 8-bit signed int (0xC0)
    unsigned char b;
    if (!in.read(reinterpret_cast<char*>(&b), 1)) return false;
    out = std::to_string(static_cast<int8_t>(b));
    return true;
  }
  if (val == 1) { // 16-bit LE signed int (0xC1)
    unsigned char buf[2];
    if (!in.read(reinterpret_cast<char*>(buf), 2)) return false;
    uint16_t raw = uint16_t(buf[0]) | (uint16_t(buf[1]) << 8);
    out = std::to_string(static_cast<int16_t>(raw));
    return true;
  }
  if (val == 2) { // 32-bit LE signed int (0xC2)
    uint32_t raw = 0;
    if (!read_le_u32(in, raw)) return false;
    out = std::to_string(static_cast<int32_t>(raw));
    return true;
  }

  // val == 3 (LZF compressed string) not handled yet
  return false;
}

bool skip_rdb_string(std::ifstream &in){
  std::string tmp;
  return read_rdb_string(in, tmp);
}

bool load_rdb(const std::string &dir, 
              const std::string &filename,
              KVStore &kv_store){
  if(dir.empty() || filename.empty()) return true;

  std::string path = dir + "/" + filename;
  std::ifstream in(path, std::ios::binary);
  if(!in) return true;

  char header[9];
  if(!in.read(header, 9) || std::string(header, 5) != "REDIS"){
    return false;
  }

  while(true){
    unsigned char marker;
    if (!in.read(reinterpret_cast<char*>(&marker), 1)) break;

    if(marker == 0xFF){                       // EOF section
      break;
      // todo: do check sum later
    }

    if(marker == 0xFA){                       // metadata section 
      if (!skip_rdb_string(in) || !skip_rdb_string(in)) // name & value
        return false;                                   
      continue;
    }

    if(marker == 0xFE){                       // database subsection
      uint64_t db_index;
      if (!read_rdb_length(in, db_index)) return false;
      continue;
    }

    if (marker == 0xFB) { // hash-table sizes
      uint64_t size1 = 0, size2 = 0;
      if (!read_rdb_length(in, size1) || !read_rdb_length(in, size2)) return false;
      continue;
    }

    bool has_expiry = false;
    uint64_t expiry_ms = 0;
    unsigned char value_type = marker;

    if (value_type == 0xFC || value_type == 0xFD) {
      has_expiry = true;
      if (value_type == 0xFC) {
        if (!read_le_u64(in, expiry_ms)) return false;
      } else {
        uint32_t sec = 0;
        if (!read_le_u32(in, sec)) return false;
        expiry_ms = uint64_t(sec) * 1000ULL;
      }
      if (!in.read(reinterpret_cast<char*>(&value_type), 1)) return false;
    }

    if(value_type != 0x00){
      // toddo handle other value types later as required by challenge
      break;
    }

    std::string key, value;
    if(!read_rdb_string(in, key)) break;
    if(!read_rdb_string(in, value)) break;

    Entry e;
    e.value = std::move(value);
    if (has_expiry) {
      auto now_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::system_clock::now().time_since_epoch()).count());
      if (expiry_ms <= now_ms) {
        continue;
      }
      e.has_expiry = true;
      e.expires_at = std::chrono::steady_clock::now() +
                     std::chrono::milliseconds(expiry_ms - now_ms);
    }
    kv_store[std::move(key)] = std::move(e);
  }
  return true;
}

bool find_active_aof_file(const std::filesystem::path &manifest_path, std::string &out_filename){
  std::ifstream in(manifest_path);
  if (!in) {
    std::cerr << "Failed to open manifest file: " << manifest_path << "\n";
    return false;
  }
  std::string line;
  bool found = false;
  uint64_t best_seq = 0;

  while (std::getline(in, line)) {
    std::istringstream iss(line);
    std::vector<std::string> tokens;
    std::string tok;
    while (iss >> tok) {
      tokens.push_back(std::move(tok));
    }

    if (tokens.size() >= 6 &&
        tokens[0] == "file" &&
        tokens[2] == "seq" &&
        tokens[4] == "type" &&
        tokens[5] == "i") {
      uint64_t seq = 0;
      if (!parse_u64(tokens[3], seq)) {
        continue;
      }
      if (!found || seq >= best_seq) {
        found = true;
        best_seq = seq;
        out_filename = tokens[1];
      }
    }
  }
  if (!found) {
    std::cerr << "No active 'type i' entry found in manifest: " << manifest_path << "\n";
    return false;
  }
  return true;
}

bool init_aof(const Config &config, AofState &aof){
  if (to_upper(config.appendonly) != "YES") {
    return true;
  }

  if (config.dir.empty() || config.appenddirname.empty() || config.appendfilename.empty()) {
    std::cerr << "Invalid empty AOF path configuration.\n";
    return false;
  }

  std::filesystem::path base = config.dir;
  std::filesystem::path full_path = base / config.appenddirname;

  std::error_code ec;
  std::filesystem::create_directories(full_path, ec);
  if (ec) {
    std::cerr << "Failed to create AOF directory " << full_path << ": " << ec.message() << "\n";
    return false;
  }

  std::filesystem::path manifest_file = full_path / (config.appendfilename + ".manifest");
  bool manifest_exists = std::filesystem::exists(manifest_file, ec);
  if (ec) {
    std::cerr << "Failed to check manifest file " << manifest_file << ": " << ec.message() << "\n";
    return false;
  }

  if (!manifest_exists) {
    std::string default_incr = config.appendfilename + ".1.incr.aof";
    std::filesystem::path aof_file = full_path / default_incr;
    std::ofstream create_aof(aof_file, std::ios::app | std::ios::binary);
    if (!create_aof) {
      std::cerr << "Failed to create AOF file: " << aof_file << "\n";
      return false;
    }
    create_aof.close();

    std::ofstream m_aof(manifest_file, std::ios::out | std::ios::trunc);
    if (!m_aof) {
      std::cerr << "Failed to create manifest file: " << manifest_file << "\n";
      return false;
    }

    m_aof << "file " << default_incr << " seq 1 type i\n";
    m_aof.flush();
    m_aof.close();
    if (!m_aof) {
      std::cerr << "Failed to write manifest file: " << manifest_file << "\n";
      return false;
    }
  }

  std::string active_filename;
  if (!find_active_aof_file(manifest_file, active_filename)) {
    return false;
  }

  std::filesystem::path active_aof_path = full_path / active_filename;
  int fd = open(active_aof_path.c_str(), O_WRONLY | O_APPEND | O_CREAT, 0644);
  if (fd < 0) {
    std::cerr << "Failed to open AOF file " << active_aof_path << ": " << std::strerror(errno) << "\n";
    return false;
  }

  aof.enabled = true;
  aof.fsync_policy = to_upper(config.appendfsync);
  aof.fd = fd;
  aof.active_path = active_aof_path;
  return true;
}

bool replay_aof(KVStore &kv_store,
                StreamStore &stream_store,
                ListStore &list_store,
                WaitQueues &wait_queues,
                BlockedMap &blocked_clients,
                StreamWaitQueues &stream_wait_queues,
                BlockedStreamMap &blocked_stream_clients,
                TxMap &tx_states,
                WatchIndex &watch_index,
                ReplicationState &repl,
                PubSubState &pubsub,
                BlockedWaitMap &blocked_wait_clients,
                const Config &config,
                AofState &aof) {

  if (!aof.enabled || aof.active_path.empty()) {
    return true;
  }
  
  std::ifstream in(aof.active_path, std::ios::binary);
  if (!in) {
    std::cerr << "Failed to open AOF file for replay: " << aof.active_path << "\n";
    return false;
  }

  std::ostringstream ss;
  ss << in.rdbuf();
  if (in.bad()) {
    std::cerr << "Failed to read AOF file for replay: " << aof.active_path << "\n";
    return false;
  }

  std::string buffer = ss.str();
  if (buffer.empty()) {
    return true;
  }

  bool prev_enabled = aof.enabled;
  aof.enabled = false;

  std::vector<std::string> args;
  size_t consumed = 0;
  while (try_parse_resp(buffer, args, &consumed)) {
    std::string dummy_response;
    execute_command(-1, args, kv_store, stream_store, list_store,
                    wait_queues, blocked_clients, stream_wait_queues,
                    blocked_stream_clients, tx_states, watch_index,
                    repl, pubsub, blocked_wait_clients, config, aof, dummy_response);
  }

  aof.enabled = prev_enabled;

  if (!buffer.empty()) {
    std::cerr << "Warning: " << buffer.size()
              << " unparsed trailing byte(s) in AOF file: " << aof.active_path << "\n";
  }

  return true;
}

int main(int argc, char **argv) {
  int port = 6379;
  ReplicationState repl;
  Config config;

  for(int i=1; i<argc; i++){
    std::string_view arg{argv[i]};
    if(arg == "--port" && i + 1 < argc){
      std::string_view sv{argv[++i]};
      auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), port);
      if (ec != std::errc{} || ptr != sv.data() + sv.size() || port < 1 || port > 65535) {
        std::cerr << "invalid port: " << sv << "\n";
        return 1;
      }
    }
    else if(arg == "--replicaof" && i + 1 < argc){
      std::string master_arg = argv[++i];
      size_t space = master_arg.find(" ");
      if(space == std::string::npos){
        std::cerr << "invalid --replicaof argument\n";
        return 1;
      }
      repl.role = "slave";
      repl.master_host = master_arg.substr(0, space);
      repl.master_port = std::stoi(master_arg.substr(space+1));
    }
    else if(arg == "--dir" && i + 1 < argc){
      config.dir = argv[++i];
    }
    else if(arg == "--dbfilename" && i + 1 < argc){
      config.dbfilename = argv[++i];
    }
    else if(arg == "--appendonly" && i+1 < argc){
      config.appendonly = argv[++i];
    }
    else if(arg == "--appenddirname" && i+1 < argc){
      config.appenddirname = argv[++i];
    }
    else if(arg == "--appendfilename" && i+1 < argc){
      config.appendfilename = argv[++i];
    }
    else if(arg == "--appendfsync" && i+1 < argc){
      config.appendfsync = argv[++i];
    }
  }
  std::cout << std::unitbuf;
  std::cerr << std::unitbuf;
  
  int server_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (server_fd < 0) {
   std::cerr << "Failed to create server socket\n";
   return 1;
  }

  int reuse = 1;
  if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0) {
    std::cerr << "setsockopt failed\n";
    return 1;
  }
  
  struct sockaddr_in server_addr;                   // a structure that holds ipv4 address and port number
  server_addr.sin_family = AF_INET;                 // specifies ipv4
  server_addr.sin_addr.s_addr = INADDR_ANY;         // accept connections from any network interface available on machine
  server_addr.sin_port = htons(port);               // setting port number to 6379 

  // bind the socket to the ip address and port number specified in server_addr
  if (bind(server_fd, (struct sockaddr *) &server_addr, sizeof(server_addr)) != 0) {
    std::cerr << "Failed to bind to port "<< port <<"\n";
    return 1;
  }
  
  int connection_backlog = 5;                       // maximum number of pending connections that can be queued up before the kernel starts rejecting new connection attempts 
  if (listen(server_fd, connection_backlog) != 0) { // listen for incoming connections on the socket
    std::cerr << "listen failed\n";
    return 1;
  }
  
  std::vector<struct pollfd> fds;
  fds.push_back({server_fd, POLLIN, 0});

  std::unordered_map<int, std::string> client_buffers; // map to store incomming partial bytes per client
  KVStore kv_store;
  ListStore list_store;
  WaitQueues wait_queues;
  BlockedMap blocked_clients;
  StreamStore stream_store;
  StreamWaitQueues stream_wait_queues;
  BlockedStreamMap blocked_stream_clients;
  TxMap tx_states;
  WatchIndex watch_index;
  BlockedWaitMap blocked_wait_clients;
  AofState aof;
  PubSubState pubsub;

  load_rdb(config.dir, config.dbfilename, kv_store);
  if (!init_aof(config, aof)) {
    return 1;
  }
  if (!replay_aof(kv_store, stream_store, list_store,
                  wait_queues, blocked_clients, stream_wait_queues,
                  blocked_stream_clients, tx_states, watch_index,
                  repl, pubsub, blocked_wait_clients, config, aof)) {
    if (aof.fd >= 0) close(aof.fd);
    return 1;
  }

  auto handle_client_buffer = [&](int fd) {
    std::vector<std::string> args;
    size_t consumed = 0;
    while (try_parse_resp(client_buffers[fd], args, &consumed)) {
      std::string response;
      bool has_reply = process_command(fd, args, kv_store, stream_store, list_store,
                                      wait_queues, blocked_clients, stream_wait_queues,
                                      blocked_stream_clients, tx_states, watch_index, repl, 
                                      pubsub, blocked_wait_clients, config, aof, response);
      if (repl.role == "slave" && fd == repl.master_fd) {
        // Only reply to REPLCONF GETACK from master; stay silent for all other commands
        if (args.size() >= 2 && to_upper(args[0]) == "REPLCONF" && to_upper(args[1]) == "GETACK" && has_reply) {
          send(fd, response.data(), response.size(), 0);
        }
        repl.slave_repl_offset += static_cast<long long>(consumed);
      } else if (has_reply) {
        send(fd, response.data(), response.size(), 0);
      }
    }
  };

  if(repl.role == "slave"){
    std::string master_buf;
    repl.master_fd = connect_and_handshake_master(repl, port, master_buf);
    if(repl.master_fd < 0){
      return 1;
    }
    client_buffers[repl.master_fd] = std::move(master_buf);
    handle_client_buffer(repl.master_fd);
    fds.push_back({repl.master_fd, POLLIN, 0});
  }

  while(true){
    int timeout_ms = compute_poll_timeout_ms(blocked_clients, blocked_stream_clients, blocked_wait_clients);
    int ready_count = poll(fds.data(), fds.size(), timeout_ms); // waits until any of the fds have a event 
    if(ready_count < 0){
      std::cerr << "poll failed\n";
      break;
    }

    // Check if any blocked BLPOP clients timed out
    process_blpop_timeouts(wait_queues, blocked_clients);
    process_stream_timeouts(stream_wait_queues, blocked_stream_clients);
    process_wait_timeouts(repl, blocked_wait_clients);

    // the client is accepted 1 at a time and each time first we check the client fd then at 
    // last the server fd for the clients 
    for(int i = static_cast<int>(fds.size())-1; i>=0; --i){ 
      if(fds[i].revents & POLLIN){                      // if ith fd has an pollin event 
        if(fds[i].fd == server_fd){
          struct sockaddr_in client_addr{};
          socklen_t client_addr_len = sizeof(client_addr);
          int client_fd = accept(server_fd, (struct sockaddr *)&client_addr, &client_addr_len);

          if(client_fd >= 0){
            std::cout<< "Client Connected (fd= " << client_fd << ")\n";
            fds.push_back({client_fd, POLLIN, 0});
          }
        }
        else{
          char buffer[1024];
          int client_fd = fds[i].fd;
          ssize_t bytes_received = recv(client_fd, buffer, sizeof(buffer), 0);

          if(bytes_received <= 0){
            std::cout<< "Client Disconnected (fd= " << client_fd << ")\n";

            if(client_fd == repl.master_fd){
              repl.master_fd = -1;
            }

            unblock_client(client_fd, wait_queues, blocked_clients);
            unblock_stream_client(client_fd, stream_wait_queues, blocked_stream_clients);
            unwatch_all(client_fd, watch_index, tx_states);
            unsubscribe_all(client_fd, pubsub);
            tx_states.erase(client_fd);
            client_buffers.erase(client_fd);
            blocked_wait_clients.erase(client_fd);
            repl.replica_id.erase(client_fd);
            repl.replica_ack_offsets.erase(client_fd);

            close(client_fd);
            fds.erase(fds.begin() + i);
          }
          else{
            client_buffers[client_fd].append(buffer, bytes_received);
            handle_client_buffer(client_fd);
          }
        }
      }
    }
  }
  
  if(aof.fd >= 0){
    close(aof.fd);
  }
  close(server_fd);
  return 0;
}