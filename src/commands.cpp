#include "commands.hpp"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <sys/socket.h>
#include <unordered_set>
#include <utility>

#include "persistence.hpp"
#include "replication.hpp"
#include "resp.hpp"
#include "state_helpers.hpp"

namespace {

const std::string kWrongTypeError =
    "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

bool handle_string_command(const std::string &cmd,
                           int client_fd,
                           const std::vector<std::string> &args,
                           ServerState &state,
                           std::string &response,
                           bool &should_reply) {
  if (cmd == "PING") {
    if (args.size() > 1) {
      response = encode_bulk_string(args[1]);
    } else if (state.pubsub.sub_mode.find(client_fd) != state.pubsub.sub_mode.end()) {
      response = encode_resp_array({"pong", ""});
    } else {
      response = "+PONG\r\n";
    }
    should_reply = true;
    return true;
  }

  if (cmd == "ECHO") {
    if (args.size() < 2) {
      response = "-ERR wrong number of arguments for 'echo' command\r\n";
    } else {
      response = encode_bulk_string(args[1]);
    }
    should_reply = true;
    return true;
  }

  if (cmd == "SET") {
    if (args.size() < 3) {
      response = "-ERR wrong number of arguments for 'set' command\r\n";
      should_reply = true;
      return true;
    }

    Entry entry;
    entry.value = args[2];

    for (size_t i = 3; i < args.size(); i++) {
      std::string opt = to_upper(args[i]);
      if (opt == "PX" && i + 1 < args.size()) {
        long long ms = std::stoll(args[++i]);
        entry.has_expiry = true;
        entry.expires_at = std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
      } else if (opt == "EX" && i + 1 < args.size()) {
        long long sec = std::stoll(args[++i]);
        entry.has_expiry = true;
        entry.expires_at = std::chrono::steady_clock::now() + std::chrono::seconds(sec);
      } else {
        response = "-ERR syntax Error\r\n";
        should_reply = true;
        return true;
      }
    }

    state.list_store.erase(args[1]);
    state.kv_store[args[1]] = std::move(entry);
    touch_watched_key(args[1], state.watch_index, state.tx_states);
    propagate_to_replicas(state.repl, args);
    append_aof(state.aof, args);
    response = "+OK\r\n";
    should_reply = true;
    return true;
  }

  if (cmd == "GET") {
    if (args.size() < 2) {
      response = "-ERR wrong number of arguments for 'get' command\r\n";
      should_reply = true;
      return true;
    }
    if (state.list_store.count(args[1])) {
      response = kWrongTypeError;
      should_reply = true;
      return true;
    }
    if (!string_key_exist(args[1], state.kv_store, state.watch_index, state.tx_states)) {
      response = "$-1\r\n";
      should_reply = true;
      return true;
    }

    auto it = state.kv_store.find(args[1]);
    if (it->second.has_expiry && std::chrono::steady_clock::now() >= it->second.expires_at) {
      state.kv_store.erase(it);
      response = "$-1\r\n";
    } else {
      response = encode_bulk_string(it->second.value);
    }
    should_reply = true;
    return true;
  }

  if (cmd == "INCR") {
    if (args.size() < 2) {
      response = "-ERR wrong number of arguments for 'incr' command\r\n";
      should_reply = true;
      return true;
    }
    const std::string &key = args[1];

    if (state.list_store.count(key) || state.stream_store.count(key)) {
      response = kWrongTypeError;
      should_reply = true;
      return true;
    }

    if (!string_key_exist(key, state.kv_store, state.watch_index, state.tx_states)) {
      Entry entry;
      entry.value = "1";
      state.kv_store[key] = std::move(entry);
      touch_watched_key(key, state.watch_index, state.tx_states);
      response = ":1\r\n";
      propagate_to_replicas(state.repl, args);
      should_reply = true;
      return true;
    }

    uint64_t val = 0;
    if (!parse_u64(state.kv_store[key].value, val) || val == UINT64_MAX) {
      response = "-ERR value is not an integer or out of range\r\n";
      should_reply = true;
      return true;
    }
    val += 1;
    state.kv_store[key].value = std::to_string(val);
    touch_watched_key(key, state.watch_index, state.tx_states);
    response = ":" + std::to_string(val) + "\r\n";
    propagate_to_replicas(state.repl, args);
    should_reply = true;
    return true;
  }

  return false;
}

bool handle_list_command(const std::string &cmd,
                         int client_fd,
                         const std::vector<std::string> &args,
                         ServerState &state,
                         std::string &response,
                         bool &should_reply) {
  if (cmd == "RPUSH" || cmd == "LPUSH") {
    if (args.size() < 3) {
      response = "-ERR wrong number of arguments for 'rpush' command\r\n";
      should_reply = true;
      return true;
    }
    const std::string &key = args[1];
    if (string_key_exist(key, state.kv_store, state.watch_index, state.tx_states)) {
      response = kWrongTypeError;
      should_reply = true;
      return true;
    }
    auto &lst = state.list_store[key];
    touch_watched_key(key, state.watch_index, state.tx_states);
    for (size_t i = 2; i < args.size(); i++) {
      if (cmd == "RPUSH") lst.push_back(args[i]);
      else lst.push_front(args[i]);
    }

    response = ":" + std::to_string(lst.size()) + "\r\n";
    propagate_to_replicas(state.repl, args);
    wake_blocked_client(key, state.list_store, state.wait_queues, state.blocked_clients);
    should_reply = true;
    return true;
  }

  if (cmd == "LLEN") {
    if (args.size() < 2) {
      response = "-ERR wrong number of arguments for 'llen' command\r\n";
      should_reply = true;
      return true;
    }
    if (string_key_exist(args[1], state.kv_store, state.watch_index, state.tx_states)) {
      response = kWrongTypeError;
      should_reply = true;
      return true;
    }

    auto it = state.list_store.find(args[1]);
    size_t len = (it == state.list_store.end()) ? 0 : it->second.size();
    response = ":" + std::to_string(len) + "\r\n";
    should_reply = true;
    return true;
  }

  if (cmd == "LPOP") {
    if (args.size() < 2 || args.size() > 3) {
      response = "-ERR wrong number of arguments for 'lpop' command\r\n";
      should_reply = true;
      return true;
    }
    if (string_key_exist(args[1], state.kv_store, state.watch_index, state.tx_states)) {
      response = kWrongTypeError;
      should_reply = true;
      return true;
    }

    auto it = state.list_store.find(args[1]);
    if (it == state.list_store.end() || it->second.empty()) {
      response = (args.size() == 3) ? "*0\r\n" : "$-1\r\n";
      should_reply = true;
      return true;
    }

    if (args.size() == 2) {
      std::string val = std::move(it->second.front());
      it->second.pop_front();
      touch_watched_key(args[1], state.watch_index, state.tx_states);
      propagate_to_replicas(state.repl, args);
      if (it->second.empty()) state.list_store.erase(it);
      response = encode_bulk_string(val);
      should_reply = true;
      return true;
    }

    long long count = std::stoll(args[2]);
    if (count < 0) {
      response = "-ERR value is out of range, must be positive\r\n";
      should_reply = true;
      return true;
    }

    size_t pop_n = std::min(static_cast<size_t>(count), it->second.size());
    response = "*" + std::to_string(pop_n) + "\r\n";
    for (size_t i = 0; i < pop_n; i++) {
      response += encode_bulk_string(it->second.front());
      it->second.pop_front();
    }
    touch_watched_key(args[1], state.watch_index, state.tx_states);
    propagate_to_replicas(state.repl, args);
    if (it->second.empty()) state.list_store.erase(it);
    should_reply = true;
    return true;
  }

  if (cmd == "LRANGE") {
    if (args.size() < 4) {
      response = "-ERR wrong number of arguments for 'lrange' command\r\n";
      should_reply = true;
      return true;
    }
    const std::string &key = args[1];
    if (string_key_exist(key, state.kv_store, state.watch_index, state.tx_states)) {
      response = kWrongTypeError;
      should_reply = true;
      return true;
    }

    auto it = state.list_store.find(key);
    if (it == state.list_store.end() || it->second.empty()) {
      response = "*0\r\n";
      should_reply = true;
      return true;
    }

    long long len = static_cast<long long>(it->second.size());
    long long start = std::stoll(args[2]);
    long long stop = std::stoll(args[3]);

    if (start < 0) start += len;
    if (stop < 0) stop += len;
    if (start < 0) start = 0;
    if (stop >= len) stop = len - 1;

    if (start >= len || start > stop || stop < 0) {
      response = "*0\r\n";
      should_reply = true;
      return true;
    }

    long long count = stop - start + 1;
    response = "*" + std::to_string(count) + "\r\n";
    for (long long idx = start; idx <= stop; idx++) {
      response += encode_bulk_string(it->second[idx]);
    }
    should_reply = true;
    return true;
  }

  if (cmd == "BLPOP") {
    if (args.size() < 3) {
      response = "-ERR wrong number of arguments for 'blpop' command\r\n";
      should_reply = true;
      return true;
    }
    double timeout_sec = std::stod(args.back());
    if (timeout_sec < 0) {
      response = "-ERR timeout is negative\r\n";
      should_reply = true;
      return true;
    }

    for (size_t i = 1; i < args.size() - 1; i++) {
      const std::string &key = args[i];
      if (string_key_exist(key, state.kv_store, state.watch_index, state.tx_states)) {
        response = kWrongTypeError;
        should_reply = true;
        return true;
      }

      auto it = state.list_store.find(key);
      if (it != state.list_store.end() && !it->second.empty()) {
        std::string val = std::move(it->second.front());
        it->second.pop_front();
        touch_watched_key(key, state.watch_index, state.tx_states);
        if (it->second.empty()) state.list_store.erase(it);
        response = encode_blpop_reply(key, val);
        should_reply = true;
        return true;
      }
    }

    BlockedClient bc;
    bc.client_fd = client_fd;
    if (timeout_sec > 0.0) {
      bc.has_timeout = true;
      auto ms = static_cast<long long>(std::llround(timeout_sec * 1000.0));
      bc.deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
    }

    std::unordered_set<std::string> seen;
    for (size_t i = 1; i < args.size() - 1; i++) {
      if (seen.insert(args[i]).second) {
        bc.keys.push_back(args[i]);
        state.wait_queues[args[i]].push_back(client_fd);
      }
    }

    state.blocked_clients[client_fd] = std::move(bc);
    should_reply = false;
    return true;
  }

  return false;
}

bool handle_stream_command(const std::string &cmd,
                           int client_fd,
                           const std::vector<std::string> &args,
                           ServerState &state,
                           std::string &response,
                           bool &should_reply) {
  if (cmd == "XADD") {
    if (args.size() < 5 || (args.size() - 3) % 2 != 0) {
      response = "-ERR wrong number of arguments for 'xadd' command\r\n";
      should_reply = true;
      return true;
    }
    const std::string &key = args[1];
    if (string_key_exist(key, state.kv_store, state.watch_index, state.tx_states) ||
        state.list_store.count(key)) {
      response = kWrongTypeError;
      should_reply = true;
      return true;
    }

    auto it = state.stream_store.find(key);
    const std::vector<StreamEntry> *existing =
        (it != state.stream_store.end()) ? &it->second : nullptr;

    StreamID new_id;
    if (!resolve_xadd_id(args[2], existing, new_id, response)) {
      should_reply = true;
      return true;
    }

    StreamEntry entry;
    entry.id = new_id;
    entry.fields.reserve((args.size() - 3) / 2);
    for (size_t i = 3; i < args.size(); i += 2) {
      entry.fields.emplace_back(args[i], args[i + 1]);
    }

    state.stream_store[key].push_back(std::move(entry));
    touch_watched_key(key, state.watch_index, state.tx_states);
    response = encode_bulk_string(new_id.to_string());
    wake_blocked_stream_clients(
        key, state.stream_store, state.stream_wait_queues, state.blocked_stream_clients);
    propagate_to_replicas(state.repl, args);
    should_reply = true;
    return true;
  }

  if (cmd == "XRANGE") {
    if (args.size() < 4) {
      response = "-ERR wrong number of arguments for 'xrange' command\r\n";
      should_reply = true;
      return true;
    }

    if (string_key_exist(args[1], state.kv_store, state.watch_index, state.tx_states) ||
        state.list_store.count(args[1])) {
      response = kWrongTypeError;
      should_reply = true;
      return true;
    }

    auto it = state.stream_store.find(args[1]);
    if (it == state.stream_store.end() || it->second.empty()) {
      response = "*0\r\n";
      should_reply = true;
      return true;
    }

    StreamID start_id{}, end_id{};
    if (!parse_stream_id(args[2], false, start_id) || !parse_stream_id(args[3], true, end_id)) {
      response = "-ERR Invalid stream ID specified as stream command argument\r\n";
      should_reply = true;
      return true;
    }

    auto low = std::lower_bound(
        it->second.begin(), it->second.end(), start_id,
        [](const StreamEntry &entry, const StreamID &target) { return entry.id < target; });
    auto high = std::upper_bound(
        low, it->second.end(), end_id,
        [](const StreamID &target, const StreamEntry &entry) { return target < entry.id; });

    std::vector<StreamEntry> slice(low, high);
    response = encode_stream_entries(slice);
    should_reply = true;
    return true;
  }

  if (cmd == "XREAD") {
    size_t idx = 1;
    bool is_blocking = false;
    long long block_ms = 0;

    if (idx < args.size() && to_upper(args[1]) == "BLOCK") {
      if (idx + 1 >= args.size()) {
        response = "-ERR syntax error\r\n";
        should_reply = true;
        return true;
      }
      is_blocking = true;
      block_ms = std::stoll(args[idx + 1]);
      if (block_ms < 0) {
        response = "-ERR timeout is negative\r\n";
        should_reply = true;
        return true;
      }
      idx += 2;
    }

    if (idx >= args.size() || to_upper(args[idx]) != "STREAMS") {
      response = "-ERR syntax error\r\n";
      should_reply = true;
      return true;
    }
    idx++;

    size_t remaining = args.size() - idx;
    if (remaining % 2 != 0) {
      response = "-ERR Unbalanced 'xread' list of streams: for each stream key and ID.\r\n";
      should_reply = true;
      return true;
    }

    size_t num_streams = remaining / 2;
    std::vector<std::pair<std::string, StreamID>> watches;
    watches.reserve(num_streams);

    for (size_t i = 0; i < num_streams; i++) {
      const std::string &key = args[idx + i];
      const std::string &id = args[idx + num_streams + i];

      if (string_key_exist(key, state.kv_store, state.watch_index, state.tx_states) ||
          state.list_store.count(key)) {
        response = kWrongTypeError;
        should_reply = true;
        return true;
      }

      StreamID start_id{};
      if (id == "$") {
        auto s_it = state.stream_store.find(key);
        start_id = (s_it != state.stream_store.end() && !s_it->second.empty())
                       ? s_it->second.back().id
                       : StreamID{0, 0};
      } else if (!parse_stream_id(id, false, start_id)) {
        response = "-ERR Invalid stream ID specified as stream command argument\r\n";
        should_reply = true;
        return true;
      }

      watches.emplace_back(key, start_id);
    }

    std::string immediate = build_xread_response(watches, state.stream_store);
    if (!immediate.empty()) {
      response = std::move(immediate);
      should_reply = true;
      return true;
    }

    if (!is_blocking) {
      response = "*-1\r\n";
      should_reply = true;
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
        state.stream_wait_queues[k].push_back(client_fd);
      }
    }
    state.blocked_stream_clients[client_fd] = std::move(bsc);
    should_reply = false;
    return true;
  }

  return false;
}

bool handle_replication_command(const std::string &cmd,
                                int client_fd,
                                const std::vector<std::string> &args,
                                ServerState &state,
                                std::string &response,
                                bool &should_reply) {
  if (cmd == "INFO") {
    std::string info;
    info += "# Replication\r\n";
    info += "role:" + state.repl.role + "\r\n";
    info += "master_replid:" + state.repl.master_replid + "\r\n";
    info += "master_repl_offset:" + std::to_string(state.repl.master_repl_offset) + "\r\n";
    response = encode_bulk_string(info);
    should_reply = true;
    return true;
  }

  if (cmd == "REPLCONF") {
    if (args.size() < 3) {
      response = "-ERR wrong number of arguments for 'replconf' command\r\n";
      should_reply = true;
      return true;
    }
    std::string sub = to_upper(args[1]);
    if (sub == "GETACK") {
      response = encode_resp_array({"REPLCONF", "ACK", std::to_string(state.repl.slave_repl_offset)});
      should_reply = true;
      return true;
    }
    if (sub == "ACK") {
      long long ack_offset = std::stoll(args[2]);
      state.repl.replica_ack_offsets[client_fd] = ack_offset;
      check_blocked_waits(state.repl, state.blocked_wait_clients);
      should_reply = false;
      return true;
    }
    response = "+OK\r\n";
    should_reply = true;
    return true;
  }

  if (cmd == "PSYNC") {
    if (args.size() < 3) {
      response = "-ERR wrong number of arguments for 'psync' command\r\n";
      should_reply = true;
      return true;
    }

    std::string fullresync = "+FULLRESYNC " + state.repl.master_replid + " " +
                             std::to_string(state.repl.master_repl_offset) + "\r\n";
    size_t rdb_len = empty_rdb_size();
    fullresync += "$" + std::to_string(rdb_len) + "\r\n";
    fullresync.append(reinterpret_cast<const char *>(empty_rdb_data()), rdb_len);

    state.repl.replica_id.insert(client_fd);
    state.repl.replica_ack_offsets[client_fd] = 0;
    response = std::move(fullresync);
    should_reply = true;
    return true;
  }

  if (cmd == "WAIT") {
    if (args.size() != 3) {
      response = "-ERR wrong number of arguments for 'wait' command\r\n";
      should_reply = true;
      return true;
    }

    ssize_t num_replicas = std::stoull(args[1]);
    long long timeout_ms = std::stoull(args[2]);

    if (num_replicas == 0 || state.repl.master_replid.empty()) {
      response = ":0\r\n";
      should_reply = true;
      return true;
    }

    long long target_offset = state.repl.master_repl_offset;
    int already_acked = count_acked_replicas(state.repl, target_offset);
    if (already_acked >= num_replicas) {
      response = ":" + std::to_string(already_acked) + "\r\n";
      should_reply = true;
      return true;
    }

    std::string ack_cmd = encode_resp_array({"REPLCONF", "GETACK", "*"});
    for (int replica_fd : state.repl.replica_id) {
      send(replica_fd, ack_cmd.data(), ack_cmd.size(), 0);
    }

    BlockedWaitClient bw;
    bw.client_fd = client_fd;
    bw.num_replicas = static_cast<int>(num_replicas);
    bw.target_offset = target_offset;
    if (timeout_ms > 0) {
      bw.has_timeout = true;
      bw.deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    }
    state.blocked_wait_clients[client_fd] = bw;
    should_reply = false;
    return true;
  }

  return false;
}

bool handle_pubsub_command(const std::string &cmd,
                           int client_fd,
                           const std::vector<std::string> &args,
                           ServerState &state,
                           std::string &response,
                           bool &should_reply) {
  if (cmd == "SUBSCRIBE") {
    if (args.size() < 2) {
      response = "-ERR wrong number of arguments for 'SUBSCRIBE' command\r\n";
      should_reply = true;
      return true;
    }
    state.pubsub.sub_mode.insert(client_fd);
    const std::string &channel = args[1];
    state.pubsub.channel_subscriber[channel].insert(client_fd);
    state.pubsub.client_channel[client_fd].insert(channel);
    size_t count = state.pubsub.client_channel[client_fd].size();

    response = "*3\r\n" + encode_bulk_string("subscribe") + encode_bulk_string(channel) +
               ":" + std::to_string(count) + "\r\n";
    should_reply = true;
    return true;
  }

  if (cmd == "PUBLISH") {
    if (args.size() < 3) {
      response = "-ERR wrong number of arguments for 'PUBLISH' command\r\n";
      should_reply = true;
      return true;
    }
    auto it = state.pubsub.channel_subscriber.find(args[1]);
    if (it == state.pubsub.channel_subscriber.end()) {
      response = "-ERR channel does not exist\r\n";
      should_reply = true;
      return true;
    }
    std::string message = encode_resp_array({"message", args[1], args[2]});
    for (int sub_fd : it->second) {
      send(sub_fd, message.data(), message.size(), 0);
    }

    response = ":" + std::to_string(it->second.size()) + "\r\n";
    should_reply = true;
    return true;
  }

  if (cmd == "UNSUBSCRIBE") {
    if (args.size() < 2) {
      response = "-ERR wrong number of arguments for 'unsubscribe' command\r\n";
      should_reply = true;
      return true;
    }
    auto c_it = state.pubsub.client_channel.find(client_fd);
    if (c_it != state.pubsub.client_channel.end()) {
      c_it->second.erase(args[1]);
      if (c_it->second.empty()) state.pubsub.client_channel.erase(c_it);
      state.pubsub.channel_subscriber[args[1]].erase(client_fd);
    }
    size_t remaining = state.pubsub.client_channel[client_fd].size();
    response = "*3\r\n" + encode_bulk_string("unsubscribe") + encode_bulk_string(args[1]) +
               ":" + std::to_string(remaining) + "\r\n";
    should_reply = true;
    return true;
  }

  return false;
}

bool handle_server_command(const std::string &cmd,
                           int client_fd,
                           const std::vector<std::string> &args,
                           ServerState &state,
                           std::string &response,
                           bool &should_reply) {
  if (cmd == "UNWATCH") {
    unwatch_all(client_fd, state.watch_index, state.tx_states);
    response = "+OK\r\n";
    should_reply = true;
    return true;
  }

  if (cmd == "TYPE") {
    if (args.size() < 2) {
      response = "-ERR wrong number of arguments for 'type' command\r\n";
    } else if (string_key_exist(args[1], state.kv_store, state.watch_index, state.tx_states)) {
      response = "+string\r\n";
    } else if (state.list_store.find(args[1]) != state.list_store.end()) {
      response = "+list\r\n";
    } else if (state.stream_store.find(args[1]) != state.stream_store.end()) {
      response = "+stream\r\n";
    } else {
      response = "+none\r\n";
    }
    should_reply = true;
    return true;
  }

  if (cmd == "CONFIG") {
    if (args.size() < 3) {
      response = "-ERR wrong number of arguments for 'config' command\r\n";
      should_reply = true;
      return true;
    }
    std::string sub_cmd = to_upper(args[1]);
    if (sub_cmd == "GET") {
      std::string param = to_upper(args[2]);
      if (param == "DIR") {
        response = encode_resp_array({"dir", state.config.dir});
      } else if (param == "APPENDONLY") {
        response = encode_resp_array({"appendonly", state.config.appendonly});
      } else if (param == "APPENDDIRNAME") {
        response = encode_resp_array({"appenddirname", state.config.appenddirname});
      } else if (param == "APPENDFILENAME") {
        response = encode_resp_array({"appendfilename", state.config.appendfilename});
      } else if (param == "APPENDFSYNC") {
        response = encode_resp_array({"appendfsync", state.config.appendfsync});
      } else if (param == "DBFILENAME") {
        response = encode_resp_array({args[2], state.config.dbfilename});
      } else {
        response = "*0\r\n";
      }
    } else {
      response = "*0\r\n";
    }
    should_reply = true;
    return true;
  }

  if (cmd == "KEYS") {
    if (args.size() < 2) {
      response = "-ERR wrong number of arguments for 'keys' command\r\n";
      should_reply = true;
      return true;
    }

    const std::string &pattern = args[1];
    size_t star = pattern.find('*');
    std::string prefix = (star == std::string::npos) ? pattern : pattern.substr(0, star);
    auto now = std::chrono::steady_clock::now();

    std::vector<std::string> keys;
    for (auto it = state.kv_store.begin(); it != state.kv_store.end();) {
      if (it->second.has_expiry && it->second.expires_at <= now) {
        touch_watched_key(it->first, state.watch_index, state.tx_states);
        it = state.kv_store.erase(it);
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
    should_reply = true;
    return true;
  }

  return false;
}

} // namespace

bool execute_command(int client_fd,
                     const std::vector<std::string> &args,
                     ServerState &state,
                     std::string &response) {
  if (args.empty()) {
    response = "-ERR empty command\r\n";
    return true;
  }

  std::string cmd = to_upper(args[0]);
  bool should_reply = true;

  if (handle_string_command(cmd, client_fd, args, state, response, should_reply) ||
      handle_list_command(cmd, client_fd, args, state, response, should_reply) ||
      handle_stream_command(cmd, client_fd, args, state, response, should_reply) ||
      handle_replication_command(cmd, client_fd, args, state, response, should_reply) ||
      handle_pubsub_command(cmd, client_fd, args, state, response, should_reply) ||
      handle_server_command(cmd, client_fd, args, state, response, should_reply)) {
    return should_reply;
  }

  response = "-ERR unknown command '" + args[0] + "'\r\n";
  return true;
}

bool process_command(int client_fd,
                     const std::vector<std::string> &args,
                     ServerState &state,
                     std::string &response) {
  if (args.empty()) {
    response = "-ERR empty command\r\n";
    return true;
  }

  std::string cmd = to_upper(args[0]);
  ClientTxState &tx = state.tx_states[client_fd];

  if (state.pubsub.sub_mode.find(client_fd) != state.pubsub.sub_mode.end()) {
    if (cmd != "SUBSCRIBE" && cmd != "UNSUBSCRIBE" && cmd != "PSUBSCRIBE" &&
        cmd != "PUNSUBSCRIBE" && cmd != "PING" && cmd != "QUIT") {
      response = "-ERR Can't execute '" + cmd +
                 "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context\r\n";
      return true;
    }
  }

  if (cmd == "WATCH") {
    if (tx.in_multi) {
      response = "-ERR WATCH inside MULTI is not allowed\r\n";
      return true;
    }
    if (args.size() < 2) {
      response = "-ERR wrong number of arguments for 'watch' command\r\n";
      return true;
    }

    for (size_t i = 1; i < args.size(); i++) {
      tx.watched_keys.insert(args[i]);
      state.watch_index[args[i]].insert(client_fd);
    }

    response = "+OK\r\n";
    return true;
  }

  if (cmd == "MULTI") {
    if (tx.in_multi) {
      response = "-ERR MULTI calls can not be nested\r\n";
      return true;
    }

    tx.in_multi = true;
    tx.queue.clear();
    response = "+OK\r\n";
    return true;
  }

  if (cmd == "DISCARD") {
    if (!tx.in_multi) {
      response = "-ERR DISCARD without MULTI\r\n";
      return true;
    }

    tx.in_multi = false;
    tx.queue.clear();
    unwatch_all(client_fd, state.watch_index, state.tx_states);
    response = "+OK\r\n";
    return true;
  }

  if (cmd == "EXEC") {
    if (!tx.in_multi) {
      response = "-ERR EXEC without MULTI\r\n";
      return true;
    }

    for (const auto &wk : tx.watched_keys) {
      string_key_exist(wk, state.kv_store, state.watch_index, state.tx_states);
    }

    auto queued = std::move(tx.queue);
    bool aborted = tx.dirty;
    tx.in_multi = false;
    tx.queue.clear();
    unwatch_all(client_fd, state.watch_index, state.tx_states);

    if (aborted) {
      response = "*-1\r\n";
      return true;
    }

    response = "*" + std::to_string(queued.size()) + "\r\n";
    for (const auto &queued_args : queued) {
      std::string cmd_reply;
      if (execute_command(client_fd, queued_args, state, cmd_reply)) {
        response += cmd_reply;
      } else {
        response += "*-1\r\n";
      }
    }
    return true;
  }

  if (tx.in_multi) {
    tx.queue.push_back(args);
    response = "+QUEUED\r\n";
    return true;
  }

  return execute_command(client_fd, args, state, response);
}
