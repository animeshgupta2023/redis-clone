#include "state_helpers.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <sys/socket.h>

#include "resp.hpp"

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

void unblock_client(int client_fd, WaitQueues &wait_queues, BlockedMap &blocked_clients) {
  auto it = blocked_clients.find(client_fd);
  if (it == blocked_clients.end()) return;

  for (const auto &k : it->second.keys) {
    auto q_it = wait_queues.find(k);
    if (q_it != wait_queues.end()) {
      auto &q = q_it->second;
      q.erase(std::remove(q.begin(), q.end(), client_fd), q.end());
      if (q.empty()) wait_queues.erase(q_it);
    }
  }
  blocked_clients.erase(it);
}

void wake_blocked_client(const std::string &key,
                         ListStore &list_store,
                         WaitQueues &wait_queues,
                         BlockedMap &blocked_clients) {
  auto q_it = wait_queues.find(key);
  auto l_it = list_store.find(key);
  if (q_it == wait_queues.end() || l_it == list_store.end()) return;

  while (!q_it->second.empty() && !l_it->second.empty()) {
    int target_fd = q_it->second.front();
    std::string popped_val = std::move(l_it->second.front());
    l_it->second.pop_front();

    unblock_client(target_fd, wait_queues, blocked_clients);

    std::string reply = encode_blpop_reply(key, popped_val);
    send(target_fd, reply.data(), reply.size(), 0);

    q_it = wait_queues.find(key);
    if (q_it == wait_queues.end()) break;
  }
  if (l_it->second.empty()) {
    list_store.erase(l_it);
  }
}

int compute_poll_timeout_ms(const BlockedMap &blocked_clients,
                            const BlockedStreamMap &blocked_stream_clients,
                            const BlockedWaitMap &blocked_wait_clients) {
  bool found_deadline = false;
  std::chrono::steady_clock::time_point earliest;

  for (const auto &[fd, info] : blocked_clients) {
    if (info.has_timeout && (!found_deadline || info.deadline < earliest)) {
      earliest = info.deadline;
      found_deadline = true;
    }
  }

  for (const auto &[fd, info] : blocked_stream_clients) {
    if (info.has_timeout && (!found_deadline || info.deadline < earliest)) {
      earliest = info.deadline;
      found_deadline = true;
    }
  }

  for (const auto &[fd, info] : blocked_wait_clients) {
    if (info.has_timeout && (!found_deadline || info.deadline < earliest)) {
      earliest = info.deadline;
      found_deadline = true;
    }
  }

  if (!found_deadline) return -1;

  auto now = std::chrono::steady_clock::now();
  if (earliest <= now) return 0;

  auto diff = std::chrono::duration_cast<std::chrono::milliseconds>(earliest - now).count();
  return static_cast<int>(diff);
}

void process_blpop_timeouts(WaitQueues &wait_queues, BlockedMap &blocked_clients) {
  auto now = std::chrono::steady_clock::now();
  std::vector<int> expired_fds;

  for (const auto &[fd, info] : blocked_clients) {
    if (info.has_timeout && now >= info.deadline) {
      expired_fds.push_back(fd);
    }
  }

  for (int fd : expired_fds) {
    unblock_client(fd, wait_queues, blocked_clients);
    const char *null_array = "*-1\r\n";
    send(fd, null_array, strlen(null_array), 0);
  }
}

bool resolve_xadd_id(const std::string &raw_id,
                     const std::vector<StreamEntry> *stream,
                     StreamID &out_id,
                     std::string &err_response) {
  const bool has_last = (stream != nullptr && !stream->empty());
  const StreamID last = has_last ? stream->back().id : StreamID{0, 0};

  if (raw_id == "*") {
    auto now_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());

    out_id.ms = now_ms;
    out_id.seq = now_ms == 0 ? 1 : 0;

    if (has_last && out_id.ms <= last.ms) {
      out_id.ms = last.ms;
      out_id.seq = last.seq + 1;
    }
    return true;
  }

  size_t dash = raw_id.find('-');
  if (dash == std::string::npos || raw_id.find('-', dash + 1) != std::string::npos) {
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

  if (seq_part == "*") {
    if (has_last) {
      if (ms < last.ms) {
        err_response = "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
        return false;
      }
      out_id.ms = ms;
      out_id.seq = (ms == last.ms) ? last.seq + 1 : 0;
    } else {
      out_id.ms = ms;
      out_id.seq = (ms == 0) ? 1 : 0;
    }
    return true;
  }

  uint64_t seq = 0;
  if (!parse_u64(seq_part, seq)) {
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
                                 const StreamStore &stream_store) {
  std::vector<std::pair<std::string, std::vector<StreamEntry>>> matched;

  for (const auto &[key, start_id] : watches) {
    auto it = stream_store.find(key);
    if (it == stream_store.end() || it->second.empty()) continue;

    auto low = std::upper_bound(
        it->second.begin(), it->second.end(), start_id,
        [](const StreamID &target, const StreamEntry &entry) {
          return target < entry.id;
        });

    if (low != it->second.end()) {
      matched.emplace_back(key, std::vector<StreamEntry>(low, it->second.end()));
    }
  }

  if (matched.empty()) return "";

  std::string out = "*" + std::to_string(matched.size()) + "\r\n";
  for (const auto &[key, slice] : matched) {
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
                                 BlockedStreamMap &blocked_stream_clients) {
  auto q_it = stream_wait_queues.find(key);
  if (q_it == stream_wait_queues.end()) return;

  std::vector<int> candidates(q_it->second.begin(), q_it->second.end());
  for (int fd : candidates) {
    auto b_it = blocked_stream_clients.find(fd);
    if (b_it == blocked_stream_clients.end()) continue;

    std::string reply = build_xread_response(b_it->second.watches, stream_store);
    if (!reply.empty()) {
      unblock_stream_client(fd, stream_wait_queues, blocked_stream_clients);
      send(fd, reply.data(), reply.size(), 0);
    }
  }
}

void process_stream_timeouts(StreamWaitQueues &stream_wait_queues,
                             BlockedStreamMap &blocked_stream_clients) {
  auto now = std::chrono::steady_clock::now();
  std::vector<int> expired_fds;

  for (const auto &[fd, info] : blocked_stream_clients) {
    if (info.has_timeout && now >= info.deadline) {
      expired_fds.push_back(fd);
    }
  }

  for (int fd : expired_fds) {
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

void unsubscribe_all(int client_fd, PubSubState &pubsub) {
  auto it = pubsub.client_channel.find(client_fd);
  if (it == pubsub.client_channel.end()) return;

  for (const auto &channel : it->second) {
    auto c_it = pubsub.channel_subscriber.find(channel);
    if (c_it != pubsub.channel_subscriber.end()) {
      c_it->second.erase(client_fd);
      if (c_it->second.empty()) {
        pubsub.channel_subscriber.erase(c_it);
      }
    }
  }
  it->second.clear();
}

void disconnect_client(int client_fd, ServerState &state) {
  if (client_fd == state.repl.master_fd) {
    state.repl.master_fd = -1;
  }

  unblock_client(client_fd, state.wait_queues, state.blocked_clients);
  unblock_stream_client(client_fd, state.stream_wait_queues, state.blocked_stream_clients);
  unwatch_all(client_fd, state.watch_index, state.tx_states);
  unsubscribe_all(client_fd, state.pubsub);
  state.tx_states.erase(client_fd);
  state.blocked_wait_clients.erase(client_fd);
  state.repl.replica_id.erase(client_fd);
  state.repl.replica_ack_offsets.erase(client_fd);
}
