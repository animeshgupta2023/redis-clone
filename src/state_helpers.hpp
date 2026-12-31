#pragma once

#include <string>
#include <utility>
#include <vector>

#include "types.hpp"

void touch_watched_key(const std::string &key, const WatchIndex &watch_index, TxMap &tx_states);
bool string_key_exist(const std::string &key,
                      KVStore &kv_store,
                      const WatchIndex &watch_index,
                      TxMap &tx_states);

void unblock_client(int client_fd, WaitQueues &wait_queues, BlockedMap &blocked_clients);
void wake_blocked_client(const std::string &key,
                         ListStore &list_store,
                         WaitQueues &wait_queues,
                         BlockedMap &blocked_clients);

int compute_poll_timeout_ms(const BlockedMap &blocked_clients,
                            const BlockedStreamMap &blocked_stream_clients,
                            const BlockedWaitMap &blocked_wait_clients);
void process_blpop_timeouts(WaitQueues &wait_queues, BlockedMap &blocked_clients);

bool resolve_xadd_id(const std::string &raw_id,
                     const std::vector<StreamEntry> *stream,
                     StreamID &out_id,
                     std::string &err_response);
std::string build_xread_response(const std::vector<std::pair<std::string, StreamID>> &watches,
                                 const StreamStore &stream_store);

void unblock_stream_client(int client_fd,
                           StreamWaitQueues &stream_wait_queues,
                           BlockedStreamMap &blocked_stream_clients);
void wake_blocked_stream_clients(const std::string &key,
                                 const StreamStore &stream_store,
                                 StreamWaitQueues &stream_wait_queues,
                                 BlockedStreamMap &blocked_stream_clients);
void process_stream_timeouts(StreamWaitQueues &stream_wait_queues,
                             BlockedStreamMap &blocked_stream_clients);

void unwatch_all(int client_fd, WatchIndex &watch_index, TxMap &tx_states);
void unsubscribe_all(int client_fd, PubSubState &pubsub);
void disconnect_client(int client_fd, ServerState &state);
