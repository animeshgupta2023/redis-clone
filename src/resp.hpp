#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "types.hpp"

std::string to_upper(std::string s);
bool parse_u64(const std::string &s, uint64_t &out);
bool parse_stream_id(const std::string &raw, bool is_range_end, StreamID &out);

std::string encode_bulk_string(const std::string &s);
std::string encode_blpop_reply(const std::string &key, const std::string &val);
std::string encode_stream_entries(const std::vector<StreamEntry> &entries);
std::string encode_resp_array(const std::vector<std::string> &items);

bool try_parse_resp(std::string &buffer,
                    std::vector<std::string> &args,
                    size_t *bytes_consumed = nullptr);

bool read_resp_line(int fd, std::string &buf, std::string &line);
bool consume_rdb_payload(int fd, std::string &buf);
