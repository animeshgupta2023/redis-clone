#include "resp.hpp"

#include <algorithm>
#include <cctype>
#include <charconv>
#include <sys/socket.h>

std::string to_upper(std::string s) {
  std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) {
    return std::toupper(c);
  });
  return s;
}

bool parse_u64(const std::string &s, uint64_t &out) {
  if (s.empty()) return false;
  auto [ptr, ec] = std::from_chars(s.data(), s.data() + s.size(), out);
  return ec == std::errc{} && ptr == s.data() + s.size();
}

bool parse_stream_id(const std::string &raw, bool is_range_end, StreamID &out) {
  if (raw == "-") {
    out = {0, 0};
    return true;
  }

  if (raw == "+") {
    out = {UINT64_MAX, UINT64_MAX};
    return true;
  }

  size_t dash = raw.find('-');
  if (dash == std::string::npos) {
    uint64_t ms = 0;
    if (!parse_u64(raw, ms)) return false;

    out.ms = ms;
    out.seq = is_range_end ? UINT64_MAX : 0;
    return true;
  }

  out.ms = std::stoull(raw.substr(0, dash));
  out.seq = std::stoull(raw.substr(dash + 1));
  return true;
}

std::string encode_bulk_string(const std::string &s) {
  return "$" + std::to_string(s.size()) + "\r\n" + s + "\r\n";
}

std::string encode_blpop_reply(const std::string &key, const std::string &val) {
  return "*2\r\n" + encode_bulk_string(key) + encode_bulk_string(val);
}

std::string encode_stream_entries(const std::vector<StreamEntry> &entries) {
  std::string out = "*" + std::to_string(entries.size()) + "\r\n";
  for (const auto &e : entries) {
    out += "*2\r\n";
    out += encode_bulk_string(e.id.to_string());
    out += "*" + std::to_string(e.fields.size() * 2) + "\r\n";
    for (const auto &[k, v] : e.fields) {
      out += encode_bulk_string(k);
      out += encode_bulk_string(v);
    }
  }
  return out;
}

std::string encode_resp_array(const std::vector<std::string> &items) {
  std::string out = "*" + std::to_string(items.size()) + "\r\n";
  for (const auto &item : items) {
    out += encode_bulk_string(item);
  }
  return out;
}

bool try_parse_resp(std::string &buffer,
                    std::vector<std::string> &args,
                    size_t *bytes_consumed) {
  if (buffer.empty() || buffer[0] != '*') return false;

  size_t line_end = buffer.find("\r\n");
  if (line_end == std::string::npos) return false;

  int array_len = std::stoi(buffer.substr(1, line_end - 1));
  size_t pos = line_end + 2;

  std::vector<std::string> parsed;
  parsed.reserve(array_len);

  for (int i = 0; i < array_len; i++) {
    if (pos >= buffer.size() || buffer[pos] != '$') return false;

    size_t len_end = buffer.find("\r\n", pos);
    if (len_end == std::string::npos) return false;

    size_t str_len = std::stoul(buffer.substr(pos + 1, len_end - (pos + 1)));
    size_t data_start = len_end + 2;

    if (data_start + str_len + 2 > buffer.size()) return false;

    parsed.push_back(buffer.substr(data_start, str_len));
    pos = data_start + str_len + 2;
  }

  if (bytes_consumed) *bytes_consumed = pos;
  buffer.erase(0, pos);
  args = std::move(parsed);
  return true;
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
