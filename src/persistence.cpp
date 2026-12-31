#include "persistence.hpp"

#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <iostream>
#include <sstream>
#include <unistd.h>

#include "commands.hpp"
#include "resp.hpp"

namespace {

bool read_le_u32(std::ifstream &in, uint32_t &out) {
  unsigned char buf[4];
  if (!in.read(reinterpret_cast<char *>(buf), 4)) return false;
  out = uint32_t(buf[0]) |
        (uint32_t(buf[1]) << 8) |
        (uint32_t(buf[2]) << 16) |
        (uint32_t(buf[3]) << 24);
  return true;
}

bool read_le_u64(std::ifstream &in, uint64_t &out) {
  unsigned char buf[8];
  if (!in.read(reinterpret_cast<char *>(buf), 8)) return false;
  out = 0;
  for (int i = 0; i < 8; i++) {
    out |= (uint64_t(buf[i]) << (i * 8));
  }
  return true;
}

bool read_rdb_length(std::ifstream &in, uint64_t &out, bool *is_encoded = nullptr) {
  unsigned char first;
  if (!in.read(reinterpret_cast<char *>(&first), 1)) return false;

  if (is_encoded) *is_encoded = false;
  unsigned char type = (first >> 6) & 0x03;

  if (type == 0) {
    out = first & 0x3F;
    return true;
  }
  if (type == 1) {
    unsigned char second;
    if (!in.read(reinterpret_cast<char *>(&second), 1)) return false;
    out = (uint64_t(first & 0x3F) << 8) | uint64_t(second);
    return true;
  }
  if (type == 2) {
    if (first == 0x80) {
      unsigned char buf[4];
      if (!in.read(reinterpret_cast<char *>(buf), 4)) return false;
      out = (uint64_t(buf[0]) << 24) |
            (uint64_t(buf[1]) << 16) |
            (uint64_t(buf[2]) << 8) |
            uint64_t(buf[3]);
      return true;
    }
    if (first == 0x81) {
      unsigned char buf[8];
      if (!in.read(reinterpret_cast<char *>(buf), 8)) return false;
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

bool read_rdb_string(std::ifstream &in, std::string &out) {
  uint64_t val = 0;
  bool is_encoded = false;
  if (!read_rdb_length(in, val, &is_encoded)) return false;

  if (!is_encoded) {
    out.resize(val);
    if (val > 0 && !in.read(&out[0], val)) return false;
    return true;
  }

  if (val == 0) { // 8-bit signed int (0xC0)
    unsigned char b;
    if (!in.read(reinterpret_cast<char *>(&b), 1)) return false;
    out = std::to_string(static_cast<int8_t>(b));
    return true;
  }
  if (val == 1) { // 16-bit LE signed int (0xC1)
    unsigned char buf[2];
    if (!in.read(reinterpret_cast<char *>(buf), 2)) return false;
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

bool skip_rdb_string(std::ifstream &in) {
  std::string tmp;
  return read_rdb_string(in, tmp);
}

} // namespace

bool load_rdb(const std::string &dir, const std::string &filename, KVStore &kv_store) {
  if (dir.empty() || filename.empty()) return true;

  std::string path = dir + "/" + filename;
  std::ifstream in(path, std::ios::binary);
  if (!in) return true;

  char header[9];
  if (!in.read(header, 9) || std::string(header, 5) != "REDIS") {
    return false;
  }

  while (true) {
    unsigned char marker;
    if (!in.read(reinterpret_cast<char *>(&marker), 1)) break;

    if (marker == 0xFF) { // EOF section
      break;
    }

    if (marker == 0xFA) { // metadata section
      if (!skip_rdb_string(in) || !skip_rdb_string(in)) return false;
      continue;
    }

    if (marker == 0xFE) { // database subsection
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
      if (!in.read(reinterpret_cast<char *>(&value_type), 1)) return false;
    }

    if (value_type != 0x00) {
      // Other value types not handled yet
      break;
    }

    std::string key, value;
    if (!read_rdb_string(in, key)) break;
    if (!read_rdb_string(in, value)) break;

    Entry e;
    e.value = std::move(value);
    if (has_expiry) {
      auto now_ms = static_cast<uint64_t>(
          std::chrono::duration_cast<std::chrono::milliseconds>(
              std::chrono::system_clock::now().time_since_epoch())
              .count());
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

bool find_active_aof_file(const std::filesystem::path &manifest_path, std::string &out_filename) {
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

bool init_aof(const Config &config, AofState &aof) {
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

bool append_aof(const AofState &aof, const std::vector<std::string> &args) {
  if (!aof.enabled || aof.fd < 0) {
    return false;
  }

  std::string payload = encode_resp_array(args);
  const char *data = payload.data();
  size_t remaining = payload.size();

  while (remaining > 0) {
    ssize_t written = write(aof.fd, data, remaining);
    if (written < 0) {
      if (errno == EINTR) continue;
      std::cerr << "Failed to write to AOF file: " << std::strerror(errno) << "\n";
      return false;
    }
    data += written;
    remaining -= static_cast<size_t>(written);
  }

  if (aof.fsync_policy == "ALWAYS") {
    while (fsync(aof.fd) < 0) {
      if (errno == EINTR) continue;
      std::cerr << "Failed to fsync AOF file: " << std::strerror(errno) << "\n";
      return false;
    }
  }
  return true;
}

bool replay_aof(ServerState &state) {
  if (!state.aof.enabled || state.aof.active_path.empty()) {
    return true;
  }

  std::ifstream in(state.aof.active_path, std::ios::binary);
  if (!in) {
    std::cerr << "Failed to open AOF file for replay: " << state.aof.active_path << "\n";
    return false;
  }

  std::ostringstream ss;
  ss << in.rdbuf();
  if (in.bad()) {
    std::cerr << "Failed to read AOF file for replay: " << state.aof.active_path << "\n";
    return false;
  }

  std::string buffer = ss.str();
  if (buffer.empty()) {
    return true;
  }

  bool prev_enabled = state.aof.enabled;
  state.aof.enabled = false;

  std::vector<std::string> args;
  size_t consumed = 0;
  while (try_parse_resp(buffer, args, &consumed)) {
    std::string dummy_response;
    execute_command(-1, args, state, dummy_response);
  }

  state.aof.enabled = prev_enabled;

  if (!buffer.empty()) {
    std::cerr << "Warning: " << buffer.size()
              << " unparsed trailing byte(s) in AOF file: " << state.aof.active_path << "\n";
  }

  return true;
}
