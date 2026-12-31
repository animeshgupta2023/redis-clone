#pragma once

#include <filesystem>
#include <string>
#include <vector>

#include "types.hpp"

bool load_rdb(const std::string &dir, const std::string &filename, KVStore &kv_store);

bool find_active_aof_file(const std::filesystem::path &manifest_path, std::string &out_filename);
bool init_aof(const Config &config, AofState &aof);
bool append_aof(const AofState &aof, const std::vector<std::string> &args);
bool replay_aof(ServerState &state);
