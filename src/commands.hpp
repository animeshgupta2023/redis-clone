#pragma once

#include <string>
#include <vector>

#include "types.hpp"

bool execute_command(int client_fd,
                     const std::vector<std::string> &args,
                     ServerState &state,
                     std::string &response);

bool process_command(int client_fd,
                     const std::vector<std::string> &args,
                     ServerState &state,
                     std::string &response);
