#include <arpa/inet.h>
#include <charconv>
#include <iostream>
#include <poll.h>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>
#include <unordered_map>
#include <vector>

#include "commands.hpp"
#include "persistence.hpp"
#include "replication.hpp"
#include "resp.hpp"
#include "state_helpers.hpp"
#include "types.hpp"

namespace {

bool parse_args(int argc, char **argv, int &port, ServerState &state) {
  for (int i = 1; i < argc; i++) {
    std::string_view arg{argv[i]};
    if (arg == "--port" && i + 1 < argc) {
      std::string_view sv{argv[++i]};
      auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), port);
      if (ec != std::errc{} || ptr != sv.data() + sv.size() || port < 1 || port > 65535) {
        std::cerr << "invalid port: " << sv << "\n";
        return false;
      }
    } else if (arg == "--replicaof" && i + 1 < argc) {
      std::string master_arg = argv[++i];
      size_t space = master_arg.find(' ');
      if (space == std::string::npos) {
        std::cerr << "invalid --replicaof argument\n";
        return false;
      }
      state.repl.role = "slave";
      state.repl.master_host = master_arg.substr(0, space);
      state.repl.master_port = std::stoi(master_arg.substr(space + 1));
    } else if (arg == "--dir" && i + 1 < argc) {
      state.config.dir = argv[++i];
    } else if (arg == "--dbfilename" && i + 1 < argc) {
      state.config.dbfilename = argv[++i];
    } else if (arg == "--appendonly" && i + 1 < argc) {
      state.config.appendonly = argv[++i];
    } else if (arg == "--appenddirname" && i + 1 < argc) {
      state.config.appenddirname = argv[++i];
    } else if (arg == "--appendfilename" && i + 1 < argc) {
      state.config.appendfilename = argv[++i];
    } else if (arg == "--appendfsync" && i + 1 < argc) {
      state.config.appendfsync = argv[++i];
    }
  }
  return true;
}

int create_listen_socket(int port) {
  int server_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (server_fd < 0) {
    std::cerr << "Failed to create server socket\n";
    return -1;
  }

  int reuse = 1;
  if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0) {
    std::cerr << "setsockopt failed\n";
    close(server_fd);
    return -1;
  }

  struct sockaddr_in server_addr{};
  server_addr.sin_family = AF_INET;
  server_addr.sin_addr.s_addr = INADDR_ANY;
  server_addr.sin_port = htons(port);

  if (bind(server_fd, reinterpret_cast<struct sockaddr *>(&server_addr), sizeof(server_addr)) != 0) {
    std::cerr << "Failed to bind to port " << port << "\n";
    close(server_fd);
    return -1;
  }

  constexpr int kConnectionBacklog = 5; // 512
  if (listen(server_fd, kConnectionBacklog) != 0) {
    std::cerr << "listen failed\n";
    close(server_fd);
    return -1;
  }
  return server_fd;
}

} // namespace

int main(int argc, char **argv) {
  int port = 6379;
  ServerState state;

  if (!parse_args(argc, argv, port, state)) {
    return 1;
  }

  std::cout << std::unitbuf;
  std::cerr << std::unitbuf;

  int server_fd = create_listen_socket(port);
  if (server_fd < 0) {
    return 1;
  }

  load_rdb(state.config.dir, state.config.dbfilename, state.kv_store);
  if (!init_aof(state.config, state.aof)) {
    close(server_fd);
    return 1;
  }
  if (!replay_aof(state)) {
    if (state.aof.fd >= 0) close(state.aof.fd);
    close(server_fd);
    return 1;
  }

  std::vector<struct pollfd> fds;
  fds.push_back({server_fd, POLLIN, 0});
  std::unordered_map<int, std::string> client_buffers;

  auto handle_client_buffer = [&](int fd) {
    std::vector<std::string> args;
    size_t consumed = 0;
    while (try_parse_resp(client_buffers[fd], args, &consumed)) {
      std::string response;
      bool has_reply = process_command(fd, args, state, response);
      if (state.repl.role == "slave" && fd == state.repl.master_fd) {
        if (args.size() >= 2 && to_upper(args[0]) == "REPLCONF" &&
            to_upper(args[1]) == "GETACK" && has_reply) {
          send(fd, response.data(), response.size(), 0);
        }
        state.repl.slave_repl_offset += static_cast<long long>(consumed);
      } else if (has_reply) {
        send(fd, response.data(), response.size(), 0);
      }
    }
  };

  if (state.repl.role == "slave") {
    std::string master_buf;
    state.repl.master_fd = connect_and_handshake_master(state.repl, port, master_buf);
    if (state.repl.master_fd < 0) {
      if (state.aof.fd >= 0) close(state.aof.fd);
      close(server_fd);
      return 1;
    }
    client_buffers[state.repl.master_fd] = std::move(master_buf);
    handle_client_buffer(state.repl.master_fd);
    fds.push_back({state.repl.master_fd, POLLIN, 0});
  }

  while (true) {
    int timeout_ms = compute_poll_timeout_ms(
        state.blocked_clients, state.blocked_stream_clients, state.blocked_wait_clients);
    int ready_count = poll(fds.data(), fds.size(), timeout_ms);
    if (ready_count < 0) {
      std::cerr << "poll failed\n";
      break;
    }

    process_blpop_timeouts(state.wait_queues, state.blocked_clients);
    process_stream_timeouts(state.stream_wait_queues, state.blocked_stream_clients);
    process_wait_timeouts(state.repl, state.blocked_wait_clients);

    for (int i = static_cast<int>(fds.size()) - 1; i >= 0; --i) {
      if (!(fds[i].revents & POLLIN)) continue;

      if (fds[i].fd == server_fd) {
        struct sockaddr_in client_addr{};
        socklen_t client_addr_len = sizeof(client_addr);
        int client_fd = accept(server_fd, reinterpret_cast<struct sockaddr *>(&client_addr), &client_addr_len);
        if (client_fd >= 0) {
          std::cout << "Client Connected (fd= " << client_fd << ")\n";
          fds.push_back({client_fd, POLLIN, 0});
        }
      } else {
        char buffer[1024];
        int client_fd = fds[i].fd;
        ssize_t bytes_received = recv(client_fd, buffer, sizeof(buffer), 0);

        if (bytes_received <= 0) {
          std::cout << "Client Disconnected (fd= " << client_fd << ")\n";
          disconnect_client(client_fd, state);
          client_buffers.erase(client_fd);
          close(client_fd);
          fds.erase(fds.begin() + i);
        } else {
          client_buffers[client_fd].append(buffer, bytes_received);
          handle_client_buffer(client_fd);
        }
      }
    }
  }

  if (state.aof.fd >= 0) {
    close(state.aof.fd);
  }
  close(server_fd);
  return 0;
}
