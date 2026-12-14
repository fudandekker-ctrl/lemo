#pragma once

#include "lemo/cli/metadata_maintenance.hpp"
#include "lemo/common/log_record.hpp"

#include <atomic>
#include <cerrno>
#include <csignal>
#include <fcntl.h>
#include <iomanip>
#include <iostream>
#include <spawn.h>
#include <sstream>
#include <stdexcept>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

extern char **environ;

namespace lemo {
namespace compaction_process {
constexpr uint32_t frame_limit = 1024 * 1024;

inline void configure_socket(int fd) {
    if (fcntl(fd,F_SETFD,FD_CLOEXEC) < 0)
        throw std::runtime_error("cannot protect compaction socket descriptor");
#ifdef SO_NOSIGPIPE
    int enabled = 1;
    if (setsockopt(fd,SOL_SOCKET,SO_NOSIGPIPE,&enabled,sizeof(enabled)) < 0)
        throw std::runtime_error("cannot configure compaction socket");
#endif
}

inline bool transfer(int fd, char *data, size_t size, bool writing) {
#ifdef MSG_NOSIGNAL
    constexpr int send_flags = MSG_NOSIGNAL;
#else
    constexpr int send_flags = 0;
#endif
    size_t offset = 0;
    while (offset < size) {
        const auto count = writing ? send(fd,data + offset,size - offset,send_flags)
                                   : recv(fd,data + offset,size - offset,0);
        if (count < 0 && errno == EINTR) continue;
        if (count == 0 && !writing && offset == 0) return false;
        if (count <= 0) throw std::runtime_error("compaction socket transfer failed");
        offset += static_cast<size_t>(count);
    }
    return true;
}

inline void send_frame(int fd, std::string message) {
    if (message.size() > frame_limit) throw std::runtime_error("compaction response exceeds frame limit");
    auto size = static_cast<uint32_t>(message.size());
    transfer(fd,reinterpret_cast<char *>(&size),sizeof(size),true);
    transfer(fd,message.data(),message.size(),true);
}

inline std::optional<std::string> receive_frame(int fd) {
    uint32_t size = 0;
    if (!transfer(fd,reinterpret_cast<char *>(&size),sizeof(size),false)) return std::nullopt;
    if (size > frame_limit) throw std::runtime_error("invalid compaction frame size");
    std::string message(size,'\0');
    if (!transfer(fd,message.data(),message.size(),false))
        throw std::runtime_error("incomplete compaction frame");
    return message;
}

// The selector is the only collaborator; framing and process policy remain here.
template<class Selector> inline void serve(Selector &selector) {
    configure_socket(STDIN_FILENO);
    sockaddr_storage address{};
    socklen_t size = sizeof(address);
    if (getsockname(STDIN_FILENO,reinterpret_cast<sockaddr *>(&address),&size) || address.ss_family != AF_UNIX)
        throw std::runtime_error("compaction process requires a private Master socket");
    while (const auto request = receive_frame(STDIN_FILENO)) {
        if (*request != "select") throw std::runtime_error("invalid compaction request");
        std::ostringstream reply;
        try {
            const auto selection = selector.select();
            if (!selection) {
                reply << "empty";
            } else {
                reply << "preview " << std::quoted(selection->first) << '\n';
                metadata_rewrite_preview(reply,selection->second);
            }
        } catch (const std::exception &error) {
            reply.str("");
            reply.clear();
            reply << "error " << std::quoted(std::string(error.what()).substr(0,4096));
        }
        send_frame(STDIN_FILENO,reply.str());
    }
}

class Child {
public:
    Child(int argc, char **argv) : arguments_(argv,argv + argc) { arguments_[1] = "compaction"; }
    ~Child() { close_child(); }
    uint64_t observed_pid() const { return observed_pid_.load(); }
    void reap_exited() {
        if (channel_ < 0) return;
        auto result = waitpid(pid_,nullptr,WNOHANG);
        if (result == pid_) {
            close(channel_);
            channel_ = -1;
            observed_pid_.store(0);
            pid_ = 0;
        }
    }
    Child(const Child &) = delete;
    Child &operator=(const Child &) = delete;

    std::optional<MetadataRewriteSelector::Candidate> select() {
        std::optional<std::string> response;
        try {
            if (channel_ < 0) start();
            send_frame(channel_,"select");
            response = receive_frame(channel_);
            if (!response) throw std::runtime_error("compaction process exited before replying");
        } catch (...) {
            close_child();
            throw;
        }
        std::istringstream input(*response);
        std::string kind, value;
        input >> kind;
        if (kind == "empty" && input.eof()) return std::nullopt;
        if (!(input >> std::quoted(value))) throw std::runtime_error("invalid compaction response");
        if (kind == "error") throw std::runtime_error(value);
        if (kind != "preview") throw std::runtime_error("invalid compaction response type");
        auto preview = metadata_rewrite_preview(input);
        input >> std::ws;
        if (!input.eof() || preview.files.empty()) throw std::runtime_error("invalid compaction preview");
        return MetadataRewriteSelector::Candidate{std::move(value),std::move(preview)};
    }

private:
    void start() {
        std::vector<char *> argv;
        for (auto &argument : arguments_) argv.push_back(argument.data());
        argv.push_back(nullptr);
        int pair[2];
        if (socketpair(AF_UNIX,SOCK_STREAM,0,pair) < 0)
            throw std::runtime_error("cannot create compaction socket pair");
        posix_spawn_file_actions_t actions;
        const auto initialized = posix_spawn_file_actions_init(&actions) == 0;
        try {
            configure_socket(pair[0]);
            configure_socket(pair[1]);
            const timeval timeout{30,0};
            if (setsockopt(pair[0],SOL_SOCKET,SO_RCVTIMEO,&timeout,sizeof(timeout)) ||
                setsockopt(pair[0],SOL_SOCKET,SO_SNDTIMEO,&timeout,sizeof(timeout)) || !initialized ||
                posix_spawn_file_actions_adddup2(&actions,pair[1],STDIN_FILENO) ||
                posix_spawnp(&pid_,argv.front(),&actions,nullptr,argv.data(),environ))
                throw std::runtime_error("cannot start compaction process");
        } catch (...) {
            if (initialized) posix_spawn_file_actions_destroy(&actions);
            close(pair[0]);
            close(pair[1]);
            throw;
        }
        posix_spawn_file_actions_destroy(&actions);
        close(pair[1]);
        channel_ = pair[0];
        observed_pid_.store(pid_);
        capture_log([&] {
            LogRecord record("master","auto_rewrite","INFO","auto_rewrite_process_started");
            record.field("pid",std::to_string(pid_));
            emit_log(std::clog,std::move(record));
        });
    }

    void close_child() noexcept {
        if (channel_ < 0) return;
        close(channel_);
        channel_ = -1;
        observed_pid_.store(0);
        // Only this supervisor can reap the child, so its PID cannot be reused here.
        kill(pid_,SIGKILL);
        while (waitpid(pid_,nullptr,0) < 0 && errno == EINTR) {}
        pid_ = 0;
    }

    std::vector<std::string> arguments_;
    int channel_ = -1;
    pid_t pid_ = 0;
    std::atomic<uint64_t> observed_pid_{0};
};
} // namespace compaction_process
} // namespace lemo
