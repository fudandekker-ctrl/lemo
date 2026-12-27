#pragma once
#include "lemo/common/temporary_cleanup.hpp"
#include "lemo/common/log_record.hpp"
#include <chrono>
#include <filesystem>
#include <cstdlib>
#include <fcntl.h>
#include <cerrno>
#include <dirent.h>
#include <sys/stat.h>
#include <sys/file.h>
#include <unistd.h>
#include <memory>
#include <stdexcept>
#include <system_error>
#include <string>

namespace lemo {
// Background filesystem cleanup only. Leases and cancellation marks have
// independent deadlines.
inline constexpr auto temporary_cleanup_interval = std::chrono::minutes(5);

inline std::filesystem::path role_directory(const std::filesystem::path &root, const char *name) {
    namespace fs = std::filesystem;
    fs::create_directories(root);
    if (!fs::is_directory(fs::symlink_status(root)))
        throw std::runtime_error("unsafe role root: " + root.string());
    const auto dir = root / name;
    fs::create_directory(dir);
    if (!fs::is_directory(fs::symlink_status(dir)) || ::access(dir.c_str(), R_OK | W_OK | X_OK))
        throw std::runtime_error("expected a writable role directory: " + dir.string());
    return dir;
}

inline std::filesystem::path role_tmp(const std::filesystem::path &root) {
    return role_directory(root, "tmp");
}

// Lock the instance before touching its disposable subdirectories.
class RoleRootLease {
    int fd_ = -1;
public:
    RoleRootLease() = default;
    RoleRootLease(const RoleRootLease &) = delete;
    RoleRootLease &operator=(const RoleRootLease &) = delete;
    ~RoleRootLease() { if (fd_ >= 0) ::close(fd_); }
    void acquire(const std::filesystem::path &root) {
        std::filesystem::create_directories(root);
        if (fd_ >= 0) throw std::logic_error("role already locked");
        int fd = ::open(root.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (fd < 0 || ::flock(fd, LOCK_EX | LOCK_NB)) {
            if (fd >= 0) ::close(fd);
            throw std::runtime_error("role root already in use or cannot be locked");
        }
        fd_ = fd;
    }
};

// Called once in each service executable before starting RPC or execution
// threads. Also covers short-lived adapters using std::filesystem's TMPDIR.
// A second startup attempt must not remove the running process's workspace.
class ProcessScratch {
    struct DirectoryLock {
        int fd;
        explicit DirectoryLock(const std::filesystem::path &path)
            : fd(::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC)) {}
        DirectoryLock(int parent, const char *name)
            : fd(::openat(parent, name, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC)) {}
        ~DirectoryLock() { if (fd >= 0) ::close(fd); }
        DirectoryLock(const DirectoryLock &) = delete;
        bool acquire(int mode) const { return fd >= 0 && ::flock(fd, mode) == 0; }
    };
    static void clear_contents(int fd, bool keep_marker) {
        // Always descend relative to the leased directory, never via a path
        // that could have been renamed or replaced with a symlink.
        const int copy = ::openat(fd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (copy < 0) throw std::system_error(errno, std::generic_category());
        std::unique_ptr<DIR, decltype(&::closedir)> dir(::fdopendir(copy), ::closedir);
        if (!dir) {
            const int saved = errno;
            ::close(copy);
            throw std::system_error(saved, std::generic_category());
        }
        for (;;) {
            errno = 0;
            const auto *entry = ::readdir(dir.get());
            if (!entry) {
                if (errno) throw std::system_error(errno, std::generic_category());
                return;
            }
            const std::string name = entry->d_name;
            if (name == "." || name == ".." || (keep_marker && name == ".lemo-owned")) continue;
            struct stat st {};
            if (::fstatat(fd, name.c_str(), &st, AT_SYMLINK_NOFOLLOW))
                throw std::system_error(errno, std::generic_category());
            if (S_ISDIR(st.st_mode)) {
                DirectoryLock child(fd, name.c_str());
                if (child.fd < 0) throw std::system_error(errno, std::generic_category());
                clear_contents(child.fd, false);
            }
            if (::unlinkat(fd, name.c_str(), S_ISDIR(st.st_mode) ? AT_REMOVEDIR : 0))
                throw std::system_error(errno, std::generic_category());
        }
    }
    static void cleanup(const std::filesystem::path &path, const DirectoryLock &lease) noexcept {
        try {
            DirectoryLock parent(path.parent_path());
            const auto name = path.filename();
            struct stat held {}, current {}, marker {};
            if (::fstat(lease.fd, &held) ||
                ::fstatat(parent.fd, name.c_str(), &current, AT_SYMLINK_NOFOLLOW) ||
                !S_ISDIR(current.st_mode) || held.st_dev != current.st_dev || held.st_ino != current.st_ino ||
                ::fstatat(lease.fd, ".lemo-owned", &marker, AT_SYMLINK_NOFOLLOW) || !S_ISREG(marker.st_mode)) return;
            clear_contents(lease.fd, true);
            if (::unlinkat(lease.fd, ".lemo-owned", 0) || ::unlinkat(parent.fd, name.c_str(), AT_REMOVEDIR))
                throw std::system_error(errno, std::generic_category());
        } catch (const std::exception &error) {
            try { log_stderr("runtime","scratch","WARN","scratch_cleanup_failed",error.what()); } catch (...) {}
        }
    }
    std::filesystem::path path_;
    std::unique_ptr<DirectoryLock> lease_;
    std::string previous_;
    bool had_previous_ = false;
public:
    void open(const std::filesystem::path &root) {
        namespace fs = std::filesystem;
        if (const auto *value = std::getenv("TMPDIR")) {
            previous_ = value;
            had_previous_ = true;
        }
        const auto tmp = role_tmp(fs::absolute(root));
        DirectoryLock guard(tmp);
        if (!guard.acquire(LOCK_EX)) throw std::runtime_error("cannot lock role tmp");
        for (const auto &entry : fs::directory_iterator(tmp)) {
            const auto name = entry.path().filename().string();
            if (name.size()!=14 || name.compare(0,8,"lemo-io-") ||
                name.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789",8)!=name.npos ||
                !fs::is_directory(entry.symlink_status())) continue;
            DirectoryLock old(entry.path());
            if (old.acquire(LOCK_EX | LOCK_NB)) cleanup(entry.path(), old);
        }
        auto name = (tmp / "lemo-io-XXXXXX").string();
        if (!::mkdtemp(name.data())) throw std::runtime_error("cannot create process scratch");
        path_ = name;
        int marker = ::open((path_/".lemo-owned").c_str(), O_WRONLY|O_CREAT|O_EXCL|O_CLOEXEC, 0600);
        if (marker < 0) {
            ::rmdir(name.c_str());
            throw std::runtime_error("cannot mark process scratch");
        }
        ::close(marker);
        lease_ = std::make_unique<DirectoryLock>(path_);
        if (!lease_->acquire(LOCK_EX | LOCK_NB) || ::setenv("TMPDIR", name.c_str(), 1))
            throw std::runtime_error("cannot initialize process scratch");
    }
    ~ProcessScratch() {
        if (!path_.empty()) {
            if (had_previous_) ::setenv("TMPDIR", previous_.c_str(), 1);
            else ::unsetenv("TMPDIR");
            if (lease_) cleanup(path_, *lease_);
        }
    }
};

inline bool runtime_session_name(const std::string &name) {
    return name.size() == 40 && name.compare(0, 8, "session-") == 0 &&
        name.find_first_not_of("0123456789abcdef", 8) == std::string::npos;
}

// The role must hold its root's exclusive process lock. Only its generated
// session namespace is disposable; configuration, table data and logs are not.
inline void reap_runtime_sessions(const std::filesystem::path &root, const std::string &current) noexcept {
    namespace fs = std::filesystem;
    try {
        for(const auto &entry:fs::directory_iterator(root)) {
            const auto name=entry.path().filename().string();
            if (name == current || !runtime_session_name(name)) continue;
            if(!fs::is_directory(entry.symlink_status()))continue;
            std::error_code error;fs::remove_all(entry.path(),error);
            if(error)log_stderr("runtime","session_cleanup","WARN","runtime_session_cleanup_failed",error.message(),{{"path",entry.path().string()}});
        }
    } catch(const std::exception &error) {
        try {log_stderr("runtime","session_cleanup","WARN","runtime_session_cleanup_unavailable",error.what(),{{"path",root.string()}});}catch(...) {}
    } catch(...) {}
}

// Open only under the role's exclusive root lock. Keep the lock until the
// session's last user has stopped and the owned directory has been retired.
class RuntimeSession {
public:
    RuntimeSession() = default;
    RuntimeSession(const RuntimeSession &) = delete;
    RuntimeSession &operator=(const RuntimeSession &) = delete;
    ~RuntimeSession() { close(); }

    std::filesystem::path open(const std::filesystem::path &root, const std::string &id) {
        namespace fs = std::filesystem;
        if (!name_.empty() || !runtime_session_name("session-" + id))
            throw std::invalid_argument("invalid runtime session");
        parent_ = role_tmp(root);
        name_ = "session-" + id;
        sweep();
        const auto path = parent_ / name_;
        if (!fs::create_directory(path))
            throw std::runtime_error("runtime session already exists");
        remove_on_close_ = true;
        return path;
    }

    void sweep() const noexcept {
        temporary_cleanup().retry();
        if (valid_parent()) reap_runtime_sessions(parent_, name_);
    }

    void close() noexcept {
        if (!remove_on_close_) return;
        remove_on_close_ = false;
        try {
            if (!valid_parent()) return;
            const auto path = parent_ / name_;
            if (std::filesystem::is_directory(std::filesystem::symlink_status(path)))
                std::filesystem::remove_all(path);
        } catch (const std::exception &error) {
            try { log_stderr("runtime", "session_cleanup", "WARN", "runtime_session_cleanup_failed", error.what()); }
            catch (...) {}
        }
    }

private:
    bool valid_parent() const noexcept {
        std::error_code error;
        return std::filesystem::is_directory(std::filesystem::symlink_status(parent_, error));
    }
    std::filesystem::path parent_;
    std::string name_;
    bool remove_on_close_ = false;
};
}
