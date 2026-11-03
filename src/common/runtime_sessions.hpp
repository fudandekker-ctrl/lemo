#pragma once
#include <filesystem>
#include <iostream>
#include <string>

namespace cspark {
// The role must hold its root's exclusive process lock. Only its generated
// session namespace is disposable; configuration, table data and logs are not.
inline void reap_runtime_sessions(const std::filesystem::path &root, const std::string &current) noexcept {
    namespace fs = std::filesystem;
    try {
        for(const auto &entry:fs::directory_iterator(root)) {
            const auto name=entry.path().filename().string();
            if(name==current || name.size()!=40 || name.compare(0,8,"session-") ||
                name.find_first_not_of("0123456789abcdef",8)!=std::string::npos)continue;
            if(!fs::is_directory(entry.symlink_status()))continue;
            std::error_code error;fs::remove_all(entry.path(),error);
            if(error)std::cerr<<"Runtime session cleanup failed: "<<entry.path()<<": "<<error.message()<<'\n';
        }
    } catch(const std::exception &error) {
        try {std::cerr<<"Runtime session cleanup unavailable: "<<root<<": "<<error.what()<<'\n';}catch(...) {}
    } catch(...) {}
}
}
