#pragma once
#include <algorithm>
#include <filesystem>
#include <fstream>
#include <string>

namespace cspark {
// Advisory application log: one active file and one rotated file, each bounded
// at rotation to roughly 8 MiB. Callers serialize writers for the same path.
inline bool append_runtime_log(const std::filesystem::path &path, const std::string &record) noexcept {
    namespace fs = std::filesystem;
    try {
        fs::create_directories(path.parent_path());
        if(fs::exists(path) && fs::file_size(path)>=8*1024*1024) {
            const auto previous=fs::path(path.string()+".1");
            fs::remove(previous);fs::rename(path,previous);
        }
        std::ofstream out(path,std::ios::app);out.write(record.data(),std::min<size_t>(record.size(),65536));out.close();return bool(out);
    } catch(...) {return false;}
}
}
