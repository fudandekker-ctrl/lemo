#pragma once
#include "cspark/common/fingerprint.hpp"
#include <filesystem>
#include <chrono>
#include <fstream>
#include <stdexcept>
#include <string>
#include <fcntl.h>
#include <unistd.h>

namespace cspark::durable_metadata {
inline void sync_directory(const std::filesystem::path &path) {
    const int fd=::open(path.c_str(),O_RDONLY|O_DIRECTORY|O_CLOEXEC|O_NOFOLLOW);
    if(fd<0)throw std::runtime_error("cannot open result metadata directory");
    const auto result=::fsync(fd);::close(fd);
    if(result)throw std::runtime_error("cannot sync result metadata directory");
}
// Caller serializes updates under its existing ownership lock. Metadata stays
// outside disposable runtime sessions; no payload or credentials belong here.
inline void write(const std::filesystem::path &path,const std::string &payload) {
    const auto bytes=std::string("CSPARK_RESULT_METADATA 1\n")+fingerprint_bytes(payload).sha256+"\n"+payload;
    if(bytes.size()>16*1024*1024)throw std::runtime_error("result metadata exceeds limit");
    std::filesystem::create_directories(path.parent_path());
    auto temporary=path;temporary+=".tmp";
    const int fd=::open(temporary.c_str(),O_WRONLY|O_CREAT|O_TRUNC|O_CLOEXEC|O_NOFOLLOW,0600);
    if(fd<0)throw std::runtime_error("cannot create result metadata");
    size_t offset=0;
    while(offset<bytes.size()) {
        const auto n=::write(fd,bytes.data()+offset,bytes.size()-offset);
        if(n<=0){::close(fd);throw std::runtime_error("cannot write result metadata");}
        offset+=static_cast<size_t>(n);
    }
    const auto result=::fsync(fd);::close(fd);
    if(result)throw std::runtime_error("cannot sync result metadata");
    std::filesystem::rename(temporary,path);sync_directory(path.parent_path());
}
inline std::string read(const std::filesystem::path &path) {
    if(!std::filesystem::is_regular_file(std::filesystem::symlink_status(path)) ||
        std::filesystem::file_size(path)>16*1024*1024)throw std::runtime_error("invalid result metadata file");
    std::ifstream input(path,std::ios::binary);
    if(!input)throw std::runtime_error("cannot read result metadata");
    std::string bytes((std::istreambuf_iterator<char>(input)),{});
    if(input.bad())throw std::runtime_error("cannot read complete result metadata");
    const std::string header="CSPARK_RESULT_METADATA 1\n";
    if(bytes.rfind(header,0)!=0 || bytes.size()<header.size()+65 || bytes[header.size()+64]!='\n')
        throw std::runtime_error("invalid result metadata envelope");
    auto payload=bytes.substr(header.size()+65);
    if(fingerprint_bytes(payload).sha256!=bytes.substr(header.size(),64))throw std::runtime_error("result metadata checksum mismatch");
    return payload;
}
inline void erase(const std::filesystem::path &path) {
    std::filesystem::remove(path);sync_directory(path.parent_path());
}
inline uint64_t now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}
} // namespace cspark::durable_metadata
