#include "lemo/common/environment.hpp"
#pragma once
#include <algorithm>
#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <limits>
#include <optional>
#include <sstream>
#include <vector>
#include <stdexcept>
#include <string>
#include <unistd.h>
#ifdef __APPLE__
#include <mach/mach.h>
#endif

namespace lemo::worker_detail {
// Borrowed Worker state lock protects the hysteresis state. This is admission
// only: it never interrupts a running Attempt or changes published resources.
class MemoryAdmission {
public:
    explicit MemoryAdmission(uint64_t limit) : limit_(limit) {}
    // Zero means that source has no known bound, never a zero-byte process.
    static uint64_t effective_limit(uint64_t configured, uint64_t detected) {
        if (!configured) return detected;
        return detected ? std::min(configured, detected) : configured;
    }
    static uint64_t environment_limit() {
        uint64_t limit=0;
        if(const auto raw=lemo::get_environment("LEMO_WORKER_PROCESS_MEMORY_BYTES")) {
            const std::string text(raw);uint64_t value=0;
            const auto parsed=std::from_chars(text.data(),text.data()+text.size(),value);
            if(text.empty() || parsed.ec!=std::errc{} || parsed.ptr!=text.data()+text.size() ||
                !value || value>uint64_t(INT64_MAX))
                throw std::invalid_argument("Worker process memory limit requires a positive decimal byte count");
            limit=value;
        }
#ifdef __linux__
        const auto detected=cgroup_limit("/proc/self/cgroup","/proc/self/mountinfo");
#else
        constexpr uint64_t detected = 0;
#endif
        return effective_limit(limit, detected);
    }
    // Paths are explicit so parser fixtures use real temporary files, not
    // production environment hooks or guessed controller mount locations.
    static uint64_t cgroup_limit(const std::filesystem::path &groups_file,
                                 const std::filesystem::path &mounts_file) {
        using Path=std::filesystem::path;
        const auto decode=[](const std::string &encoded) {
            std::string result;
            for(size_t i=0;i<encoded.size();++i) {
                if(encoded[i]=='\\' && i+3<encoded.size() &&
                    encoded[i+1]>='0' && encoded[i+1]<='7' &&
                    encoded[i+2]>='0' && encoded[i+2]<='7' &&
                    encoded[i+3]>='0' && encoded[i+3]<='7') {
                    result+=char((encoded[i+1]-'0')*64+(encoded[i+2]-'0')*8+encoded[i+3]-'0');i+=3;
                } else result+=encoded[i];
            }
            return result;
        };
        const auto contains=[](const std::string &csv,const std::string &word) {
            return (","+csv+",").find(","+word+",")!=std::string::npos;
        };
        std::vector<std::pair<bool,Path>> groups;std::string line;
        std::ifstream membership(groups_file);
        while(std::getline(membership,line)) {
            const auto first=line.find(':');const auto second=line.find(':',first==std::string::npos?0:first+1);
            if(first==std::string::npos || second==std::string::npos)continue;
            const auto controllers=line.substr(first+1,second-first-1);
            if(!controllers.empty() && !contains(controllers,"memory"))continue;
            Path path=decode(line.substr(second+1));
            if(!path.is_absolute())continue;
            bool parent=false;for(const auto &part:path)if(part=="..")parent=true;
            if(!parent)groups.emplace_back(controllers.empty(),path.lexically_normal());
        }
        uint64_t limit=0;
        const auto inspect=[&](const Path &path) {
            std::ifstream in(path);std::string text;in>>text;uint64_t value=0;
            const auto parsed=std::from_chars(text.data(),text.data()+text.size(),value);
            if(parsed.ec==std::errc{} && parsed.ptr==text.data()+text.size() && value && value<(1ULL<<60))
                limit=limit?std::min(limit,value):value;
        };
        std::ifstream mounts(mounts_file);
        while(std::getline(mounts,line)) {
            std::istringstream input(line);std::vector<std::string> fields;std::string field;
            while(input>>field)fields.push_back(field);
            const auto separator=std::find(fields.begin(),fields.end(),"-");
            const auto index=static_cast<size_t>(separator-fields.begin());
            if(fields.size()<6 || separator==fields.end() || index+3>=fields.size())continue;
            const bool unified=fields[index+1]=="cgroup2";
            if(!unified && (fields[index+1]!="cgroup" || !contains(fields[index+3],"memory")))continue;
            const Path root=Path(decode(fields[3])).lexically_normal();
            const Path mount=Path(decode(fields[4])).lexically_normal();
            if(!root.is_absolute() || !mount.is_absolute())continue;
            const auto name=unified?"memory.max":"memory.limit_in_bytes";
            for(const auto &group:groups) {
                if(group.first!=unified)continue;
                auto relative=group.second.lexically_relative(root);
                bool outside=relative.empty();for(const auto &part:relative)if(part=="..")outside=true;
                // Membership is namespace-relative while mountinfo can retain
                // a host-side root. Prove the fallback with our PID, rather
                // than accidentally using an unrelated subtree bind mount.
                if(outside) {
                    relative=group.second.relative_path();
                    std::ifstream processes(mount/relative/"cgroup.procs");
                    uint64_t pid=0;bool current=false;
                    while(processes>>pid)if(pid==static_cast<uint64_t>(::getpid())){current=true;break;}
                    if(!current)continue;
                }
                auto current=(mount/relative).lexically_normal();
                while(true) {
                    inspect(current/name);if(current==mount)break;
                    const auto parent=current.parent_path();if(parent==current || parent.empty())break;
                    current=parent;
                }
            }
        }
        return limit;
    }
    static std::optional<uint64_t> rss() {
#ifdef __linux__
        std::ifstream in("/proc/self/statm");uint64_t total=0,resident=0;
        const auto page=::sysconf(_SC_PAGESIZE);
        if(in>>total>>resident && page>0 && resident<=UINT64_MAX/static_cast<uint64_t>(page))
            return resident*static_cast<uint64_t>(page);
#elif defined(__APPLE__)
        mach_task_basic_info_data_t info{};mach_msg_type_number_t count=MACH_TASK_BASIC_INFO_COUNT;
        if(task_info(mach_task_self(),MACH_TASK_BASIC_INFO,reinterpret_cast<task_info_t>(&info),&count)==KERN_SUCCESS)
            return info.resident_size;
#endif
        return {};
    }
    bool allow(std::optional<uint64_t> resident,uint64_t next_batch_bytes=0) {
        if(!limit_)return true;
        if(!resident){paused_=true;return false;}
        const auto high=limit_-limit_/10,low=limit_-limit_/5;
        if(paused_ && *resident<=low)paused_=false;
        if(*resident>=high)paused_=true;
        // Prospective encoding headroom, not another charge for resident data.
        // No claim that a Parquet batch target bounds all native allocations.
        return !paused_ && *resident<high && next_batch_bytes<=high-*resident;
    }
    uint64_t limit() const {return limit_;}
private:
    uint64_t limit_;
    bool paused_=false;
};
} // namespace lemo::worker_detail
