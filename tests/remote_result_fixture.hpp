#include "lemo/common/environment.hpp"
#pragma once
#include "lemo/master/coordinator.hpp"
#include "lemo/storage/immutable_file.hpp"
#include "lemo/common/wire_text.hpp"
#include <fstream>
#include <set>
#include <sstream>
#include <cstdlib>
#include <optional>

namespace lemo::test {
// Tests opt into the existing diagnostic sink; result ownership remains live.
class ScopedRemoteDiagnostics {
public:
    explicit ScopedRemoteDiagnostics(const std::filesystem::path &root) {
        if(const auto value=lemo::get_environment("LEMO_MASTER_RESULT_DIAGNOSTICS_DIRECTORY"))previous_=value;
        if(::setenv("LEMO_MASTER_RESULT_DIAGNOSTICS_DIRECTORY",root.c_str(),1)!=0)throw std::runtime_error("cannot enable result diagnostics");
    }
    ~ScopedRemoteDiagnostics() {
        if(previous_)::setenv("LEMO_MASTER_RESULT_DIAGNOSTICS_DIRECTORY",previous_->c_str(),1);
        else ::unsetenv("LEMO_MASTER_RESULT_DIAGNOSTICS_DIRECTORY");
    }
private:
    std::optional<std::string> previous_;
};
inline std::filesystem::path remote_result_directory(const std::string &id) {
    const auto sink=lemo::get_environment("LEMO_MASTER_RESULT_DIAGNOSTICS_DIRECTORY");
    if(!sink || !*sink)throw std::runtime_error("remote result diagnostics not enabled");
    return std::filesystem::path(sink)/id;
}
// Inspect the diagnostic marker in tests. Production consumes the selected
// RemoteResultFile values returned by the live Coordinator.
inline std::vector<RemoteResultFile> read_remote_result(const std::filesystem::path &directory, const std::string &query) {
    const auto require=[](bool ok,const char *message) {
        if(!ok)throw std::runtime_error(std::string("remote result fixture: ")+message);
    };
    const auto path=directory/"result-remote.txt";
    const auto before=fingerprint_local_file(path);
    require(before.bytes>0 && before.bytes<=4*1024*1024,"remote result marker exceeds limit");
    std::string text(static_cast<size_t>(before.bytes),'\0');
    {std::ifstream in(path,std::ios::binary);in.read(text.data(),static_cast<std::streamsize>(text.size()));
        require(bool(in) && in.peek()==EOF,"remote result marker size changed");}
    const auto after=fingerprint_local_file(path);
    require(before.bytes==after.bytes && before.sha256==after.sha256 && text.find('\0')==std::string::npos,
        "remote result marker changed");
    std::istringstream in(text);std::string magic,version,count_text;
    require(bool(in>>magic>>version) && magic=="CSPARK_REMOTE_RESULT" && version=="1" &&
        wire_text::quoted(in)==query,"invalid remote result marker identity");
    require(bool(in>>count_text),"missing remote result count");
    const auto count=wire_text::integer(count_text,10000);require(count>0,"empty remote result selection");
    const auto number=[&](uint64_t limit) {std::string value;require(bool(in>>value),"missing remote result number");return wire_text::integer(value,limit);};
    std::vector<RemoteResultFile> files;std::set<std::string> seen;
    for(uint64_t i=0;i<count;++i) {
        RemoteResultFile file;file.identity.query_id=query;
        file.identity.stage_id=static_cast<uint32_t>(number(UINT32_MAX));
        file.identity.task_id=static_cast<uint32_t>(number(UINT32_MAX));
        file.identity.attempt_id=static_cast<uint32_t>(number(UINT32_MAX));
        file.output=static_cast<uint32_t>(number(9999));
        file.owner=Endpoint::parse(wire_text::quoted(in));file.incarnation=wire_text::quoted(in);file.key=wire_text::quoted(in);
        file.bytes=number(UINT64_MAX);file.sha256=wire_text::quoted(in);
        require(wire_text::valid_key(file.incarnation) && file.key==remote_task_key(file.identity)+"-result-"+std::to_string(file.output)+"-held" &&
            wire_text::valid_key(file.key) && file.sha256.size()==64 && file.sha256.find_first_not_of("0123456789abcdef")==std::string::npos &&
            seen.insert(file.key).second,"invalid or duplicate remote result reference");
        files.push_back(std::move(file));
    }
    wire_text::finish(in);return files;
}
} // namespace lemo::test
