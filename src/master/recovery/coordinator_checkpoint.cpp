#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/storage/immutable_file.hpp"
#include "cspark/common/wire_text.hpp"
#include <set>
#include <iomanip>
#include <sstream>
#include <fstream>

namespace cspark {
namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(std::string("coordinator checkpoint: ") + message);
}
std::string fence_text(const std::string &query, QueryFence fence) {
    require(!query.empty() && query.size() <= 80 && query.find('\0') == std::string::npos, "invalid query identity");
    const char *state = nullptr;
    switch (fence) {
    case QueryFence::Cancelled: state = "cancelled"; break;
    case QueryFence::Failed: state = "failed"; break;
    case QueryFence::Publishing: state = "publishing"; break;
    case QueryFence::None: throw std::runtime_error("cannot persist a nonterminal fence");
    }
    require(state != nullptr, "unknown terminal fence");
    std::ostringstream out; out << "CSPARK_QUERY_FENCE 1\n" << std::quoted(query) << ' ' << state << '\n';
    return out.str();
}
}
QueryFence read_query_fence(const std::filesystem::path &directory, const std::string &query) {
    const auto path = directory / "terminal.intent";
    if (!std::filesystem::exists(path)) {
        require(!std::filesystem::exists(directory / "terminal.intent.tmp"), "incomplete terminal intent requires reconciliation");
        return QueryFence::None;
    }
    require(std::filesystem::file_size(path) <= 512, "terminal intent too large");
    const auto before = fingerprint_local_file(path);
    require(before.bytes <= 512, "terminal intent too large");
    std::ifstream in(path, std::ios::binary);
    std::string text(static_cast<size_t>(before.bytes), '\0');
    in.read(text.data(), static_cast<std::streamsize>(text.size()));
    require(bool(in) && in.peek() == std::char_traits<char>::eof(), "terminal intent size changed");
    const auto after = fingerprint_local_file(path);
    require(before.sha256 == after.sha256 && before.bytes == after.bytes, "terminal intent changed");
    for (auto state : {QueryFence::Cancelled, QueryFence::Failed, QueryFence::Publishing})
        if (text == fence_text(query, state)) return state;
    throw std::runtime_error("invalid terminal intent identity/format");
}
void write_query_fence(const std::filesystem::path &directory, const std::string &query, QueryFence fence) {
    const auto text = fence_text(query, fence);
    const auto previous = read_query_fence(directory, query);
    if (previous != QueryFence::None) { require(previous == fence, "conflicting terminal intent"); return; }
    const auto temporary = directory / "terminal.intent.tmp";
    { std::ofstream out(temporary, std::ios::binary); out << text; out.close(); require(bool(out), "cannot stage terminal intent"); }
    publish_local_file(temporary, directory / "terminal.intent");
    std::filesystem::remove(temporary);
}

namespace {
bool query_artifact(const std::string &name) {
    return name == "result.parquet" || name == "result-remote.txt" || name == "table-output/selected.txt" || name == "table-output/selected-remote.txt";
}
std::string publication_text(const std::string &query, const std::string &artifact, const FileFingerprint &hash) {
    std::ostringstream out;
    out << "CSPARK_QUERY_PUBLICATION 1\n" << std::quoted(query) << ' ' << std::quoted(artifact) << ' '
        << hash.bytes << ' ' << std::quoted(hash.sha256) << '\n';
    return out.str();
}
}
void save_query_publication(const std::filesystem::path &directory, const std::string &query,
                            const std::string &artifact, const std::filesystem::path &staged) {
    require(query_artifact(artifact), "unsupported query artifact");
    require(read_query_fence(directory, query) == QueryFence::Publishing, "publication intent required");
    const auto text = publication_text(query, artifact, fingerprint_local_file(staged));
    const auto temporary = directory / "publication.receipt.tmp";
    require(!std::filesystem::exists(temporary) && !std::filesystem::exists(directory / "publication.receipt"),
            "publication receipt already exists");
    { std::ofstream out(temporary, std::ios::binary); out << text; out.close(); require(bool(out), "cannot stage publication receipt"); }
    publish_local_file(temporary, directory / "publication.receipt");
    std::filesystem::remove(temporary);
}
std::vector<RemoteResultFile> read_remote_result(const std::filesystem::path &directory, const std::string &query) {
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
} // namespace cspark
