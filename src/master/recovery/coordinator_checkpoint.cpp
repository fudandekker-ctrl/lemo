#include "cspark/master/coordinator_checkpoint.hpp"
#include "cspark/storage/immutable_file.hpp"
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
} // namespace cspark
