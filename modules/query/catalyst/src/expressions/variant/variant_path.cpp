// Spark 4.0.1 VariantPathParser grammar, fixed 29434ea; Apache 2.0.
#include "lemo/catalyst/expressions/variant/variant_path.hpp"
#include <limits>
namespace lemo::catalyst::variant {
std::optional<std::vector<VariantPathSegment>> VariantPathParser::parse(const std::string &path) {
    if (path.empty() || path[0] != '$') return {};
    std::vector<VariantPathSegment> result;
    size_t position = 1;
    while (position < path.size()) {
        if (path[position] == '.') {
            const auto start = ++position;
            while (position < path.size() && path[position] != '.' && path[position] != '[') ++position;
            if (position == start) return {};
            result.emplace_back(ObjectExtraction{path.substr(start, position - start)});
        } else if (path[position] == '[') {
            ++position;
            if (position == path.size()) return {};
            if (path[position] == '\'' || path[position] == '"') {
                const char quote = path[position++];
                const auto start = position;
                while (position < path.size() && path[position] != quote) ++position;
                if (position == path.size() || position + 1 == path.size() || path[position + 1] != ']') return {};
                result.emplace_back(ObjectExtraction{path.substr(start, position - start)});
                position += 2;
            } else {
                const auto start = position;
                while (position < path.size() && path[position] >= '0' && path[position] <= '9') ++position;
                if (position == start || position == path.size() || path[position] != ']') return {};
                int32_t index = 0;
                for (size_t i = start; i < position; ++i) {
                    const int32_t digit = path[i] - '0';
                    if (index > (std::numeric_limits<int32_t>::max() - digit) / 10)
                        throw std::out_of_range("Variant path array index exceeds Int32");
                    index = index * 10 + digit;
                }
                result.emplace_back(ArrayExtraction{index});
                ++position;
            }
        } else return {};
    }
    return result;
}
std::vector<VariantPathSegment> get_parsed_path(const std::string &path, const std::string &name) {
    if (auto parsed = VariantPathParser::parse(path)) return std::move(*parsed);
    throw InvalidVariantGetPath(path, name);
}
} // namespace lemo::catalyst::variant
