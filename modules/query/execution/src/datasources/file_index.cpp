// Apache Spark 4.0.1 FileIndex.scala. Apache License 2.0.
#include "lemo/execution/datasources/file_index.hpp"
#include "lemo/catalyst/expressions/metadata_attribute.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include <algorithm>
#include <limits>
namespace lemo::execution::datasources {
std::string FileIndex::to_string() const {
    std::string result = "FileIndex(";
    auto paths = root_paths();
    for (size_t i = 0; i < paths.size(); ++i) { if (i) result += ','; result += paths[i]; }
    return result + ')';
}
FilePruningRunner::GCArgs FilePruningRunner::prepare(PlanningOwnerAccess &access,
        const FileIndex::Expressions &filters,FileMetadataPruningHost::Ptr host) {
    namespace c = catalyst;
    c::Expression::Ptr predicate;
    for (const auto &filter : filters) {
        const auto refs = filter->references().iterator();
        if (refs.empty()) continue;
        bool eligible = true;
        for (const auto &ref : refs) {
            auto attr = access.cast<const c::AttributeReference>(ref);
            if (!attr || !c::FileSourceConstantMetadataAttribute::unapply(attr) ||
                attr->name() == FileFormat::file_block_start || attr->name() == FileFormat::file_block_length) {
                eligible = false; break;
            }
        }
        if (eligible) predicate = predicate ? c::NodeFactory<c::And>::make(access,predicate,filter) : filter;
    }
    std::vector<std::string> names;
    c::Expression::Ptr bound;
    FileMetadataPredicate::Ptr compiled;
    if (predicate) {
        bound = predicate->transform([&](const c::Expression::Ptr &expr)->std::optional<c::Expression::Ptr> {
            auto attr = access.cast<const c::AttributeReference>(expr);
            if (!attr) return {};
            auto found = std::find(names.begin(),names.end(),attr->name());
            size_t ordinal = static_cast<size_t>(found - names.begin());
            if (found == names.end()) names.push_back(attr->name());
            if (ordinal > static_cast<size_t>(std::numeric_limits<int32_t>::max()))
                throw std::overflow_error("file metadata predicate ordinal exceeds source domain");
            return c::NodeFactory<c::BoundReference>::make(access,static_cast<int32_t>(ordinal),attr->data_type(),true,
                std::optional<c::TypeAnnotationsPtr>{attr->type_annotations()});
        });
        if (!host) throw std::logic_error("native file metadata predicate provider unavailable");
        compiled = host->bind(bound,names);
        if (!compiled) throw std::logic_error("native file metadata predicate provider returned no predicate");
    }
    return {Fields({access.member(bound),std::move(names),access.member(compiled)})};
}
PartitionDirectory FilePruningRunner::prune(const PartitionDirectory &directory) const {
    auto access = catalyst::CurrentAccess::get(); auto predicate = access.local(fields_.get<2>());
    if (!predicate) return directory;
    auto selected = predicate->matches(directory.files);
    if (selected.size() != directory.files.size()) throw std::logic_error("file metadata predicate result cardinality mismatch");
    PartitionDirectory result{directory.values,{}};
    for (size_t i = 0; i < selected.size(); ++i) if (selected[i]) result.files.push_back(directory.files[i]);
    return result;
}
}
