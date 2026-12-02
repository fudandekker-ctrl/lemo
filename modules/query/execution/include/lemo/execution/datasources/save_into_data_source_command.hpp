// Spark 4.0.1 SaveIntoDataSourceCommand.scala:42–102; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/execution/command/runnable_command.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/plans/logical/planning_native_relations.hpp"
#include <regex>
#include <locale>
#include "lemo/sql/save_mode.hpp"
namespace lemo::execution::datasources {
using SaveIntoDataSourceOptions = std::variant<std::map<std::string, std::string>, catalyst::QualifiedNative<catalyst::CaseInsensitiveStringMap>>;
}
namespace lemo::catalyst {
// Exactly these two immutable compiler option containers own native strings
// only. No general std::variant qualification or arbitrary map policy is added.
template<> struct NativeQualification<execution::datasources::SaveIntoDataSourceOptions> {
    using Value = execution::datasources::SaveIntoDataSourceOptions;
    static Value prepare(Value value) {
        if (const auto ci = std::get_if<QualifiedNative<CaseInsensitiveStringMap>>(&value))
            return Value(qualify_native(CaseInsensitiveStringMap(ci->get().as_case_sensitive_map())));
        return value;
    }
    static void validate(const Value &value) {
        if (const auto ci = std::get_if<QualifiedNative<CaseInsensitiveStringMap>>(&value)) NativeQualification<CaseInsensitiveStringMap>::validate(ci->get());
    }
};
}
namespace lemo::execution::datasources {
class CreatableRelationProviderDescription : public PlanningHeapObject {
protected: explicit CreatableRelationProviderDescription(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class SaveIntoDataSourceCommand final : public command::LeafRunnableCommand, public catalyst::CTEInChildrenMarker {
public:
    using Map = std::map<std::string, std::string>;
    // The native immutable option value retains the case-insensitive container
    // alternative through copy/clone, instead of converting it to a plain map.
    using Options = SaveIntoDataSourceOptions;
private:
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<cppgc::Member<const catalyst::LogicalPlan>, cppgc::Member<const CreatableRelationProviderDescription>, catalyst::QualifiedNative<Options>, sql::SaveMode> fields; };
    friend struct catalyst::NodeFactory<SaveIntoDataSourceCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr query, PlanningBorrow<const CreatableRelationProviderDescription> provider, Options options, sql::SaveMode mode) {
        if (!query || !provider) throw std::invalid_argument("SaveIntoDataSourceCommand requires query and provider");
        return {capture_origin(), catalyst::LeafLike<command::RunnableCommand>::prepare_children(access, {}), {access.member(query), access.member(provider), catalyst::qualify_native(std::move(options)), mode}};
    }
public:
    SaveIntoDataSourceCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr query() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    auto data_source() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    const Options &options() const { return fields_.get<2>().get(); }
    const Map &option_entries() const {
        return std::visit([](const auto &value) -> const Map & { if constexpr (std::is_same_v<std::decay_t<decltype(value)>, Map>) return value; else return value.get().entries(); }, options());
    }
    std::optional<std::string> option(const std::string &key) const {
        if (const auto ci = std::get_if<catalyst::QualifiedNative<catalyst::CaseInsensitiveStringMap>>(&options())) return ci->get().get(key);
        const auto &values = option_entries(); const auto found = values.find(key); return found == values.end() ? std::nullopt : std::optional<std::string>(found->second);
    }
    sql::SaveMode mode() const { return fields_.get<3>(); }
    std::vector<AnyPtr> inner_children() const override { return {query()}; }
    std::string node_name() const override { return "SaveIntoDataSourceCommand"; }
    std::string simple_string(int32_t = 25) const override { return "SaveIntoDataSourceCommand " + provider_text() + ", " + options_text(redacted_options(), false) + ", " + mode_text(); }
    std::string arg_string(int32_t limit) const override { return simple_string(limit); }
    std::string code_arguments() const override { return query()->as_code() + ',' + provider_text() + ',' + options_text(option_entries(), true, options().index() == 1) + ',' + mode_text(); }
    JsonFields json_fields() const override { return {{"query", query()->to_json()}, {"dataSource", provider_text()}, {"options", options_text(option_entries(), true, options().index() == 1)}, {"mode", quote_json(mode_text())}}; }
    Ptr clone() const override {
        // Source custom clone directly invokes the constructor. It keeps the
        // option container kind, clones hidden query, and does not copy tags.
        auto access = catalyst::CurrentAccess::get(); return catalyst::NodeFactory<SaveIntoDataSourceCommand>::make(access, query()->clone(), data_source(), options(), mode());
    }
    Ptr with_cte_defs(const catalyst::WithCTE::Definitions &definitions) const override {
        auto access = catalyst::CurrentAccess::get(); return catalyst::NodeFactory<SaveIntoDataSourceCommand>::make(access,
            catalyst::NodeFactory<catalyst::WithCTE>::make(access, query(), definitions), data_source(), options(), mode());
    }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("SaveIntoDataSourceCommand LP has no enabled creatable provider/cache consumer"); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { if (!children.empty()) throw std::invalid_argument("SaveIntoDataSourceCommand is a leaf"); auto access = catalyst::CurrentAccess::get(); return catalyst::NodeFactory<SaveIntoDataSourceCommand>::make(access, query(), data_source(), options(), mode()); }
    Ptr copy_with_expressions(Expressions expressions) const override { if (!expressions.empty()) throw std::invalid_argument("SaveIntoDataSourceCommand has no Product expressions"); return copy_with_children({}); }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override { const auto &other = static_cast<const SaveIntoDataSourceCommand &>(plan); return query()->fast_equals(*other.query()) && data_source() == other.data_source() && option_entries() == other.option_entries() && mode() == other.mode(); }
    size_t parameter_hash() const override { size_t hash = query()->hash_code() ^ catalyst::CurrentAccess::get().identity_hash(data_source()) ^ static_cast<size_t>(mode()); for (const auto &entry : option_entries()) hash = hash * 31U + std::hash<std::string>{}(entry.first) + std::hash<std::string>{}(entry.second); return hash; }
private:
    std::string provider_text() const { return "{\"identity\":" + std::to_string(catalyst::CurrentAccess::get().identity_hash(data_source())) + '}'; }
    std::string mode_text() const { switch (mode()) { case sql::SaveMode::Append: return "Append"; case sql::SaveMode::Overwrite: return "Overwrite"; case sql::SaveMode::ErrorIfExists: return "ErrorIfExists"; case sql::SaveMode::Ignore: return "Ignore"; } throw std::invalid_argument("invalid SaveMode"); }
    static std::string options_text(const Map &map, bool retain_kind, bool ci = false) {
        std::string text = "{"; for (const auto &entry : map) { if (text.size() > 1) text += ','; text += quote_json(entry.first) + ':' + quote_json(entry.second); } text += '}';
        return retain_kind ? "{\"entries\":" + text + ",\"caseInsensitive\":" + (ci ? "true" : "false") + '}' : text;
    }
    Map redacted_options() const {
        auto values = option_entries(); const auto conf = sql::internal::SQLConf::get();
        const auto redact = [&](const std::string &key, const std::string &source_default, const std::string &native_pattern) {
            const auto configured = conf->get_conf_string(key, source_default).value_or(source_default);
            if (!configured.empty() && configured != source_default) throw catalyst::UnsupportedMetadataOperation("custom Java SQLConf option redaction regex is not qualified");
            std::regex pattern; pattern.imbue(std::locale::classic()); pattern.assign(configured.empty() ? "" : native_pattern, std::regex::ECMAScript | std::regex::icase);
            for (auto &entry : values) if (std::regex_search(entry.first, pattern) || std::regex_search(entry.second, pattern)) entry.second = "*********(redacted)";
        };
        redact("spark.sql.redaction.options.regex", "(?i)url", "url");
        redact("spark.redaction.regex", "(?i)secret|password|token|access[.]?key", "secret|password|token|access[.]?key");
        return values;
    }
    catalyst::PlanningFields<cppgc::Member<const catalyst::LogicalPlan>, cppgc::Member<const CreatableRelationProviderDescription>, catalyst::QualifiedNative<Options>, sql::SaveMode> fields_;
};
} // namespace lemo::execution::datasources
