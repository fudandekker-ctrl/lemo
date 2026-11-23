/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "cspark/catalyst/analysis/relation_resolution.hpp"
#include "cspark/catalyst/analysis/analysis_context.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/catalog/table_catalog.hpp"
#include "cspark/catalyst/catalog/catalog_errors.hpp"
#include "cspark/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action, const char *message) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error(message);
}
class Session final : public SessionCatalog {
public:
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) override {}
    void set_current_database_with_name_check(const std::string &s, const std::function<void(const std::string &)> &f) override { f(s); }
    std::optional<std::shared_ptr<const TemporaryViewRelation>> get_raw_local_or_global_temp_view(
            const std::vector<std::string> &parts) const override {
        ++temp_reads; requested = parts;
        if (fail_temp) throw std::domain_error("temp catalog failure");
        if (present_temp) return std::shared_ptr<const TemporaryViewRelation>{};
        return {};
    }
    mutable size_t temp_reads = 0;
    mutable std::vector<std::string> requested;
    bool fail_temp = false, present_temp = false;
};
class Data final : public Table {
public:
    std::string name() const override { return "native data"; }
    PlanSchema schema() const override { throw std::logic_error("use columns"); }
    std::vector<Column::Ptr> columns() const override { return columns_; }
    std::set<TableCapability> capabilities() const override { return {TableCapability::BATCH_READ}; }
    std::vector<Column::Ptr> columns_{Column::create("id", AnnotatedType(duckdb::LogicalType::INTEGER), false)};
};
class Tables final : public TableCatalog {
public:
    void initialize(std::string name, CaseInsensitiveStringMap) override { name_ = std::move(name); }
    std::string name() const override { return name_; }
    std::vector<std::shared_ptr<const Identifier>> list_tables(const std::vector<std::string> &) const override { return {}; }
    TablePtr load_table(const Identifier &id) const override {
        ++loads; names = id.name_space(); names.push_back(id.name());
        if (fail) throw std::domain_error("table load failure");
        if (missing) throw NoSuchTableException(id);
        return data;
    }
    TablePtr load_table(const Identifier &id, const std::set<TableWritePrivilege> &p) const override {
        ++writes; privileges = p; return load_table(id);
    }
    TablePtr load_table(const Identifier &id, const std::string &v) const override {
        versions.push_back(v); return load_table(id);
    }
    TablePtr load_table(const Identifier &id, int64_t t) const override {
        timestamps.push_back(t); return load_table(id);
    }
    TablePtr alter_table(const Identifier &, const std::vector<std::shared_ptr<const TableChange>> &) override { throw std::logic_error("unused"); }
    bool drop_table(const Identifier &) override { throw std::logic_error("unused"); }
    void rename_table(const Identifier &, const Identifier &) override { throw std::logic_error("unused"); }
    std::string name_;
    std::shared_ptr<Data> data = std::make_shared<Data>();
    mutable int loads = 0, writes = 0;
    mutable std::vector<std::string> names, versions;
    mutable std::vector<int64_t> timestamps;
    mutable std::set<TableWritePrivilege> privileges;
    bool missing = false, fail = false;
};
struct Fixture {
    std::shared_ptr<Session> session = std::make_shared<Session>();
    std::shared_ptr<Tables> tables = std::make_shared<Tables>();
    std::shared_ptr<CatalogManager> manager;
    Fixture() {
        auto settings = std::make_shared<CatalogManagerSettings>();
        settings->registrations.emplace("prod", CatalogRegistration{[p=tables] { return p; }, CaseInsensitiveStringMap{}});
        auto builtin = std::make_shared<Tables>(); builtin->initialize("spark_catalog", CaseInsensitiveStringMap{});
        manager = std::make_shared<CatalogManager>(builtin, session, settings);
    }
    RelationResolution resolution(RelationResolutionSettings settings = {}) {
        return RelationResolution(manager, [](const std::string &a, const std::string &b) { return a == b; }, {}, std::move(settings));
    }
};
auto unresolved(std::string name = "MiXeD", CaseInsensitiveStringMap options = CaseInsensitiveStringMap{}, bool stream = false) {
    return std::make_shared<UnresolvedRelation>(std::vector<std::string>{"prod", "Ns", std::move(name)}, std::move(options), stream);
}
auto leaf(const LogicalPlan::Ptr &p) {
    const auto alias = std::dynamic_pointer_cast<const SubqueryAlias>(p);
    check(bool(alias), "loaded relation must be source SubqueryAlias");
    const auto result = std::dynamic_pointer_cast<const DataSourceV2Relation>(alias->child());
    check(bool(result), "real DataSourceV2Relation child");
    return result;
}
}
int main() {
    try {
        using namespace cspark::catalyst;
        AnalysisContext::with_new_analysis_context([&] {
            Fixture f; auto resolution = f.resolution();
            auto input = unresolved("MiXeD", CaseInsensitiveStringMap({{"PaTh", "one"}}));
            input->set_tag_value(LogicalPlan::plan_id_tag, int64_t(0));
            const auto loaded = *resolution.resolve_relation(input);
            const auto first = leaf(loaded);
            check(f.session->temp_reads == 1 && f.tables->loads == 1 && f.tables->names == std::vector<std::string>({"Ns", "MiXeD"}),
                  "temp before exact catalog table load");
            check(loaded->get_tag_value(LogicalPlan::plan_id_tag) == std::optional<int64_t>(0), "zero Connect plan ID retained");
            const auto cache = AnalysisContext::get()->values().relation_cache;
            check(cache->size() == 1, "success cached once");
            const auto cached = cache->begin()->second;
            check(!cached->get_tag_value(LogicalPlan::plan_id_tag), "Connect tag never contaminates cached root");
            const TreeNodeTag<int> marker{"relation_resolution_test_marker"};
            leaf(cached)->set_tag_value(marker, 17);
            auto second_input = unresolved("MiXeD", CaseInsensitiveStringMap({{"path", "two"}}));
            second_input->set_tag_value(LogicalPlan::plan_id_tag, int64_t(9));
            const auto second = *resolution.resolve_relation(second_input);
            check(f.tables->loads == 1 && second->get_tag_value(LogicalPlan::plan_id_tag) == std::optional<int64_t>(9), "cache hit avoids table load and isolates Connect tag");
            check(!(first->output()[0]->expr_id() == leaf(second)->output()[0]->expr_id()) &&
                  leaf(second)->get_tag_value(marker) == std::optional<int>(17), "cache hit newInstance refreshes IDs and copies tags");
            check(leaf(second)->options().get("path") == std::optional<std::string>("one"), "source cache key excludes operation options");
            check(cache->begin()->first.first == std::vector<std::string>({"prod", "Ns", "MiXeD"}), "full catalog cache identity");
            check(loaded->output()[0]->qualifier() == std::vector<std::string>({"prod", "Ns", "MiXeD"}), "source qualifier applied");
            auto write = unresolved("written")->require_write_privileges({TableWritePrivilege::INSERT, TableWritePrivilege::UPDATE});
            auto write_plan = *resolution.resolve_relation(write);
            check(f.tables->writes == 1 && f.tables->privileges == std::set<TableWritePrivilege>({TableWritePrivilege::INSERT, TableWritePrivilege::UPDATE}), "source shared write privilege enum and dispatch");
            check(!leaf(write_plan)->options().contains_key(UnresolvedRelation::required_write_privileges) &&
                  write->options().contains_key(UnresolvedRelation::required_write_privileges), "strip write privilege only from relation options");
            const auto version_input = unresolved("history", CaseInsensitiveStringMap({{"VERSIONASOF", "v1"}}));
            resolution.resolve_relation(version_input);
            resolution.resolve_relation(unresolved("history"), TimeTravelSpec{AsOfVersion{"v2"}});
            resolution.resolve_relation(unresolved("history"), TimeTravelSpec{AsOfTimestamp{-42}});
            check(f.tables->versions == std::vector<std::string>({"v1", "v2"}) && f.tables->timestamps == std::vector<int64_t>({-42}), "history spec chooses distinct cache keys and overloads");
            const auto before = cache->size();
            f.tables->missing = true;
            check(!resolution.resolve_relation(unresolved("missing")) && !resolution.resolve_relation(unresolved("missing")), "missing relation remains missing");
            check(cache->size() == before, "no negative cache");
            f.tables->missing = false;
            check(bool(resolution.resolve_relation(unresolved("missing"))), "missing may later load");
            f.tables->fail = true;
            rejects<std::domain_error>([&] { resolution.resolve_relation(unresolved("failure")); }, "load error propagates");
            f.tables->fail = false;
            f.tables->data->columns_ = {Column::create("x", AnnotatedType(duckdb::LogicalType::INTEGER), true, std::nullopt, std::string("{}"))};
            const auto before_bad_schema = cache->size();
            rejects<UnsupportedAnalysisPath>([&] { resolution.resolve_relation(unresolved("metadata")); }, "unsupported factory metadata propagates");
            check(cache->size() == before_bad_schema, "failed relation creation never caches");
        });
        AnalysisContext::with_new_analysis_context([&] {
            Fixture f; auto resolution = f.resolution();
            rejects<AnalysisException>([&] { resolution.resolve_relation(unresolved("x", CaseInsensitiveStringMap({{"versionAsOf", "v"}, {"timestampAsOf", "t"}}))); }, "both option specs reject");
            rejects<AnalysisException>([&] { resolution.resolve_relation(unresolved("x", CaseInsensitiveStringMap({{"versionAsOf", "v"}})), TimeTravelSpec{AsOfVersion{"v"}}); }, "explicit plus options reject");
            rejects<UnsupportedAnalysisPath>([&] { resolution.resolve_relation(unresolved("x", CaseInsensitiveStringMap({{"timestampAsOf", "t"}}))); }, "timestamp cast must not be faked");
            check(f.session->temp_reads == 0 && f.tables->loads == 0, "option checks precede catalogs");
            rejects<UnsupportedAnalysisPath>([&] { resolution.resolve_relation(unresolved("x", CaseInsensitiveStringMap{}, true)); }, "streaming unported path refuses");
            f.session->fail_temp = true;
            rejects<std::domain_error>([&] { resolution.resolve_relation(unresolved()); }, "temp lookup failure cannot fall through to permanent table");
            check(f.tables->loads == 0, "permanent table not loaded after temp failure");
            AnalysisContext::ViewMetadata view; view.catalog_and_namespace = {"prod", "view_ns"};
            const auto reads = f.session->temp_reads;
            AnalysisContext::with_analysis_context(view, 10, [&] {
                check(!resolution.lookup_temp_view({"not_recorded"}), "old view cannot acquire new temp dependency");
                check(bool(resolution.resolve_relation(std::make_shared<UnresolvedRelation>(std::vector<std::string>{"t"}))), "captured view catalog/namespace permanent load");
                check(f.tables->names == std::vector<std::string>({"view_ns", "t"}), "captured identifier expansion");
            });
            check(f.session->temp_reads == reads, "unrecorded view name bypasses temp backend");
            view.referred_temp_view_names = {{"recorded"}};
            AnalysisContext::with_analysis_context(view, 10, [&] {
                rejects<std::domain_error>([&] { resolution.lookup_temp_view({"recorded"}); }, "recorded temp name must consult backend");
            });
            f.session->fail_temp = false;
            check(!f.session->is_temp_view({"absent"}), "isTempView uses same typed raw lookup");
            // Source isDefined observes Option presence, independent of the pointer payload.
            // An unported descriptor must never be interpreted as a missing temp object.
            f.session->present_temp = true;
            check(f.session->is_temp_view({"present"}), "isTempView follows source Option.isDefined");
            const auto before_temp_guard = f.tables->loads;
            rejects<UnsupportedAnalysisPath>([&] { resolution.resolve_relation(unresolved("temp_present")); },
                "present temp descriptor must reject unported expansion rather than fall through");
            check(f.tables->loads == before_temp_guard, "present temp cannot load permanent table");
            f.session->present_temp = false;
            auto custom = f.resolution(RelationResolutionSettings{"at_time", "at_version", "UTC"});
            custom.resolve_relation(unresolved("custom", CaseInsensitiveStringMap({{"at_version", "V"}})));
            check(f.tables->versions.back() == "V", "configured SQLConf key snapshot");
        });
        std::cout << "RelationResolution load/cache contracts passed\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
