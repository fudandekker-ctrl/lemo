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
#include "cspark/catalyst/analysis/resolver/metadata_resolver.hpp"
#include "cspark/catalyst/analysis/resolver/bridged_relation_metadata_provider.hpp"
#include "cspark/catalyst/analysis/resolver/resolver.hpp"
#include "cspark/catalyst/analysis/resolver/resolution_validator.hpp"
#include "cspark/catalyst/analysis/analysis_context.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class Plugin final : public CatalogPlugin {
public:
    void initialize(std::string name, CaseInsensitiveStringMap) override { name_ = std::move(name); }
    std::string name() const override { return name_; }
private:
    std::string name_;
};
class Session final : public SessionCatalog {
public:
    std::string get_current_database() const override { return database; }
    void set_current_database(const std::string &name) override { database = name; }
    void set_current_database_with_name_check(const std::string &name,
        const std::function<void(const std::string &)> &check_name) override { check_name(name); database = name; }
    std::string database = "default";
};
struct Fixture {
    std::shared_ptr<Plugin> plugin = std::make_shared<Plugin>();
    std::shared_ptr<Session> session = std::make_shared<Session>();
    std::shared_ptr<CatalogManagerSettings> settings = std::make_shared<CatalogManagerSettings>();
    std::shared_ptr<CatalogManager> catalog;
    Fixture() {
        plugin->initialize("spark_catalog", CaseInsensitiveStringMap{});
        settings->registrations.emplace("prod", CatalogRegistration{[] { return std::make_shared<Plugin>(); }, CaseInsensitiveStringMap{}});
        catalog = std::make_shared<CatalogManager>(plugin, session, settings);
    }
};
auto comparator() { return NameScopeSettings{}.name_comparator; }
auto relation(std::vector<std::string> parts, std::string option = "one", bool streaming = false) {
    return std::make_shared<UnresolvedRelation>(std::move(parts), CaseInsensitiveStringMap{{{"OPT", std::move(option)}}}, streaming);
}
class LookupFixture final : public RelationResolution {
public:
    explicit LookupFixture(std::shared_ptr<CatalogManager> catalog) : RelationResolution(std::move(catalog), comparator()) {}
    std::optional<Plan> resolve_relation(const std::shared_ptr<const UnresolvedRelation> &input,
                                        std::optional<TimeTravelSpec>) override {
        calls.push_back(input->table_name());
        if (throw_error) throw std::domain_error("native metadata lookup failed");
        return result;
    }
    std::vector<std::string> calls;
    std::optional<Plan> result;
    bool throw_error = false;
};
class Extension final : public ResolverExtension {
public:
    explicit Extension(bool use_resolver = false) : use_resolver_(use_resolver) {}
    std::string name() const override { return "metadata-fixture"; }
    std::optional<Plan> resolve_operator(const Plan &input, LogicalPlanResolver &resolver) const override {
        ++calls;
        if (use_resolver_) return resolver.resolve(input);
        return std::make_shared<OneRowRelation>();
    }
    mutable size_t calls = 0;
private:
    const bool use_resolver_;
};
void bridge_identity_and_refresh() {
    Fixture fixture;
    RelationResolution resolution(fixture.catalog, comparator());
    auto input = relation({"t"});
    auto bridge = std::make_shared<AnalyzerBridgeState>();
    Plan metadata = std::make_shared<OneRowRelation>();
    bridge->relations_with_resolved_metadata.emplace(input, metadata);
    BridgedRelationMetadataProvider provider(fixture.catalog, resolution, bridge);
    auto qualified = std::make_shared<UnresolvedRelation>(std::vector<std::string>{"spark_catalog", "default", "t"},
        CaseInsensitiveStringMap{{{"opt", "one"}}});
    auto id = provider.relation_id_from_unresolved_relation(input);
    check(id.multipart_identifier == std::vector<std::string>{"spark_catalog", "default", "t"} &&
          id == provider.relation_id_from_unresolved_relation(qualified) &&
          id.hash_code() == provider.relation_id_from_unresolved_relation(qualified).hash_code(),
          "relation ID canonicalizes catalog/namespace/name while retaining normalized options");
    check(provider.get_relation_with_resolved_metadata(qualified) == metadata,
          "bridge lookup uses canonical relation identity rather than raw LP spelling");
    check(!provider.get_relation_with_resolved_metadata(relation({"t"}, "two")) &&
          !provider.get_relation_with_resolved_metadata(relation({"t"}, "one", true)),
          "options and streaming mismatches never reuse bridge entry");
    AnalysisContext::ViewMetadata view;
    view.catalog_and_namespace = {"prod", "view_db"};
    AnalysisContext::with_analysis_context(view, 10, [&] {
        check(!provider.get_relation_with_resolved_metadata(input), "new view identity is absent before bridge refresh");
        provider.resolve(input);
        check(provider.get_relation_with_resolved_metadata(input) == metadata &&
              provider.relation_id_from_unresolved_relation(input).multipart_identifier ==
                  std::vector<std::string>{"prod", "view_db", "t"}, "resolve refreshes expanded bridge identity in current context");
        check(resolution.expand_identifier({"other_db", "t"}) == std::vector<std::string>{"prod", "other_db", "t"} &&
              resolution.expand_identifier({"prod", "explicit_db", "t"}) == std::vector<std::string>{"prod", "explicit_db", "t"},
              "view expansion prepends saved catalog only when first part is not a registered catalog");
        auto temp = view; temp.referred_temp_view_names = {{"TEMP"}};
        AnalysisContext::with_analysis_context(temp, 10, [&] {
            check(resolution.expand_identifier({"temp"}) == std::vector<std::string>{"temp"},
                  "recorded temporary view name bypasses saved catalog prefix");
        });
    });
    check(provider.get_relation_with_resolved_metadata(input) == metadata,
          "refresh does not clear previously expanded IDs and original context is restored");
    bridge->relations_with_resolved_metadata.insert_or_assign(relation({"null_value"}), Plan{});
    provider.resolve(input);
    check(!provider.get_relation_with_resolved_metadata(relation({"null_value"})), "source Option(null) is a miss");
}
void traversal_and_optional_fallback() {
    Fixture fixture;
    LookupFixture native(fixture.catalog);
    native.result = std::make_shared<OneRowRelation>();
    MetadataResolver provider(fixture.catalog, native);
    auto inside_with = std::make_shared<UnresolvedWith>(relation({"body"}),
        UnresolvedWith::Relations{{"d", std::make_shared<SubqueryAlias>("d", relation({"definition"}))}});
    auto filter = std::make_shared<Filter>(std::make_shared<Exists>(relation({"inside_expr"})), relation({"right"}));
    provider.resolve(std::make_shared<Union>(LogicalPlan::Children{relation({"left"}), inside_with, filter}));
    check(native.calls == std::vector<std::string>{"inside_expr", "right", "definition", "body", "left"},
          "source LIFO traversal visits expressions, inner CTE definitions and ordinary children in exact push order");
    auto repeated = relation({"once"});
    native.calls.clear();
    provider.resolve(std::make_shared<Union>(LogicalPlan::Children{repeated, relation({"spark_catalog", "default", "once"})}));
    check(native.calls.size() == 1, "successful metadata caches by canonical ID across spelling variants");
    LookupFixture missing(fixture.catalog);
    MetadataResolver miss(fixture.catalog, missing);
    miss.resolve(std::make_shared<Union>(LogicalPlan::Children{repeated, repeated}));
    check(missing.calls.size() == 2 && !miss.get_relation_with_resolved_metadata(repeated), "unresolved misses are not negatively cached");
    auto extension = std::make_shared<Extension>();
    MetadataResolver extended(fixture.catalog, missing, {extension});
    extended.resolve(repeated);
    check(extension->calls == 1 && extended.get_relation_with_resolved_metadata(repeated).has_value(),
          "only actual None result permits metadata extension fallback");
    auto prohibited = std::make_shared<Extension>(true);
    MetadataResolver forbidden(fixture.catalog, missing, {prohibited});
    try { forbidden.resolve(repeated); throw std::runtime_error("extension invoked ordinary analysis during metadata traversal"); }
    catch (const CatalystInternalError &error) { check(error.condition == "INTERNAL_ERROR", "ProhibitedResolver rejects traversal reentry"); }
    LookupFixture failing(fixture.catalog); failing.throw_error = true;
    auto fallback = std::make_shared<Extension>();
    MetadataResolver failure(fixture.catalog, failing, {fallback});
    try { failure.resolve(repeated); throw std::runtime_error("real metadata failure was hidden"); }
    catch (const std::domain_error &) {}
    check(fallback->calls == 0, "lookup exceptions never become extension-not-applicable");
}
void resolver_entry() {
    Fixture fixture;
    auto attribute = std::make_shared<AttributeReference>("x", duckdb::LogicalType::INTEGER);
    Plan metadata = std::make_shared<SubqueryAlias>("t", std::make_shared<LocalRelation>(LogicalPlan::Attributes{attribute}));
    auto input = relation({"t"});
    auto bridge = std::make_shared<AnalyzerBridgeState>();
    bridge->relations_with_resolved_metadata.emplace(input, metadata);
    auto name = std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"t", "x"});
    auto plan = std::make_shared<Project>(Project::ProjectList{name}, input);
    Resolver resolver(fixture.catalog);
    auto resolved = resolver.lookup_metadata_and_resolve(plan, bridge);
    check(resolved->resolved() && resolved->output()[0]->expr_id() == attribute->expr_id(),
          "actual metadata entry installs bridge then resolves operator and attribute identities");
    ResolutionValidator{}.validate_plan(resolved);
    auto local_definition = std::make_shared<SubqueryAlias>("t", std::make_shared<Project>(Project::ProjectList{
        std::make_shared<Alias>(std::make_shared<Literal>(duckdb::Value::INTEGER(7)), "x")}, std::make_shared<OneRowRelation>()));
    auto with = std::make_shared<UnresolvedWith>(plan, UnresolvedWith::Relations{{"t", local_definition}});
    Resolver cte_first(fixture.catalog);
    auto with_result = std::dynamic_pointer_cast<const WithCTE>(cte_first.lookup_metadata_and_resolve(with, bridge));
    auto with_project = std::dynamic_pointer_cast<const Project>(with_result->plan());
    auto with_alias = std::dynamic_pointer_cast<const SubqueryAlias>(with_project->child());
    auto reference = std::dynamic_pointer_cast<const CTERelationRef>(with_alias->child());
    check(reference && reference->cte_id() == with_result->cte_defs()[0]->id() &&
          with_result->output()[0]->expr_id() != attribute->expr_id(),
          "visible CTE takes precedence over an available bridge relation with the same name");
    ResolutionValidator{}.validate_plan(with_result);
    Resolver empty_bridge(fixture.catalog);
    try { empty_bridge.lookup_metadata_and_resolve(plan, std::make_shared<AnalyzerBridgeState>());
          throw std::runtime_error("missing bridge relation was accepted"); }
    catch (const AnalysisException &error) { check(error.condition == "TABLE_OR_VIEW_NOT_FOUND" && error.sql_state == "42P01", "bridge miss does not fall back to native catalog lookup"); }
    Resolver default_empty(fixture.catalog);
    check(default_empty.lookup_metadata_and_resolve(std::make_shared<OneRowRelation>())->resolved(),
          "default metadata traversal handles relation-free plan before ordinary resolution");
    Resolver default_relation(fixture.catalog);
    try { default_relation.lookup_metadata_and_resolve(plan); throw std::runtime_error("unported native relation lookup accepted"); }
    catch (const UnsupportedAnalysisPath &) {}
}
}
int main() {
    try { AnalysisContext::with_new_analysis_context([] { bridge_identity_and_refresh(); traversal_and_optional_fallback(); resolver_entry(); });
          std::cout << "Relation metadata contracts passed\n"; return 0; }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
