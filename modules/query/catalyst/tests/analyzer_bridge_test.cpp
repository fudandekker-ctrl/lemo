#include "gtest_runner.hpp"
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
#include "lemo/catalyst/analysis/resolver/analyzer_bridge_state.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) { auto access=CurrentAccess::get(); return NodeFactory<T>::make(access,std::forward<Args>(args)...); }
void check(bool v,const char *message) { if (!v) throw std::runtime_error(message); }
template<class Error,class F> void rejects(F f) { try { f(); } catch (const Error &) { return; } throw std::runtime_error("missing rejection"); }
void options() {
    CaseInsensitiveStringMap map({{"PaTh","UPPER/Case"},{"Enabled","TrUe"},{"number","+17"},{"large","9223372036854775807"}});
    check(map.get("PATH")=="UPPER/Case" && map.contains_key("pAtH") && map.contains_value("UPPER/Case"), "option key folding does not fold values");
    check(map.entries().count("path") && map.as_case_sensitive_map().count("PaTh"), "delegate and original maps retain distinct contracts");
    check(map.get_boolean("ENABLED",false) && map.get_boolean("missing",true) && !map.get_boolean("missing",false), "boolean values and absent defaults");
    check(map.get_int("NUMBER",0)==17 && map.get_long("large",0)==INT64_MAX && map.get_int("missing",9)==9, "integer and long full-width parsing");
    CaseInsensitiveStringMap invalid({{"bad","+-1"},{"overflow","2147483648"},{"space"," 1"},{"float","2.5"}});
    rejects<std::invalid_argument>([&] { invalid.get_int("bad",0); });
    rejects<std::invalid_argument>([&] { invalid.get_int("overflow",0); });
    rejects<std::invalid_argument>([&] { invalid.get_int("space",0); });
    rejects<std::invalid_argument>([&] { invalid.get_boolean("bad",false); });
    rejects<UnsupportedMetadataOperation>([&] { invalid.get_double("float",0); });
    check(invalid.get_double("absent",1.5)==1.5, "unsupported double grammar still handles absent default");
    rejects<UnsupportedMetadataOperation>([] { CaseInsensitiveStringMap unsupported({{"É","v"}}); });
    check(map==CaseInsensitiveStringMap({{"path","UPPER/Case"},{"enabled","TrUe"},{"number","+17"},{"large","9223372036854775807"}}), "map equality uses folded delegate");
}
void relation_and_privileges() {
    auto relation=make<UnresolvedRelation>(std::vector<std::string>{"catalog","a.b","x`y"},CaseInsensitiveStringMap({{"PaTh","s3://Case/Path"}}),true);
    check(!relation->resolved() && relation->output().empty() && relation->children().empty() && relation->is_streaming(), "unresolved leaf preserves streaming and has no schema");
    check(relation->table_name()=="catalog.`a.b`.`x``y`" && relation->name()==relation->table_name() && !relation->skip_schema_resolution(), "NamedRelation and source identifier quoting");
    check(relation->has_own_pattern(TreePattern::UNRESOLVED_RELATION), "unresolved relation intrinsic pattern");
    check(relation->require_write_privileges({})==relation && relation->clear_write_privileges()==relation, "empty privilege operations retain identity");
    auto required=relation->require_write_privileges({TableWritePrivilege::INSERT,TableWritePrivilege::DELETE,TableWritePrivilege::INSERT});
    check(required->options().get(UnresolvedRelation::required_write_privileges)=="INSERT,DELETE,INSERT", "source privilege order and duplicates remain visible");
    check(!relation->options().contains_key(UnresolvedRelation::required_write_privileges) && required->is_streaming(), "privilege update copies plan and retains other fields");
    check(required->options().as_case_sensitive_map().count("path") && !required->options().as_case_sensitive_map().count("PaTh"), "source options copy uses normalized delegate");
    auto cleared=required->clear_write_privileges();
    check(cleared->fast_equals(*relation) && cleared->hash_code()==relation->hash_code(), "clear privileges restores structural identity");
    auto clone=relation->clone();
    check(clone->fast_equals(*relation) && clone->hash_code()==relation->hash_code() && clone->to_json().find("multipartIdentifier")!=std::string::npos, "copy and diagnostics retain relation fields");
}
void bridge_identity_and_context() {
    AnalysisContext::reset();
    auto bridge=make<AnalyzerBridgeState>();
    auto relation=make<UnresolvedRelation>(std::vector<std::string>{"db","table"},CaseInsensitiveStringMap({{"PATH","Location"}}));
    auto equivalent=make<UnresolvedRelation>(std::vector<std::string>{"db","table"},CaseInsensitiveStringMap({{"path","Location"}}));
    auto value=make<OneRowRelation>();
    auto replacement=make<LocalRelation>(LogicalPlan::Attributes{});
    bridge->insert_or_assign(relation,value);
    check(bridge->relations_with_resolved_metadata().at(equivalent)==value, "bridge lookup uses structural relation key rather than node address");
    bridge->insert_or_assign(equivalent,replacement);
    check(bridge->relations_with_resolved_metadata().size()==1 && bridge->relations_with_resolved_metadata().at(relation)==replacement, "equivalent map key overwrite follows Java HashMap contract");
    auto different=make<UnresolvedRelation>(std::vector<std::string>{"DB","table"},equivalent->options());
    check(!bridge->relations_with_resolved_metadata().count(different), "identifier spelling remains part of unresolved bridge key");
    auto stream=make<UnresolvedRelation>(relation->multipart_identifier(),relation->options(),true);
    check(!bridge->relations_with_resolved_metadata().count(stream), "streaming bit separates bridge keys");
    auto context=AnalysisContext::get();context->set_single_pass_resolver_bridge_state(bridge);
    AnalysisContext::with_new_analysis_context([&] {
        check(AnalysisContext::get()->get_single_pass_resolver_bridge_state()==bridge, "new analysis context carries nonempty bridge owner");
        check(AnalysisContext::get()->get_single_pass_resolver_bridge_state()->relations_with_resolved_metadata().at(equivalent)==replacement, "nonempty metadata map is available in nested context");
        AnalysisContext::get()->set_single_pass_resolver_bridge_state({});
    });
    check(AnalysisContext::get()==context && context->get_single_pass_resolver_bridge_state()==bridge, "nested bridge replacement does not damage outer context");
    rejects<std::runtime_error>([&] { AnalysisContext::with_new_analysis_context([&] { throw std::runtime_error("failure"); }); });
    check(AnalysisContext::get()==context && context->get_single_pass_resolver_bridge_state()==bridge, "exception restores nonempty outer bridge");
    AnalysisContext::reset();
}
}

TEST(CatalystAnalyzerBridge, Options) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { options(); });
}

TEST(CatalystAnalyzerBridge, RelationAndPrivileges) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { relation_and_privileges(); });
}

TEST(CatalystAnalyzerBridge, BridgeIdentityAndContext) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { bridge_identity_and_context(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
