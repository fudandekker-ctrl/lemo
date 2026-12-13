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
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "lemo/catalyst/expressions/metadata_attribute.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/analysis/name_resolution_error.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include <iostream>
#include <thread>
#include <atomic>
#include <exception>

namespace {
using namespace lemo::catalyst;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
auto insensitive = [](const std::string &left, const std::string &right) { return duckdb::Identifier(left) == duckdb::Identifier(right); };
auto sensitive = [](const std::string &left, const std::string &right) { return left == right; };
AttributePtr attr(std::string name, std::vector<std::string> qualifier = {}) {
    return planning_node<AttributeReference>(std::move(name), duckdb::LogicalType::INTEGER, true, Metadata{}, ExprId::new_expr_id(), std::move(qualifier));
}
void metadata_contracts() {
    auto ordinary = attr("physical", {"table"});
    check(!MetadataColumnHelper(ordinary).is_metadata_col() && MetadataColumnHelper(ordinary).mark_as_allow_any_access() == ordinary, "ordinary metadata helper is a no-op");
    auto metadata = MetadataAttribute::create("logical", duckdb::LogicalType::INTEGER, false);
    check(MetadataAttribute::unapply(metadata) == metadata && MetadataAttribute::is_valid(metadata->metadata()) && !metadata->nullable(), "metadata attribute factory and extractor");
    auto renamed = planning_cast<const AttributeReference>(metadata->with_name("physical"));
    auto matched = MetadataAttributeWithLogicalName::unapply(renamed);
    check(matched && matched->first == renamed && matched->second == "logical", "logical metadata name survives physical rename");
    auto extra = MetadataBuilder().put("comment", std::string("keep")).put(metadata_col_attr_key, std::string("old")).build();
    auto combined = MetadataAttribute::metadata("new", extra);
    check(combined.get<std::string>("comment") == "keep" && combined.get<std::string>(metadata_col_attr_key) == "new" && extra.get<std::string>(metadata_col_attr_key) == "old", "provider metadata copied and marker overwritten without mutation");
    auto hidden = MetadataColumnHelper(ordinary->with_metadata(extra)).mark_as_qualified_access_only();
    check(hidden->expr_id() == ordinary->expr_id() && hidden->qualifier() == ordinary->qualifier() && MetadataColumnHelper(hidden).qualified_access_only(), "mark hidden preserves full identity and qualifiers");
    check(hidden->metadata().get<std::string>(metadata_col_attr_key) == "physical", "mark hidden uses current physical name as source specifies");
    auto visible = MetadataColumnHelper(hidden).mark_as_allow_any_access();
    check(!visible->metadata().contains(qualified_access_only_key) && MetadataColumnHelper(visible).is_metadata_col() && visible->metadata().get<std::string>("comment") == "keep", "allow access removes only restriction");
    check(MetadataColumnHelper(visible).mark_as_allow_any_access() == visible && MetadataColumnHelper(hidden).qualified_access_only(), "no-op identity and old immutable snapshot");
    check(MetadataAttribute::is_preserved_on_delete(*ordinary) && MetadataAttribute::is_preserved_on_update(*ordinary) && !MetadataAttribute::is_preserved_on_reinsert(*ordinary), "fixed MetadataColumn default preservation flags");
    auto flags = ordinary->with_metadata(MetadataBuilder().put("__preserve_on_delete", false).put("__preserve_on_update", false).put("__preserve_on_reinsert", true).build());
    check(!MetadataAttribute::is_preserved_on_delete(*flags) && !MetadataAttribute::is_preserved_on_update(*flags) && MetadataAttribute::is_preserved_on_reinsert(*flags), "explicit preservation flags");
    auto false_flag = ordinary->with_metadata(MetadataBuilder().put(qualified_access_only_key, false).build());
    check(!MetadataColumnHelper(false_flag).qualified_access_only(), "restriction requires metadata marker as well as true flag");
    auto invalid = planning_node<AttributeReference>("bad", duckdb::LogicalType::INTEGER, true,
        MetadataBuilder().put(metadata_col_attr_key, true).build());
    check(MetadataAttribute::is_valid(invalid->metadata()), "metadata marker validity is presence, not value type");
    bool rejected = false;
    try { MetadataAttributeWithLogicalName::unapply(invalid); } catch (const std::bad_variant_access &) { rejected = true; }
    check(rejected, "malformed logical name is rejected on extraction rather than coerced");
}
class AttributeSeqOwner final : public lemo::execution::PlanningHeapObject {
    using Fields=PlanningFields<AttributeSeqStored>;
    struct GCArgs{Fields fields;};
    friend struct lemo::catalyst::NodeFactory<AttributeSeqOwner>;
    static GCArgs prepare(PlanningOwnerAccess &access,AttributeSeq attributes){
        return {Fields(std::make_tuple(FieldCodec<AttributeSeq>::store(access,std::move(attributes))))};
    }
public:
    AttributeSeqOwner(PlanningOwnerAccess &access,GCArgs &&args)noexcept
        : PlanningHeapObject(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
    AttributeSeq attributes()const{auto access=lemo::execution::CurrentAccess::get();return FieldRead<AttributeSeqStored>::read(access,fields_.get<0>());}
private:const Fields fields_;
};
lemo::execution::PlanningRoot<const AttributeSeqOwner> candidate_contracts(PlanningOwnerAccess &access) {
    auto a = attr("a", {"cat", "db", "t"});
    AttributeSeq short_names({a, a});
    for (const std::vector<std::string> &parts : std::vector<std::vector<std::string>>{{"a"}, {"t", "a"}, {"db", "t", "a"}, {"cat", "db", "t", "a"}}) {
        auto result = short_names.get_candidates_for_resolution(parts, insensitive);
        check(result.first.size() == 1 && result.first[0]->expr_id() == a->expr_id() && result.second.empty(), "four lazy index levels and structural duplicate elimination");
    }
    auto nested = short_names.get_candidates_for_resolution({"CAT", "DB", "T", "A", "field", "deeper"}, insensitive);
    check(nested.first.size() == 1 && nested.first[0]->name() == "A" && nested.first[0]->expr_id() == a->expr_id() &&
        nested.second == std::vector<std::string>{"field", "deeper"}, "requested spelling and nested suffix are retained without value extraction");
    check(short_names.get_candidates_for_resolution({"CAT", "db", "t", "a"}, sensitive).first.empty(), "resolver rechecks qualifier after case-insensitive lookup");
    check(short_names.get_candidates_for_resolution({"A"}, sensitive).first.empty(), "resolver rechecks column name");
    auto b = attr("a", {"other", "db", "t"});
    AttributeSeq ambiguity({a, b});
    check(ambiguity.get_candidates_for_resolution({"db", "t", "a"}, insensitive).first.size() == 2, "candidate phase preserves ambiguous full identities");
    auto namespace_attr = attr("a", {"ns1", "ns2", "ns3", "long"});
    AttributeSeq long_names({a, namespace_attr});
    for (const std::vector<std::string> &parts : std::vector<std::vector<std::string>>{{"long", "a"}, {"ns3", "long", "a"}, {"ns2", "ns3", "long", "a"}, {"ns1", "ns2", "ns3", "long", "a"}}) {
        auto result = long_names.get_candidates_for_resolution(parts, insensitive);
        check(result.first.size() == 1 && result.first[0]->expr_id() == namespace_attr->expr_id(), "long namespace suffix matching");
    }
    check(long_names.get_candidates_for_resolution({"ns2", "a"}, insensitive).first.empty(), "namespace is matched only as a contiguous suffix");
    auto base = attr("base");
    auto field_named_column = attr("field", {"base"});
    auto longest = AttributeSeq({base, field_named_column}).get_candidates_for_resolution({"base", "field"}, insensitive);
    check(longest.first.size() == 1 && longest.first[0]->expr_id() == field_named_column->expr_id() && longest.second.empty(), "qualified column wins over a nested-field interpretation");
    auto longest_long = AttributeSeq({base, field_named_column, namespace_attr}).get_candidates_for_resolution({"base", "field", "deeper"}, insensitive);
    check(longest_long.first.size() == 1 && longest_long.first[0]->expr_id() == field_named_column->expr_id() && longest_long.second == std::vector<std::string>{"deeper"}, "reverse-name scan chooses longest matching qualifier");
    auto hidden = MetadataColumnHelper(attr("hidden", {"t"})).mark_as_qualified_access_only();
    for (const AttributeSeq &seq : std::vector<AttributeSeq>{AttributeSeq({hidden}), AttributeSeq({hidden, namespace_attr})}) {
        check(seq.get_candidates_for_resolution({"hidden"}, insensitive).first.empty(), "unqualified hidden metadata excluded in either matching path");
        auto found = seq.get_candidates_for_resolution({"t", "hidden"}, insensitive);
        check(found.first.size() == 1 && MetadataColumnHelper(found.first[0]).qualified_access_only(), "candidate phase leaves restriction until resolveCandidates");
    }
    auto normal = AttributeSeq::from_normal_output({hidden});
    check(normal.get_candidates_for_resolution({"hidden"}, insensitive).first.size() == 1 && MetadataColumnHelper(hidden).qualified_access_only(), "normal output snapshot lifts restriction without mutating source");
    auto duplicate = b->with_metadata(MetadataBuilder().put("__is_duplicate", false).build());
    auto pruned = AttributeSeq({a, duplicate}).get_candidates_for_resolution({"a"}, insensitive);
    check(pruned.first.size() == 1 && pruned.first[0]->expr_id() == a->expr_id(), "duplicate marker presence prunes only when multiple candidates");
    check(AttributeSeq({duplicate}).get_candidates_for_resolution({"a"}, insensitive).first.size() == 1, "single marked candidate is retained");
    check(AttributeSeq({duplicate, a->with_metadata(duplicate->metadata())}).get_candidates_for_resolution({"a"}, insensitive).first.empty(), "all marked alternatives may be pruned");
    auto marked1 = attr("a", {"t"})->with_metadata(duplicate->metadata());
    auto marked2 = attr("a", {"t"})->with_metadata(duplicate->metadata());
    auto no_fallback = AttributeSeq({attr("t"), marked1, marked2}).get_candidates_for_resolution({"t", "a"}, insensitive);
    check(no_fallback.first.empty() && no_fallback.second.empty(), "pruning all longest-match duplicates does not retry a shorter nested interpretation");
    check(AttributeSeq({a, a->with_nullability(false)}).get_candidates_for_resolution({"a"}, insensitive).first.size() == 2,
        "same ExprId does not deduplicate structurally different candidate annotations");
    auto no_match = short_names.get_candidates_for_resolution({"missing", "field"}, insensitive);
    check(no_match.first.empty() && no_match.second == std::vector<std::string>{"field"}, "short-path missing direct column retains source nested suffix");
    check(long_names.get_candidates_for_resolution({"missing", "field"}, insensitive).second.empty(), "long-path missing column leaves no suffix");
    auto concurrent=planning_node<AttributeSeqOwner>(AttributeSeq({a}));
    return access.export_root(concurrent);
}
void concurrent_candidate_contracts(lemo::execution::PlanningHeapHost &host,
    const lemo::execution::PlanningRoot<const AttributeSeqOwner> &retained) {
    std::atomic<bool> consistent{true};
    std::vector<std::thread> threads;
    std::vector<std::exception_ptr> errors(12);
    // Each caller re-enters the actual owner. Only the opaque Root crosses
    // threads/frames; every AttributeSeq read is a fresh checked local envelope.
    for (size_t i=0;i<12;++i) threads.emplace_back([&,i] {
        try {
            host.invoke([&](PlanningOwnerAccess &access) {
                auto concurrent=access.borrow(retained)->attributes();
                const auto id=concurrent[0]->expr_id();
                for(size_t j=0;j<20;++j) {
                    auto found=concurrent.get_candidates_for_resolution({"cat","db","t","a"},insensitive);
                    if(found.first.size()!=1 || concurrent.index_of(id)!=0)consistent=false;
                }
            });
        } catch (...) { errors[i]=std::current_exception(); }
    });
    for(auto &thread:threads)thread.join();
    for(const auto &error:errors)if(error)std::rethrow_exception(error);
    check(consistent,"name and ExprId caches publish immutable results for concurrent callers on the owner");
    host.invoke([&](PlanningOwnerAccess &access) {
        auto concurrent=access.borrow(retained)->attributes();
        AttributeSeq copied(concurrent);
        check(copied.get_candidates_for_resolution({"t","a"},insensitive).first.size()==1,
            "copied input rebuilds lazy name indexes");
    });
}

template<class F> NameResolutionError error_from(F action) {
    try { action(); } catch (const NameResolutionError &error) { return error; }
    throw std::runtime_error("expected name resolution error");
}
void final_resolution_contracts() {
    auto a = attr("a", {"ns", "t"});
    AttributeSeq attrs({a});
    auto named = attrs.resolve({"NS", "T", "A"}, insensitive);
    check(named && named->expr_id() == a->expr_id() && named->name() == "A", "final resolution retains identity/requested spelling");
    check(!attrs.resolve({"A"}, sensitive) && !attrs.resolve({"missing"}, insensitive), "no resolution returns None without inventing an attribute");
    auto b = attr("a", {"other", "t"});
    auto ambiguous = error_from([&] { AttributeSeq({b, a}).resolve({"t", "a"}, insensitive); });
    check(ambiguous.condition == "AMBIGUOUS_REFERENCE" && ambiguous.sql_state == "42704" && ambiguous.parameters.at("name") == "`t`.`a`" &&
        ambiguous.parameters.at("referenceNames") == "[`ns`.`t`.`a`, `other`.`t`.`a`]", "ambiguity structured condition/state and sorted qualified references");
    auto hidden = MetadataColumnHelper(a).mark_as_qualified_access_only();
    auto visible = AttributeSeq({hidden}).resolve({"t", "a"}, insensitive);
    check(visible && !MetadataColumnHelper(visible->to_attribute()).qualified_access_only() && MetadataColumnHelper(visible->to_attribute()).is_metadata_col(), "resolved metadata column loses only access restriction");
    auto type = duckdb::LogicalType::STRUCT({{"inner", duckdb::LogicalType::STRUCT({{"x", duckdb::LogicalType::INTEGER}})}, {"other", duckdb::LogicalType::VARCHAR}});
    auto input = planning_node<AttributeReference>("obj", type);
    auto nested = AttributeSeq({input}).resolve({"obj", "INNER", "X"}, insensitive);
    auto alias = planning_cast<const Alias>(nested);
    auto outer_field = alias ? planning_cast<const GetStructField>(alias->child()) : lemo::execution::PlanningBorrow<const GetStructField>{};
    check(alias && alias->name() == "X" && alias->expr_id() != input->expr_id() && outer_field && outer_field->ordinal() == 0 && outer_field->name() == "X" &&
        planning_cast<const GetStructField>(outer_field->child())->ordinal() == 0, "nested fields fold into ordered extraction chain and final Alias");
    auto missing = error_from([&] { AttributeSeq({input}).resolve({"obj", "missing"}, insensitive); });
    check(missing.condition == "FIELD_NOT_FOUND" && missing.sql_state == "42704" && missing.parameters.at("fields") == "`inner`, `other`", "missing field is not a missing base column");
    auto matches_every_field = [](const std::string &, const std::string &) { return true; };
    auto duplicate_field = error_from([&] { ExtractValue::apply(input, planning_node<Literal>(duckdb::Value("field")), matches_every_field); });
    check(duplicate_field.condition == "AMBIGUOUS_REFERENCE_TO_FIELDS" && duplicate_field.sql_state == "42000" && duplicate_field.parameters.at("count") == "2", "multiple resolved fields rejected before ordinal selection");
    auto invalid_field = error_from([&] { ExtractValue::apply(input, Literal::true_literal(), insensitive); });
    check(invalid_field.condition == "INVALID_EXTRACT_FIELD_TYPE", "struct field selector must be a non-null string literal");
    auto invalid_base = error_from([&] { ExtractValue::apply(a, planning_node<Literal>(duckdb::Value("x")), insensitive); });
    check(invalid_base.condition == "INVALID_EXTRACT_BASE_FIELD_TYPE", "scalar nested access rejected");
    auto list = planning_node<AttributeReference>("items", duckdb::LogicalType::LIST(type));
    auto list_resolved = planning_cast<const Alias>(AttributeSeq({list}).resolve({"items", "inner", "x"}, insensitive));
    auto list_outer = list_resolved ? planning_cast<const GetArrayStructFields>(list_resolved->child()) : lemo::execution::PlanningBorrow<const GetArrayStructFields>{};
    check(list_outer && list_outer->num_fields() == 1 && list_outer->contains_null() &&
        planning_cast<const GetArrayStructFields>(list_outer->child())->num_fields() == 2, "array struct fields resolve through native types with conservative element NULL facts");
    auto distinct = attrs.resolve_candidates({"a"}, insensitive, {hidden, hidden}, {});
    check(distinct.size() == 1 && !MetadataColumnHelper(distinct[0]->to_attribute()).qualified_access_only(), "resolveCandidates deduplicates before unrestricting metadata");
    auto already_visible = MetadataColumnHelper(hidden).mark_as_allow_any_access();
    auto distinct_before_marking = attrs.resolve_candidates({"a"}, insensitive, {hidden, already_visible}, {});
    check(distinct_before_marking.size() == 2, "source does not deduplicate again after access marker removal");
    auto ambiguous_nested = error_from([&] { AttributeSeq({a,b}).resolve({"a", "invalid_scalar_field"}, insensitive); });
    check(ambiguous_nested.condition == "AMBIGUOUS_REFERENCE", "base ambiguity wins before nested type validation");
}

void quoted_name_contracts() {
    using Parts = std::vector<std::string>;
    for (const auto &example : std::vector<std::pair<std::string, Parts>>{
        {"a.b", {"a","b"}}, {"`a.b`.c.`d..e`.`f`", {"a.b","c","d..e","f"}},
        {"`a  b`.c.d  e.f", {"a  b","c","d  e","f"}}, {"`a``b`.c", {"a`b","c"}},
        {"", {""}}, {"``", {""}}, {"a.``.b", {"a","","b"}}, {"````", {"`"}},
        {"`中文.字段`.😀", {"中文.字段","😀"}}}) {
        check(UnresolvedAttribute::parse_attribute_name(example.first) == example.second, "source name splitting preserves quoted separators/escapes/empty and UTF-8 parts");
        auto unresolved = UnresolvedAttribute::quoted_string(example.first);
        check(unresolved->name_parts() == example.second && !unresolved->resolved(), "quotedString remains a description rather than a name lookup");
    }
    auto quoted = UnresolvedAttribute::quoted("a.b`c");
    check(quoted->name_parts() == Parts{"a.b`c"}, "single quoted constructor performs no parsing");
    for (const auto &name : std::vector<std::string>{"`abc.`c`", "`abc`..d", "`a`.b.", "`a.b`.c.`d", ".a", "a..b", "a.", "a`b`", "`ab..c`e.f"}) {
        auto error = error_from([&] { UnresolvedAttribute::parse_attribute_name(name); });
        check(error.condition == "INVALID_ATTRIBUTE_NAME_SYNTAX" && error.sql_state == "42601" && error.parameters.at("name") == name, "invalid syntax preserves source error condition and exact input");
    }
    auto schema = duckdb::LogicalType::STRUCT({{"d..e", duckdb::LogicalType::INTEGER}});
    auto input = planning_node<AttributeReference>("a.b", schema);
    auto parsed = UnresolvedAttribute::parse_attribute_name("`a.b`.`d..e`");
    auto resolved = planning_cast<const Alias>(AttributeSeq({input}).resolve(parsed, sensitive));
    check(resolved && resolved->name() == "d..e" && planning_cast<const GetStructField>(resolved->child())->ordinal() == 0,
        "quoted name splitter composes with permanent nested resolution");
    auto unresolved_alias = planning_node<Alias>(UnresolvedAttribute::quoted("missing"), "output.with.dot");
    check(planning_cast<const UnresolvedAttribute>(unresolved_alias->to_attribute())->name_parts() == Parts{"output.with.dot"},
        "unresolved Alias uses single quoted name rather than splitting its output name");
}

}

static int run_contract() {
    try {
        lemo::execution::PlanningHeapHost host;
        lemo::execution::PlanningRoot<const AttributeSeqOwner> retained;
        host.invoke([&](PlanningOwnerAccess &access) {
            metadata_contracts(); retained=candidate_contracts(access); final_resolution_contracts(); quoted_name_contracts();
        });
        host.collect();
        concurrent_candidate_contracts(host,retained);
        retained.reset();
        host.close();
        std::cout << "Attribute candidates/metadata column contracts passed\n"; return 0; }
    catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
}

TEST(CatalystAttributeResolution, AttributeCandidateIdentityAcrossOwnerAndReaders) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
