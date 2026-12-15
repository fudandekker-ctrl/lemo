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
#include "lemo/native_planning/catalyst_current_time.hpp"
#include "lemo/catalyst/expressions/current_time.hpp"
#include "lemo/catalyst/expressions/current_context.hpp"
#include "lemo/common/cancelled.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/list_query.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/analysis/resolve_time_zone.hpp"
#include "lemo/catalyst/analysis/resolver/resolution_validator.hpp"
#include "lemo/catalyst/analysis/resolve_inline_tables.hpp"
#include "lemo/native_planning/catalyst_inline_table.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/catalyst/optimizer/eval_inline_tables.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/common/types/timestamp.hpp>
#include <duckdb/common/exception.hpp>
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst; namespace d=duckdb;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
auto project(Expression::Children expressions) {
    Project::ProjectList list;
    for (const auto &e:expressions) list.push_back(make_node<Alias>(e,"value"));
    return make_node<Project>(std::move(list),make_node<OneRowRelation>());
}
Expression::Ptr selected(const LogicalPlan::Ptr &plan,size_t index=0) {
    auto p=CurrentAccess::get().cast<const Project>(plan); check(bool(p),"Project expected");
    auto a=CurrentAccess::get().cast<const Alias>(p->project_list()[index]); check(bool(a),"Alias expected"); return a->child();
}
auto literal(const Expression::Ptr &e) { auto result=CurrentAccess::get().cast<const Literal>(e); check(bool(result),"Literal expected");return result; }
class FixedProvider final : public CurrentTimeProvider {
    struct GCArgs { std::tuple<cppgc::Member<const CurrentTimeSnapshot>, int> fields; };
    friend struct lemo::catalyst::NodeFactory<FixedProvider>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const CurrentTimeSnapshot> snapshot, int failure = 0) {
        return {{access.member(snapshot), failure}};
    }
public:
    FixedProvider(PlanningOwnerAccess &access, GCArgs &&args) noexcept : CurrentTimeProvider(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { CurrentTimeProvider::Trace(visitor); fields_.Trace(visitor); }
    PlanningBorrow<const CurrentTimeSnapshot> capture() const override {
        ++captures_;
        if (fields_.get<1>() == 1) throw std::runtime_error("clock capture failed");
        if (fields_.get<1>() == 2) throw lemo::Cancelled();
        auto access = CurrentAccess::get();
        return access.local(fields_.get<0>());
    }
    size_t captures() const { return captures_; }
private:
    PlanningFields<cppgc::Member<const CurrentTimeSnapshot>, int> fields_;
    mutable size_t captures_ = 0;
};
class ZoneReads final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<int> fields;};friend struct lemo::catalyst::NodeFactory<ZoneReads>;static GCArgs prepare(PlanningOwnerAccess &){return {{0}};}
public:ZoneReads(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}void increment()const{++fields_.get<0>();}int value()const{return fields_.get<0>();}
private:mutable PlanningFields<int> fields_;
};
// Approved Lemo adaptation: absence of clock targets is not a clock operation.
// A hit retains the original capture/null/error contract and has no fallback.
void demand_and_failure(int failure) {
    auto provider = make_node<FixedProvider>(PlanningBorrow<const CurrentTimeSnapshot>{}, failure);
    auto compute = make_node<ComputeCurrentTime>(provider);
    for (const auto &input : {LogicalPlan::Ptr(make_node<OneRowRelation>()),
            LogicalPlan::Ptr(project({make_node<Literal>(d::Value(1))})),
            LogicalPlan::Ptr(project({make_node<CurrentDatabase>(), make_node<CurrentCatalog>(), make_node<CurrentUser>()}))}) {
        check(compute->apply(input) == input && provider->captures() == 0,
            "ordinary and non-clock CURRENT_LIKE plans never invoke the clock provider");
    }
    bool failed = false;
    try { (void)compute->apply(project({make_node<CurrentTimestamp>()})); }
    catch (const lemo::Cancelled &) { failed = failure == 2; }
    catch (const std::runtime_error &error) {
        failed = failure == 1 && std::string(error.what()) == "clock capture failed";
    }
    catch (const std::logic_error &error) {
        failed = failure == 0 && std::string(error.what()) == "native current-time provider returned no snapshot";
    }
    check(failed && provider->captures() == 1, "clock hit preserves the original provider failure category");
    bool missing = false;
    try { (void)make_node<ComputeCurrentTime>(PlanningBorrow<const CurrentTimeProvider>{}); }
    catch (const std::invalid_argument &) { missing = true; }
    check(missing, "provider remains mandatory at rule assembly even for ordinary plans");
}
void contracts(lemo::NativePlanningConnection owner) {
    auto connection=owner.get();auto access=CurrentAccess::get();
    auto oracle=connection->Query("SELECT TIMESTAMPTZ '2020-03-08 00:30:00.123456+00', "
        "timezone('Asia/Kathmandu', TIMESTAMPTZ '2020-03-08 00:30:00.123456+00'), "
        "CAST(timezone('America/Los_Angeles', TIMESTAMPTZ '2020-03-08 00:30:00.123456+00') AS DATE)");
    check(!oracle->HasError(),"fixed native timezone oracle"); auto expected=oracle->Fetch();
    check(expected && expected->size() == 1 && expected->ColumnCount() == 3, "fixed timezone oracle row and columns");
    auto fixed=make_node<FixedProvider>(lemo::native_current_time_snapshot(access,owner,expected->GetValue(0,0),d::Value("UTC")));
    auto compute=make_node<ComputeCurrentTime>(fixed);auto resolve=make_node<ResolveTimeZone>(std::string("UTC"));
    auto zone_reads=make_node<ZoneReads>();
    auto lazy_zone=make_node<ResolveTimeZone>(ResolveTimeZone::ZoneProvider::make(access,zone_reads,[](PlanningOwnerAccess &,const PlanningBorrow<const ZoneReads> &captured)->std::string{captured->increment();return "UTC";}));
    auto ordinary = project({make_node<Literal>(d::Value(1))});
    check(lazy_zone->apply(ordinary) == ordinary && zone_reads->value() == 0,
        "source timezone configuration is not read for ordinary expressions");
    auto pending_zone = project({make_node<CurrentDate>()});
    check(lazy_zone->apply(pending_zone) != pending_zone && zone_reads->value() == 1,
        "source timezone getter is read only for a missing timezone");
    auto already_zoned = project({make_node<CurrentDate>("UTC")});
    check(lazy_zone->apply(already_zoned) == already_zoned && zone_reads->value() == 1,
        "explicit timezone does not read session configuration");
    auto current_date=make_node<CurrentDate>(); auto local=make_node<LocalTimestamp>();
    check(!current_date->resolved() && !local->resolved() && current_date->foldable() && !current_date->nullable(),"source time zone must be set before resolution");
    check(make_node<CurrentTimestamp>()->resolved() && make_node<CurrentTimestamp>()->foldable() && !make_node<CurrentTimeZone>()->foldable(),"source distinct foldable traits");
    auto aware=CurrentAccess::get().cast<const CurrentDate>(resolve->resolve_time_zones(current_date));
    check(aware && aware->resolved() && aware->zone_id()=="UTC" && !current_date->time_zone_id(),"immutable timezone fill");
    auto explicit_zone=make_node<CurrentDate>("America/Los_Angeles");
    check(resolve->resolve_time_zones(explicit_zone)==explicit_zone,"explicit timezone preserved");
    auto unresolved_zone_plan=project({current_date});
    bool zone_validation_failed=false;
    try { make_node<ResolutionValidator>()->validate_plan(unresolved_zone_plan); }
    catch(const std::exception &error) { zone_validation_failed=std::string(error.what()).find("Timezone expression must have a timezone")!=std::string::npos; }
    check(zone_validation_failed,"single-pass validator rejects missing timezone instead of generic acceptance");
    make_node<ResolutionValidator>()->validate_plan(resolve->apply(unresolved_zone_plan));
    auto inner=project({make_node<LocalTimestamp>("Asia/Kathmandu")});
    auto scalar=make_node<ScalarSubquery>(inner);
    auto input=project({make_node<CurrentTimestamp>(),make_node<Now>(),make_node<CurrentTimestamp>(),
        make_node<CurrentTimeZone>(),make_node<LocalTimestamp>("Asia/Kathmandu"),
        make_node<LocalTimestamp>("Asia/Kathmandu"),explicit_zone,make_node<CurrentDate>("America/Los_Angeles"),scalar});
    input->set_analyzed(); auto output=compute->apply(input);
    check(fixed->captures()==1 && selected(output,0)==selected(output,1) && selected(output,1)==selected(output,2),"one capture and shared current_timestamp/now literal even after analysis");
    check(literal(selected(output,0))->value()==expected->GetValue(0,0) && literal(selected(output,3))->value()==d::Value("UTC"),"same snapshot timestamp and session timezone");
    check(selected(output,4)==selected(output,5) && literal(selected(output,4))->value()==expected->GetValue(1,0),"per-zone local timestamp shared and native quarter-hour offset preserved");
    check(selected(output,6)==selected(output,7) && literal(selected(output,6))->value()==expected->GetValue(2,0),"per-zone date cache and native previous-day conversion");
    auto nested=CurrentAccess::get().cast<const ScalarSubquery>(selected(output,8));
    check(nested && nested->expr_id()==scalar->expr_id() && selected(nested->plan())==selected(output,4),"subquery uses same snapshot and literal object");
    check(compute->apply(output)==output && fixed->captures()==1,"already replaced literals do not request a new clock snapshot");
    auto fresh_output = compute->apply(input);
    check(fixed->captures() == 2 && selected(fresh_output, 0) != selected(output, 0),
        "a separate invocation on clock expressions creates its own snapshot literals");
    auto only_scalar = project({make_node<ScalarSubquery>(project({make_node<CurrentTimestamp>()}))});
    auto scalar_output = compute->apply(only_scalar);
    auto scalar_clock = CurrentAccess::get().cast<const ScalarSubquery>(selected(scalar_output));
    check(fixed->captures() == 3 && scalar_clock && literal(selected(scalar_clock->plan()))->value() == expected->GetValue(0,0),
        "subquery-only scalar clock still captures and rewrites");
    auto only_list = project({make_node<ListQuery>(project({make_node<CurrentTimestamp>()}))});
    auto list_output = compute->apply(only_list);
    auto list_clock = CurrentAccess::get().cast<const ListQuery>(selected(list_output));
    check(fixed->captures() == 4 && list_clock && literal(selected(list_clock->plan()))->value() == expected->GetValue(0,0),
        "subquery-only ListQuery clock still captures and rewrites");
    auto list=make_node<ListQuery>(project({make_node<CurrentDate>()}));
    auto resolved_list=CurrentAccess::get().cast<const ListQuery>(resolve->resolve_time_zones(list));
    check(resolved_list && CurrentAccess::get().cast<const CurrentDate>(selected(resolved_list->plan()))->resolved(),"source ListQuery special recursion resolves held timezone");
    auto analyzed=project({make_node<CurrentDate>()}); analyzed->set_analyzed();
    check(resolve->apply(analyzed)==analyzed,"resolution respects analyzed barrier");
    bool bad_zone=false;
    try { compute->apply(project({make_node<LocalTimestamp>("not/a/time_zone")})); }
    catch(const d::Exception &) { bad_zone=true; }
    check(bad_zone,"unknown native timezone rejected");
    auto backend=make_node<lemo::NativeInlineTableEvaluator>(owner);
    auto inline_input=make_node<UnresolvedInlineTable>(std::vector<std::string>{"time"},
        UnresolvedInlineTable::Rows{{make_node<CurrentTimestamp>()},{make_node<Now>()}});
    auto deferred=make_node<ResolveInlineTables>(backend,backend)->apply(inline_input);
    check(bool(CurrentAccess::get().cast<const ResolvedInlineTable>(deferred)),"real CURRENT_LIKE inline expressions defer evaluation");
    auto materialized=CurrentAccess::get().cast<const LocalRelation>(make_node<EvalInlineTables>(backend)->apply(compute->apply(deferred)));
    d::DataChunk chunk; chunk.Initialize(*connection->context,{d::LogicalType::TIMESTAMP_TZ});
    chunk.data[0].Append(expected->GetValue(0,0)); chunk.data[0].Append(expected->GetValue(0,0)); chunk.SetChildCardinality(2);
    auto native=std::make_shared<lemo::NativeLocalRelationData>(owner,d::vector<d::LogicalType>{d::LogicalType::TIMESTAMP_TZ},
        std::vector<std::reference_wrapper<d::DataChunk>>{chunk});
    check(materialized && materialized->data()->equals(*lemo::catalyst_local_relation_data(native)),"resolved inline table uses real clock rule then native identical timestamp rows");
    auto provider=make_node<lemo::NativeCurrentTimeProvider>(owner);
    check(!connection->Query("BEGIN TRANSACTION")->HasError(),"native explicit transaction starts");
    auto transaction_result=connection->Query("SELECT current_timestamp");
    check(!transaction_result->HasError(),"native transaction clock oracle");
    auto transaction_chunk=transaction_result->Fetch();
    check(transaction_chunk && transaction_chunk->size() == 1 && transaction_chunk->ColumnCount() == 1, "native transaction clock oracle row");
    check(provider->capture()->timestamp()==transaction_chunk->GetValue(0,0),"provider retains DuckDB transaction timestamp semantics");
    check(!connection->Query("ROLLBACK")->HasError(),"native explicit transaction closes");
    const auto before=d::Timestamp::GetCurrentTimestamp(); const auto snapshot=provider->capture(); const auto after=d::Timestamp::GetCurrentTimestamp();
    const auto captured=snapshot->timestamp().GetValue<d::timestamp_tz_t>();
    check(captured.value>=before.value && captured.value<=after.value && snapshot->timezone()==d::Value("UTC"),"native production capture lies within native clock bounds and uses native session setting");
}
}

TEST(CatalystComputeCurrentTime, UtcPlanningAndNativeTimeEvaluation) {
    d::DuckDB database(nullptr);
    auto connection = std::make_unique<d::Connection>(database);
    check(!connection->Query("SET TimeZone='UTC'")->HasError(), "native timezone available");
    auto owner = lemo::NativePlanningConnection::create(std::move(connection));
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &){contracts(owner);});
}

class ClockCaptureFailure : public testing::TestWithParam<int> {};
TEST_P(ClockCaptureFailure, NoTargetSkipsAndHitRejects) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) { demand_and_failure(GetParam()); });
}
INSTANTIATE_TEST_SUITE_P(OnDemand, ClockCaptureFailure, testing::Values(0, 1, 2),
    [](const testing::TestParamInfo<int> &info) {
        return info.param == 0 ? "NullSnapshot" : info.param == 1 ? "ProviderError" : "Cancellation";
    });

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
