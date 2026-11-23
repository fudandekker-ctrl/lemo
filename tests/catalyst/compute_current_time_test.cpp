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
#include "cspark/native_planning/catalyst_current_time.hpp"
#include "cspark/catalyst/expressions/current_time.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/list_query.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/analysis/resolve_time_zone.hpp"
#include "cspark/catalyst/analysis/resolver/resolution_validator.hpp"
#include "cspark/catalyst/analysis/resolve_inline_tables.hpp"
#include "cspark/native_planning/catalyst_inline_table.hpp"
#include "cspark/native_planning/catalyst_local_relation.hpp"
#include "cspark/catalyst/optimizer/eval_inline_tables.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/common/types/timestamp.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst; namespace d=duckdb;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
auto project(Expression::Children expressions) {
    Project::ProjectList list;
    for (const auto &e:expressions) list.push_back(std::make_shared<Alias>(e,"value"));
    return std::make_shared<Project>(std::move(list),std::make_shared<OneRowRelation>());
}
Expression::Ptr selected(const LogicalPlan::Ptr &plan,size_t index=0) {
    auto p=std::dynamic_pointer_cast<const Project>(plan); check(bool(p),"Project expected");
    auto a=std::dynamic_pointer_cast<const Alias>(p->project_list().at(index)); check(bool(a),"Alias expected"); return a->child();
}
auto literal(const Expression::Ptr &e) { auto result=std::dynamic_pointer_cast<const Literal>(e); check(bool(result),"Literal expected");return result; }
class FixedProvider final : public CurrentTimeProvider {
public:
    explicit FixedProvider(std::shared_ptr<const CurrentTimeSnapshot> snapshot):snapshot_(std::move(snapshot)) {}
    std::shared_ptr<const CurrentTimeSnapshot> capture() const override { ++captures; return snapshot_; }
    mutable size_t captures=0;
private:
    const std::shared_ptr<const CurrentTimeSnapshot> snapshot_;
};
void contracts(std::shared_ptr<d::Connection> connection) {
    auto setup=connection->Query("SET TimeZone='UTC'"); check(!setup->HasError(),"native timezone available");
    auto oracle=connection->Query("SELECT TIMESTAMPTZ '2020-03-08 00:30:00.123456+00', "
        "timezone('Asia/Kathmandu', TIMESTAMPTZ '2020-03-08 00:30:00.123456+00'), "
        "CAST(timezone('America/Los_Angeles', TIMESTAMPTZ '2020-03-08 00:30:00.123456+00') AS DATE)");
    check(!oracle->HasError(),"fixed native timezone oracle"); auto expected=oracle->Fetch();
    auto fixed=std::make_shared<FixedProvider>(cspark::native_current_time_snapshot(connection,expected->GetValue(0,0),d::Value("UTC")));
    ComputeCurrentTime compute(fixed); ResolveTimeZone resolve("UTC");
    int zone_reads = 0;
    ResolveTimeZone lazy_zone(ResolveTimeZone::ZoneProvider([&] { ++zone_reads; return "UTC"; }));
    auto ordinary = project({std::make_shared<Literal>(d::Value(1))});
    check(lazy_zone.apply(ordinary) == ordinary && zone_reads == 0,
        "source timezone configuration is not read for ordinary expressions");
    auto pending_zone = project({std::make_shared<CurrentDate>()});
    check(lazy_zone.apply(pending_zone) != pending_zone && zone_reads == 1,
        "source timezone getter is read only for a missing timezone");
    auto already_zoned = project({std::make_shared<CurrentDate>("UTC")});
    check(lazy_zone.apply(already_zoned) == already_zoned && zone_reads == 1,
        "explicit timezone does not read session configuration");
    auto current_date=std::make_shared<CurrentDate>(); auto local=std::make_shared<LocalTimestamp>();
    check(!current_date->resolved() && !local->resolved() && current_date->foldable() && !current_date->nullable(),"source time zone must be set before resolution");
    check(CurrentTimestamp().resolved() && CurrentTimestamp().foldable() && !CurrentTimeZone().foldable(),"source distinct foldable traits");
    auto aware=std::dynamic_pointer_cast<const CurrentDate>(resolve.resolve_time_zones(current_date));
    check(aware && aware->resolved() && aware->zone_id()=="UTC" && !current_date->time_zone_id(),"immutable timezone fill");
    auto explicit_zone=std::make_shared<CurrentDate>("America/Los_Angeles");
    check(resolve.resolve_time_zones(explicit_zone)==explicit_zone,"explicit timezone preserved");
    auto unresolved_zone_plan=project({current_date});
    bool zone_validation_failed=false;
    try { ResolutionValidator().validate_plan(unresolved_zone_plan); }
    catch(const std::exception &error) { zone_validation_failed=std::string(error.what()).find("Timezone expression must have a timezone")!=std::string::npos; }
    check(zone_validation_failed,"single-pass validator rejects missing timezone instead of generic acceptance");
    ResolutionValidator().validate_plan(resolve.apply(unresolved_zone_plan));
    auto inner=project({std::make_shared<LocalTimestamp>("Asia/Kathmandu")});
    auto scalar=std::make_shared<ScalarSubquery>(inner);
    auto input=project({std::make_shared<CurrentTimestamp>(),std::make_shared<Now>(),std::make_shared<CurrentTimestamp>(),
        std::make_shared<CurrentTimeZone>(),std::make_shared<LocalTimestamp>("Asia/Kathmandu"),
        std::make_shared<LocalTimestamp>("Asia/Kathmandu"),explicit_zone,std::make_shared<CurrentDate>("America/Los_Angeles"),scalar});
    input->set_analyzed(); auto output=compute.apply(input);
    check(fixed->captures==1 && selected(output,0)==selected(output,1) && selected(output,1)==selected(output,2),"one capture and shared current_timestamp/now literal even after analysis");
    check(literal(selected(output,0))->value()==expected->GetValue(0,0) && literal(selected(output,3))->value()==d::Value("UTC"),"same snapshot timestamp and session timezone");
    check(selected(output,4)==selected(output,5) && literal(selected(output,4))->value()==expected->GetValue(1,0),"per-zone local timestamp shared and native quarter-hour offset preserved");
    check(selected(output,6)==selected(output,7) && literal(selected(output,6))->value()==expected->GetValue(2,0),"per-zone date cache and native previous-day conversion");
    auto nested=std::dynamic_pointer_cast<const ScalarSubquery>(selected(output,8));
    check(nested && nested->expr_id()==scalar->expr_id() && selected(nested->plan())==selected(output,4),"subquery uses same snapshot and literal object");
    check(compute.apply(output)==output && fixed->captures==2,"new apply captures fresh context without replacing existing literals");
    auto list=std::make_shared<ListQuery>(project({std::make_shared<CurrentDate>()}));
    auto resolved_list=std::dynamic_pointer_cast<const ListQuery>(resolve.resolve_time_zones(list));
    check(resolved_list && std::dynamic_pointer_cast<const CurrentDate>(selected(resolved_list->plan()))->resolved(),"source ListQuery special recursion resolves held timezone");
    auto analyzed=project({std::make_shared<CurrentDate>()}); analyzed->set_analyzed();
    check(resolve.apply(analyzed)==analyzed,"resolution respects analyzed barrier");
    bool bad_zone=false;
    try { compute.apply(project({std::make_shared<LocalTimestamp>("not/a/time_zone")})); }
    catch(const std::exception &) { bad_zone=true; }
    check(bad_zone,"unknown native timezone rejected");
    auto backend=std::make_shared<cspark::NativeInlineTableEvaluator>(connection);
    auto inline_input=std::make_shared<UnresolvedInlineTable>(std::vector<std::string>{"time"},
        UnresolvedInlineTable::Rows{{std::make_shared<CurrentTimestamp>()},{std::make_shared<Now>()}});
    auto deferred=ResolveInlineTables(backend,backend).apply(inline_input);
    check(bool(std::dynamic_pointer_cast<const ResolvedInlineTable>(deferred)),"real CURRENT_LIKE inline expressions defer evaluation");
    auto materialized=std::dynamic_pointer_cast<const LocalRelation>(EvalInlineTables(backend).apply(compute.apply(deferred)));
    d::DataChunk chunk; chunk.Initialize(*connection->context,{d::LogicalType::TIMESTAMP_TZ});
    chunk.data[0].Append(expected->GetValue(0,0)); chunk.data[0].Append(expected->GetValue(0,0)); chunk.SetChildCardinality(2);
    auto native=std::make_shared<cspark::NativeLocalRelationData>(connection,d::vector<d::LogicalType>{d::LogicalType::TIMESTAMP_TZ},
        std::vector<std::reference_wrapper<d::DataChunk>>{chunk});
    check(materialized && materialized->data()->equals(*cspark::catalyst_local_relation_data(native)),"resolved inline table uses real clock rule then native identical timestamp rows");
    cspark::NativeCurrentTimeProvider provider(connection);
    check(!connection->Query("BEGIN TRANSACTION")->HasError(),"native explicit transaction starts");
    auto transaction_result=connection->Query("SELECT current_timestamp");
    check(!transaction_result->HasError(),"native transaction clock oracle");
    auto transaction_chunk=transaction_result->Fetch();
    check(provider.capture()->timestamp()==transaction_chunk->GetValue(0,0),"provider retains DuckDB transaction timestamp semantics");
    check(!connection->Query("ROLLBACK")->HasError(),"native explicit transaction closes");
    const auto before=d::Timestamp::GetCurrentTimestamp(); const auto snapshot=provider.capture(); const auto after=d::Timestamp::GetCurrentTimestamp();
    const auto captured=snapshot->timestamp().GetValue<d::timestamp_tz_t>();
    check(captured.value>=before.value && captured.value<=after.value && snapshot->timezone()==d::Value("UTC"),"native production capture lies within native clock bounds and uses native session setting");
}
}
int main() {
    try { d::DuckDB database(nullptr); contracts(std::make_shared<d::Connection>(database)); }
    catch(const std::exception &e) { std::cerr<<e.what()<<'\n';return 1; } return 0;
}
