#include "cspark/native_planning/catalyst_query.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "../native_query_fixture.hpp"
#include <duckdb.hpp>
#include <iostream>
namespace {
using namespace cspark;
namespace c=cspark::catalyst;
namespace d=duckdb;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F f,const std::string &fragment) {
    try { f(); } catch (const std::exception &error) { if(std::string(error.what()).find(fragment)!=std::string::npos)return;throw; }
    throw std::runtime_error("expected ingress refusal");
}
void scan_filter_project(d::Connection &connection) {
    Schema schema{{7,"k",{TypeKind::BigInt},false},{31,"v",{TypeKind::Varchar},true}};
    TableDefinition table({"must_not_be_opened.parquet"},schema);
    auto query=test::scan_query_fixture("physical_table",table);
    auto key=test::query_column(query,1,"k"),text=test::query_column(query,1,"v");
    query.native_blocks[0].filter=comparison_expression(">",key,integer_expression(2));
    test::query_outputs(query,{{"value_out",text},{"key_out",key},{"again",text}});
    auto first=build_catalyst_query(connection,query),second=build_catalyst_query(connection,query);
    auto project=std::dynamic_pointer_cast<const c::Project>(first);check(project && project->resolved(),"permanent Project is resolved without whole-query analysis");
    auto filter=std::dynamic_pointer_cast<const c::Filter>(project->child());check(bool(filter),"permanent Filter remains a real tree node");
    auto alias=std::dynamic_pointer_cast<const c::SubqueryAlias>(filter->child());check(bool(alias),"permanent relation alias");
    auto scan=std::dynamic_pointer_cast<const c::DataSourceV2Relation>(alias->child());check(bool(scan),"permanent DataSourceV2Relation, not temporary LP Scan");
    auto metadata=std::dynamic_pointer_cast<const NativeQueryTable>(scan->table());check(metadata && metadata->relation().table=="physical_table" && metadata->relation().definition.files.empty() && metadata->capabilities().empty(),"fixed metadata retained and no reader capability fabricated");
    check(filter->output()[0]->expr_id()==alias->output()[0]->expr_id() && project->output()[0]->expr_id()!=project->output()[2]->expr_id() && project->output()[0]->expr_id()!=second->output()[0]->expr_id(),"filter preserves IDs, PG targets and adapter invocations get fresh alias identities");
    const auto expressions=project->project_list();auto selected=std::dynamic_pointer_cast<const c::Alias>(expressions[0]);check(selected && selected->child()->references().contains(*alias->output()[1]),"PG noncontiguous column ID selects actual second attribute without name rebinding");
    auto native=CatalystExpressionCompiler(connection,c::AttributeSeq(filter->output())).compile(selected->child());check(native->GetReturnType()==d::LogicalType::VARCHAR,"permanent reference is consumed by actual native compiler");
    rejects([&] { scan->compute_stats(c::StatisticsOptions{}); },"SupportsRead/Scan");
    auto readable=std::dynamic_pointer_cast<const c::SupportsRead>(scan->table());
    check(bool(readable),"metadata implements the read contract without advertising an absent provider");
    rejects([&] { readable->new_scan_builder(scan->options()); },"read provider unavailable");
    auto malformed=query;auto changed=std::make_shared<BoundExpression>(*text);changed->column_id=999;test::query_outputs(malformed,{{"bad",changed}});rejects([&] { build_catalyst_query(connection,malformed); },"column");
    auto duplicates=query;test::query_outputs(duplicates,{{"duplicate",text},{"duplicate",key}});rejects([&] { build_catalyst_query(connection,duplicates); },"invalid/duplicate column");
    auto nary=query;auto conjunction=std::make_shared<BoundExpression>(*query.native_blocks[0].filter);conjunction->kind=ExpressionKind::And;conjunction->name.clear();conjunction->children={query.native_blocks[0].filter,query.native_blocks[0].filter,query.native_blocks[0].filter};nary.native_blocks[0].filter=conjunction;rejects([&] { build_catalyst_query(connection,nary); },"boolean arity");
    auto scalar_query=query;test::query_outputs(scalar_query,{{"sum",arithmetic_expression(ExpressionKind::Add,key,integer_expression(1))}});rejects([&] { build_catalyst_query(connection,scalar_query); },"scalar family");
    auto unsupported=query;unsupported.native_blocks[0].order.push_back({key,false,false});rejects([&] { build_catalyst_query(connection,unsupported); },"relational shape");
}
void joins(d::Connection &connection) {
    const Schema schema{{17,"k",{TypeKind::BigInt},false},{29,"v",{TypeKind::BigInt},false}};
    TableDefinition table({},schema);TableCatalog tables{{"left",table},{"right",table}};
    for(auto kind:{NativeJoinKind::Inner,NativeJoinKind::Left,NativeJoinKind::Right,NativeJoinKind::Full}) {
        auto query=test::join_query_fixture(tables,"left","right",kind);
        // BoundRelation/source IDs are global descriptors; join leaves and
        // BoundExpression.relation_id address query-local input occurrences.
        query.relational->relations[0].id=41;query.relational->relations[1].id=99;query.native_blocks[0].inputs[0].source=41;query.native_blocks[0].inputs[1].source=99;
        auto lhs=std::make_shared<BoundExpression>(*test::query_column(query,1,"k"));lhs->nullable=(kind==NativeJoinKind::Right || kind==NativeJoinKind::Full);
        auto rhs=std::make_shared<BoundExpression>(*test::query_column(query,2,"k"));rhs->nullable=(kind==NativeJoinKind::Left || kind==NativeJoinKind::Full);
        query.native_blocks[0].joins.back().condition=comparison_expression("=",lhs,rhs);
        test::query_outputs(query,{{"lhs",lhs},{"rhs",rhs}});
        auto plan=std::dynamic_pointer_cast<const c::Project>(build_catalyst_query(connection,query));auto join=std::dynamic_pointer_cast<const c::Join>(plan->child());
        check(join && join->resolved() && join->duplicate_resolved(),"actual permanent Join with distinct source occurrence IDs");
        check(plan->output()[0]->nullable()==(kind==NativeJoinKind::Right || kind==NativeJoinKind::Full) && plan->output()[1]->nullable()==(kind==NativeJoinKind::Left || kind==NativeJoinKind::Full),"outer join extension comes from permanent Join outputs, not prejoin PG nullable field");
        check(join->left()->output()[0]->expr_id()!=join->right()->output()[0]->expr_id(),"equal schemas never merge input identities");
    }
    auto self=test::join_query_fixture(tables,"left","right");self.relational->relations.pop_back();self.native_blocks[0].inputs[1].source=1;
    test::query_outputs(self,{{"left_key",test::query_column(self,1,"k")},{"right_key",test::query_column(self,2,"k")}});
    auto project=std::dynamic_pointer_cast<const c::Project>(build_catalyst_query(connection,self));auto join=std::dynamic_pointer_cast<const c::Join>(project->child());
    auto lhs_alias=std::dynamic_pointer_cast<const c::SubqueryAlias>(join->left()),rhs_alias=std::dynamic_pointer_cast<const c::SubqueryAlias>(join->right());
    auto lhs_scan=std::dynamic_pointer_cast<const c::DataSourceV2Relation>(lhs_alias->child()),rhs_scan=std::dynamic_pointer_cast<const c::DataSourceV2Relation>(rhs_alias->child());
    auto lhs_table=std::dynamic_pointer_cast<const NativeQueryTable>(lhs_scan->table()),rhs_table=std::dynamic_pointer_cast<const NativeQueryTable>(rhs_scan->table());
    check(lhs_table->relation().id==rhs_table->relation().id && lhs_alias->output()[0]->expr_id()!=rhs_alias->output()[0]->expr_id(),"same global source used twice still has distinct local occurrence identities");
}
// Deliberately metadata-only scan fixtures: no reader, file discovery or Task.
struct ReadTrace {
    std::vector<BoundRelation> relations;
    std::vector<c::CaseInsensitiveStringMap::Map> options;
    size_t scans_built = 0;
};
class FixedReadScan final : public c::Scan {
public:
    explicit FixedReadScan(BoundRelation relation) : relation_(std::move(relation)) {}
    c::PlanSchema read_schema() const override { return NativeQueryTable(relation_).schema(); }
    const BoundRelation &relation() const { return relation_; }
private:
    const BoundRelation relation_;
};
class FixedReadBuilder final : public c::ScanBuilder {
public:
    FixedReadBuilder(BoundRelation relation, std::shared_ptr<ReadTrace> trace)
        : relation_(std::move(relation)), trace_(std::move(trace)) {}
    c::Scan::Ptr build() override {
        ++trace_->scans_built;
        return std::make_shared<FixedReadScan>(relation_);
    }
private:
    const BoundRelation relation_;
    const std::shared_ptr<ReadTrace> trace_;
};
void read_provider(d::Connection &connection) {
    const Schema schema{{17,"k",{TypeKind::BigInt},false},{29,"v",{TypeKind::BigInt},false}};
    TableDefinition definition({"not_opened.parquet"},schema);
    definition.snapshot=SourceSnapshot{"stable-table",17,"hdfs://fixed/metadata.json",42};
    TableCatalog tables{{"left",definition},{"right",definition}};
    auto query=test::join_query_fixture(tables,"left","right");
    query.relational->relations.pop_back(); query.native_blocks[0].inputs[1].source=1;
    test::query_outputs(query,{{"left_key",test::query_column(query,1,"k")},
        {"right_key",test::query_column(query,2,"k")}});
    auto trace=std::make_shared<ReadTrace>();
    std::weak_ptr<ReadTrace> lifetime=trace;
    NativeQueryTable::ReadBuilder provider=[trace](const BoundRelation &relation, const c::CaseInsensitiveStringMap &options) {
        trace->relations.push_back(relation);
        trace->options.push_back(options.as_case_sensitive_map());
        return std::make_unique<FixedReadBuilder>(relation,trace);
    };
    std::unique_ptr<c::ScanBuilder> first, second, repeated;
    c::Scan::Ptr scan;
    const c::CaseInsensitiveStringMap options({{"BATCH","true"},{"opaque-token","unchanged"}});
    {
        auto project=std::dynamic_pointer_cast<const c::Project>(build_catalyst_query(connection,query,provider));
        check(trace->relations.empty() && trace->scans_built==0,"ingress never calls the read provider or builds scans");
        provider={}; trace.reset();
        check(!lifetime.expired(),"permanent relation owns its query read collaborator after ingress returns");
        auto join=std::dynamic_pointer_cast<const c::Join>(project->child());
        const auto table_of=[](const c::LogicalPlan::Ptr &node) {
            auto alias=std::dynamic_pointer_cast<const c::SubqueryAlias>(node);
            auto relation=std::dynamic_pointer_cast<const c::DataSourceV2Relation>(alias->child());
            return std::dynamic_pointer_cast<const NativeQueryTable>(relation->table());
        };
        auto left=table_of(join->left()),right=table_of(join->right());
        check(left && right && left!=right && left->relation().id==right->relation().id,
            "self join occurrences own distinct Tables with one fixed source identity");
        check(left->capabilities()==std::set<c::TableCapability>{c::TableCapability::BATCH_READ} &&
            right->capabilities()==left->capabilities(),"only a real read provider advertises batch reads");
        const auto left_id=join->left()->output()[0]->expr_id();
        const auto right_id=join->right()->output()[0]->expr_id();
        query.relational->relations[0].table="changed_after_ingress";
        query.relational->relations[0].definition.snapshot->snapshot_id=99;
        first=left->new_scan_builder(options);second=right->new_scan_builder(options);repeated=left->new_scan_builder(options);
        check(first && second && repeated && first.get()!=second.get() && first.get()!=repeated.get(),
            "each occurrence and each construction request obtains a fresh builder");
        auto kept=lifetime.lock();check(kept && kept->relations.size()==3 && kept->scans_built==0,
            "provider construction does not execute ScanBuilder.build or source IO");
        for(size_t i=0;i<kept->relations.size();++i) {
            const auto &fixed=kept->relations[i];
            check(fixed.table=="left" && fixed.id==1 && fixed.definition.schema==schema && fixed.definition.files.empty(),
                "provider sees the owned metadata-only relation without an added file list");
            check(fixed.definition.snapshot && fixed.definition.snapshot->table_id=="stable-table" &&
                fixed.definition.snapshot->catalog_revision==17 && fixed.definition.snapshot->snapshot_id==42 &&
                fixed.definition.snapshot->metadata_uri=="hdfs://fixed/metadata.json", "provider keeps the original fixed snapshot rather than latest");
            check(kept->options[i]==options.as_case_sensitive_map(),"provider receives identical opaque options with original spelling");
        }
        check(join->left()->output()[0]->expr_id()==left_id && join->right()->output()[0]->expr_id()==right_id && left_id!=right_id,
            "read preparation cannot reassign occurrence field identities");
        rejects([&] { NativeQueryTable(left->relation(),[](const auto &,const auto &) {
            return std::unique_ptr<c::ScanBuilder>{}; }).new_scan_builder(options); },"returned null ScanBuilder");
        rejects([&] { NativeQueryTable(left->relation(),[](const auto &,const auto &) -> std::unique_ptr<c::ScanBuilder> {
            throw std::runtime_error("provider actual failure"); }).new_scan_builder(options); },"provider actual failure");
    }
    check(!lifetime.expired(),"returned builders own their required lifetime after the Table is gone");
    scan=first->build();
    const auto result=std::dynamic_pointer_cast<const FixedReadScan>(scan);
    check(result && result->relation().definition.snapshot->snapshot_id==42 && result->read_schema().fields.size()==schema.size(),
        "scan built after source Table destruction owns its fixed metadata");
    first.reset();second.reset();repeated.reset();
    check(lifetime.expired(),"read collaborator state is released when its Table and builders are gone");
    check(scan->read_schema().fields.size()==schema.size(),"published Scan metadata outlives provider and builder");
}
void source_free(d::Connection &connection) {
    TableDefinition table({},Schema{{1,"dummy",{TypeKind::BigInt},true}});auto query=test::scan_query_fixture("unused",table);query.relational->relations.clear();auto &block=query.native_blocks[0];block.inputs.clear();block.joins.clear();block.join_root=0;
    test::query_outputs(query,{{"constant",integer_expression(42)},{"missing",null_expression({TypeKind::BigInt})}});
    auto project=std::dynamic_pointer_cast<const c::Project>(build_catalyst_query(connection,query));check(project && project->child()->node_name()=="OneRowRelation" && !project->output()[0]->nullable() && project->output()[1]->nullable(),"source-free query uses permanent OneRowRelation and typed literals");
    auto alias=std::dynamic_pointer_cast<const c::Alias>(project->project_list()[0]);auto native=CatalystExpressionCompiler(connection,c::AttributeSeq({})).compile(alias->child());check(native->GetReturnType()==d::LogicalType::BIGINT,"source-free literal consumed by native compiler");
}
}
int main() {
    try { d::DuckDB database(nullptr);d::Connection connection(database);scan_filter_project(connection);joins(connection);read_provider(connection);source_free(connection);std::cout<<"Permanent Catalyst query ingress passed\n";return 0; }
    catch(const std::exception &error) { std::cerr<<error.what()<<'\n';return 1; }
}
