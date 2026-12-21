#include "lemo/catalyst/expressions/native_integer_series.hpp"
#include "lemo/execution/datasources/v2/merge_rows_exec.hpp"
#include "lemo/spark_task/generate.hpp"
#include "lemo/execution/replicate_rows_exec.hpp"
#include "lemo/execution/sample_exec.hpp"
#include "lemo/execution/joins/full_outer_stage_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/rdd_scan_exec.hpp"
#include "lemo/execution/columnar/in_memory_table_scan_exec.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "native_rdd_compile_internal.hpp"
#include "lemo/spark_task/existing_rdd.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/spark_task/metrics.hpp"
#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/execution/native_scalar/native_scalar_eval_exec.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include "lemo/execution/joins/cartesian_product_exec.hpp"
#include "lemo/protocol/execution_capacity.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/collect_metrics_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/execution/joins/hashed_relation_broadcast_mode.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/rdd/dependency.hpp"
#include <climits>
#include <algorithm>
#include <type_traits>
namespace lemo {
namespace e = execution;
namespace c = catalyst;
namespace {
void require(bool value, const char *message) { if (!value) throw std::invalid_argument(message); }
bool same_attributes(const e::SparkPlan::Attributes &left, const e::SparkPlan::Attributes &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
// AQE wrappers execute to an already-issued native reader. Compile against
// that reader's region only after proving each substituted child returned the
// exact RDD handed to this backend; structural equality cannot mint a reader.
template<class T> e::PlanningBorrow<const T> actual_input_regions(e::PlanningBorrow<const T> node,
        const std::vector<NativeBatchPlanningRDD::Ptr> &inputs) {
    require(bool(node),"native input alignment requires its actual physical node");
    auto access=e::CurrentAccess::get();const auto children=node->children();
    require(children.size()==inputs.size(),"native input alignment changed child arity");
    e::SparkPlan::Children regions;bool changed=false;
    for(size_t i=0;i<children.size();++i) {
        const auto &input=inputs[i];
        require(bool(input),"native input alignment requires actual native RDDs");
        if(!children[i]->fast_equals(*input->region())) {
            const bool exact_rdd=children[i]->execute()==input;
            const auto visible=children[i]->output(),actual=input->region()->output();
            if(!exact_rdd || !same_attributes(visible,actual)) {
                std::string detail="native input alignment has a foreign RDD or changed output: node="+node->node_name()+
                    " child="+children[i]->node_name()+" actual="+input->region()->node_name()+
                    " exact_rdd="+std::to_string(exact_rdd)+" widths="+std::to_string(visible.size())+"/"+std::to_string(actual.size());
                for(size_t slot=0;slot<std::min(visible.size(),actual.size());++slot)if(!visible[slot]->fast_equals(*actual[slot])) {
                    detail+=" slot="+std::to_string(slot)+" visible="+visible[slot]->simple_string(4)+
                        " nullable="+std::to_string(visible[slot]->nullable())+" actual="+actual[slot]->simple_string(4)+
                        " nullable="+std::to_string(actual[slot]->nullable());
                    break;
                }
                throw std::invalid_argument(detail);
            }
            changed=true;
        }
        regions.push_back(input->region());
    }
    if (!changed) return node;
    if (auto collector=access.cast<const e::CollectMetricsExec>(node)) {
        require(regions.size()==1,"native metrics alignment requires its unary input");
        return access.cast<const T>(collector->with_native_input(regions[0]));
    }
    if (auto generated=access.cast<const e::GenerateExec>(node)) {
        require(regions.size()==1,"native Generate alignment requires its unary input");
        return access.cast<const T>(generated->with_native_input(regions[0]));
    }
    return access.cast<const T>(node->make_copy(std::move(regions)));
}
// A Broadcast build remains its authenticated Exchange/payload boundary.
// Only the stream is an ordinary RDD input; align its AQE facade using the
// same exact-return and output proof as other native consumers above.
template<class T> e::PlanningBorrow<const T> actual_broadcast_stream(e::PlanningBorrow<const T> node,
        NativeBatchPlanningRDD::Ptr stream, uint32_t index) {
    require(node && stream && node->children().size()==2 && index<2,
        "native broadcast alignment requires its actual stream");
    const auto child=node->children()[index];
    if (child->fast_equals(*stream->region())) return node;
    require(child->execute()==stream && same_attributes(child->output(),stream->region()->output()),
        "native broadcast stream has a foreign RDD or changed output");
    e::SparkPlan::Children children(node->children().begin(),node->children().end());
    children[index]=stream->region();
    return e::CurrentAccess::get().cast<const T>(node->make_copy(std::move(children)));
}
}
NativePartitionCoalescer::Groups NativeContiguousPartitionCoalescer::coalesce(int32_t requested,
        const rdd::RDDNode::Partitions &parents) const {
    require(requested>0 && parents.size()<=size_t(INT32_MAX),
        "native Coalesce policy requires positive requested/actual partition domains");
    if (parents.empty()) return requested == 1 ? Groups{NativePartitionGroup{}} : Groups{};
    const auto count=std::min<size_t>(size_t(requested),parents.size());Groups result;
    for(size_t i=0;i<count;++i) {
        const auto begin=(uint64_t(i)*parents.size())/count;
        const auto end=(uint64_t(i+1)*parents.size())/count;
        result.emplace_back(parents.begin()+begin,parents.begin()+end);
    }
    return result;
}
namespace {
void require_non_expand_parent(const NativeBatchPlanningRDD::Ptr &parent, bool allow_generate = false) {
    for (auto input = parent; input;) {
        // SortAggregate consumes this complete computed output through the
        // existing Partial cutoff. Its seed belongs to the Generate producer.
        if (allow_generate && e::CurrentAccess::get().cast<const e::GenerateExec>(input->region())) return;
        require(!e::CurrentAccess::get().cast<const e::ExpandExec>(input->region()) &&
            !e::CurrentAccess::get().cast<const e::GenerateExec>(input->region()),
            "Expand consumers require a separate execution qualification");
        const auto narrow = e::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(input);
        if (!narrow) break;
        input = narrow->parent();
    }
}
bool is_integer_project_set_input(const NativeBatchPlanningRDD &parent) {
    auto access = e::CurrentAccess::get();
    const auto expanded = native_expand_input(parent);
    if (!expanded) return false;
    const auto generate = access.cast<const e::GenerateExec>(expanded->region());
    if (!generate) return false;
    const auto series = access.cast<const c::NativeIntegerSeriesGenerator>(generate->generator());
    return series && series->project_set();
}
void require_non_one_row_parent(const NativeBatchPlanningRDD::Ptr &parent) {
    require_non_expand_parent(parent);
    const auto partition_input=parent?find_native_partition_input(*parent):NativeBatchPlanningRDD::Ptr{};
    if(partition_input && (e::CurrentAccess::get().cast<const NativeRangePlanningRDD>(partition_input) || partition_input->get_num_partitions()>0))
        require(parent==partition_input,"partition input supports actual Project/Filter consumers only");
    require(!parent || !find_native_one_row_input(*parent),
        "OneRowRelation supports actual Project/Filter consumers only");
}
}
NativeSparkPlanRDDBackend::Prepared NativeSparkPlanRDDBackend::prepare(execution::PlanningOwnerAccess &access,
        NativePlanningServicesAttachment services, execution::PlanningBorrow<const NativePartitionCoalescer> coalescer) {
    auto prepared_services = catalyst::qualify_native(std::move(services));
    if (!coalescer) coalescer = access.cast<const NativePartitionCoalescer>(
        catalyst::NodeFactory<NativeContiguousPartitionCoalescer>::make(access));
    return {GCArgs{std::move(prepared_services), access.member(coalescer), {}, {}}};
}
NativeSparkPlanRDDBackend::NativeSparkPlanRDDBackend(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : SparkPlanRDDBackend(access), fields_(std::move(args)) {}
void NativeSparkPlanRDDBackend::Trace(cppgc::Visitor *visitor) const {
    fields_.Trace(visitor);
    SparkPlanRDDBackend::Trace(visitor);
}
void NativeSparkPlanRDDBackend::prepare_subquery(e::PlanningBorrow<const e::CollectedSubqueryExec> subquery) const {
    require(subquery && e::CurrentAccess::get().cast<const e::SubqueryExec>(subquery),
        "native read preparation requires an actual ordinary SubqueryExec");
    auto access=e::CurrentAccess::get();
    for(const auto &entry:fields_.get<3>())if(access.local(entry.first)==subquery)return;
    fields_.get<3>().emplace_back(access.member(subquery),nullptr);
}
bool NativeSparkPlanRDDBackend::subquery_ready(e::PlanningBorrow<const e::CollectedSubqueryExec> subquery) const {
    auto access=e::CurrentAccess::get();
    for(const auto &entry:fields_.get<3>())if(access.local(entry.first)==subquery)return bool(entry.second);
    return false;
}
e::CollectedSubqueryResult::Ptr NativeSparkPlanRDDBackend::collect_subquery_ready(
        e::PlanningBorrow<const e::CollectedSubqueryExec> subquery) const {
    auto access=e::CurrentAccess::get();
    for(const auto &entry:fields_.get<3>())if(access.local(entry.first)==subquery) {
        require(bool(entry.second),"native subquery preparation result is not ready");
        return access.local(entry.second);
    }
    throw std::logic_error("native subquery has no same-query preparation");
}
void NativeSparkPlanRDDBackend::install_subquery_result(e::PlanningBorrow<const e::CollectedSubqueryExec> subquery,
        e::CollectedSubqueryResult::Ptr result) const {
    require(subquery && result,"native subquery publication requires an actual completed result");
    const auto output=subquery->output();
    require(result->types().size()==output.size(),"native subquery completed width changed");
    for(size_t i=0;i<output.size();++i)
        require(result->types()[i].EqualsIncludingCollation(output[i]->data_type()),"native subquery completed type changed");
    require(!subquery->max_num_rows() || result->row_count()<=uint64_t(*subquery->max_num_rows()),
        "native subquery preparation exceeded its original bound");
    auto access=e::CurrentAccess::get();
    for(auto &entry:fields_.get<3>())if(access.local(entry.first)==subquery) {
        require(!entry.second,"native subquery result was already published");
        entry.second=access.member(result);return;
    }
    throw std::logic_error("native subquery publication has no registered preparation");
}
NativeRangeShuffleBinding::Ptr NativeSparkPlanRDDBackend::range_shuffle(
        e::PlanningBorrow<const e::exchange::ShuffleExchangeExec> exchange) const {
    auto access=e::CurrentAccess::get();
    for(const auto &stored:fields_.get<2>()) {
        auto binding=access.local(stored);
        if(exchange && &*binding->actual()==&*exchange)return binding;
    }
    return {};
}
void NativeSparkPlanRDDBackend::install_range_shuffle(NativeRangeShuffleBinding::Ptr binding) const {
    require(bool(binding),"missing completed Range Shuffle binding");binding->validate();
    require(binding->parent()->services()==services() && binding->parent()->context()==context() &&
        !range_shuffle(binding->actual()),"Range Shuffle binding has a foreign source or duplicate installation");
    fields_.get<2>().push_back(e::CurrentAccess::get().member(binding));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::coalesce(
        e::PlanningBorrow<const e::CoalesceExec> node, BatchRDDPtr input) const {
    auto access = e::CurrentAccess::get();
    require(bool(node), "native Coalesce requires its actual CoalesceExec");
    auto parent = access.cast<const NativeBatchPlanningRDD>(input);
    NativeCoalescedPlanningRDD::validate_input(*node, parent, services(), context());
    auto groups = coalescer()->coalesce(node->num_partitions(), *parent->partitions());
    return c::NodeFactory<NativeCoalescedPlanningRDD>::make(access, node, parent, services_attachment(), std::move(groups));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::union_all(
        e::PlanningBorrow<const e::UnionExec> node, std::vector<BatchRDDPtr> parents) const {
    auto access = e::CurrentAccess::get();
    require(bool(node), "native Union requires its actual UnionExec");
    std::vector<NativeBatchPlanningRDD::Ptr> native;
    for (auto parent : parents) {
        auto input=access.cast<const NativeBatchPlanningRDD>(parent);
        native.push_back(input);
    }
    node = actual_input_regions(node, native);
    return c::NodeFactory<NativeUnionPlanningRDD>::make(access, node, std::move(native), services_attachment());
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::cached_data_source(
        e::PlanningBorrow<const e::columnar::InMemoryTableScanExec> scan, Schema schema,
        uint64_t generation, uint32_t partitions) const {
    auto access = e::CurrentAccess::get();
    return c::NodeFactory<NativeDataSourcePlanningRDD>::make(access, scan, services_attachment(),
        std::move(schema), generation, partitions);
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::range(e::PlanningBorrow<const e::RangeExec> node) const {
    auto access = e::CurrentAccess::get();
    return c::NodeFactory<NativeRangePlanningRDD>::make(access, node, services_attachment());
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::one_row(
        execution::PlanningBorrow<const execution::RDDScanExec> node) const {
    auto access=e::CurrentAccess::get();
    return c::NodeFactory<NativeOneRowPlanningRDD>::make(access,node,services_attachment());
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::rdd_scan(
        e::PlanningBorrow<const e::RDDScanExec> node) const {
    require(node && !node->is_one_row() && !node->get_stream(), "native RDDScan requires its ordinary batch input");
    auto access = e::CurrentAccess::get();
    const auto source = access.cast<const NativeExistingRDDDescription>(node->rdd());
    require(bool(source), "RDDScan input has no authenticated native planning view");
    const auto parent = source->input();
    require(parent && parent->context() == context() && parent->services() == services(),
        "RDDScan input belongs to a different Context or query services");
    const auto input = parent->region()->output(), output = node->output();
    require(input.size() == output.size(), "RDDScan input width differs from its declared output");
    e::ProjectExec::NamedList aliases;
    for (size_t i = 0; i < output.size(); ++i) {
        require(input[i] && output[i] && output[i]->resolved() &&
            bool(access.cast<const c::AttributeReference>(output[i])) &&
            input[i]->data_type().EqualsIncludingCollation(output[i]->data_type()) &&
            input[i]->nullable() == output[i]->nullable() &&
            c::same_type_annotations(input[i]->type_annotations(), output[i]->type_annotations()),
            "RDDScan positional input type/NULL/annotation contract differs");
        aliases.push_back(c::NodeFactory<c::Alias>::make(access, input[i], output[i]->name(), output[i]->expr_id(),
            output[i]->qualifier(), std::optional<c::Metadata>(output[i]->metadata())));
    }
    const auto projection = c::NodeFactory<e::ProjectExec>::make(access, aliases, parent->region());
    require(same_attributes(projection->output(), output), "RDDScan native alias mapping changed its declared output");
    const auto declared = node->output_partitioning();
    if (access.cast<const c::UnknownPartitioning>(declared)) {
        require(declared->num_partitions() >= 0 && (declared->num_partitions() == 0 ||
            declared->num_partitions() == parent->get_num_partitions()), "RDDScan declared partition count differs from its actual RDD");
    } else {
        require(*projection->output_partitioning() == *declared,
            "RDDScan declared partitioning has no actual native input proof");
    }
    require(c::SortOrder::ordering_satisfies(projection->output_ordering(), node->output_ordering()),
        "RDDScan declared ordering has no actual native input proof");
    // Ordinary native alias projection: keeps the actual parent/dependencies and
    // fuses into its existing region. No materialization, second reader or Job.
    return narrow(projection, parent);
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::empty_relation(
        execution::PlanningBorrow<const execution::EmptyRelationExec> node) const {
    auto access=e::CurrentAccess::get();
    return c::NodeFactory<NativeEmptyPlanningRDD>::make(access,node,services_attachment());
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::local_table_scan(e::PlanningBorrow<const e::LocalTableScanExec> node) const {
    auto access = e::CurrentAccess::get();
    return c::NodeFactory<NativeLocalTablePlanningRDD>::make(access, node, services_attachment());
}
execution::CollectedPlanResult::Ptr NativeSparkPlanRDDBackend::local_table_result(
        execution::PlanningBorrow<const execution::LocalTableScanExec> node) const {
    const auto data = qualified_native_local_table_data(node, false);
    if (!data) return execution::CollectedPlanResult::empty(node->output());
    auto access = execution::CurrentAccess::get();
    // Snapshot qualification strips caller control blocks and keeps the exact
    // native collection/Connection alive. No row extraction or RDD is created.
    return catalyst::NodeFactory<execution::CollectedPlanResult>::make(access, catalyst_local_relation_data(data));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::data_source(
        e::PlanningBorrow<const e::datasources::v2::BatchScanExec> node) const {
    auto access = e::CurrentAccess::get();
    return c::NodeFactory<NativeDataSourcePlanningRDD>::make(access, node, services_attachment());
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::narrow(const e::SparkPlan::Ptr &node,
        BatchRDDPtr input, NativeSortBinding::Ptr sort_binding, NativeLimitBinding::Ptr limit_binding) const {
    auto access = e::CurrentAccess::get();
    auto parent = access.cast<const NativeBatchPlanningRDD>(input);
    auto actual=actual_input_regions(node,{parent});
    auto result = c::NodeFactory<NativeNarrowPlanningRDD>::make(access, actual, parent, services_attachment(), sort_binding, limit_binding);
    (void)native_expand_input(*result);
    return result;
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::sample(
        e::PlanningBorrow<const e::SampleExec> node, BatchRDDPtr input) const {
    return narrow(node, input);
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::generate(
        e::PlanningBorrow<const e::GenerateExec> node, BatchRDDPtr input) const {
    require(bool(node), "Generate backend requires its actual physical node");
    validate_native_collection_generate(*node);
    (void)node->native_output_rows_metric(context());
    return narrow(node, input);
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::replicate_rows(e::PlanningBorrow<const e::ReplicateRowsExec> node, BatchRDDPtr input) const {
    return narrow(node, input);
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::expand(e::PlanningBorrow<const e::ExpandExec> node, BatchRDDPtr input) const {
    return narrow(node, input);
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::merge_rows(
        e::PlanningBorrow<const e::datasources::v2::MergeRowsExec> node, BatchRDDPtr input) const {
    return narrow(node, input);
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::project(e::PlanningBorrow<const e::ProjectExec> node, BatchRDDPtr input) const {
    return narrow(node, input);
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::eval_native_scalar(
        e::PlanningBorrow<const e::native_scalar::NativeScalarEvalExec> node, BatchRDDPtr input) const {
    require(bool(native_project_view(node)), "scalar Eval requires its qualified native projection view");
    return narrow(node, input);
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::filter(e::PlanningBorrow<const e::FilterExec> node, BatchRDDPtr input) const {
    return narrow(node, input);
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::sort(e::PlanningBorrow<const e::SortExec> node, BatchRDDPtr input) const {
    auto access = e::CurrentAccess::get();
    require(bool(node), "native Sort backend requires its actual physical Sort");
    auto parent = access.cast<const NativeBatchPlanningRDD>(input);
    node=actual_input_regions(node,{parent});
    const auto partition_input=parent?find_native_partition_input(*parent):NativeBatchPlanningRDD::Ptr{};
    if (parent && native_expand_in_local_lineage(*parent)) {
        require(!node->global() || (parent->get_num_partitions() == 1 &&
            access.cast<const c::SinglePartition>(parent->region()->output_partitioning()) &&
            is_integer_project_set_input(*parent)),
            "Expand Sort requires partition-local scope or a single-partition integer ProjectSet");
    } else if(partition_input) {
        require(!node->sort_order().empty() && node->test_spill_frequency()<=0,
            "partition Sort requires ordering without Spark test-spill hooks");
        for(const auto &key:node->sort_order())
            require(bool(access.cast<const c::AttributeReference>(key->child())),"partition Sort requires direct AttributeReference keys");
    } else if(parent && find_native_one_row_input(*parent)) {
        // The actual inputless singleton chain is compiled as one DuckDB region.
    } else require_non_one_row_parent(parent);
    require(parent && parent->context() == context() && parent->services() == services() &&
        node->child()->fast_equals(*parent->region()) && same_attributes(node->child()->output(), parent->region()->output()),
        "native Sort requires its actual same-query parent");
    require(!node->global() || (parent->get_num_partitions() > 0 &&
        node->child()->output_partitioning()->satisfies(*node->required_child_distribution()[0])),
        "native global Sort requires its already prepared OrderedDistribution");
    auto session = services()->open_compile_session();
    require(bool(session), "native Sort metadata compile session unavailable");
    auto binding = c::NodeFactory<NativeSortBinding>::make(access, session->connection(), node, prepare_native_rdd_output_layout(parent));
    return narrow(node, input, binding);
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::shuffle_exchange(
        e::PlanningBorrow<const e::exchange::ShuffleExchangeExec> node, BatchRDDPtr input) const {
    auto access = e::CurrentAccess::get();
    auto parent = access.cast<const NativeBatchPlanningRDD>(input);
    // Range preparation is authenticated to the original Exchange identity.
    // Its binding proves the actual returned parent when AQE wrappers changed
    // the native region; copying this node would discard that preparation.
    if (!node || !access.cast<const c::RangePartitioning>(node->output_partitioning()))
        node=actual_input_regions(node,{parent});
    // Exchange consumes the actual computed parent output, independent of its
    // leaf family. Hash qualification below binds that complete output layout;
    // tracing back to OneRow/Range would reject legal projected business keys.
    require(node && parent && (access.cast<const NativeDataSourcePlanningRDD>(parent) || access.cast<const NativeNarrowPlanningRDD>(parent) ||
        access.cast<const NativeShuffledPlanningRDD>(parent) || access.cast<const NativeJoinPlanningRDD>(parent) ||
        access.cast<const NativeCartesianPlanningRDD>(parent) ||
        access.cast<const NativeBroadcastJoinPlanningRDD>(parent) || access.cast<const NativeWindowPlanningRDD>(parent) ||
        access.cast<const NativeCollectLimitPlanningRDD>(parent) || access.cast<const NativeCollectTailPlanningRDD>(parent) ||
        access.cast<const NativeTakeOrderedPlanningRDD>(parent) ||
        access.cast<const NativeWindowGroupLimitPlanningRDD>(parent) || access.cast<const NativeAggregatePlanningRDD>(parent) ||
        access.cast<const NativeUnionPlanningRDD>(parent) || access.cast<const NativeCoalescedPlanningRDD>(parent) ||
        access.cast<const NativeOneRowPlanningRDD>(parent) || access.cast<const NativeLocalTablePlanningRDD>(parent) || access.cast<const NativeRangePlanningRDD>(parent) ||
        access.cast<const NativeEmptyPlanningRDD>(parent)) && parent->services() == services() && parent->context() == context(),
        "native Gather requires its actual same-query parent RDD");
    // Route the complete computed output, retaining each producer's own
    // validated inputs. Neither a broadcast build nor a Window child is
    // interchangeable with the result of that computation.
    if (const auto join = access.cast<const NativeBroadcastJoinPlanningRDD>(parent)) join->validate();
    if (const auto window = access.cast<const NativeWindowPlanningRDD>(parent)) window->validate();
    if (access.cast<const NativeCollectLimitPlanningRDD>(parent) || access.cast<const NativeCollectTailPlanningRDD>(parent))
        qualify_native_collection_final_output(*parent);
    if (const auto topk=access.cast<const NativeTakeOrderedPlanningRDD>(parent))
        native_rdd_compile_detail::qualify_take_ordered_final_output(*topk);
    auto hash = access.cast<const c::HashPartitioning>(node->output_partitioning());
    auto range = access.cast<const c::RangePartitioning>(node->output_partitioning());
    auto range_binding=range?range_shuffle(node):NativeRangeShuffleBinding::Ptr{};
    const auto layout = e::exchange::native_shuffle_layout(*node);
    const bool ordinary_round_robin = layout == e::exchange::NativeShuffleLayout::RoundRobin;
    require(layout != e::exchange::NativeShuffleLayout::Unsupported && (!range || range_binding),
        "native Shuffle requires Single, Hash, completed Range or unkeyed RoundRobin");
    if(range_binding) {
        range_binding->validate();
        require(range_binding->parent()->native_core()==parent->native_core(),"Range Shuffle input changed after sampling");
    }
    if (native_expand_in_local_lineage(*parent) &&
            !access.cast<const c::SinglePartition>(node->output_partitioning()) && !hash) {
        const auto expanded = native_expand_input(*parent);
        const bool replicated_rows = expanded && access.cast<const e::ReplicateRowsExec>(expanded->region());
        require(range_binding && (is_integer_project_set_input(*parent) || replicated_rows),
            "Expand Exchange requires Single, Hash or a prepared integer ProjectSet or ReplicateRows Range");
    }
    require((range_binding || node->child()->fast_equals(*parent->region())) && same_attributes(node->output(), parent->region()->output()),
        "native Gather parent does not match physical input");
    const auto schema = prepare_native_rdd_output_schema(*parent);
    if (ordinary_round_robin) {
        const auto attributes = parent->region()->output();
        require(!schema.empty() && schema.size() == attributes.size() &&
            std::all_of(schema.begin(),schema.end(),round_robin_field) &&
            std::all_of(attributes.begin(),attributes.end(),[](const auto &attribute) {
                const auto type = attribute->data_type();
                return type.id() != duckdb::LogicalTypeId::VARCHAR || duckdb::StringType::GetCollation(type).empty();
            }), "native RoundRobin requires a deterministically sortable scalar output");
    }
    NativeHashShuffleBinding::Ptr binding;
    if (hash) binding = c::NodeFactory<NativeHashShuffleBinding>::make(access, hash, parent->region()->output(), schema);
    NativeBatchShuffleDependency::Options roles;
    roles.serializer = std::shared_ptr<serializer::Serializer>{};
    roles.shuffle_writer_processor = std::shared_ptr<shuffle::ShuffleWriteProcessor>{};
    rdd::Partitioner::Ptr partitioner = range_binding ? rdd::Partitioner::Ptr(range_binding->native_partitioner()) : hash ? rdd::Partitioner::Ptr(std::make_shared<rdd::PartitionIdPassthrough>(hash->num_partitions())) :
        ordinary_round_robin ? rdd::Partitioner::Ptr(std::make_shared<rdd::PartitionIdPassthrough>(node->output_partitioning()->num_partitions())) :
        rdd::Partitioner::Ptr(std::make_shared<rdd::ConstantPartitioner>());
    auto dependency = NativeBatchShuffleDependency::create(parent->native_core(), std::move(partitioner), roles);
    return c::NodeFactory<NativeShuffledPlanningRDD>::make(access, node, parent, std::move(dependency), services_attachment(), binding,std::monostate{},range_binding);
}
std::any NativeSparkPlanRDDBackend::broadcast_exchange(
        e::PlanningBorrow<const e::exchange::BroadcastExchangeExec> node, BatchRDDPtr input) const {
    auto access=e::CurrentAccess::get();auto parent=access.cast<const NativeBatchPlanningRDD>(input);
    const auto mode=node?access.cast<const e::joins::HashedRelationBroadcastMode>(node->mode()):nullptr;
    const bool identity=node && bool(access.cast<const c::IdentityBroadcastMode>(node->mode()));
    require(node && parent && (identity || mode) && parent->context()==context() && parent->services()==services() &&
        (node->child()->fast_equals(*parent->region()) || node->child()->execute()==parent) &&
        same_attributes(node->output(),parent->region()->output()),
        "native BroadcastExchange requires its actual same-query hashed/identity build child");
    NativeBroadcastBuild value(parent->native_core(),prepare_native_rdd_output_schema(*parent));
    return e::NativeBroadcastPayload::make(c::qualify_native(std::move(value)));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::broadcast_nested_loop_join(
        e::PlanningBorrow<const e::joins::BroadcastNestedLoopJoinExec> node, BatchRDDPtr input, const std::any &payload) const {
    auto access=e::CurrentAccess::get();auto stream=access.cast<const NativeBatchPlanningRDD>(input);
    require(node && payload.type()==typeid(NativeBroadcastBuild),"native BNLJ requires its closed build declaration");
    const e::joins::NativeBroadcastJoinSides sides(node->build_side());
    node=actual_broadcast_stream(node,stream,sides.stream_index);
    const auto exchange=native_broadcast_exchange(node->children()[sides.build_index]);
    require(bool(exchange),"native BNLJ requires its actual BroadcastExchange");
    const auto build=access.cast<const NativeBatchPlanningRDD>(exchange->child()->execute());
    auto declaration=std::any_cast<const NativeBroadcastBuild &>(payload);
    require(build && declaration.parent()==build->native_core() &&
        declaration.schema()==prepare_native_rdd_output_schema(*build),"native broadcast declaration changed its actual build");
    NativeBatchPlanningRDD::Ptr complete=build;
    if(build->get_num_partitions()==0) {
        // Existing Coalesce(1) supplies one typed empty partition for an empty
        // RDD. No source row is invented and the ordinary Broadcast consumer
        // still receives a positive complete build domain.
        auto empty=c::NodeFactory<e::CoalesceExec>::make(access,1,exchange->child());
        auto groups=coalescer()->coalesce(1,*build->partitions());
        complete=c::NodeFactory<NativeCoalescedPlanningRDD>::make(access,empty,build,services_attachment(),std::move(groups));
        declaration=NativeBroadcastBuild(complete->native_core(),prepare_native_rdd_output_schema(*complete));
    }
    auto result=c::NodeFactory<NativeBroadcastJoinPlanningRDD>::make(access,node,stream,complete,
        std::move(declaration),services_attachment());
    result->validate();return result;
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::broadcast_hash_join(
        e::PlanningBorrow<const e::joins::BroadcastHashJoinExec> node, BatchRDDPtr input, const std::any &payload) const {
    auto access=e::CurrentAccess::get();auto stream=access.cast<const NativeBatchPlanningRDD>(input);
    require(node && payload.type()==typeid(NativeBroadcastBuild),"native BHJ requires its closed build declaration");
    const e::joins::NativeBroadcastJoinSides sides(node->build_side());
    node=actual_broadcast_stream(node,stream,sides.stream_index);
    const auto exchange=native_broadcast_exchange(node->children()[sides.build_index]);
    require(bool(exchange),"native BHJ requires the actual BroadcastExchange");
    // execute is lazy/cached on this same child: recover its owner-local view,
    // never a new source plan or another build evaluation.
    const auto build=access.cast<const NativeBatchPlanningRDD>(exchange->child()->execute());
    auto declaration=std::any_cast<const NativeBroadcastBuild &>(payload);
    require(build && declaration.parent()==build->native_core() &&
        declaration.schema()==prepare_native_rdd_output_schema(*build),"native broadcast declaration changed its actual build");
    NativeBatchPlanningRDD::Ptr complete=build;
    if(build->get_num_partitions()==0) {
        // Existing Coalesce(1) supplies one typed empty partition for an empty
        // RDD. No source row is invented and the ordinary Broadcast consumer
        // still receives a positive complete build domain.
        auto empty=c::NodeFactory<e::CoalesceExec>::make(access,1,exchange->child());
        auto groups=coalescer()->coalesce(1,*build->partitions());
        complete=c::NodeFactory<NativeCoalescedPlanningRDD>::make(access,empty,build,services_attachment(),std::move(groups));
        declaration=NativeBroadcastBuild(complete->native_core(),prepare_native_rdd_output_schema(*complete));
    }
    auto result=c::NodeFactory<NativeBroadcastJoinPlanningRDD>::make(access,node,stream,complete,
        std::move(declaration),services_attachment());
    result->validate();return result;
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::sort_merge_join(
        e::PlanningBorrow<const e::joins::SortMergeJoinExec> node, BatchRDDPtr left, BatchRDDPtr right) const {
    auto access=e::CurrentAccess::get();
    auto l=access.cast<const NativeBatchPlanningRDD>(left),r=access.cast<const NativeBatchPlanningRDD>(right);
    node=actual_input_regions(node,{l,r});
    require(l && r && l->context()==context() && r->context()==context() && l->services()==services() && r->services()==services(),
        "native SMJ backend requires actual same-query inputs");
    return c::NodeFactory<NativeJoinPlanningRDD>::make(access,node,l,r,services_attachment());
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::shuffled_hash_join(
        e::PlanningBorrow<const e::joins::ShuffledHashJoinExec> node, BatchRDDPtr left, BatchRDDPtr right) const {
    auto access = e::CurrentAccess::get();
    auto l = access.cast<const NativeBatchPlanningRDD>(left);
    auto r = access.cast<const NativeBatchPlanningRDD>(right);
    node=actual_input_regions(node,{l,r});
    require(node && l && r && l->context() == context() && r->context() == context() &&
        l->services() == services() && r->services() == services(), "native Join backend requires actual same-query Hash Shuffle RDDs");
    return c::NodeFactory<NativeJoinPlanningRDD>::make(access, node, l, r, services_attachment());
}
namespace {
// Share preparation, not aggregate semantics: typed phase binding still owns
// Hash/Sort qualification, and Sort retains its pre/post binding restrictions.
template<class Aggregate>
NativeBatchPlanningRDD::Ptr prepare_aggregate_rdd(e::PlanningBorrow<const Aggregate> node,
        e::PlanningRDD::Ptr input, const NativePlanningServicesAttachment &services,
        const char *parent_error, const char *session_error) {
    auto access = e::CurrentAccess::get();
    auto parent = access.cast<const NativeBatchPlanningRDD>(input);
    node = actual_input_regions(node, {parent});
    constexpr bool is_sort = std::is_same_v<Aggregate, e::aggregate::SortAggregateExec>;
    if constexpr (is_sort) require_non_expand_parent(parent, true);
    // Consume the actual computed parent and its certified storage layout.
    require(node && parent && parent->context() == services.context() && parent->services() == services.get(), parent_error);
    auto session = services.get()->open_compile_session();
    require(bool(session), session_error);
    auto binding = c::NodeFactory<NativeAggregatePhaseBinding>::make(access, session->connection(), node,
        parent, prepare_native_rdd_output_layout(parent));
    if constexpr (is_sort) {
        if (native_expand_in_local_lineage(*parent))
            require(binding->phase() == c::AggregateMode::Partial,
                "Generate SortAggregate requires its native Partial phase");
    }
    return c::NodeFactory<NativeAggregatePlanningRDD>::make(access, node, parent, services, binding);
}
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::hash_aggregate(
        e::PlanningBorrow<const e::aggregate::HashAggregateExec> node, BatchRDDPtr input) const {
    return prepare_aggregate_rdd(node, input, services_attachment(),
        "native aggregate backend requires its actual same-query parent RDD",
        "native aggregate metadata compile session unavailable");
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::sort_aggregate(
        e::PlanningBorrow<const e::aggregate::SortAggregateExec> node, BatchRDDPtr input) const {
    return prepare_aggregate_rdd(node, input, services_attachment(),
        "native Sort aggregate backend requires its actual same-query parent RDD",
        "native Sort aggregate metadata compile session unavailable");
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::collect_limit(
        e::PlanningBorrow<const e::CollectLimitExec> node, BatchRDDPtr input) const {
    auto access = e::CurrentAccess::get(); auto parent = access.cast<const NativeBatchPlanningRDD>(input);
    require(node && parent && parent->services() == services() && parent->context() == context(),
        "native Collect requires its actual same-query parent RDD");
    NativeCollectLimitBinding::validate_source(*node, *parent);
    if ((node->limit() >= 0 && node->offset() >= node->limit()) || parent->get_num_partitions()==0)
        return c::NodeFactory<NativeEmptyPlanningRDD>::make(access,node,services_attachment(),parent);
    const auto phase = [&](NativeCollectLimitScope scope, NativeBatchPlanningRDD::Ptr actual) -> NativeBatchPlanningRDD::Ptr {
        auto binding = c::NodeFactory<NativeCollectLimitBinding>::make(access, node, scope, actual);
        return c::NodeFactory<NativeCollectLimitPlanningRDD>::make(access, node, actual, services_attachment(), binding);
    };
    if (parent->get_num_partitions() == 1) return phase(NativeCollectLimitScope::Final, parent);
    if (node->limit() > 0) parent = phase(NativeCollectLimitScope::Candidate, parent);
    NativeBatchShuffleDependency::Options roles; roles.serializer = std::shared_ptr<serializer::Serializer>{};
    roles.shuffle_writer_processor = std::shared_ptr<shuffle::ShuffleWriteProcessor>{};
    auto dependency = NativeBatchShuffleDependency::create(parent->native_core(), std::make_shared<rdd::ConstantPartitioner>(), roles);
    auto origin = access.cast<const e::CollectLimitExec>(clone_native_region(node));
    auto shuffled = c::NodeFactory<NativeShuffledPlanningRDD>::make(access, node, parent, std::move(dependency), services_attachment(),
        NativeHashShuffleBinding::Ptr{}, origin);
    return phase(NativeCollectLimitScope::Final, shuffled);
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::take_ordered(
        e::PlanningBorrow<const e::TakeOrderedAndProjectExec> node, BatchRDDPtr input) const {
    auto access = e::CurrentAccess::get(); auto parent = access.cast<const NativeBatchPlanningRDD>(input);
    require(node && parent && parent->services() == services() && parent->context() == context(),
        "native TakeOrdered requires its actual same-query parent RDD");
    node=actual_input_regions(node,{parent});
    NativeTakeOrderedBinding::validate_source(*node, *parent);
    if(node->offset() >= node->limit() || parent->get_num_partitions()==0)
        return c::NodeFactory<NativeEmptyPlanningRDD>::make(access,node,services_attachment(),parent);
    auto session = services()->open_compile_session(); require(bool(session), "native TakeOrdered compile session unavailable");
    const auto phase = [&](NativeTakeOrderedScope scope, NativeBatchPlanningRDD::Ptr actual) -> NativeBatchPlanningRDD::Ptr {
        auto binding = c::NodeFactory<NativeTakeOrderedBinding>::make(access, session->connection(), node, scope, actual);
        return c::NodeFactory<NativeTakeOrderedPlanningRDD>::make(access, node, actual, services_attachment(), binding);
    };
    if (parent->get_num_partitions() == 1) return phase(NativeTakeOrderedScope::Final, parent);
    parent = phase(NativeTakeOrderedScope::Candidate, parent);
    NativeBatchShuffleDependency::Options roles; roles.serializer = std::shared_ptr<serializer::Serializer>{};
    roles.shuffle_writer_processor = std::shared_ptr<shuffle::ShuffleWriteProcessor>{};
    auto dependency = NativeBatchShuffleDependency::create(parent->native_core(), std::make_shared<rdd::ConstantPartitioner>(), roles);
    auto origin = access.cast<const e::TakeOrderedAndProjectExec>(clone_native_region(node));
    auto shuffled = c::NodeFactory<NativeShuffledPlanningRDD>::make(access, node, parent, std::move(dependency), services_attachment(),
        NativeHashShuffleBinding::Ptr{}, origin);
    return phase(NativeTakeOrderedScope::Final, shuffled);
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::limit(e::PlanningBorrow<const e::BaseLimitExec> node, BatchRDDPtr input) const {
    auto access = e::CurrentAccess::get(); auto parent = access.cast<const NativeBatchPlanningRDD>(input);
    require(node && parent && parent->context() == context() && parent->services() == services(),
        "native Limit backend requires its actual same-query parent RDD");
    // A QueryStage can return its already-issued reader. Authenticate the
    // actual input before freezing the Limit certificate, as for Sort.
    node = actual_input_regions(node, {parent});
    auto binding = c::NodeFactory<NativeLimitBinding>::make(access, node, parent);
    return narrow(node, input, {}, binding);
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::window(e::PlanningBorrow<const e::window::WindowExec> node, BatchRDDPtr input) const {
    auto access = e::CurrentAccess::get(); auto parent = access.cast<const NativeBatchPlanningRDD>(input);
    // The Window binding authenticates its complete Single/Hash parent.
    // Recipe producers keep their independent actual output cutoff.
    require_non_expand_parent(parent);
    require(node && parent && parent->context() == context() && parent->services() == services(),
        "native Window backend requires its actual same-query child RDD");
    node = actual_input_regions(node, {parent});
    NativeWindowBinding::validate_source(*node, *parent);
    auto session = services()->open_compile_session(); require(bool(session), "native Window metadata compile session unavailable");
    auto binding = c::NodeFactory<NativeWindowBinding>::make(access, session->connection(), node, parent);
    return c::NodeFactory<NativeWindowPlanningRDD>::make(access, node, parent, services_attachment(), binding);
}
} // namespace lemo

namespace lemo {
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::cartesian_product(
        execution::PlanningBorrow<const execution::joins::CartesianProductExec> node, BatchRDDPtr l, BatchRDDPtr r) const {
    auto access = e::CurrentAccess::get();
    const auto left = access.cast<const NativeBatchPlanningRDD>(l), right = access.cast<const NativeBatchPlanningRDD>(r);
    require(node && left && right && left->context() == context() && right->context() == context() &&
        left->services() == services() && right->services() == services(),
        "Cartesian requires its actual same-query native inputs");
    node=actual_input_regions(node,{left,right});
    if (left->get_num_partitions()==0 || right->get_num_partitions()==0)
        return c::NodeFactory<NativeEmptyPlanningRDD>::make(access,node,services_attachment(),left,right);
    const auto qualify = [&](const auto &self, NativeBatchPlanningRDD::Ptr parent) -> void {
        auto current = parent;
        while (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(current)) {
            require(narrow->native_core()->get_storage_level()->equals(*storage::StorageLevel::none()) &&
                !narrow->native_core()->is_checkpointed_and_materialized(),
                "Cartesian does not support cached/checkpointed input lineage");
            if (access.cast<const e::joins::FullOuterStageExec>(narrow->region())) {
                NativeNarrowPlanningRDD::validate_input(narrow->region(), narrow->parent(), {}, {},
                    narrow->services(), narrow->context());
                break;
            }
            if (access.cast<const e::GenerateExec>(narrow->region()) && is_integer_project_set_input(*narrow)) {
                narrow->validate();
                current = narrow->parent();
                continue;
            }
            const auto sort = access.cast<const e::SortExec>(narrow->region());
            const auto limit = access.cast<const e::BaseLimitExec>(narrow->region());
            if (sort || limit) {
                NativeNarrowPlanningRDD::validate_input(narrow->region(), narrow->parent(),
                    narrow->sort_binding(), narrow->limit_binding(), narrow->services(), narrow->context());
                if (sort) {
                    require(bool(narrow->sort_binding()), "Cartesian Sort input lost its native binding");
                    narrow->sort_binding()->validate(*sort, narrow->parent()->region()->output(),
                        prepare_native_rdd_output_schema(*narrow->parent()));
                } else {
                    require(bool(narrow->limit_binding()), "Cartesian Limit input lost its phase binding");
                    narrow->limit_binding()->validate(*limit, *narrow->parent());
                }
            } else {
                require(::lemo::is_native_projection(current->region()) || access.cast<const e::FilterExec>(current->region()),
                    "Cartesian input requires P/F or an authenticated computed producer");
                const auto expressions = current->region()->expressions();
                require(std::all_of(expressions.begin(), expressions.end(),
                    [](const auto &expression) { return expression && expression->deterministic(); }),
                    "Cartesian inputs require deterministic Project/Filter");
            }
            // Qualify the lineage, but materialize parent itself. In particular,
            // a Sort/Limit is never replayed over a newly discovered source.
            current = narrow->parent();
        }
        const auto coalesced = access.cast<const NativeCoalescedPlanningRDD>(current);
        if (coalesced) {
            coalesced->validate();
            self(self, coalesced->parent());
        }
        const auto full = access.cast<const NativeNarrowPlanningRDD>(current);
        require((full && access.cast<const e::joins::FullOuterStageExec>(full->region())) ||
            access.cast<const NativeDataSourcePlanningRDD>(current) || access.cast<const NativeRangePlanningRDD>(current) ||
            access.cast<const NativeLocalTablePlanningRDD>(current) || access.cast<const NativeOneRowPlanningRDD>(current) ||
            access.cast<const NativeEmptyPlanningRDD>(current) || access.cast<const NativeUnionPlanningRDD>(current) ||
            access.cast<const NativeAggregatePlanningRDD>(current) || access.cast<const NativeWindowPlanningRDD>(current) ||
            access.cast<const NativeJoinPlanningRDD>(current) || access.cast<const NativeBroadcastJoinPlanningRDD>(current) ||
            access.cast<const NativeShuffledPlanningRDD>(current) || access.cast<const NativeCollectLimitPlanningRDD>(current) ||
            access.cast<const NativeTakeOrderedPlanningRDD>(current) || access.cast<const NativeCartesianPlanningRDD>(current) || coalesced,
            "Cartesian requires a qualified actual native producer");
        require(current->native_core()->get_storage_level()->equals(*storage::StorageLevel::none()) &&
            !current->native_core()->is_checkpointed_and_materialized(),
            "Cartesian does not support cached/checkpointed producers");
    };
    qualify(qualify, left); qualify(qualify, right);
    require(uint64_t(left->get_num_partitions()) * uint64_t(right->get_num_partitions()) <= max_execution_partitions,
        "Cartesian partition product exceeds execution capacity");
    const auto prepare = [&](NativeBatchPlanningRDD::Ptr parent) {
        NativeBatchShuffleDependency::Options roles;
        roles.serializer = std::shared_ptr<serializer::Serializer>{};
        roles.shuffle_writer_processor = std::shared_ptr<shuffle::ShuffleWriteProcessor>{};
        auto dependency = NativeBatchShuffleDependency::create(parent->native_core(), std::make_shared<rdd::ConstantPartitioner>(), roles);
        return c::NodeFactory<NativeCartesianMapPlanningRDD>::make(access, parent, std::move(dependency));
    };
    auto left_maps = prepare(left), right_maps = prepare(right);
    return c::NodeFactory<NativeCartesianPlanningRDD>::make(access, node, left_maps, right_maps);
}
} // namespace lemo

namespace lemo {
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::window_group_limit(
        execution::PlanningBorrow<const execution::window::WindowGroupLimitExec> node, BatchRDDPtr input) const {
    auto access = execution::CurrentAccess::get();
    auto parent = access.cast<const NativeBatchPlanningRDD>(input);
    require(node && parent && parent->context()==context() && parent->services()==services(),
        "WindowGroupLimit requires its actual same-query parent");
    auto result=catalyst::NodeFactory<NativeWindowGroupLimitPlanningRDD>::make(access,node,parent,services_attachment());
    result->validate();return result;
}
}

namespace lemo {
execution::AggregatingAccumulator::NativePtr NativeSparkPlanRDDBackend::aggregating_accumulator(
        execution::PlanningBorrow<const execution::CollectMetricsExec> node) const {
    if (!node) throw std::invalid_argument("metrics backend requires its actual source node");
    auto session = services()->open_compile_session();
    auto definition = compile_metrics_aggregation(session->connection(), node->metric_expressions(), node->child()->output());
    return execution::AggregatingAccumulator::create_native(make_metrics_aggregate_kernel(std::move(definition), services_attachment()));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::collect_metrics(
        execution::PlanningBorrow<const execution::CollectMetricsExec> node, BatchRDDPtr input,
        execution::AggregatingAccumulator::NativePtr collector) const {
    if (!node || collector != node->accumulator()) throw std::invalid_argument("metrics RDD requires its original registered accumulator");
    return narrow(node, input);
}
} // namespace lemo
