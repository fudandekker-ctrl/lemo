#include "gtest_runner.hpp"
#include "lemo/plan/physical_lowering.hpp"
#include "lemo/plan/capacity.hpp"
#include <duckdb/common/optional_idx.hpp>
#include <functional>
#include <iostream>
#include <type_traits>

void adaptive_compilation_contract();

namespace {
using namespace lemo;
namespace p = lemo::physical;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
void rejects(const std::function<void()> &action, const char *message) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error(message);
}
bool same_source_partitions(const std::vector<p::PhysicalSourcePartition> &left,
    const std::vector<p::PhysicalSourcePartition> &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) {
        if (left[i].id != right[i].id || left[i].slices.size() != right[i].slices.size()) return false;
        for (size_t j = 0; j < left[i].slices.size(); ++j) {
            const auto &a = left[i].slices[j]; const auto &b = right[i].slices[j];
            if (a.range != b.range || bool(a.rows) != bool(b.rows) ||
                (a.rows && (a.rows->begin != b.rows->begin || a.rows->end != b.rows->end))) return false;
        }
    }
    return true;
}
std::string source_partition_error(const std::function<void()> &action) {
    try { action(); } catch (const std::exception &error) { return error.what(); }
    throw std::runtime_error("expected source domain validation error");
}
void source_partition_domain_contract() {
    using Ranges = std::vector<p::SourceRange>;
    static_assert(std::is_constructible<p::SourcePartitionDomain, const Ranges &, bool>::value);
    static_assert(!std::is_constructible<p::SourcePartitionDomain, Ranges &&, bool>::value);
    static_assert(!std::is_constructible<p::SourcePartitionDomain, const Ranges &&, bool>::value);
    static_assert(std::is_same<decltype(&p::fixed_source_partitions),
        std::vector<p::PhysicalSourcePartition> (*)(const p::FixedSource &)>::value);
    static_assert(std::is_same<decltype(&p::parquet_source_partitions),
        std::vector<p::PhysicalSourcePartition> (*)(const p::FixedSource &, uint64_t)>::value);
    static_assert(std::is_same<decltype(&p::pack_source_partitions),
        std::vector<p::PhysicalSourcePartition> (*)(const p::FixedSource &,
            std::vector<p::PhysicalSourcePartition>, uint64_t, uint64_t, uint32_t)>::value);
    static_assert(std::is_same<decltype(&p::validate_source_partitions),
        void (*)(const p::FixedSource &, const std::vector<p::PhysicalSourcePartition> &)>::value);
    // This assignment must stay unambiguous: no overload of the old API name.
    p::SourceSplitProvider legacy_provider = p::fixed_source_partitions;
    p::SourceDomainSplitProvider domain_provider = p::fixed_source_domain_partitions;
    p::FixedSource source;
    source.ranges = {{"file:///same.parquet", {}, {{{0,10},6}, {{10,20},6}, {{20,25},3}}},
        {"file:///same.parquet", {}, {{{0,10},6}, {{10,20},6}, {{20,25},3}}},
        {"file:///small.parquet", {}, {}, 5}, {"s3://bucket/unknown.parquet", {}}};
    const p::SourcePartitionDomain domain(source.ranges, false);
    check(&domain.ranges == &source.ranges, "source domain must borrow the original range occurrences");
    check(same_source_partitions(legacy_provider(source), domain_provider(domain)),
        "source-domain default and original function-address entry disagree");
    for (auto target : {uint64_t(1), uint64_t(10), uint64_t(128), UINT64_MAX}) {
        const auto old_split = p::parquet_source_partitions(source, target);
        const auto new_split = p::parquet_source_domain_partitions(domain, target);
        check(same_source_partitions(old_split, new_split), "domain extraction changed row-group split bounds/order");
        for (auto open : {uint64_t(0), uint64_t(4), UINT64_MAX}) {
            const auto old_packed = p::pack_source_partitions(source, old_split, target, open, 3);
            const auto new_packed = p::pack_source_domain_partitions(domain, new_split, target, open, 3);
            check(same_source_partitions(old_packed, new_packed), "domain extraction changed packing multiplicity/budgets");
            p::validate_source_domain_partitions(domain, new_packed);
        }
    }
    check(source_partition_error([&] { p::parquet_source_partitions(source, 0); }) ==
        source_partition_error([&] { p::parquet_source_domain_partitions(domain, 0); }),
        "domain extraction changed zero-target error ordering");
    check(source_partition_error([&] { p::pack_source_partitions(source, {}, 0, 4, 0); }) ==
        source_partition_error([&] { p::pack_source_domain_partitions(domain, {}, 0, 4, 0); }),
        "domain extraction changed packing budget/coverage error ordering");
    auto bad = p::parquet_source_domain_partitions(domain, 10);
    ++bad.front().slices.front().rows->end;
    const auto old_error = source_partition_error([&] { p::validate_source_partitions(source, bad); });
    const auto new_error = source_partition_error([&] { p::validate_source_domain_partitions(domain, bad); });
    check(old_error == new_error && old_error.find("row group") != std::string::npos,
        "domain extraction changed complete coverage rejection or its diagnostic");
    source.ranges.clear(); source.empty = true;
    const p::SourcePartitionDomain empty(source.ranges, true);
    check(same_source_partitions(legacy_provider(source), domain_provider(empty)) &&
        domain_provider(empty).size() == 1 && domain_provider(empty).front().slices.empty(),
        "typed empty domain retains its one empty split without source/field IDs");
    p::validate_source_domain_partitions(empty, domain_provider(empty));
}
void small_file_packing_contract() {
    p::FixedSource source;source.id=p::SourceId(1);source.identity="small-files";
    for(unsigned i=0;i<3;++i){p::SourceRange file{"file:///same.parquet",{}};file.file_bytes=5;source.ranges.push_back(file);}
    auto packed=p::pack_source_partitions(source,p::fixed_source_partitions(source),11,1);
    check(packed.size()==2 && packed[0].slices.size()==2 && packed[0].slices[0].range==0 &&
        packed[0].slices[1].range==1 && packed[1].slices[0].range==2,"packing lost repeated occurrences or open-cost sizing");
    check(p::pack_source_partitions(source,p::fixed_source_partitions(source),11,8).size()==3,
        "open cost did not limit files per Task");
    check(p::pack_source_partitions(source,p::fixed_source_partitions(source),11,1,3).size()==3,
        "packing collapsed the requested leaf parallelism reference");
    rejects([&]{p::pack_source_partitions(source,p::fixed_source_partitions(source),11,1,0);},"zero leaf parallelism accepted");
    for(unsigned mutation=0;mutation<3;++mutation) {
        auto bad=packed;
        if(mutation==0)bad[0].slices.pop_back();
        if(mutation==1)bad[0].slices.push_back(bad[1].slices[0]);
        if(mutation==2)bad[0].slices[0].range=999;
        rejects([&]{p::validate_source_partitions(source,bad);},"packing accepted missing/duplicate/foreign occurrence");
    }
    rejects([&]{p::pack_source_partitions(source,p::fixed_source_partitions(source),0,0);},"zero file packing target accepted");
    source.ranges[0].file_bytes=1;source.ranges[1].file_bytes=8;source.ranges[2].file_bytes=1;
    packed=p::pack_source_partitions(source,p::fixed_source_partitions(source),10,0);
    check(packed.size()==1 && packed[0].slices.front().range==1,"packing ignored stable decreasing size order");
    source.ranges[1].file_bytes.reset();
    packed=p::pack_source_partitions(source,p::fixed_source_partitions(source),10,0);
    check(packed.size()==2 && packed[0].slices.size()==1 && packed[0].slices[0].range==1 && packed[1].slices.size()==2,
        "unknown file size became zero or joined a known-size pack");
    source.ranges[1].file_bytes=100;
    check(p::pack_source_partitions(source,p::fixed_source_partitions(source),10,0).size()==2,"oversized whole file was merged");
    source.ranges[1].file_bytes=1;source.ranges[1].rows=p::ReadRange{0,10};
    packed=p::pack_source_partitions(source,p::fixed_source_partitions(source),10,0);
    check(packed.size()==2 && packed[0].slices.size()==1 && packed[0].slices[0].range==1,"bounded occurrence was packed as a whole file");
    source.ranges[1].rows.reset();source.ranges[1].row_groups={{{0,5},6},{{5,10},6}};
    packed=p::pack_source_partitions(source,p::parquet_source_partitions(source,10),10,0);
    check(packed.size()==3 && packed[0].slices[0].rows && packed[1].slices[0].rows && packed[2].slices.size()==2,
        "packing merged row-group slices or lost mixed whole occurrences");
    for(auto &range:source.ranges){range.rows.reset();range.row_groups.clear();range.file_bytes=0;}
    check(p::pack_source_partitions(source,p::fixed_source_partitions(source),10,0).size()==1,"known zero bytes treated as missing size");
    for(auto &range:source.ranges)range.file_bytes=1;
    check(p::pack_source_partitions(source,p::fixed_source_partitions(source),UINT64_MAX,UINT64_MAX).size()==3,
        "file/open byte overflow wrapped into an oversized pack");
    source.ranges.clear();source.empty=true;
    packed=p::pack_source_partitions(source,p::fixed_source_partitions(source));
    check(packed.size()==1 && packed[0].slices.empty(),"packing removed typed empty input");
}
void source_row_group_contract() {
    p::FixedSource source; source.id=p::SourceId(1); source.identity="row-group-source";
    const p::SourceRange file{"file:///fixed.parquet",{},{{{0,10},6},{{10,20},6},{{20,25},3}}};
    source.ranges={file,file,{"s3://bucket/unknown.parquet",{}}};
    auto split=p::parquet_source_partitions(source,10);
    check(split.size()==5 && split[0].slices[0].rows->end==10 && split[1].slices[0].rows->begin==10 &&
        split[1].slices[0].rows->end==25 && split[2].slices[0].range==1 && !split.back().slices[0].rows,
        "row-group split lost grouping, multiplicity or unknown fallback");
    p::validate_source_partitions(source,split);
    check(p::fixed_source_partitions(source).size()==3,"whole-file policy changed");
    check(p::parquet_source_partitions(source,100).size()==3,"small occurrences were split/packed");
    rejects([&]{p::parquet_source_partitions(source,0);},"zero partition target accepted");
    for(unsigned mutation=0;mutation<5;++mutation) {
        auto bad=split;
        if(mutation==0)bad.erase(bad.begin());
        if(mutation==1){auto copy=bad[0];copy.id=99;bad.push_back(copy);}
        if(mutation==2){bad[0].slices[0].rows->end=11;bad[1].slices[0].rows->begin=11;}
        if(mutation==3)bad[0].slices[0].rows.reset();
        if(mutation==4)bad.back().slices[0].rows=p::ReadRange{0,1};
        rejects([&]{p::validate_source_partitions(source,bad);},"invalid row-group coverage accepted");
    }
    for(unsigned mutation=0;mutation<3;++mutation) {
        auto bad=source;
        if(mutation==0)bad.ranges[0].row_groups[1].rows.begin=11;
        if(mutation==1)bad.ranges[0].rows=p::ReadRange{0,26};
        if(mutation==2)bad.ranges[0].row_groups.back().rows.end=UINT64_MAX;
        p::DraftPhysicalPlan draft({p::PlanId(1),0},p::SessionId(1));
        rejects([&]{draft.add_source(bad);},"invalid fixed row-group facts accepted");
    }
    // Two repeated 170-byte occurrences remain four independent slices;
    // complete 5-byte row groups move the old 125/45 split to 85/85.
    p::SourceRange uneven{"file:///balanced.parquet",{}};
    for(uint64_t i=0;i<34;++i)uneven.row_groups.push_back({{i*10,(i+1)*10},5});
    source.ranges={uneven,uneven};
    const auto balanced=p::parquet_source_partitions(source,128);
    check(balanced.size()==4,"balancing changed per-occurrence slice count");
    for(size_t i=0;i<balanced.size();++i) {
        const auto &slice=balanced[i].slices.front();
        check(balanced[i].slices.size()==1 && slice.range==i/2 && slice.rows &&
            slice.rows->begin==(i%2)*170 && slice.rows->end==(i%2+1)*170,
            "balanced ranges crossed occurrences, split a row group or lost coverage");
    }
    p::validate_source_partitions(source,balanced);
    source.ranges={p::SourceRange{"file:///oversized.parquet",{},{{{0,10},20},{{10,20},3},{{20,30},3}}}};
    const auto oversized=p::parquet_source_partitions(source,10);
    check(oversized.size()==2 && oversized[0].slices[0].rows->end==10,
        "balancing attached other groups to an indivisible oversized group");
    source.ranges[0].row_groups={{{0,10},UINT64_MAX},{{10,20},6},{{20,30},3}};
    const auto overflow=p::parquet_source_partitions(source,10);
    check(overflow.size()==2 && overflow[0].slices[0].rows->end==10 && overflow[1].slices[0].rows->end==30,
        "balancing overflow changed the original safe partition map");
    source.ranges={file};
    for(auto &g:source.ranges[0].row_groups)g.compressed_bytes=100ULL*1024*1024;
    check(p::parquet_source_partitions(source).size()==3,"default 128MiB source target was not applied");
    source.ranges[0]=file;source.ranges[0].location="s3://bucket/fixed.parquet";
    check(p::parquet_source_partitions(source,10).size()==2,"fixed object hints were not eligible for the same pure policy");
    source.ranges[0].row_groups[0].compressed_bytes=UINT64_MAX;
    check(p::parquet_source_partitions(source,10).size()==2,"oversized row group overflowed byte target");
    source.ranges[0].row_groups.clear();
    for(uint64_t i=0;i<10001;++i)source.ranges[0].row_groups.push_back({{i,i+1},1});
    const auto bounded=p::parquet_source_partitions(source,1);
    check(bounded.size()==1 && !bounded[0].slices[0].rows,"optional splitting exceeded Task budget");
    source.ranges.clear();source.empty=true;
    check(p::parquet_source_partitions(source,1).size()==1,"typed empty domain disappeared");
}
void native_type_boundaries() {
    static_assert(std::is_same<decltype(p::PhysicalColumn::type), duckdb::LogicalType>::value,
        "physical values must retain native types");
    static_assert(std::is_same<decltype(p::HashContract::key_types), std::vector<duckdb::LogicalType>>::value,
        "Hash proofs must retain native types");
    for (unsigned kind = 0; kind <= unsigned(LogicalTypeId::Last); ++kind) {
        if (kind == unsigned(LogicalTypeId::Decimal)) continue;
        const LogicalType encoded{static_cast<LogicalTypeId>(kind)};
        check(encode_duckdb_type(decode_duckdb_type(encoded)) == encoded, "scalar type encoding changed");
    }
    for (uint32_t width = 1; width <= 38; ++width) {
        for (uint32_t scale = 0; scale <= width; ++scale) {
            const LogicalType encoded{LogicalTypeId::Decimal, width, scale};
            check(encode_duckdb_type(decode_duckdb_type(encoded)) == encoded, "decimal encoding lost precision/scale");
        }
    }
    rejects([] { decode_duckdb_type({LogicalTypeId::BigInt,1,0}); }, "invalid scalar parameters accepted");
    rejects([] { decode_duckdb_type({LogicalTypeId::Decimal,257,0}); }, "decimal width narrowed before validation");
    rejects([] { decode_duckdb_type({LogicalTypeId::Decimal,3,4}); }, "decimal scale accepted");
    rejects([] { encode_duckdb_type(duckdb::LogicalType(duckdb::LogicalType::BIGINT).WithAlias("business_id")); },
        "wire silently discarded a type alias");
    rejects([] { encode_duckdb_type(duckdb::LogicalType::VARCHAR_COLLATION("nocase")); },
        "wire silently discarded collation");
    check(!same_duckdb_types({duckdb::LogicalType::VARCHAR},
        {duckdb::LogicalType::VARCHAR_COLLATION("nocase")}), "native signature ignored collation");
    const LogicalSchema encoded{{7,"amount",{LogicalTypeId::Decimal,18,3},false},
                         {9,"payload",{LogicalTypeId::Blob},true}};
    const auto decoded = decode_duckdb_schema(encoded);
    check(encode_duckdb_schema(decoded) == encoded, "schema encoding lost field identity or nullability");
    const auto list_type = duckdb::LogicalType::LIST(duckdb::LogicalType::BIGINT);
    const p::Columns list_columns{{p::ValueId(1), "native_list", list_type, true, p::ValueRole::Business, {}}};
    const auto list_wire = p::physical_wire_schema(list_columns);
    check(list_wire.size() == 1 && list_wire.front().type.kind == StorageTypeId::InternalList &&
          decode_duckdb_schema(list_wire).front().type.EqualsIncludingCollation(list_type) &&
          list_wire.front().nullable, "materialized LIST lost its exact nested type or nullability");
    for (const auto &type : {duckdb::LogicalType(duckdb::LogicalType::HUGEINT),
                             duckdb::LogicalType::LIST(duckdb::LogicalType::HUGEINT)}) {
        // Complete native types can live in an owned physical plan, even when
        // the existing materialized/wire format cannot represent them.
        p::Columns fields{{p::ValueId(1),"native",type,true,p::ValueRole::Business,{}}};
        p::NodeDescription description{p::NodeId(1),{},{{0,p::DatasetId(1),fields}},{},{}};
        p::EmptyNode node(description,{});
        check(node.outputs()[0].columns[0].type == type, "physical plan narrowed native type");
        rejects([&] { p::physical_wire_schema(fields); }, "unsupported materialized type accepted");
    }
    // Private order keys require an exact decoded integer type, not merely a
    // BLOB role or a free-form comparison-domain string.
    for (const auto type : {duckdb::LogicalType::HUGEINT, duckdb::LogicalType::UHUGEINT}) {
        p::ComparisonSemantics proof; proof.domain = "typed-private-order"; proof.decoded_type = type;
        p::Columns input{{p::ValueId(1),"wide",duckdb::LogicalType::BLOB,true,p::ValueRole::NativeValue,proof}};
        p::InputPort port; port.producer = {p::NodeId(1),0}; port.columns = input;
        port.bindings = {{0,0,p::ValueId(1)}};
        p::NodeDescription node{p::NodeId(2),{port},{{0,p::DatasetId(2),input}},{},{}};
        p::OrderSpec order; order.keys = {{{port.producer,0,p::ValueId(1)},false,false,proof}};
        (void)p::SortNode(node,order);
        auto missing = node; missing.inputs[0].columns[0].comparison.decoded_type.reset();
        rejects([&]{(void)p::SortNode(missing,order);},"private order accepted missing proof");
        auto wrong = order; wrong.keys[0].comparison.decoded_type = duckdb::LogicalType::BIGINT;
        rejects([&]{(void)p::SortNode(node,wrong);},"private order accepted changed type");
        auto blob = node; blob.inputs[0].columns[0].role = p::ValueRole::Business;
        rejects([&]{(void)p::SortNode(blob,order);},"business BLOB accepted a decoded private type");
        auto state = node; state.inputs[0].columns[0].role = p::ValueRole::AggregateState;
        rejects([&]{(void)p::SortNode(state,order);},"state accepted as order key");
        auto other = node; other.inputs[0].columns[0].comparison.decoded_type = duckdb::LogicalType::STRUCT({{"x",duckdb::LogicalType::BIGINT}});
        auto other_order = order; other_order.keys[0].comparison = other.inputs[0].columns[0].comparison;
        rejects([&]{(void)p::SortNode(other,other_order);},"private struct accepted as order key");
    }
    p::Columns fields{{p::ValueId(1),"unknown",duckdb::LogicalTypeId::ANY,true,p::ValueRole::Business,{}}};
    p::NodeDescription description{p::NodeId(1),{},{{0,p::DatasetId(1),fields}},{},{}};
    rejects([&] { p::EmptyNode node(description,{}); }, "incomplete physical type accepted");
}
p::Columns columns(uint64_t value, bool nullable) {
    return {{p::ValueId(value), "k", duckdb::LogicalType::BIGINT, nullable, p::ValueRole::Business, {"contract:BIGINT", "", false, false}}};
}
void source(p::DraftPhysicalPlan &draft, uint64_t id, bool nullable, size_t ranges) {
    auto fields = columns(id, nullable);
    p::FixedSource fixed;
    fixed.id = p::SourceId(id); fixed.identity = "contract-source-" + std::to_string(id); fixed.columns = fields;
    // Descriptor values only: this test never opens or creates source files.
    for (size_t i = 0; i < ranges; ++i)
        fixed.ranges.push_back({"/contract-only/not-read-" + std::to_string(id) + "-" + std::to_string(i) + ".parquet", {}});
    draft.add_source(std::move(fixed));
    p::NodeDescription node{p::NodeId(id), {}, {{0, p::DatasetId(id), std::move(fields)}}, {}, {{}, "protocol contract fixture"}};
    draft.add_node(std::make_unique<p::SourceNode>(std::move(node), p::SourceSpec{p::SourceId(id)}));
}
p::InputPort edge(const p::DraftPhysicalPlan &draft, uint32_t port, uint64_t parent) {
    p::InputPort input;
    input.port = port; input.producer = {p::NodeId(parent), 0};
    input.columns = draft.plan().output(input.producer).columns;
    input.bindings = {{0,0,input.columns[0].value}};
    return input;
}
void result(p::DraftPhysicalPlan &draft, p::OutputRef root) {
    p::ResultContract contract;
    contract.root = root; contract.columns = draft.plan().output(root).columns;
    contract.bindings = {{0,0,contract.columns[0].value}};
    draft.set_result(std::move(contract));
}
p::DraftPhysicalPlan union_plan(bool repeated = false, bool output_nullable = true) {
    p::DraftPhysicalPlan draft({p::PlanId(1),0},p::SessionId(1));
    source(draft,1,false,2);
    if (!repeated) source(draft,2,true,1);
    p::NodeDescription node{p::NodeId(3), {edge(draft,3,1), edge(draft,8,repeated?1:2)},
        {{0,p::DatasetId(3),columns(3,output_nullable)}}, {}, {{}, "explicit UnionAll fixture"}};
    draft.add_node(std::make_unique<p::UnionAllNode>(std::move(node),p::UnionAllSpec{}));
    result(draft,{p::NodeId(3),0});
    return draft;
}
p::DraftPhysicalPlan narrow_plan() {
    p::DraftPhysicalPlan draft({p::PlanId(2),0},p::SessionId(2));
    source(draft,1,false,2);
    const p::RegionRef region{p::SessionId(2),p::RegionId(1)};
    p::NodeDescription node{p::NodeId(3), {edge(draft,0,1)},
        {{0,p::DatasetId(3),columns(1,false)}}, {region}, {{}, "ordinary narrow fixture"}};
    p::LocalRegionSpec spec; spec.steps = {{p::LocalStepKind::Project,region}};
    draft.add_node(std::make_unique<p::PartitionLocalNode>(std::move(node),std::move(spec)));
    result(draft,{p::NodeId(3),0});
    return draft;
}
void rdd_partition_capacity_diagnostic() {
    constexpr uint64_t entries_per_rdd = 10000;
    constexpr uint64_t crossing_node = max_rdd_partition_entries / entries_per_rdd + 1;
    static_assert(max_rdd_partition_entries % entries_per_rdd == 0, "capacity fixture requires an exact full-RDD threshold");
    const auto plan_with_partitions = [](size_t ranges) {
        const p::SessionId session(2);
        p::DraftPhysicalPlan draft({p::PlanId(2),0},session);
        source(draft,1,false,ranges);
        for (uint64_t id = 2; id <= crossing_node; ++id) {
            const p::RegionRef region{session,p::RegionId(id)};
            p::NodeDescription node{p::NodeId(id),{edge(draft,0,id-1)},
                {{0,p::DatasetId(id),columns(1,false)}},{region},{}};
            p::LocalRegionSpec spec;
            spec.steps = {{p::LocalStepKind::Project,region}};
            draft.add_node(std::make_unique<p::PartitionLocalNode>(std::move(node),std::move(spec)));
        }
        result(draft,{p::NodeId(crossing_node),0});
        return p::prepare_physical_plan(std::move(draft));
    };

    (void)p::lower_physical_partitions(plan_with_partitions(entries_per_rdd - 100));
    try {
        (void)p::lower_physical_partitions(plan_with_partitions(entries_per_rdd));
    } catch (const PlanCapacityExceeded &error) {
        const std::string message = error.what();
        check(message.find("limit_entries=" + std::to_string(max_rdd_partition_entries) +
            " cumulative_before=" + std::to_string(max_rdd_partition_entries) +
            " cumulative_after=" + std::to_string(max_rdd_partition_entries + entries_per_rdd)) != std::string::npos,
            "RDD capacity error omitted the threshold or cumulative counts");
        check(message.find("crossing=[rdd=" + std::to_string(crossing_node) + " node=" +
            std::to_string(crossing_node) + " port=0 kind=PartitionLocal entries=10000]") != std::string::npos,
            "RDD capacity error omitted the crossing node");
        check(message.find("top_prior_contributors=[rdd=1 node=1 port=0 kind=Source entries=" +
            std::to_string(entries_per_rdd)) != std::string::npos,
            "RDD capacity error omitted a leading contributor");
        return;
    }
    throw std::runtime_error("RDD graph accepted a cumulative partition count above its limit");
}
std::vector<p::PhysicalSourcePartition> splits(const p::FixedSource &source) {
    if (source.id == p::SourceId(1)) return {{7,{{0,{}}}},{9,{{1,{}}}}};
    return {{4,{{0,{}}}}};
}
p::EncodedPhysicalFragment fragment(const p::FragmentRequest &request) {
    p::EncodedPhysicalFragment encoded;
    auto &value = encoded.fragment;
    value.format_version = 2; value.engine_version = "v2.0.0"; value.build_id = native_fragment_build_id;
    // Preparation can insert a partition-local Sort. Its protocol-only stub
    // must declare the selected role just as the real encoder does.
    if(request.kind == p::PhysicalNodeKind::Sort &&
        dynamic_cast<const p::SortNode &>(*request.selected_node).parameters().scope == p::OrderScope::PartitionLocal &&
        !request.range) value.format_version = 39;
    value.payload = "opaque protocol-only fixture; never executed";
    value.partitioning.scope = NativePartitionScope::RowLocal;
    value.output_schema = request.output_schema;
    const auto port = request.source ? 0 : request.inputs.at(0).port;
    const auto schema = request.source ? p::physical_wire_schema(request.node.outputs.front().columns) : request.inputs.at(0).schema;
    value.sources = {{1,"contract-input",schema}};
    encoded.ports = {{port,1}};
    return encoded;
}
void exchange_writer_contract() {
    for (bool shared : {false,true}) for (auto mode : {p::ExchangeMode::Hash,p::ExchangeMode::Gather}) {
        p::DraftPhysicalPlan draft({p::PlanId(40),0},p::SessionId(40)); source(draft,1,false,2);
        const auto fields = draft.plan().output({p::NodeId(1),0}).columns;
        p::ExchangeSpec spec; spec.mode=mode; spec.buckets=mode==p::ExchangeMode::Hash?3:1;
        if (mode==p::ExchangeMode::Hash) {
            spec.keys={{{p::NodeId(1),0},0,fields[0].value}};
            spec.hash=p::HashContract{"v2.0.0","duckdb_hash","unsigned_hash_modulo",{fields[0].type},{fields[0].comparison}};
        }
        p::NodeDescription exchange{p::NodeId(2),{edge(draft,0,1)},{{0,p::DatasetId(2),fields}},{},{}};
        draft.add_node(std::make_unique<p::ExchangeNode>(exchange,spec));
        if (shared) {
            p::NodeDescription root{p::NodeId(3),{edge(draft,0,1),edge(draft,1,2)},
                {{0,p::DatasetId(3),columns(3,false)}},{},{}};
            draft.add_node(std::make_unique<p::UnionAllNode>(root,p::UnionAllSpec{}));
        } else {
            const p::RegionRef region{p::SessionId(40),p::RegionId(1)};
            p::NodeDescription root{p::NodeId(3),{edge(draft,0,2)},{{0,p::DatasetId(3),fields}},{region},{}};
            p::LocalRegionSpec local;local.steps={{p::LocalStepKind::Project,region}};
            draft.add_node(std::make_unique<p::PartitionLocalNode>(root,local));
        }
        result(draft,{p::NodeId(3),0});
        const auto prepared=p::prepare_physical_plan(std::move(draft));
        const auto partitioned=p::lower_physical_partitions(prepared,splits);
        const auto lowered=p::lower_physical_stages(prepared,partitioned,fragment);
        validate_plan(lowered.execution);
        const p::OutputRef producer{p::NodeId(1),0}, sink{p::NodeId(2),0};
        if (shared) {
            check(!lowered.inline_outputs.count(producer) && lowered.outputs.count(producer),
                "Exchange writer discarded a shared producer output");
            const auto &raw=lowered.outputs.at(producer), &shuffled=lowered.outputs.at(sink);
            check(raw.stage==shuffled.stage && raw.port!=shuffled.port,
                "shared producer did not fuse into independent Shuffle outputs");
            const auto stage=std::find_if(lowered.execution.stages.begin(),lowered.execution.stages.end(),
                [&](const auto &value){return value.id==raw.stage;});
            check(stage!=lowered.execution.stages.end() && decode_native_region(*stage->native_fragment).outputs.size()==2,
                "shared writer lost native output mapping");
            for(const auto &task:stage->tasks) {
                const auto raw_layout=std::find_if(task.output_ports.begin(),task.output_ports.end(),
                    [&](const auto &port){return port.port==raw.port;});
                const auto sink_layout=std::find_if(task.output_ports.begin(),task.output_ports.end(),
                    [&](const auto &port){return port.port==shuffled.port;});
                check(raw_layout!=task.output_ports.end() && raw_layout->layout==OutputLayout::Single && raw_layout->buckets==1 &&
                    sink_layout!=task.output_ports.end() && sink_layout->layout==(mode==p::ExchangeMode::Hash?OutputLayout::Hash:OutputLayout::Single) &&
                    sink_layout->buckets==spec.buckets,"shared producer was overwritten by an Exchange layout");
            }
        } else {
            check(lowered.inline_outputs.at(producer)==sink.node && !lowered.outputs.count(producer),
                "Exchange writer exposed a nonexistent ordinary intermediate file");
            check(lowered.execution.stages.size()==2,"Exchange added a standalone map stage after its sole producer");
            const auto &stage=lowered.execution.stages.front();
            check(stage.tasks.size()==2 && stage.tasks[0].id==7 && stage.tasks[1].id==9,
                "Exchange writer changed producer task/source partition identities");
            check(stage.exchanges.size()==1 && stage.tasks[0].input_ports[0].kind==PartitionReadKind::Source,
                "Exchange writer still reads an intermediate producer file");
            if (mode==p::ExchangeMode::Hash) {
                auto invalid=lowered.execution;invalid.stages[0].tasks[0].output_ports[0].buckets=2;
                rejects([&]{validate_plan(invalid);},"fused writer accepted inconsistent Hash bucket contract");
            }
        }
    }
}
void shared_boundary_writer_contract() {
    for (auto mode : {p::ExchangeMode::Hash, p::ExchangeMode::Gather}) {
        p::DraftPhysicalPlan draft({p::PlanId(41),0},p::SessionId(41));
        source(draft,1,false,2);
        const auto fields = draft.plan().output({p::NodeId(1),0}).columns;
        p::NodeDescription boundary{p::NodeId(4),{edge(draft,0,1)},
            {{0,p::DatasetId(4),fields}},{},{}};
        draft.add_node(std::make_unique<p::SharedBoundaryNode>(boundary,p::SharedSpec{p::SharedId(1),true}));
        p::ExchangeSpec spec; spec.mode=mode; spec.buckets=mode==p::ExchangeMode::Hash?3:1;
        if (mode==p::ExchangeMode::Hash) {
            spec.keys={{{p::NodeId(4),0},0,fields[0].value}};
            spec.hash=p::HashContract{"v2.0.0","duckdb_hash","unsigned_hash_modulo",
                {fields[0].type},{fields[0].comparison}};
        }
        p::NodeDescription exchange{p::NodeId(2),{edge(draft,0,4)},
            {{0,p::DatasetId(2),fields}},{},{}};
        draft.add_node(std::make_unique<p::ExchangeNode>(exchange,spec));
        const p::RegionRef region{p::SessionId(41),p::RegionId(1)};
        p::NodeDescription root{p::NodeId(3),{edge(draft,0,2)},
            {{0,p::DatasetId(3),fields}},{region},{}};
        p::LocalRegionSpec local; local.steps={{p::LocalStepKind::Project,region}};
        draft.add_node(std::make_unique<p::PartitionLocalNode>(root,local));
        result(draft,{p::NodeId(3),0});
        const auto prepared=p::prepare_physical_plan(std::move(draft));
        const auto partitioned=p::lower_physical_partitions(prepared,splits);
        bool encoded_boundary=false, encoded_exchange=false;
        const auto lowered=p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
            if (request.node.id==p::NodeId(4)) {
                encoded_boundary=true;
                check(request.kind==p::PhysicalNodeKind::SharedBoundary,
                    "shared boundary lost its own computation request");
            }
            if (request.node.id==p::NodeId(2)) {
                encoded_exchange=true;
                check(request.kind==p::PhysicalNodeKind::Exchange,
                    "shared boundary writer lost the Exchange computation request");
            }
            return fragment(request);
        });
        validate_plan(lowered.execution);
        const auto boundary_trace=std::find_if(lowered.traces.begin(),lowered.traces.end(),
            [](const auto &trace) { return trace.node==p::NodeId(4); });
        const auto exchange_trace=std::find_if(lowered.traces.begin(),lowered.traces.end(),
            [](const auto &trace) { return trace.node==p::NodeId(2); });
        // Region selection may subsequently fuse these computations as a
        // native shared CTE. The writer must first preserve both computations.
        check(encoded_boundary && encoded_exchange && boundary_trace!=lowered.traces.end() &&
            exchange_trace!=lowered.traces.end() && boundary_trace->computation!=exchange_trace->computation,
            "Exchange writer replaced a single-consumer SharedBoundary computation");
    }
}
void read_is(const p::PartitionedPhysicalPlan &plan, p::OutputRef root, uint32_t port,
             uint32_t partition, uint32_t expected) {
    const auto reads = plan.reads(root,port,partition);
    check(reads.size()==1 && reads[0].partition==expected && !reads[0].bucket,"Union changed branch partition identity");
}
void union_contract() {
    auto prepared = p::prepare_physical_plan(union_plan());
    const p::OutputRef root{p::NodeId(3),0};
    auto partitioned = p::lower_physical_partitions(prepared,splits);
    check(partitioned.output(root).partitions==std::vector<uint32_t>({0,1,2}),"Union domain is not ordered concatenation");
    read_is(partitioned,root,3,0,7); read_is(partitioned,root,3,1,9); read_is(partitioned,root,8,2,4);
    check(partitioned.reads(root,8,0).empty() && partitioned.reads(root,8,1).empty() &&
        partitioned.reads(root,3,2).empty(),"Union reads another branch's partition");
    rejects([&]{partitioned.reads(root,3,3);},"unknown Union partition accepted");
    rejects([&]{partitioned.reads(root,99,0);},"unknown Union input port accepted");
    auto tampered = partitioned.graph();
    tampered.rdds.at(tampered.outputs.at(root)).concatenated_inputs = false;
    rejects([&]{p::validate_physical_rdd_graph(prepared,tampered);},"Union marker removal accepted");
    tampered = partitioned.graph();
    tampered.rdds.at(tampered.outputs.at({p::NodeId(1),0})).concatenated_inputs = true;
    rejects([&]{p::validate_physical_rdd_graph(prepared,tampered);},"Source masqueraded as Union");
    const auto lowered = p::lower_physical_stages(prepared,partitioned,fragment);
    validate_plan(lowered.execution); // Includes safe false -> true widening on the first branch.
    const auto proof = expand_native_execution_regions_for_validation(lowered.execution);
    const auto &consumer = proof.stages.back();
    check(consumer.tasks.size()==3 && consumer.native_fragment->sources[0].schema[0].nullable,
        "Union did not use common widened input Schema");
    rejects([&]{p::prepare_physical_plan(union_plan(false,false));},"Union true -> false nullability accepted");
    for (int mismatch=0;mismatch<4;++mismatch) {
        auto plan = proof;
        auto &field = plan.stages.back().native_fragment->sources[0].schema[0];
        if (mismatch==0) field.id=2;
        if (mismatch==1) field.name="another_field";
        if (mismatch==2) field.type={StorageTypeId::Double};
        if (mismatch==3) field.nullable=false;
        rejects([&]{validate_plan(plan);},"Union relaxed an incompatible Schema contract");
    }
}
void single_branch_union_contract() {
    p::DraftPhysicalPlan draft({p::PlanId(10),0},p::SessionId(10)); source(draft,1,false,2);
    p::NodeDescription node{p::NodeId(3),{edge(draft,3,1)},{{0,p::DatasetId(3),columns(3,true)}},{},{}};
    auto empty=node; empty.inputs.clear();
    rejects([&]{p::UnionAllNode invalid(empty,p::UnionAllSpec{});},"zero-input Union accepted without an empty domain");
    draft.add_node(std::make_unique<p::UnionAllNode>(node,p::UnionAllSpec{})); result(draft,{p::NodeId(3),0});
    auto prepared=p::prepare_physical_plan(std::move(draft)); auto partitioned=p::lower_physical_partitions(prepared,splits);
    const auto lowered=p::lower_physical_stages(prepared,partitioned,fragment); validate_plan(lowered.execution);
    check(lowered.execution.stages.back().tasks.size()==2,"single retained Union branch lost its complete domain");
}
void heterogeneous_union_contract() {
    p::DraftPhysicalPlan draft({p::PlanId(20),0},p::SessionId(20));
    for (uint64_t id : {1u,2u}) {
        p::Columns fields;
        for (size_t slot = 0; slot < (id == 1 ? 3u : 2u); ++slot) {
            auto column = columns(id * 10 + slot, id == 2).front();
            column.name = "field_" + std::to_string(slot);
            fields.push_back(column);
        }
        p::FixedSource fixed;
        fixed.id=p::SourceId(id); fixed.identity="mapped-union-"+std::to_string(id); fixed.columns=fields;
        for (size_t i=0;i<(id==1?2u:1u);++i)
            fixed.ranges.push_back({"/contract-only/mapped-"+std::to_string(id)+"-"+std::to_string(i),{}});
        draft.add_source(std::move(fixed));
        p::NodeDescription source_node{p::NodeId(id),{},{{0,p::DatasetId(id),fields}},{},{}};
        draft.add_node(std::make_unique<p::SourceNode>(source_node,p::SourceSpec{p::SourceId(id)}));
    }
    auto branch = [&](uint32_t port, uint64_t parent, uint32_t first, uint32_t second) {
        p::InputPort input; input.port=port; input.producer={p::NodeId(parent),0};
        const auto &fields=draft.plan().output(input.producer).columns;
        input.columns={fields[first],fields[second]};
        input.bindings={{first,0,fields[first].value},{second,1,fields[second].value}};
        return input;
    };
    auto output=columns(50,true); output.push_back(columns(51,true).front());
    output[0].name="first_value"; output[1].name="second_value";
    p::NodeDescription node{p::NodeId(3),{branch(3,1,2,0),branch(8,2,1,0),branch(11,1,0,2)},
        {{0,p::DatasetId(3),output}},{},{}};
    draft.add_node(std::make_unique<p::UnionAllNode>(node,p::UnionAllSpec{}));
    p::ResultContract contract; contract.root={p::NodeId(3),0}; contract.columns=output;
    contract.bindings={{0,0,output[0].value},{1,1,output[1].value}};
    draft.set_result(contract);
    auto prepared=p::prepare_physical_plan(std::move(draft));
    auto partitioned=p::lower_physical_partitions(prepared,splits);
    std::vector<uint32_t> source_widths, selected_slots;
    const auto lowered=p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
        if (request.union_phase==p::UnionFragmentPhase::BranchProjection) {
            source_widths.push_back(request.inputs[0].source_columns.size());
            selected_slots.push_back(request.inputs[0].bindings[0].source_ordinal);
        }
        return fragment(request);
    });
    validate_plan(lowered.execution);
    check(lowered.traces.back().union_phase==p::UnionFragmentPhase::Concatenate,
        "Union final Stage trace lost normalized-input phase");
    check(source_widths==std::vector<uint32_t>({3,2,3}) && selected_slots==std::vector<uint32_t>({2,1,0}),
        "Union lost heterogeneous occurrence source widths or selected slots");
    const auto proof = expand_native_execution_regions_for_validation(lowered.execution);
    const auto &terminal=proof.stages.back();
    check(terminal.tasks.size()==5,"heterogeneous Union lost branch partitions");
    check(terminal.tasks[0].input_ports[0].read_group==std::optional<uint32_t>(3) &&
        terminal.tasks[2].input_ports[0].read_group==std::optional<uint32_t>(8) &&
        terminal.tasks[3].input_ports[0].read_group==std::optional<uint32_t>(11),
        "heterogeneous Union lost repeated branch coverage identity");
    check(terminal.tasks[0].inputs[0].producer->stage_id!=terminal.tasks[3].inputs[0].producer->stage_id,
        "different mappings of one producer reused a branch adapter");
}
void repeated_branch_contract() {
    auto prepared = p::prepare_physical_plan(union_plan(true));
    const p::OutputRef root{p::NodeId(3),0};
    auto partitioned = p::lower_physical_partitions(prepared,splits);
    check(partitioned.output(root).partitions==std::vector<uint32_t>({0,1,2,3}),"repeated Union branch was deduplicated");
    read_is(partitioned,root,3,0,7); read_is(partitioned,root,3,1,9);
    read_is(partitioned,root,8,2,7); read_is(partitioned,root,8,3,9);
    const auto lowered = p::lower_physical_stages(prepared,partitioned,fragment);
    const auto proof = expand_native_execution_regions_for_validation(lowered.execution);
    const auto &tasks = proof.stages.back().tasks;
    check(tasks.size()==4,"repeated Union branch lost tasks");
    for (size_t i=0;i<tasks.size();++i) {
        check(tasks[i].input_ports.size()==1 && tasks[i].input_ports[0].read_group==std::optional<uint32_t>(i<2?3:8),
            "repeated Union branch lost occurrence coverage group");
        check(tasks[i].inputs.size()==1 && tasks[i].inputs[0].producer,"repeated Union branch lost its producer");
        auto ref = *tasks[i].inputs[0].producer;
        bool found_source = false;
        // Validation expansion can insert a per-occurrence projection before
        // Union. Its task ID is local to the adapter, so follow the actual
        // producer edges back to the source split.
        for (size_t depth = 0; depth < proof.stages.size(); ++depth) {
            const auto parent = std::find_if(proof.stages.begin(), proof.stages.end(),
                [&](const auto &stage) { return stage.id == ref.stage_id; });
            check(parent != proof.stages.end(), "repeated Union branch refers to a missing producer stage");
            const auto part = std::find_if(parent->tasks.begin(), parent->tasks.end(),
                [&](const auto &task) { return task.id == ref.task_id; });
            check(part != parent->tasks.end(), "repeated Union branch refers to a missing producer task");
            check(part->inputs.size() == 1, "repeated Union branch producer chain must have exactly one input");
            if (!part->inputs[0].producer) {
                check(part->partition_id.value_or(part->id) == (i % 2 ? 9u : 7u),
                    "repeated Union branch changed logical producer partition");
                found_source = true;
                break;
            }
            ref = *part->inputs[0].producer;
        }
        check(found_source, "repeated Union branch did not reach its source split");
    }
}
void narrow_contract() {
    auto prepared = p::prepare_physical_plan(narrow_plan());
    const p::OutputRef root{p::NodeId(3),0};
    auto partitioned = p::lower_physical_partitions(prepared,splits);
    check(partitioned.output(root).partitions==std::vector<uint32_t>({7,9}),"ordinary Narrow partition identity changed");
    auto graph = partitioned.graph();
    graph.rdds.at(graph.outputs.at(root)).partitions={0,1};
    rejects([&]{p::validate_physical_rdd_graph(prepared,graph);},"ordinary Narrow domain was renumbered");
    rejects([&]{p::physical_partition_reads(graph,graph.outputs.at(root),0,0);},"ordinary Narrow read accepted absent parent partition");
    const auto lowered = p::lower_physical_stages(prepared,partitioned,fragment);
    auto plan = lowered.execution;
    check(!plan.stages.back().tasks[0].input_ports[0].read_group,"ordinary Narrow unexpectedly has a union coverage group");
    plan.stages.back().native_fragment->sources[0].schema[0].nullable=true;
    rejects([&]{validate_plan(plan);},"ordinary Narrow incorrectly permitted union nullability widening");
}
void public_result_contract() {
    auto draft = narrow_plan();
    const p::OutputRef root{p::NodeId(3),0};
    auto contract = draft.plan().result();
    contract.columns[0].nullable = true;
    contract.columns[0].name = "public_count";
    draft.set_result(contract);
    draft.plan().validate();
    check(!draft.plan().output(root).columns[0].nullable,
        "public result widening changed the internal nonnull proof");
    for (int mismatch=0;mismatch<4;++mismatch) {
        auto incompatible = draft.clone();
        auto changed = incompatible.plan().result();
        if (mismatch==0) changed.columns[0].type=duckdb::LogicalType::DOUBLE;
        if (mismatch==1) changed.columns[0].value=p::ValueId(99);
        if (mismatch==2) changed.columns[0].comparison.domain="another-domain";
        if (mismatch==3) changed.columns[0].role=p::ValueRole::HiddenKey;
        incompatible.set_result(std::move(changed));
        rejects([&]{incompatible.plan().validate();},"public result relaxed a non-nullability contract");
    }
    const auto prepared = p::prepare_physical_plan(std::move(draft));
    const auto partitioned = p::lower_physical_partitions(prepared,splits);
    size_t public_requests = 0, internal_requests = 0;
    const auto lowered = p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
        check(!request.node.outputs.front().columns[0].nullable,
            "result encoding changed internal physical output nullability");
        if (request.public_result) {
            ++public_requests;
            check(request.node.id==root.node && request.output_schema[0].nullable &&
                request.output_schema[0].name=="public_count",
                "terminal request omitted public nullability or alias");
            check(request.inputs.size()==1 && !request.inputs[0].schema[0].nullable,
                "terminal public widening changed its input Schema");
        } else {
            ++internal_requests;
            check(!request.output_schema[0].nullable,
                "public result widening leaked into an intermediate output");
        }
        return fragment(request);
    });
    check(public_requests==1 && internal_requests==1,"public result marker is not terminal-only");
    check(!prepared.plan().output(root).columns[0].nullable && prepared.plan().result().columns[0].nullable,
        "public and internal result contracts were merged");
    check(lowered.execution.stages.back().native_fragment->output_schema[0].nullable &&
        !lowered.execution.stages.back().native_fragment->sources[0].schema[0].nullable,
        "terminal fragment did not retain separate input and public output contracts");
    validate_plan(lowered.execution);

    p::DraftPhysicalPlan source_draft({p::PlanId(6),0},p::SessionId(6));
    source(source_draft,1,false,2); result(source_draft,{p::NodeId(1),0});
    auto source_result = source_draft.plan().result();
    source_result.columns[0].nullable=true; source_result.columns[0].name="public_source";
    source_draft.set_result(source_result);
    const auto source_prepared = p::prepare_physical_plan(std::move(source_draft));
    const auto source_partitioned = p::lower_physical_partitions(source_prepared,splits);
    const auto source_lowered = p::lower_physical_stages(source_prepared,source_partitioned,
        [&](const p::FragmentRequest &request) {
            check(request.source && request.public_result && request.output_schema[0].nullable &&
                request.output_schema[0].name=="public_source",
                "Source root did not use the public result boundary");
            auto encoded = fragment(request);
            check(!encoded.fragment.sources[0].schema[0].nullable,
                "Source root public widening changed the fixed input contract");
            return encoded;
        });
    validate_plan(source_lowered.execution);

    p::DraftPhysicalPlan nullable_draft({p::PlanId(7),0},p::SessionId(7));
    source(nullable_draft,1,true,2); result(nullable_draft,{p::NodeId(1),0});
    auto narrowed = nullable_draft.plan().result(); narrowed.columns[0].nullable=false;
    nullable_draft.set_result(std::move(narrowed));
    rejects([&]{nullable_draft.plan().validate();},"public result accepted unproved nullable narrowing");
}
p::DraftPhysicalPlan mapped_columns_plan(bool public_subset) {
    p::DraftPhysicalPlan draft({p::PlanId(8),0},p::SessionId(8));
    auto fields = columns(11,false);
    fields[0].name = "number";
    fields.push_back({p::ValueId(12),"label",duckdb::LogicalType::VARCHAR,true,p::ValueRole::Business,
        {"contract:VARCHAR","",false,false}});
    fields.push_back({p::ValueId(13),"measure",duckdb::LogicalType::DOUBLE,false,p::ValueRole::Business,
        {"contract:DOUBLE","",false,true}});
    p::FixedSource fixed;
    fixed.id=p::SourceId(1); fixed.identity="mapped-column-source"; fixed.columns=fields;
    fixed.ranges={{"/contract-only/mapped-first.parquet",{}},{"/contract-only/mapped-second.parquet",{}}};
    draft.add_source(std::move(fixed));
    p::NodeDescription source_node{p::NodeId(1),{},{{0,p::DatasetId(1),fields}},{},{}};
    draft.add_node(std::make_unique<p::SourceNode>(source_node,p::SourceSpec{p::SourceId(1)}));
    p::InputPort input;
    input.port=0; input.producer={p::NodeId(1),0}; input.columns={fields[2],fields[0]};
    input.bindings={{2,0,p::ValueId(13)},{0,1,p::ValueId(11)}};
    const p::RegionRef region{p::SessionId(8),p::RegionId(1)};
    p::NodeDescription node{p::NodeId(3),{input},{{0,p::DatasetId(3),input.columns}},{region},{}};
    p::LocalRegionSpec spec; spec.steps={{p::LocalStepKind::Project,region}};
    draft.add_node(std::make_unique<p::PartitionLocalNode>(node,spec));
    p::ResultContract contract;
    contract.root={p::NodeId(3),0};
    contract.columns={fields[0]}; contract.columns[0].name="public_number";
    contract.columns[0].nullable=true;
    contract.bindings={{1,0,p::ValueId(11)}};
    if (!public_subset) {
        contract.columns.push_back(fields[2]); contract.columns[1].name="public_measure";
        contract.bindings.push_back({0,1,p::ValueId(13)});
    }
    draft.set_result(std::move(contract));
    return draft;
}
void mapped_columns_contract() {
    for (const bool public_subset : {false,true}) {
        auto draft=mapped_columns_plan(public_subset);
        draft.plan().validate();
        for (int mismatch=0;mismatch<4;++mismatch) {
            rejects([&] {
                auto invalid=draft.clone();
                const auto &node=dynamic_cast<const p::PartitionLocalNode &>(invalid.plan().node(p::NodeId(3)));
                auto description=node.description();
                auto &input=description.inputs[0];
                if (mismatch==0) input.bindings.pop_back();
                if (mismatch==1) input.bindings[0].value=p::ValueId(99);
                if (mismatch==2) input.columns[1].type=duckdb::LogicalType::DOUBLE;
                if (mismatch==3) input.bindings[0].source_ordinal=5;
                std::vector<p::PhysicalNodePtr> replacements;
                replacements.push_back(std::make_unique<p::PartitionLocalNode>(description,node.parameters()));
                invalid.replace_nodes(std::move(replacements));
            },"mapped input accepted an incomplete or incompatible binding");
        }
        const auto prepared=p::prepare_physical_plan(std::move(draft));
        const auto partitioned=p::lower_physical_partitions(prepared,splits);
        bool checked=false;
        const auto lowered=p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
            if (request.node.id==p::NodeId(3)) {
                checked=true;
                const auto &input=request.inputs.at(0);
                check(input.schema.size()==3 && input.source_columns.size()==3 && input.columns.size()==2,
                    "consumer projection replaced the full producer file Schema");
                check(input.schema[0].type.kind==StorageTypeId::BigInt && input.schema[1].type.kind==StorageTypeId::Varchar &&
                    input.schema[2].type.kind==StorageTypeId::Double,
                    "mapped input changed producer file column order");
                check(input.bindings.size()==2 && input.bindings[0].source_ordinal==2 &&
                    input.bindings[0].target_ordinal==0 && input.bindings[1].source_ordinal==0 &&
                    input.bindings[1].target_ordinal==1,
                    "consumer slot subset/permutation was not carried to encoding");
                check(input.columns[0].value==p::ValueId(13) && input.columns[1].value==p::ValueId(11),
                    "consumer target slots lost their ValueIds");
                const size_t width=public_subset?1:2;
                check(request.public_result && request.output_schema.size()==width && request.result_bindings.size()==width,
                    "public result subset/permutation was not carried to encoding");
                check(request.result_bindings[0].source_ordinal==1 && request.result_bindings[0].target_ordinal==0 &&
                    request.output_schema[0].type.kind==StorageTypeId::BigInt && request.output_schema[0].nullable &&
                    request.output_schema[0].name=="public_number",
                    "public first slot did not select and safely widen its internal source");
                if (!public_subset)
                    check(request.result_bindings[1].source_ordinal==0 && request.result_bindings[1].target_ordinal==1 &&
                        request.output_schema[1].type.kind==StorageTypeId::Double && !request.output_schema[1].nullable &&
                        request.output_schema[1].name=="public_measure",
                        "public result permutation changed its second source contract");
            }
            return fragment(request);
        });
        check(checked,"mapped consumer was never encoded");
        validate_plan(lowered.execution);
        const auto &terminal=*lowered.execution.stages.back().native_fragment;
        check(terminal.sources[0].schema.size()==3 && terminal.output_schema.size()==(public_subset?1u:2u),
            "terminal fragment confused producer storage width and public result width");
        check(!prepared.plan().output({p::NodeId(3),0}).columns[1].nullable,
            "public mapping overwrote an internal nonnull proof");
    }
}
void mapped_exchange_writer_contract() {
    for (const bool subset : {false,true}) {
        auto draft=mapped_columns_plan(false);
        const auto &local=dynamic_cast<const p::PartitionLocalNode &>(draft.plan().node(p::NodeId(3)));
        auto description=local.description();
        auto mapping=description.inputs.front();
        if (!subset) {
            const auto &fields=draft.plan().output({p::NodeId(1),0}).columns;
            mapping.columns.push_back(fields[1]);
            mapping.bindings.push_back({1,2,fields[1].value});
        }
        p::NodeDescription exchange{p::NodeId(2),{mapping},
            {{0,p::DatasetId(2),mapping.columns}},{},{}};
        p::ExchangeSpec spec; spec.mode=p::ExchangeMode::Gather; spec.buckets=1;
        draft.add_node(std::make_unique<p::ExchangeNode>(exchange,spec));
        description.inputs.front().producer={p::NodeId(2),0};
        description.inputs.front().columns=mapping.columns;
        description.inputs.front().bindings.clear();
        for (size_t i=0;i<mapping.columns.size();++i)
            description.inputs.front().bindings.push_back({static_cast<uint32_t>(i),
                static_cast<uint32_t>(i),mapping.columns[i].value});
        std::vector<p::PhysicalNodePtr> replacements;
        replacements.push_back(std::make_unique<p::PartitionLocalNode>(description,local.parameters()));
        draft.replace_nodes(std::move(replacements));
        const auto prepared=p::prepare_physical_plan(std::move(draft));
        const auto partitioned=p::lower_physical_partitions(prepared,splits);
        bool mapped=false;
        const auto lowered=p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
            if (request.node.id==p::NodeId(2)) {
                mapped=true;
                const auto &input=request.inputs.at(0);
                check(input.schema.size()==3 && input.columns.size()==(subset?2u:3u),
                    "Exchange writer confused producer storage and selected slots");
                check(input.bindings.size()==input.columns.size() &&
                    input.bindings[0].source_ordinal==2 && input.bindings[0].target_ordinal==0 &&
                    input.bindings[1].source_ordinal==0 && input.bindings[1].target_ordinal==1,
                    "Exchange writer discarded its input projection/permutation");
                if (!subset)
                    check(input.bindings[2].source_ordinal==1 && input.bindings[2].target_ordinal==2,
                        "Exchange writer lost the remaining permuted column");
            }
            return fragment(request);
        });
        validate_plan(lowered.execution);
        const auto producer=std::find_if(lowered.traces.begin(),lowered.traces.end(),
            [](const auto &trace) { return trace.node==p::NodeId(1); });
        const auto sink=std::find_if(lowered.traces.begin(),lowered.traces.end(),
            [](const auto &trace) { return trace.node==p::NodeId(2); });
        check(mapped && producer!=lowered.traces.end() && sink!=lowered.traces.end() &&
            producer->computation!=sink->computation,
            "Exchange projection/permutation did not retain its computation");
    }
}
void window_tuple_contract() {
    auto fields=columns(1,true);auto second=fields.front();second.value=p::ValueId(2);second.type=duckdb::LogicalType::VARCHAR;
    fields.push_back(second);
    const p::RegionRef region{p::SessionId(1),p::RegionId(1)};
    p::InputPort port;port.producer={p::NodeId(1),0};port.domain=p::ConsumptionDomain::CoPartitioned;
    port.columns=fields;port.bindings={{0,0,fields[0].value},{1,1,fields[1].value}};
    p::NodeDescription description{p::NodeId(3),{port},{{0,p::DatasetId(3),fields}},{region},{}};
    p::WindowSpec spec;spec.functions=region;spec.buckets=3;
    for(uint32_t i=0;i<2;++i)spec.partition_keys.push_back({port.producer,i,fields[i].value});
    spec.hash=p::HashContract{"v2.0.0","duckdb_hash","unsigned_hash_modulo",{fields[0].type,fields[1].type},{fields[0].comparison,fields[1].comparison}};
    p::WindowNode node(description,spec);
    check(p::ordinary_hash_window(node),"ordinary Window lost output reuse eligibility");
    auto private_desc=description;auto state=fields.front();state.value=p::ValueId(99);state.role=p::ValueRole::AggregateState;
    private_desc.inputs.front().columns.push_back(state);private_desc.inputs.front().bindings.push_back({2,2,state.value});
    private_desc.outputs.front().columns.push_back(state);
    p::WindowNode private_node(private_desc,spec);
    check(!p::ordinary_hash_window(private_node),"private state Window obtained ordinary output reuse grant");
    const auto requirement=node.required_inputs().front().distribution;
    check(requirement.keys.size()==2 && requirement.hash->key_types.size()==2,"Window discarded a tuple routing key");
    p::OutputProperties input;input.partitioning.kind=p::PartitioningKind::Hash;input.partitioning.partitions=3;
    input.partitioning.keys=spec.partition_keys;input.partitioning.hash=spec.hash;
    const auto inherited=node.derive_output_properties({{0,input}}).at(0);
    check(inherited.partitioning.keys.size()==2 && inherited.partitioning.keys.front().output==p::OutputRef{p::NodeId(3),0} &&
        inherited.ordering.keys.empty(),"Window erased Hash tuple or invented materialized ordering");
    auto hidden=description;hidden.outputs.front().columns.pop_back();
    p::WindowNode hidden_node(hidden,spec);
    check(hidden_node.derive_output_properties({{0,input}}).at(0).partitioning.kind==p::PartitioningKind::Unknown,
        "Window retained a partially visible tuple");
    input.partitioning.keys.resize(1);input.partitioning.hash->key_types.resize(1);input.partitioning.hash->comparisons.resize(1);
    rejects([&]{(void)node.derive_output_properties({{0,input}});},"Window tuple accepted prefix-only distribution");
    // Non-prefix actual route: G=(VARCHAR,BIGINT), R=(BIGINT).
    auto subset=spec;std::reverse(subset.partition_keys.begin(),subset.partition_keys.end());
    subset.hash=input.partitioning.hash;subset.routing_keys=input.partitioning.keys;
    p::WindowNode subset_node(description,subset);
    check(subset_node.required_inputs().front().distribution.keys.size()==1 &&
        subset_node.required_inputs().front().distribution.keys[0].ordinal==0 &&
        subset_node.parameters().partition_keys[0].ordinal==1,
        "Window confused complete logical group and actual non-prefix route");
    const auto subset_output=subset_node.derive_output_properties({{0,input}}).at(0);
    check(subset_output.partitioning.keys.size()==1 && subset_output.partitioning.hash->key_types.size()==1,
        "Window invented a full logical Hash guarantee");
    auto malformed=subset;malformed.routing_keys=p::PhysicalKey{};
    rejects([&]{p::WindowNode bad(description,malformed);},"empty explicit Window route accepted");
    malformed=subset;malformed.partition_keys.resize(1);
    rejects([&]{p::WindowNode bad(description,malformed);},"Window route outside logical group accepted");
    malformed=subset;malformed.hash.reset();malformed.buckets=1;
    rejects([&]{p::WindowNode bad(description,malformed);},"Single Window accepted fake Hash routing");
    malformed=subset;malformed.routing_keys->front().ordinal=1;
    rejects([&]{p::WindowNode bad(description,malformed);},"Window route changed physical occurrence");
    malformed=subset;malformed.routing_keys.reset();
    rejects([&]{p::WindowNode bad(description,malformed);},"absent routing keys silently inferred a non-prefix route");
    check(!p::same_region_computation(node,subset_node),"frozen Window ignored routing keys");
    p::DistinctSpec distinct;distinct.comparison=region;distinct.buckets=3;
    distinct.keys=spec.partition_keys;distinct.hash=spec.hash;
    p::DistinctNode distinct_node(description,distinct);
    check(distinct_node.required_inputs().front().distribution.keys.size()==2,"Distinct discarded a tuple routing key");
    rejects([&]{(void)distinct_node.derive_output_properties({{0,input}});},"Distinct tuple accepted prefix-only distribution");
    input.partitioning.keys=distinct.keys;input.partitioning.hash=distinct.hash;
    check(distinct_node.derive_output_properties({{0,input}}).at(0).partitioning.keys.size()==2,"Distinct erased existing tuple Hash");
    p::OrderedDistinctSpec ordered;ordered.computation=region;ordered.buckets=3;
    ordered.keys=distinct.keys;ordered.hash=distinct.hash;
    p::OrderedDistinctNode ordered_node(description,ordered);
    check(ordered_node.required_inputs().front().distribution.keys.size()==2,"DISTINCT ON discarded a tuple routing key");
    (void)ordered_node.derive_output_properties({{0,input}});
    input.partitioning.keys.resize(1);input.partitioning.hash->key_types.resize(1);input.partitioning.hash->comparisons.resize(1);
    rejects([&]{(void)ordered_node.derive_output_properties({{0,input}});},"DISTINCT ON accepted prefix-only distribution");
}

void set_tuple_contract() {
    auto left=columns(1,true),right=columns(3,true);
    auto second=left[0];second.value=p::ValueId(2);second.type=duckdb::LogicalType::VARCHAR;left.push_back(second);
    second=right[0];second.value=p::ValueId(4);second.type=duckdb::LogicalType::VARCHAR;right.push_back(second);
    p::InputPort a;a.producer={p::NodeId(1),0};a.columns=left;a.bindings={{0,0,left[0].value},{1,1,left[1].value}};a.domain=p::ConsumptionDomain::CoPartitioned;
    auto b=a;b.port=1;b.producer={p::NodeId(2),0};b.columns=right;b.bindings={{0,0,right[0].value},{1,1,right[1].value}};
    const p::RegionRef region{p::SessionId(1),p::RegionId(1)};
    p::NodeDescription description{p::NodeId(4),{a,b},{{0,p::DatasetId(4),left}},{region},{}};
    p::SetSpec spec;spec.comparison=region;spec.buckets=3;
    for(const auto &input:description.inputs)for(uint32_t i=0;i<2;++i)spec.keys.push_back({input.producer,i,input.columns[i].value});
    spec.hash=p::HashContract{"v2.0.0","duckdb_hash","unsigned_hash_modulo",{left[0].type,left[1].type},{left[0].comparison,left[1].comparison}};
    p::SetOperationNode node(description,spec);const auto demands=node.required_inputs();
    check(demands.size()==2 && demands[0].distribution.keys.size()==2 && demands[1].distribution.keys.size()==2,"Set lost a routing tuple side");
    p::ChildProperties children;
    for(uint32_t side=0;side<2;++side) {
        p::OutputProperties input;input.partitioning.kind=p::PartitioningKind::Hash;input.partitioning.partitions=3;
        input.partitioning.keys=p::set_routing_keys(spec,side);input.partitioning.hash=spec.hash;children.emplace(side,input);
    }
    const auto layout=node.derive_output_properties(children).at(0).partitioning;
    check(layout.keys.size()==2 && layout.keys.front().output==p::OutputRef{p::NodeId(4),0},"Set erased left tuple Hash");
    auto renamed=description;renamed.outputs.front().columns[0].value=p::ValueId(101);renamed.outputs.front().columns[1].value=p::ValueId(102);
    p::SetOperationNode renamed_node(renamed,spec);
    const auto rebound=renamed_node.derive_output_properties(children).at(0).partitioning;
    check(rebound.keys.size()==2 && rebound.keys[0].value==p::ValueId(101) && rebound.keys[1].value==p::ValueId(102),
        "Set mapped output by obsolete input ValueId instead of corresponding position");
    auto incompatible_buckets = children;
    incompatible_buckets.at(1).partitioning.partitions = 4;
    rejects([&] { (void)p::derive_prepared_output_properties(node, incompatible_buckets); },
        "Set preparation accepted the right tuple in a different bucket domain");
    children.at(1).partitioning.keys.resize(1);children.at(1).partitioning.hash->key_types.resize(1);children.at(1).partitioning.hash->comparisons.resize(1);
    rejects([&]{(void)node.derive_output_properties(children);},"Set accepted a right-side tuple prefix");
    spec.keys.back().ordinal=0;rejects([&]{p::SetOperationNode bad(description,spec);},"Set accepted mismatched tuple positions");
    for(bool left_nonnull:{false,true})for(bool right_nonnull:{false,true})for(auto mode:{p::SetMode::Except,p::SetMode::Intersect}) {
        auto declared=description;declared.inputs[0].columns[0].nullable=!left_nonnull;declared.inputs[1].columns[0].nullable=!right_nonnull;
        declared.outputs[0].columns[0].nullable=false;auto selected=node.parameters();selected.mode=mode;
        const bool proved=mode==p::SetMode::Except?left_nonnull:left_nonnull || right_nonnull;
        if(proved){p::SetOperationNode valid(declared,selected);}
        else rejects([&]{p::SetOperationNode invalid(declared,selected);},"Set accepted an unproved NOT NULL output");
    }

}

void aggregate_retained_hash_contract() {
    const auto fields=columns(1,true);
    p::HashContract hash{"v2.0.0","duckdb_hash","unsigned_hash_modulo",{fields[0].type},{fields[0].comparison}};
    p::OutputProperties input;input.partitioning.kind=p::PartitioningKind::Hash;
    input.partitioning.partitions=3;input.partitioning.hash=hash;
    input.partitioning.keys={{{p::NodeId(1),0},0,fields[0].value}};
    const p::RegionRef region{p::SessionId(1),p::RegionId(1)};
    p::InputPort port;port.producer={p::NodeId(1),0};port.columns=fields;port.bindings={{0,0,fields[0].value}};
    p::NodeDescription description{p::NodeId(3),{port},{{0,p::DatasetId(3),fields}},{region},{}};
    p::AggregateSpec spec;spec.computation=region;spec.groups=input.partitioning.keys;spec.hash=hash;spec.buckets=3;
    p::CompleteAggregateNode complete(description,spec);
    auto result=complete.derive_output_properties({{0,input}}).at(0);
    check(result.partitioning.kind==p::PartitioningKind::Hash && result.partitioning.partitions==3 &&
        result.partitioning.keys.front().output==p::OutputRef{p::NodeId(3),0},"complete aggregate lost existing Hash");
    p::PartialAggregateNode partial(description,spec);
    check(partial.derive_output_properties({{0,input}}).at(0).partitioning.kind==p::PartitioningKind::Hash,"partial aggregate lost existing Hash");
    auto tuple_description=description;auto tuple_spec=spec;auto tuple_input=input;
    const auto extra=columns(2,true).front();
    tuple_description.inputs.front().columns.push_back(extra);tuple_description.inputs.front().bindings.push_back({1,1,extra.value});
    tuple_description.outputs.front().columns.push_back(extra);
    tuple_spec.groups.push_back({port.producer,1,extra.value});
    tuple_spec.hash->key_types.push_back(extra.type);tuple_spec.hash->comparisons.push_back(extra.comparison);
    tuple_input.partitioning.keys=tuple_spec.groups;tuple_input.partitioning.hash=tuple_spec.hash;
    p::CompleteAggregateNode tuple_complete(tuple_description,tuple_spec);
    p::PartialAggregateNode tuple_partial(tuple_description,tuple_spec);
    check(tuple_complete.derive_output_properties({{0,tuple_input}}).at(0).partitioning.keys.size()==2 &&
        tuple_partial.derive_output_properties({{0,tuple_input}}).at(0).partitioning.keys.size()==2,"aggregate erased existing tuple Hash");
    auto swapped=tuple_input;std::swap(swapped.partitioning.keys[0],swapped.partitioning.keys[1]);
    check(tuple_partial.derive_output_properties({{0,swapped}}).at(0).partitioning.kind==p::PartitioningKind::Unknown,
        "partial aggregate treated reordered tuple as the original Hash");
    auto hidden_tuple=tuple_description;hidden_tuple.outputs.front().columns.pop_back();
    p::CompleteAggregateNode hidden_groups(hidden_tuple,tuple_spec);
    check(hidden_groups.derive_output_properties({{0,tuple_input}}).at(0).partitioning.kind==p::PartitioningKind::Unknown,
        "aggregate retained a partially visible tuple");
    auto subset=tuple_spec;std::reverse(subset.groups.begin(),subset.groups.end());
    subset.hash=hash;subset.routing_keys=spec.groups;
    p::CompleteAggregateNode subset_complete(tuple_description,subset);
    rejects([&] { p::PartialAggregateNode wrong_order(tuple_description, subset); },
        "local grouping accepted an output order different from its grouping keys");
    auto subset_partial_description = tuple_description;
    auto &partial_columns = subset_partial_description.outputs.front().columns;
    std::swap(partial_columns[0], partial_columns[1]);
    p::PartialAggregateNode subset_partial(subset_partial_description, subset);
    check(subset_complete.required_inputs()[0].distribution.keys.size()==1 && subset_complete.parameters().groups[0].ordinal==1,
        "aggregate confused full ordered groups and a non-prefix actual route");
    check(subset_complete.derive_output_properties({{0,input}}).at(0).partitioning.keys.size()==1 &&
        subset_partial.derive_output_properties({{0,input}}).at(0).partitioning.hash->key_types.size()==1,
        "aggregate invented full-group Hash after inheriting a subset route");
    auto absent=subset;absent.routing_keys.reset();
    rejects([&]{p::CompleteAggregateNode bad(tuple_description,absent);},"legacy aggregate guessed a non-prefix route");
    auto malformed=subset;malformed.routing_keys=p::PhysicalKey{};
    rejects([&]{p::CompleteAggregateNode bad(tuple_description,malformed);},"aggregate accepted empty explicit route");
    malformed=subset;malformed.groups.resize(1);
    rejects([&]{p::CompleteAggregateNode bad(tuple_description,malformed);},"aggregate accepted route outside groups");
    malformed=subset;malformed.routing_keys->front().value=p::ValueId(12345);
    rejects([&]{p::CompleteAggregateNode bad(tuple_description,malformed);},"aggregate accepted forged route identity");
    malformed=subset;malformed.hash.reset();malformed.buckets=1;
    rejects([&]{p::CompleteAggregateNode bad(tuple_description,malformed);},"Single aggregate accepted fake route");
    auto single_groups=tuple_spec;single_groups.hash.reset();single_groups.buckets=1;
    auto single_desc=tuple_description;single_desc.inputs.front().domain=p::ConsumptionDomain::Complete;
    p::CompleteAggregateNode grouped_single(single_desc,single_groups);
    p::OutputProperties complete_input;complete_input.partitioning.kind=p::PartitioningKind::Single;complete_input.partitioning.partitions=1;
    check(grouped_single.derive_output_properties({{0,complete_input}}).at(0).partitioning.kind==p::PartitioningKind::Single,
        "grouped Complete must accept actual Single without manufacturing Hash");
    rejects([&]{(void)grouped_single.derive_output_properties({{0,input}});},"grouped Single Complete accepted multiple buckets");
    check(!p::same_region_computation(tuple_complete,subset_complete),"frozen aggregate ignored actual routing facts");
    auto repeated = input;
    repeated.partitioning.keys.push_back(repeated.partitioning.keys.front());
    repeated.partitioning.hash->key_types.push_back(fields[0].type);
    repeated.partitioning.hash->comparisons.push_back(fields[0].comparison);
    const auto retained = partial.derive_output_properties({{0,repeated}}).at(0);
    check(retained.partitioning.keys.size() == 2 && retained.partitioning.hash &&
        p::same_hash_contract(*retained.partitioning.hash,*repeated.partitioning.hash),
        "grouping by k rewrote actual Hash(k,k) bucket routing");
    p::DistributionRequirement clustered;
    clustered.kind = p::DistributionKind::Clustered; clustered.partitions = 3;
    clustered.keys = {retained.partitioning.keys.front()}; clustered.hash = retained.partitioning.hash;
    check(!p::distribution_satisfies(retained,clustered), "exact Hash matching accepted a tuple prefix");
    clustered.key_match = p::KeyMatch::RepeatedSingleKey;
    check(p::distribution_satisfies(retained,clustered), "Hash(k,k) did not prove complete k groups");
    auto incompatible = clustered; incompatible.partitions = 4;
    check(!p::distribution_satisfies(retained,incompatible), "repeated-key proof ignored bucket count");
    incompatible = clustered; incompatible.hash = hash;
    check(!p::distribution_satisfies(retained,incompatible), "repeated-key proof substituted Hash(k) routing");
    auto mixed = retained; mixed.partitioning.keys[1].value = extra.value;
    check(!p::distribution_satisfies(mixed,clustered), "Hash(k,v) falsely proved complete k groups");
    mixed = retained; mixed.partitioning.bucket_groups = {{0,{0,1}}};
    check(!p::distribution_satisfies(mixed,clustered), "repeated-key proof admitted an unproved AQE bucket mapping");
    auto state = fields[0]; state.value = p::ValueId(99); state.role = p::ValueRole::AggregateState;
    auto final_description = description; final_description.id = p::NodeId(5);
    final_description.inputs[0].producer = {p::NodeId(3),0};
    final_description.inputs[0].domain = p::ConsumptionDomain::CoPartitioned;
    final_description.inputs[0].columns.push_back(state);
    final_description.inputs[0].bindings.push_back({1,1,state.value});
    final_description.outputs[0].dataset = p::DatasetId(5);
    auto final_spec = spec; final_spec.groups = clustered.keys; final_spec.hash = clustered.hash;
    final_spec.states = {{"v2.0.0","count","native_state",{fields[0].type},{state}}};
    p::FinalAggregateNode final(final_description,final_spec);
    check(p::physical_input_requirements(final)[0].distribution.key_match == p::KeyMatch::RepeatedSingleKey,
        "Final did not select repeated-key completeness proof");
    check(final.derive_output_properties({{0,retained}}).at(0).partitioning.keys.size() == 2,
        "Final changed actual repeated-key routing");
    final_spec.buckets = 1; final_spec.hash.reset();
    final_description.inputs[0].domain = p::ConsumptionDomain::Complete;
    p::FinalAggregateNode single_final(final_description,final_spec);
    p::OutputProperties single_input; single_input.partitioning.kind = p::PartitioningKind::Single;
    single_input.partitioning.partitions = 1;
    check(single_final.derive_output_properties({{0,single_input}}).at(0).partitioning.kind == p::PartitioningKind::Single,
        "grouped Single Final demanded nonexistent Hash routing");
    rejects([&]{(void)single_final.derive_output_properties({{0,retained}});},
        "grouped Single Final accepted a multi-bucket input without a Hash contract");
    auto different_count=input;different_count.partitioning.partitions=4;
    check(partial.derive_output_properties({{0,different_count}}).at(0).partitioning.partitions==4,"aggregate rewrote actual bucket count");
    auto different_hash=input;different_hash.partitioning.hash->algorithm="another_hash";
    rejects([&]{(void)complete.derive_output_properties({{0,different_hash}});},"aggregate ignored incompatible Hash contract");
    p::OutputProperties unknown;
    check(partial.derive_output_properties({{0,unknown}}).at(0).partitioning.kind==p::PartitioningKind::Unknown,"partial aggregate manufactured Hash");
    auto grouped=input;grouped.partitioning.bucket_groups={{0,{0,1}}};
    check(partial.derive_output_properties({{0,grouped}}).at(0).partitioning.kind==p::PartitioningKind::Unknown,"aggregate accepted grouped bucket reuse");
    auto changed=description;changed.outputs.front().columns.front().value=p::ValueId(99);
    p::CompleteAggregateNode missing(changed,spec);
    check(missing.derive_output_properties({{0,input}}).at(0).partitioning.kind==p::PartitioningKind::Unknown,"aggregate retained deleted key");
    changed=description;changed.outputs.front().columns.front().comparison.collation="different";
    p::CompleteAggregateNode comparison(changed,spec);
    check(comparison.derive_output_properties({{0,input}}).at(0).partitioning.kind==p::PartitioningKind::Unknown,"aggregate retained changed comparison");
}

void retained_hash_contract() {
    const auto fields = columns(1,true);
    p::HashContract hash{"v2.0.0","duckdb_hash","unsigned_hash_modulo",
        {fields[0].type},{fields[0].comparison}};
    p::OutputProperties input;
    input.partitioning.kind=p::PartitioningKind::Hash;
    input.partitioning.partitions=3; input.partitioning.hash=hash;
    input.partitioning.keys={{{p::NodeId(1),0},0,p::ValueId(1)}};
    auto other=input.partitioning; other.keys[0].value=p::ValueId(2);
    input.proven_alternatives={other};
    const p::RegionRef region{p::SessionId(1),p::RegionId(1)};
    auto retained=columns(2,true); retained[0].name="renamed";
    p::InputPort port;port.port=0;port.producer={p::NodeId(1),0};
    port.columns={fields[0],columns(2,true)[0]};port.bindings={{0,0,p::ValueId(1)},{1,1,p::ValueId(2)}};
    p::NodeDescription description{p::NodeId(3),{port},{{0,p::DatasetId(3),retained}},{region},{}};
    auto sorted=description;sorted.outputs.front().columns=port.columns;
    p::OrderSpec sort_spec{{{{port.producer,0,p::ValueId(1)},false,false,fields[0].comparison}},p::OrderScope::PartitionLocal};
    p::SortNode local_sort(sorted,sort_spec);
    const auto sorted_properties=local_sort.derive_output_properties({{0,input}}).at(0);
    check(sorted_properties.partitioning.kind==p::PartitioningKind::Hash && sorted_properties.partitioning.partitions==3 &&
        sorted_properties.partitioning.keys.front().value==p::ValueId(1),"local Sort erased an established Hash domain");
    p::LocalRegionSpec spec;spec.steps={{p::LocalStepKind::Project,region}};
    p::PartitionLocalNode project(description,spec);
    auto output=project.derive_output_properties({{0,input}}).at(0);
    check(output.partitioning.keys.size()==1 && output.partitioning.keys[0].value==p::ValueId(2),
        "Project lost a retained alternative when the primary key was dropped");
    spec.steps={{p::LocalStepKind::Filter,region}};
    p::PartitionLocalNode filter(description,spec);
    check(filter.derive_output_properties({{0,input}}).at(0).partitioning.keys[0].value==p::ValueId(2),
        "Filter lost direct Hash key");
    p::DistributionRequirement requirement;requirement.kind=p::DistributionKind::Clustered;
    requirement.keys=other.keys;requirement.hash=hash;requirement.partitions=3;
    requirement.key_match=p::KeyMatch::ProvenSingleKeyAlternative;
    check(p::distribution_satisfies(input,requirement),"single-key alternative not considered");
    requirement.key_match=p::KeyMatch::Exact;
    check(!p::distribution_satisfies(input,requirement),"exact matching used an alternative");
    requirement.key_match=p::KeyMatch::ProvenSingleKeyAlternative;requirement.partitions=4;
    check(!p::distribution_satisfies(input,requirement),"alternative ignored bucket count");
    requirement.partitions=3;requirement.hash->algorithm="another_hash";
    check(!p::distribution_satisfies(input,requirement),"alternative ignored hash contract");
    requirement.hash=hash;requirement.keys.push_back(input.partitioning.keys[0]);
    check(!p::distribution_satisfies(input,requirement),"alternatives became composite keys");
    description.outputs[0].columns=columns(4,true);
    p::PartitionLocalNode computed(description,spec);
    check(computed.derive_output_properties({{0,input}}).at(0).partitioning.kind==p::PartitioningKind::Unknown,
        "computed or dropped key retained Hash");
    description.outputs[0].columns=retained;
    input.partitioning.bucket_groups={{0,{0,1}}}; input.proven_alternatives.clear();
    p::PartitionLocalNode mapped(description,spec);
    check(mapped.derive_output_properties({{0,input}}).at(0).partitioning.kind==p::PartitioningKind::Unknown,
        "AQE mapping retained ordinary modulo guarantee");
}
void composite_join_properties_contract() {
    const p::RegionRef region{p::SessionId(1),p::RegionId(1)};
    auto left=columns(1,true),right=columns(3,true);
    left.push_back(columns(2,true)[0]);right.push_back(columns(4,true)[0]);
    left[1].type=right[1].type=duckdb::LogicalType::DOUBLE;
    left[1].comparison.domain=right[1].comparison.domain="contract:DOUBLE";
    left[1].comparison.nans_equal=right[1].comparison.nans_equal=true;
    p::InputPort l;l.port=0;l.producer={p::NodeId(1),0};l.columns=left;
    l.bindings={{0,0,left[0].value},{1,1,left[1].value}};l.domain=p::ConsumptionDomain::CoPartitioned;
    auto r=l;r.port=1;r.producer={p::NodeId(2),0};r.columns=right;
    r.bindings={{0,0,right[0].value},{1,1,right[1].value}};
    p::JoinSpec spec;spec.type=p::JoinType::Left;spec.predicate=region;spec.buckets=3;
    spec.hash={"v2.0.0","duckdb_hash","unsigned_hash_modulo",
        {left[0].type,left[1].type},{left[0].comparison,left[1].comparison}};
    for(uint32_t i=0;i<2;++i)spec.keys.push_back({{l.producer,i,left[i].value},{r.producer,i,right[i].value},p::EqualityMode::Ordinary});
    p::NodeDescription desc{p::NodeId(3),{l,r},{{0,p::DatasetId(3),left}},{region},{}};
    p::HashPartitionedJoinNode node(desc,spec);
    p::ChildProperties children;
    for(const auto &input:desc.inputs) {
        auto &layout=children[input.port].partitioning;layout.kind=p::PartitioningKind::Hash;
        layout.partitions=3;layout.hash=spec.hash;
        for(uint32_t i=0;i<2;++i)layout.keys.push_back({input.producer,i,input.columns[i].value});
    }
    const auto requirements=node.required_inputs();
    check(requirements[0].distribution.keys.size()==2 && requirements[0].distribution.key_match==p::KeyMatch::Exact,
        "composite Join used single-key alternative requirement");
    const auto properties=node.derive_output_properties(children).at(0);
    check(properties.partitioning.keys.size()==2 && properties.partitioning.keys[1].value==left[1].value,
        "composite Join lost preserved-side tuple facts");
    auto local_input=l;local_input.producer={p::NodeId(3),0};local_input.domain=p::ConsumptionDomain::PerPartition;
    p::NodeDescription local_desc{p::NodeId(4),{local_input},{{0,p::DatasetId(4),left}},{region},{}};
    for(auto kind:{p::LocalStepKind::Filter,p::LocalStepKind::Project}) {
        p::LocalRegionSpec local_spec;local_spec.steps={{kind,region}};
        p::PartitionLocalNode local(local_desc,local_spec);
        check(local.derive_output_properties({{0,properties}}).at(0).partitioning.keys.size()==2,
            "local region erased retained tuple");
        auto hidden_desc=local_desc;hidden_desc.outputs.front().columns.pop_back();
        p::PartitionLocalNode hidden_local(hidden_desc,local_spec);
        check(hidden_local.derive_output_properties({{0,properties}}).at(0).partitioning.kind==p::PartitioningKind::Unknown,
            "partial tuple retained complete Hash proof");
    }
    auto bad=children;std::swap(bad[1].partitioning.keys[0],bad[1].partitioning.keys[1]);
    rejects([&]{node.derive_output_properties(bad);},"composite Join accepted permuted right tuple");
    bad=children;bad[1].partitioning.partitions=4;
    rejects([&]{node.derive_output_properties(bad);},"composite Join accepted mismatched bucket counts");
    bad=children;
    bad[1].partitioning.hash->comparisons[1].nans_equal=false;
    check(!p::distribution_satisfies(bad[1],requirements[1].distribution),
        "right input reused a Hash layout with different NaN equality");
    rejects([&]{node.derive_output_properties(bad);},"composite Join accepted different NaN equality on its right key");
    desc.outputs[0].columns.pop_back();p::HashPartitionedJoinNode hidden(desc,spec);
    check(hidden.derive_output_properties(children).at(0).partitioning.kind==p::PartitioningKind::Unknown,
        "composite Join retained a partially visible tuple");
}
void join_retained_hash_contract() {
    const p::RegionRef region{p::SessionId(1),p::RegionId(1)};
    auto left=columns(1,true), right=columns(2,true);
    p::HashContract hash{"v2.0.0","duckdb_hash","unsigned_hash_modulo",
        {left[0].type},{left[0].comparison}};
    p::InputPort l; l.port=0; l.producer={p::NodeId(1),0}; l.columns=left;
    l.bindings={{0,0,left[0].value}}; l.domain=p::ConsumptionDomain::CoPartitioned;
    auto r=l; r.port=1; r.producer={p::NodeId(2),0}; r.columns=right;
    r.bindings={{0,0,right[0].value}};
    p::OutputProperties lp,rp;
    lp.partitioning={p::PartitioningKind::Hash,3,{{l.producer,0,left[0].value}},hash,{}, {}};
    rp.partitioning={p::PartitioningKind::Hash,3,{{r.producer,0,right[0].value}},hash,{}, {}};
    for (auto type : {p::JoinType::Inner,p::JoinType::Left,p::JoinType::Right,p::JoinType::Full,
            p::JoinType::LeftSemi,p::JoinType::LeftAnti,p::JoinType::RightSemi,p::JoinType::RightAnti}) {
        const bool right_side=type==p::JoinType::Right || type==p::JoinType::RightSemi || type==p::JoinType::RightAnti;
        p::JoinSpec spec; spec.type=type; spec.predicate=region; spec.buckets=3; spec.hash=hash;
        spec.keys={{{l.producer,0,left[0].value},{r.producer,0,right[0].value},p::EqualityMode::Ordinary}};
        auto output=right_side?right:left;
        if (type==p::JoinType::Inner || type==p::JoinType::Full) output.push_back(right[0]);
        p::NodeDescription desc{p::NodeId(3),{l,r},{{0,p::DatasetId(3),output}},{region},{}};
        p::HashPartitionedJoinNode join(desc,spec);
        const auto properties=join.derive_output_properties({{0,lp},{1,rp}}).at(0);
        check((properties.partitioning.kind==p::PartitioningKind::Hash)==(type!=p::JoinType::Full),
            "Join retained the wrong preserved-side Hash guarantee");
        if (type!=p::JoinType::Full) {
            check(properties.partitioning.keys[0].value==output[0].value,"Join retained wrong side");
            desc.outputs[0].columns=columns(9,true);
            p::HashPartitionedJoinNode hidden(desc,spec);
            check(hidden.derive_output_properties({{0,lp},{1,rp}}).at(0).partitioning.kind==p::PartitioningKind::Unknown,
                "Join retained an invisible key");
        }
        if (type==p::JoinType::Full) continue;
        desc.outputs[0].columns=output;
        const uint32_t probe=right_side?1:0, build=1-probe;
        desc.inputs[probe].domain=p::ConsumptionDomain::PerPartition;
        desc.inputs[build].domain=p::ConsumptionDomain::ReplicatedBuild;
        p::BroadcastJoinSpec broadcast; broadcast.join=spec; broadcast.probe_port=probe; broadcast.build_port=build;
        auto children=p::ChildProperties{{0,lp},{1,rp}};
        children[build]={}; children[build].partitioning.kind=p::PartitioningKind::Replicated;
        children[build].partitioning.partitions=1;
        p::BroadcastJoinNode node(desc,broadcast);
        check(p::derive_prepared_output_properties(node, children).at(0).partitioning.keys[0].value==output[0].value,
            "Broadcast Join lost probe Hash");
        children[probe] = {};
        check(p::derive_prepared_output_properties(node, children).at(0).partitioning.kind == p::PartitioningKind::Unknown,
            "Broadcast Join invented partitioning from a probe without a layout guarantee");
        children[build] = build == 0 ? lp : rp;
        rejects([&] { (void)p::derive_prepared_output_properties(node, children); },
            "prepared Broadcast Join accepted the original Hash layout as replicated");
    }
}
void ordered_local_contract() {
    p::DraftPhysicalPlan draft({p::PlanId(5),0},p::SessionId(5));
    source(draft,1,false,2);
    const p::Columns retained{columns(4,true)[0],columns(1,false)[0]};
    const p::RegionRef project_region{p::SessionId(5),p::RegionId(1)};
    p::NodeDescription project{p::NodeId(3),{edge(draft,0,1)},
        {{0,p::DatasetId(3),retained}},{project_region},{{},"ordered project fixture"}};
    project.inputs.front().domain=p::ConsumptionDomain::Complete;
    p::LocalRegionSpec project_spec; project_spec.steps={{p::LocalStepKind::Project,project_region}};
    project_spec.input_order={{{{p::NodeId(1),0},0,p::ValueId(1)},true,false,project.inputs[0].columns[0].comparison}};
    draft.add_node(std::make_unique<p::PartitionLocalNode>(project,project_spec));
    const auto ordered_input = [&](uint64_t parent) {
        auto input=edge(draft,0,parent);input.domain=p::ConsumptionDomain::Complete;
        input.bindings.clear();
        for(size_t i=0;i<input.columns.size();++i)
            input.bindings.push_back({static_cast<uint32_t>(i),static_cast<uint32_t>(i),input.columns[i].value});
        return input;
    };
    const p::RegionRef filter_region{p::SessionId(5),p::RegionId(2)};
    p::NodeDescription filter{p::NodeId(4),{ordered_input(3)},
        {{0,p::DatasetId(4),retained}},{filter_region},{{},"ordered filter fixture"}};
    p::LocalRegionSpec filter_spec;filter_spec.steps={{p::LocalStepKind::Filter,filter_region}};
    filter_spec.input_order={{{{p::NodeId(3),0},1,p::ValueId(1)},true,false,retained[1].comparison}};
    draft.add_node(std::make_unique<p::PartitionLocalNode>(filter,filter_spec));
    p::NodeDescription limit{p::NodeId(5),{ordered_input(4)},
        {{0,p::DatasetId(5),retained}},{{p::SessionId(5),p::RegionId(3)}},{{},"ordered limit fixture"}};
    p::SliceSpec slice;slice.limit=2;
    slice.required_order={{{{p::NodeId(4),0},1,p::ValueId(1)},true,false,retained[1].comparison}};
    draft.add_node(std::make_unique<p::LimitNode>(limit,slice));
    p::ResultContract contract;contract.root={p::NodeId(5),0};
    contract.columns={retained[0]};contract.columns[0].name="public_value";
    contract.bindings={{0,0,p::ValueId(4)}};
    contract.ordering={{{contract.root,1,p::ValueId(1)},true,false,retained[1].comparison}};
    draft.set_result(contract);draft.plan().validate();
    const auto prepared=p::prepare_physical_plan(std::move(draft));
    for(const auto id : {p::NodeId(3),p::NodeId(4)}) {
        const auto &local=prepared.plan().node(id);
        const auto required=local.required_inputs();
        check(required.size()==1 && required[0].ordering.size()==1 &&
            required[0].ordering[0].value.output==local.inputs()[0].producer,
            "ordered local input requirement was not rebound to its prepared producer");
        const auto &properties=prepared.properties().at({id,0});
        check(properties.ordering.keys.size()==1 && properties.ordering.keys[0].value.ordinal==1 &&
            properties.ordering.keys[0].value.value==p::ValueId(1),
            "intermediate ordered local lost its hidden ordering key");
    }
    check(prepared.plan().result().root==contract.root && prepared.plan().result().ordered_partition_consumption &&
        prepared.plan().result().ordering.size()==1 && prepared.plan().result().columns.size()==1,
        "public result lost its full hidden-key order or exposed its internal key");
    size_t sorts=0;
    for(const auto &entry:prepared.plan().nodes())sorts+=entry.second->kind()==p::PhysicalNodeKind::Sort;
    check(sorts==1,"ordered row-preserving chain acquired redundant or incomplete input sorts");
    const auto partitioned=p::lower_physical_partitions(prepared,splits);
    check(partitioned.output(contract.root).partitions==std::vector<uint32_t>{0},
        "ordered local chain retained multiple partitions");
    size_t ordered_consumers=0;
    const auto lowered=p::lower_physical_stages(prepared,partitioned,[&](const p::FragmentRequest &request) {
        if(request.node.id==p::NodeId(3) || request.node.id==p::NodeId(4) || request.node.id==p::NodeId(5)) {
            check(request.inputs.size()==1 && request.inputs[0].ordering.size()==1,
                "materialized ordered consumer omitted its full input order");
            ++ordered_consumers;
        }
        return fragment(request);
    });
    check(ordered_consumers==3,"ordered project/filter/limit requests were not all checked");
    validate_plan(lowered.execution);
    auto refined_filter=filter;
    auto &input_key=refined_filter.inputs[0].columns[1];
    input_key.nullable=true;
    auto &output_key=refined_filter.outputs[0].columns[1];
    output_key.value=p::ValueId(6);
    output_key.nullable=false;
    auto refined_spec=filter_spec;
    refined_spec.ordered_filter_outputs={1};
    p::OutputProperties filtered_parent;
    filtered_parent.partitioning.kind=p::PartitioningKind::Single;
    filtered_parent.partitioning.partitions=1;
    filtered_parent.ordering.keys=filter_spec.input_order;
    const p::PartitionLocalNode refined(refined_filter,refined_spec);
    const auto ordering=refined.derive_output_properties({{0,filtered_parent}}).at(0).ordering.keys;
    check(ordering.size()==1 && ordering[0].value.value==p::ValueId(6) &&
        ordering[0].value.ordinal==1 && ordering[0].descending && !ordering[0].nulls_first,
        "ordered Filter publishes the same key order under its proved new output value");
    auto wrong_mapping=refined_spec;
    wrong_mapping.ordered_filter_outputs={0};
    rejects([&]{p::PartitionLocalNode bad(refined_filter,wrong_mapping);},
        "ordered Filter accepted another key slot");
    wrong_mapping=refined_spec;
    wrong_mapping.steps[0].kind=p::LocalStepKind::Project;
    rejects([&]{p::PartitionLocalNode bad(refined_filter,wrong_mapping);},
        "ordered Filter proof was accepted for a projection");
    auto forged=refined_filter;
    forged.outputs[0].columns[1].value=input_key.value;
    rejects([&]{p::PartitionLocalNode bad(forged,refined_spec);},
        "ordered Filter changed the existing ValueId nullability");
    forged=refined_filter;
    forged.inputs[0].columns[0].name=output_key.name;
    forged.outputs[0].columns[1].value=forged.inputs[0].columns[0].value;
    rejects([&]{p::PartitionLocalNode bad(forged,refined_spec);},
        "ordered Filter reused an unrelated input ValueId");
    auto wrong_order=filtered_parent;
    wrong_order.ordering.keys[0].descending=false;
    rejects([&]{refined.derive_output_properties({{0,wrong_order}});},
        "ordered Filter accepted another input key direction");
    auto invalid=project;invalid.inputs[0].domain=p::ConsumptionDomain::PerPartition;
    rejects([&]{p::PartitionLocalNode bad(invalid,project_spec);},
        "ordered local accepted a partition-local input domain");
    invalid=project;invalid.outputs[0].columns={retained[0]};
    rejects([&]{p::PartitionLocalNode bad(invalid,project_spec);},
        "ordered local silently dropped a required ordering key");
    p::OutputProperties unordered;unordered.partitioning.kind=p::PartitioningKind::Single;
    unordered.partitioning.partitions=1;
    p::PartitionLocalNode ordered(project,project_spec);
    rejects([&]{ordered.derive_output_properties({{0,unordered}});},
        "Single input was incorrectly treated as an order proof");
    auto plain=project;plain.inputs[0].domain=p::ConsumptionDomain::PerPartition;
    auto plain_spec=project_spec;plain_spec.input_order.clear();
    unordered.ordering.keys=project_spec.input_order;
    p::PartitionLocalNode unselected(plain,plain_spec);
    check(unselected.derive_output_properties({{0,unordered}}).at(0).ordering.keys.empty(),
        "plain local inferred preserved order without an explicit contract");
}
} // namespace
void closed_seed_contract() {
    const p::RegionRef region{p::SessionId(1),p::RegionId(1)};
    p::NodeDescription node{p::NodeId(1),{},{{0,p::DatasetId(1),columns(1,true)}},{region},{}};
    p::ClosedSubquerySpec spec;spec.computation=region;spec.reject_multiple_rows=true;
    rejects([&]{p::ClosedSubqueryNode rejected(node,spec);},"source-free closed computation has no explicit evaluation seed");
    spec.independent_evaluation=true;p::ClosedSubqueryNode valid(node,spec);
    p::InputPort input;input.port=0;input.producer={p::NodeId(2),0};input.columns=columns(2,true);
    input.bindings={{0,0,input.columns[0].value}};input.domain=p::ConsumptionDomain::Complete;
    node.inputs={input};
    rejects([&]{p::ClosedSubqueryNode rejected(node,spec);},"independent seed silently consumed an external domain");
    spec.independent_evaluation=false;p::ClosedSubqueryNode valid_external(node,spec);
    spec.reject_multiple_rows=false;
    rejects([&]{p::ClosedSubqueryNode rejected(node,spec);},"closed seed dropped scalar cardinality guard");

    spec.reject_multiple_rows = true;
    spec.stream_port = 3;
    auto probe = input;
    probe.port = *spec.stream_port;
    probe.producer = {p::NodeId(3), 0};
    probe.domain = p::ConsumptionDomain::PerPartition;
    input.domain = p::ConsumptionDomain::ReplicatedBuild;
    node.inputs = {input, probe};
    const p::ClosedSubqueryNode partitioned(node, spec);
    const auto requirements = partitioned.required_inputs();
    check(requirements.size() == 2 && requirements[0].port == input.port &&
        requirements[0].distribution.kind == p::DistributionKind::Broadcast &&
        requirements[1].port == probe.port && requirements[1].distribution.kind == p::DistributionKind::Any,
        "partitioned subquery lost the prepared build/probe requirements");
    std::swap(node.inputs[0].domain, node.inputs[1].domain);
    rejects([&]{p::ClosedSubqueryNode rejected(node,spec);},"closed subquery accepted swapped input roles");
}
void expand_row_witness_contract() {
    const p::RegionRef region{p::SessionId(1),p::RegionId(1)};
    p::InputPort input;
    input.producer={p::NodeId(1),0};input.domain=p::ConsumptionDomain::PerPartition;
    input.columns=columns(1,true);input.bindings={{0,0,input.columns.front().value}};
    auto witness=columns(2,false);witness.front().role=p::ValueRole::RowWitness;
    p::NodeDescription description{p::NodeId(2),{input},{{0,p::DatasetId(2),witness}},{region},{}};
    p::GeneratorSpec spec;
    spec.function="spark_expand";spec.parameters=region;spec.seed=p::SeedMode::PerSeedRow;
    spec.partitioned_seed=true;spec.result_type=duckdb::LogicalType::STRUCT({{"row",duckdb::LogicalType::BIGINT}});
    const p::GeneratorNode valid(description,spec);
    valid.validate({});
    const auto schema=p::physical_wire_schema(valid.outputs().front().columns);
    const auto requirements=valid.required_inputs();
    check(schema.size()==1 && schema.front().type==StorageType{StorageTypeId::BigInt} && !schema.front().nullable &&
        requirements.size()==1 && requirements.front().distribution.kind==p::DistributionKind::Any,
        "Expand private row witness changed its schema or required a complete seed domain");
    auto business=description;business.outputs.front().columns.front().role=p::ValueRole::Business;
    business.outputs.front().columns.front().nullable=true;
    auto second_business=columns(3,false).front();second_business.type=duckdb::LogicalType::INTEGER;
    business.outputs.front().columns.push_back(second_business);
    auto business_spec=spec;
    business_spec.result_type=duckdb::LogicalType::STRUCT({{"a",duckdb::LogicalType::BIGINT},{"b",duckdb::LogicalType::INTEGER}});
    (void)p::GeneratorNode(business,business_spec); // Existing nullable/multi-column business output remains legal.
    auto replicate_spec=business_spec;replicate_spec.function="spark_replicate_rows";
    const p::GeneratorNode replicated(business,replicate_spec);replicated.validate({});
    auto invalid_replication=spec;invalid_replication.function="spark_replicate_rows";
    rejects([&]{p::GeneratorNode rejected(description,invalid_replication);},
        "ReplicateRows must not acquire Expand's zero-business row witness");

    for (unsigned mutation=0;mutation<14;++mutation) {
        auto bad=description;auto changed=spec;
        auto &output=bad.outputs.front().columns;
        if(mutation==0)output.front().nullable=true;
        if(mutation==1) {
            output.front().type=duckdb::LogicalType::INTEGER;
            changed.result_type=duckdb::LogicalType::STRUCT({{"row",duckdb::LogicalType::INTEGER}});
        }
        if(mutation==2)changed.result_type=duckdb::LogicalType::STRUCT({{"row",duckdb::LogicalType::INTEGER}});
        if(mutation==3) {
            auto second=output.front();second.value=p::ValueId(3);output.push_back(second);
            changed.result_type=duckdb::LogicalType::STRUCT({{"a",duckdb::LogicalType::BIGINT},{"b",duckdb::LogicalType::BIGINT}});
        }
        if(mutation==4) {
            auto second=output.front();second.value=p::ValueId(3);second.role=p::ValueRole::Business;output.push_back(second);
            changed.result_type=duckdb::LogicalType::STRUCT({{"a",duckdb::LogicalType::BIGINT},{"b",duckdb::LogicalType::BIGINT}});
        }
        if(mutation==5)output.front().value=input.columns.front().value;
        if(mutation==6)bad.inputs.front().domain=p::ConsumptionDomain::Complete;
        if(mutation==7)changed.partitioned_seed=false;
        if(mutation==8)changed.seed=p::SeedMode::Independent;
        if(mutation==9)changed.ordinality=output.front().value;
        if(mutation==10)changed.parameters.region=p::RegionId(99);
        if(mutation==11)output.clear();
        if(mutation==12)output.front().role=p::ValueRole::HiddenKey;
        if(mutation==13) {
            auto second=output.front();second.value=p::ValueId(3);output.front().role=p::ValueRole::Business;output.push_back(second);
            changed.result_type=duckdb::LogicalType::STRUCT({{"a",duckdb::LogicalType::BIGINT},{"b",duckdb::LogicalType::BIGINT}});
        }
        rejects([&]{(void)p::GeneratorNode(bad,changed);},
            "Expand accepted an unproved row-witness schema, identity, seed domain or native region");
    }
}
void statistics_contract() {
    auto one = columns(1, true), two = one;
    two.push_back(one.front());
    p::PhysicalEstimate input; input.rows = 7; input.row_upper = 7;
    input.bytes = 240; input.stored_bytes = 240; input.origin = "fixed-source";
    auto projected = p::project_physical_estimate(input, two, one, false);
    check(projected.rows == 7 && projected.bytes == 160 && projected.stored_bytes == 240,
        "projection did not distinguish source storage and scaled estimate");
    const auto filtered = p::project_physical_estimate(projected, one, one, true);
    check(!filtered.rows && filtered.row_upper == 7 && filtered.bytes == 160,
        "filter invented an exact count or selectivity");
    auto expected = p::with_physical_cardinality({},50,one,"test-native-model");
    check(expected.estimated_rows==50 && expected.bytes==800 && !expected.rows &&
        !expected.row_upper && !expected.stored_bytes && expected.size_basis==p::PhysicalSizeBasis::EstimatedRows,
        "cardinality estimate became a count/storage fact");
    const auto wider = p::project_physical_estimate(expected,one,two,false);
    check(wider.estimated_rows==50 && wider.bytes==1200 && wider.cardinality_origin=="test-native-model",
        "projection lost native cardinality or failed to model new output width");
    const auto expected_filter = p::project_physical_estimate(expected,one,one,true);
    check(!expected_filter.estimated_rows && expected_filter.cardinality_origin.empty() &&
        !expected_filter.rows && !expected_filter.row_upper && expected_filter.bytes==800 &&
        expected_filter.size_basis==p::PhysicalSizeBasis::ScaledInput,
        "filter retained a parent point estimate as its own output count");
    const auto empty_estimate = p::with_physical_cardinality({},0,one,"test-native-empty");
    check(empty_estimate.estimated_rows==0 && empty_estimate.bytes==1 && !empty_estimate.rows,
        "estimated zero became a proven empty input");
    check(!p::with_physical_cardinality({},UINT64_MAX,two,"test-overflow").bytes,
        "native cardinality overflow became a small candidate");
    auto unsupported = one; unsupported.front().type=duckdb::LogicalTypeId::ANY;
    check(!p::with_physical_cardinality({},1,unsupported,"test-unsupported").bytes,
        "unsupported cardinality width invented a size");
    p::PhysicalEstimate unknown;
    check(!p::project_physical_estimate(unknown, one, one, false).bytes,
        "missing bytes became a small candidate");
    input.bytes = UINT64_MAX;
    check(!p::project_physical_estimate(input, one, two, false).bytes,
        "overflow became a small candidate");
    input.bytes = 0; input.rows = 0;
    check(p::project_physical_estimate(input, one, one, false).bytes == 1,
        "known zero lost Spark size-only minimum");
    one.front().type = duckdb::LogicalType::VARCHAR;
    input.bytes = 280;
    check(p::project_physical_estimate(input, one, two, false).bytes == 240,
        "variable-width source lost the default-size projection estimate");
    input.average_widths[one.front().value] = 80;
    const auto average = p::project_physical_estimate(input, one, one, false);
    check(average.bytes == 280 && average.average_widths.size() == 1,
        "average length was lost through a direct projection");
    auto key = columns(2, true);
    check(p::project_physical_estimate(input, one, key, false).bytes == 44,
        "measured string payload did not override the type-default width");
    input.average_widths.clear();
    input.bytes.reset(); input.rows = 7;
    const auto row_model = p::project_physical_estimate(input, one, key, false);
    check(row_model.bytes == 112 && row_model.rows == 7,
        "known rows could not supply a missing size estimate");
    input.rows = UINT64_MAX;
    check(!p::project_physical_estimate(input, one, key, false).bytes,
        "row-count model overflow became a small broadcast candidate");
    input.rows.reset(); input.bytes = 200;
    auto opaque = one; opaque.front().type = duckdb::LogicalTypeId::ANY;
    check(p::project_physical_estimate(input, opaque, opaque, false).bytes == 200,
        "unsupported unchanged output lost its base size");
    check(!p::project_physical_estimate(input, opaque, key, false).bytes,
        "unsupported computed output invented a size");
    using T=duckdb::LogicalType;
    const std::vector<std::pair<T,uint64_t>> widths{
        {T::BOOLEAN,1},{T::TINYINT,1},{T::UTINYINT,1},{T::SMALLINT,2},{T::USMALLINT,2},
        {T::INTEGER,4},{T::UINTEGER,4},{T::FLOAT,4},{T::DATE,4},
        {T::BIGINT,8},{T::UBIGINT,8},{T::DOUBLE,8},{T::TIMESTAMP,8},{T::TIMESTAMP_TZ,8},{T::TIME,8},
        {T::DECIMAL(18,2),8},{T::DECIMAL(38,2),16},{T::UUID,16},
        {T::VARCHAR,20},{T::BLOB,100},{T::LIST(T::VARCHAR),20},
        {T::MAP(T::BIGINT,T::VARCHAR),28},{T::STRUCT({{"a",T::BIGINT},{"b",T::VARCHAR}}),28},
        {T::ARRAY(T::VARCHAR,duckdb::optional_idx(3)),60}};
    const auto base=columns(1,true);
    p::PhysicalEstimate native_input;native_input.bytes=16; // 8-byte row overhead + BIGINT.
    for(const auto &entry:widths){
        auto native=base;native.front().type=entry.first;
        check(p::project_physical_estimate(native_input,base,native,false).bytes==8+entry.second,
            "native logical type changed the existing planning width estimate");
    }
    auto draft = narrow_plan();
    const p::OutputRef output{p::NodeId(1),0};
    draft.set_estimate(output, projected);
    rejects([&]{draft.set_estimate({p::NodeId(999),0}, projected);}, "estimate accepted absent output");
    auto copied = draft.clone();
    check(copied.plan().estimates().at(output).bytes == 160, "clone lost planning statistics");
    std::vector<p::PhysicalNodePtr> replacements;
    replacements.push_back(copied.plan().node(output.node).with_inputs({}));
    copied.replace_nodes(std::move(replacements));
    check(copied.plan().estimates().empty(), "replacement retained stale estimates");
    auto prepared = p::prepare_physical_plan(std::move(draft));
    check(prepared.plan().estimates().at(output).bytes == 160, "preparation lost planning statistics");
}
void hash_reuse_preparation_boundary() {
    // The switch selects Exchange omission, never erases a node's real facts.
    {
        auto plan = narrow_plan();
        const auto &local = dynamic_cast<const p::PartitionLocalNode &>(plan.plan().node(p::NodeId(3)));
        auto description = local.description();
        auto input = edge(plan,0,1);
        p::ExchangeSpec exchange; exchange.mode=p::ExchangeMode::Hash; exchange.buckets=3;
        exchange.keys={{{p::NodeId(1),0},0,p::ValueId(1)}};
        exchange.hash=p::HashContract{"v2.0.0","duckdb_hash","unsigned_hash_modulo",
            {input.columns[0].type},{input.columns[0].comparison}};
        p::NodeDescription boundary{p::NodeId(2),{input},{{0,p::DatasetId(2),input.columns}},{},{}};
        plan.add_node(std::make_unique<p::ExchangeNode>(boundary,exchange));
        description.inputs[0].producer={p::NodeId(2),0};
        std::vector<p::PhysicalNodePtr> replacements;
        replacements.push_back(std::make_unique<p::PartitionLocalNode>(description,local.parameters()));
        plan.replace_nodes(std::move(replacements));
        p::PhysicalPreparationOptions enabled;
        enabled.hash_reuse=p::HashPartitioningReusePlan{plan.plan().identity(),plan.plan().session(),
            {{p::NodeId(3),0}}, {}};
        const auto on=p::prepare_physical_plan(plan.clone(),enabled);
        const auto off=p::prepare_physical_plan(plan.clone());
        for(const auto *prepared:{&on,&off}) {
            const auto &fact=prepared->properties().at({p::NodeId(3),0}).partitioning;
            check(fact.kind==p::PartitioningKind::Hash && fact.partitions==3 &&
                fact.keys[0].value==p::ValueId(1),"reuse switch changed actual output partitioning");
        }
    }
    auto base = narrow_plan();
    p::PhysicalPreparationOptions options;
    p::HashPartitioningReusePlan selected{base.plan().identity(),base.plan().session(),{{p::NodeId(3),0}}, {}};
    options.hash_reuse = selected;
    const auto prepared = p::prepare_physical_plan(base.clone(),options);
    check(prepared.properties().at({p::NodeId(3),0}).partitioning.kind == p::PartitioningKind::Unknown,
        "selection invented a Hash fact for unknown source layout");
    options.hash_reuse->identity.revision += 1;
    rejects([&]{p::prepare_physical_plan(base.clone(),options);}, "preparation accepted stale Hash selection");
    options.hash_reuse = selected;
    options.hash_reuse->retained_outputs.insert({p::NodeId(1),0});
    rejects([&]{p::prepare_physical_plan(base.clone(),options);}, "preparation accepted unsupported propagation");
}
#include "physical_contract_groups.hpp"

TEST(PhysicalCore, NativeTypeBoundaries) {
    native_type_boundaries();
}

TEST(PhysicalCore, SourceRowGroupContract) {
    source_row_group_contract();
}

TEST(PhysicalCore, SmallFilePackingContract) {
    small_file_packing_contract();
}

TEST(PhysicalCore, StatisticsContract) {
    statistics_contract();
}

TEST(PhysicalCore, ClosedEvaluationContract) {
    closed_evaluation_contract();
}

TEST(PhysicalCore, ClosedSeedContract) {
    closed_seed_contract();
}

TEST(PhysicalCore, PublicResultContract) {
    public_result_contract();
}

TEST(PhysicalCore, SourcePartitionDomainContract) {
    source_partition_domain_contract();
}

TEST(PhysicalCore, AdaptiveCompilationContract) {
    adaptive_compilation_contract();
}

TEST(PhysicalCore, ExpandRowWitnessContract) {
    expand_row_witness_contract();
}

TEST(PhysicalLayout, UnionContract) {
    union_contract();
}

TEST(PhysicalLayout, SingleBranchUnionContract) {
    single_branch_union_contract();
}

TEST(PhysicalLayout, HeterogeneousUnionContract) {
    heterogeneous_union_contract();
}

TEST(PhysicalLayout, RepeatedBranchContract) {
    repeated_branch_contract();
}

TEST(PhysicalLayout, NarrowContract) {
    narrow_contract();
}

TEST(PhysicalLayout, CombinedShuffleResultFitsPlanHeader) {
    lemo::ExecutionPlan plan;
    for (const auto count : {4096U, 10000U}) {
        plan.partition_count = count;
        EXPECT_TRUE(lemo::fits_plan_partition_limit(count));
        EXPECT_NO_THROW(lemo::validate_plan_header(plan));
    }
    for (const auto count : {10001U, 3U * 4096U}) {
        plan.partition_count = count;
        EXPECT_FALSE(lemo::fits_plan_partition_limit(count));
        EXPECT_THROW(lemo::validate_plan_header(plan), std::runtime_error);
    }
}

TEST(PhysicalLayout, RddPartitionCapacityDiagnostic) {
    rdd_partition_capacity_diagnostic();
}

TEST(PhysicalLayout, MappedColumnsContract) {
    mapped_columns_contract();
    mapped_exchange_writer_contract();
}

TEST(PhysicalDistribution, WindowTupleContract) {
    window_tuple_contract();
}

TEST(PhysicalDistribution, SetTupleContract) {
    set_tuple_contract();
}

TEST(PhysicalDistribution, AggregateRetainedHashContract) {
    aggregate_retained_hash_contract();
}

TEST(PhysicalDistribution, RetainedHashContract) {
    retained_hash_contract();
}

TEST(PhysicalDistribution, JoinRetainedHashContract) {
    join_retained_hash_contract();
}

TEST(PhysicalDistribution, CompositeJoinPropertiesContract) {
    composite_join_properties_contract();
}

TEST(PhysicalDistribution, HashReusePreparationBoundary) {
    hash_reuse_preparation_boundary();
}

TEST(PhysicalDistribution, ExchangeWriterContract) {
    exchange_writer_contract();
    shared_boundary_writer_contract();
}

TEST(PhysicalDistribution, OrderedLocalContract) {
    ordered_local_contract();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    if (argc == 3 && std::string(argv[1]) == "--group") {
        const std::string group = argv[2];
        if (group == "core") {
            testing::GTEST_FLAG(filter) = "PhysicalCore.*";
        } else if (group == "layout") {
            testing::GTEST_FLAG(filter) = "PhysicalLayout.*";
        } else if (group == "distribution") {
            testing::GTEST_FLAG(filter) = "PhysicalDistribution.*";
        } else {
            return 1;
        }
    } else if (argc != 1) {
        return 1;
    } else if (testing::GTEST_FLAG(filter) == "*") {
        testing::GTEST_FLAG(filter) = "PhysicalCore.*";
    }
    return RUN_ALL_TESTS();
}
