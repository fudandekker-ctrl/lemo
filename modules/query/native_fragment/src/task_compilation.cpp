#include "task_internal.hpp"
#include <duckdb/main/connection.hpp>
#include <limits>
#include "lemo/native_planning/state.hpp"
#include "lemo/duckdb/types.hpp"
#include <duckdb/optimizer/optimizer_extension.hpp>
#include <stdexcept>
#include <algorithm>
#include <mutex>
namespace lemo {
namespace d = duckdb;
using namespace native_task_detail;
namespace native_task_detail {
NativeFragmentSource native_source(const NativeTaskSource &source) {
    NativeFragmentSource result; result.port = source.port; result.identity = source.identity;
    for (const auto &field : source.schema) {
        result.names.push_back(field.name); result.types.push_back(decode_duckdb_type(field.type));
    }
    return result;
}

bool wire_type_matches(const DataType &wire,const d::LogicalType &type) {
    return decode_duckdb_type(wire).EqualsIncludingCollation(native_boundary_storage_type(type));
}

std::vector<NativeFragmentSource> task_sources(d::Connection &connection,const NativeTaskFragment &fragment) {
    if (is_native_sample(fragment)) return task_sources(connection, decode_native_sample(fragment).input);
    TaskFragmentReader reader(connection, fragment);
    return reader.sources();
}

const std::vector<NativeFragmentSource> &TaskFragmentReader::sources() & {
    const auto &fragment = task_;
    const auto &layout = read_layout();
    if(layout.sources.size()!=fragment.sources.size())throw std::invalid_argument("native I/O source count mismatch");
    for(const auto &source:fragment.sources) {
        const auto found=std::find_if(layout.sources.begin(),layout.sources.end(),[&](const auto &s){return s.port==source.port;});
        if(found==layout.sources.end() || found->identity!=source.identity || found->types.size()!=source.schema.size())
            throw std::invalid_argument("native I/O source identity/width mismatch");
        for(size_t i=0;i<source.schema.size();++i)
            if(source.schema[i].name!=found->names[i] || !wire_type_matches(source.schema[i].type,found->types[i]))
                throw std::invalid_argument("native I/O source schema mismatch");
    }
    return layout.sources;
}

NativeFragment TaskFragmentReader::signature() {
    const auto &fragment = task_;
    NativeFragment result; result.format_version = 1; result.engine_version = fragment.engine_version;
    result.metrics = fragment.metrics;
    const auto &layout = read_layout();
    const bool route=fragment.range && fragment.range->role==NativeRangeRole::Route;
    const auto width=route?fragment.output_schema.size()-1:fragment.output_schema.size();
    if(layout.outputs.size()!=(route?width+2:width))throw std::invalid_argument("native I/O output width mismatch");
    for(size_t i=0;i<width;++i) {
        const auto &field=fragment.output_schema[i];
        if(!wire_type_matches(field.type,layout.outputs[i]))throw std::invalid_argument("native I/O output schema mismatch");
        result.names.push_back(field.name);result.types.push_back(layout.outputs[i]);
    }
    if(route) {
        result.names.push_back(fragment.range->sampled?"__range_key":"__range_low"); result.names.push_back(fragment.range->sampled?"__range_bounds":"__range_high");
        result.types.push_back(layout.outputs[width]); result.types.push_back(layout.outputs[width+1]);
    }
    if (fragment.format_version >= 2) {
        result.partitioning = fragment.partitioning;
        for (auto &key : result.partitioning->keys) {
            const auto source = std::find_if(fragment.sources.begin(), fragment.sources.end(), [&](const auto &s) { return s.port == key.port; });
            const auto field = std::find_if(source->schema.begin(), source->schema.end(), [&](const auto &f) { return f.id == key.field; });
            key.field = static_cast<uint32_t>(field - source->schema.begin());
        }
    }
    result.ordered_join=is_ordered_join_format(fragment.format_version);
    result.expand=fragment.format_version==82;
    result.merge_rows=fragment.format_version==100;
    result.merge_target_id=fragment.format_version==101;
    result.replicate_rows=fragment.format_version==94;
    result.full_outer_stage=fragment.format_version==95?1:fragment.format_version==96?2:0;
    result.ordered_window_candidates=fragment.format_version==89 || fragment.format_version==97;
    result.general_window_candidates=fragment.format_version==97;
    result.ordered_existence_join=fragment.format_version==76?1:fragment.format_version==77?2:fragment.format_version==ordered_mark_join_format?3:0;
    result.ordered_left_join=fragment.format_version==72 || fragment.format_version==ordered_left_join_lineage_format;
    result.ordered_outer_join=(fragment.format_version==92 || fragment.format_version==ordered_right_join_lineage_format)?1:fragment.format_version==93?2:0;
    result.composite_join_keys=fragment.format_version==51 || fragment.format_version==60;
    result.composite_join_reuse=fragment.format_version==60;
    result.composite_window_keys=fragment.format_version==55 || (fragment.format_version==61 && fragment.partitioning.keys.size()>1);
    result.window_lineage=fragment.format_version==61;
    result.composite_distinct_keys=fragment.format_version==57 || fragment.format_version==58 ||
        (fragment.format_version==63 && fragment.partitioning.scope==NativePartitionScope::HashDistinct && fragment.partitioning.keys.size()>1);
    result.composite_set_keys=fragment.format_version==59 || (fragment.format_version==63 && fragment.partitioning.scope==NativePartitionScope::HashSet && fragment.partitioning.keys.size()>2);
    result.dedup_lineage=fragment.format_version==63;
    result.preserved_join_lineage=fragment.format_version==50 || fragment.format_version==60;
    result.aggregate_lineage=fragment.format_version==54 || fragment.format_version==56 || fragment.format_version==62;
    result.composite_aggregate_lineage=fragment.format_version==62;
    result.output_lineage=fragment.output_lineage;
    for(auto &lineage:result.output_lineage) {
        const auto source=std::find_if(fragment.sources.begin(),fragment.sources.end(),[&](const auto &s){return s.port==lineage.source.port;});
        const auto field=std::find_if(source->schema.begin(),source->schema.end(),[&](const auto &f){return f.id==lineage.source.field;});
        const auto output=std::find_if(fragment.output_schema.begin(),fragment.output_schema.end(),[&](const auto &f){return f.id==lineage.output;});
        lineage.source.field=static_cast<uint32_t>(field-source->schema.begin());
        lineage.output=static_cast<uint32_t>(output-fragment.output_schema.begin());
    }
    result.state_codec=fragment.format_version==3 || ((fragment.format_version==5 || fragment.format_version==6 || fragment.format_version==8 || fragment.format_version==9 || fragment.format_version==10 || fragment.format_version==11 || fragment.format_version==12 || fragment.format_version==13 || fragment.format_version==14 || fragment.format_version==15 || fragment.format_version==16 || fragment.format_version==17 || fragment.format_version==22 || fragment.format_version==23 || fragment.format_version==24 || fragment.format_version==28 || fragment.format_version==29 || fragment.format_version==30 || fragment.format_version==32 || fragment.format_version==33 || fragment.format_version==35 || fragment.format_version==36 || fragment.format_version==38 || fragment.format_version==40 || fragment.format_version==42 || fragment.format_version==44 || fragment.format_version==45 || fragment.format_version==48 || fragment.format_version==49 || fragment.format_version==50 || fragment.format_version==51 || fragment.format_version==52 || fragment.format_version==53 || fragment.format_version==54 || fragment.format_version==55 || fragment.format_version==56 || fragment.format_version==57 || fragment.format_version==58 || fragment.format_version==59 || fragment.format_version==60 || fragment.format_version==61 || fragment.format_version==62 || fragment.format_version==63 || fragment.format_version==64 || fragment.format_version==66 || fragment.format_version==67) && fragment.state_codec);
    if (fragment.format_version == 72 || fragment.format_version == 94 || fragment.format_version == ordered_left_join_lineage_format ||
        ordered_join_wide_payload_format(fragment.format_version))
        result.state_codec = fragment.state_codec;
    result.collection_partitions=fragment.collection_partitions;
    result.range_input=fragment.range_input;
    result.input_pipeline=fragment.format_version==70 || fragment.format_version==71;
    result.input_limits=fragment.format_version==74 || fragment.format_version==75;
    result.input_topk=fragment.format_version==78 || fragment.format_version==79;
    result.input_sort=fragment.format_version==80 || fragment.format_version==81;
    result.state_window=fragment.format_version==49;
    result.topn=fragment.topn;result.range=fragment.range;result.offset=fragment.offset;result.rank=fragment.rank;
    result.topn_codec_candidate=fragment.format_version==32;
    result.seeded_generator=fragment.format_version==41 || fragment.format_version==42;
    result.local_pipeline=fragment.format_version==39 || fragment.format_version==40 || fragment.format_version==66 || fragment.format_version==67;
    result.zero_limit=fragment.format_version==67;
    result.local_sort_lineage=fragment.format_version==66;
    result.partitioned_subquery=fragment.format_version==37 || fragment.format_version==38;
    result.ordered_distinct=fragment.format_version==36 || fragment.format_version==58;
    result.left_build_nested_loop=fragment.format_version==64;
    result.extended_nested_loop=fragment.format_version==64 || fragment.format_version==34 || fragment.format_version==35 || fragment.format_version==53;
    result.composition=fragment.composition;
    result.window=fragment.window;
    result.window_frames=fragment.window_frames;
    result.window_values=fragment.window_values;
    result.window_ranges=fragment.window_ranges;
    result.values=fragment.values;
    result.subqueries=fragment.subqueries;
    result.generators=fragment.generators;
    result.join_keys=fragment.join_keys;result.partition_pairs=fragment.partition_pairs;
    if (fragment.format_version==left_outer_skew_join_format) result.outer_skew_join=NativeOuterSkewJoin::Left;
    if (fragment.format_version==right_outer_skew_join_format) result.outer_skew_join=NativeOuterSkewJoin::Right;
    result.any_join=fragment.any_join;
    result.set_operations=fragment.set_operations;
    return result;
}
}
NativeFragmentSource native_source_definition(const NativeTaskSource &source) {
    return native_source(source);
}

Schema native_intermediate_schema(const d::vector<d::LogicalType> &types) {
    Schema result;
    for (const auto &type : types) {
        DataType mapped;
        try { mapped = encode_duckdb_storage_type(type); }
        catch (const UnsupportedTypeEncoding &) {
            throw std::invalid_argument("unsupported native intermediate type: " + type.ToString());
        }
        const auto id = static_cast<uint32_t>(result.size() + 1);
        result.push_back({id, "__lemo_col_" + std::to_string(id), mapped, true});
    }
    validate_storage_schema(result);
    return result;
}

static NativeTaskFragment assemble_native_task_fragment(const NativeFragment &fragment,
    std::vector<NativeTaskSource> sources, Schema output_schema) {
    if (fragment.full_outer_stage && !(fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::Single &&
        fragment.partitioning->keys.empty() && fragment.output_lineage.empty() && !fragment.topn && !fragment.range &&
        !fragment.offset && !fragment.rank && !fragment.state_codec && !fragment.state_window && !fragment.composition &&
        fragment.window==(fragment.full_outer_stage==1) && !fragment.any_join && !fragment.set_operations && !fragment.subqueries && !fragment.generators &&
        !fragment.values && !fragment.join_keys && !fragment.partition_pairs && !fragment.local_pipeline &&
        fragment.full_outer_stage<=2 && !fragment.replicate_rows && !fragment.expand && !fragment.seeded_generator && !fragment.range_input && !fragment.collection_partitions &&
        !fragment.preserved_join_lineage && !fragment.aggregate_lineage && !fragment.composite_aggregate_lineage &&
        !fragment.dedup_lineage && !fragment.window_lineage && !fragment.ordered_join && !fragment.partitioned_subquery &&
        !fragment.ordered_distinct && !fragment.extended_nested_loop && !fragment.topn_codec_candidate &&
        !fragment.composite_join_keys && !fragment.composite_join_reuse && !fragment.composite_window_keys &&
        !fragment.composite_distinct_keys && !fragment.composite_set_keys && (fragment.full_outer_stage==1 || !fragment.window_frames) &&
        !fragment.window_values && !fragment.window_ranges && !fragment.input_pipeline && !fragment.input_limits &&
        !fragment.input_topk && !fragment.input_sort && !fragment.zero_limit && !fragment.local_sort_lineage))
        throw std::invalid_argument("Full BNLJ mixed capability or missing complete Single proof");
    if (fragment.replicate_rows && !(fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::RowLocal &&
        fragment.partitioning->keys.empty() && fragment.output_lineage.empty() && !fragment.topn && !fragment.range &&
        !fragment.offset && !fragment.rank && !fragment.state_window && !fragment.composition &&
        !fragment.window && !fragment.any_join && !fragment.set_operations && !fragment.subqueries && fragment.generators &&
        !fragment.values && !fragment.join_keys && !fragment.partition_pairs && !fragment.local_pipeline &&
        !fragment.expand && !fragment.seeded_generator && !fragment.range_input && !fragment.collection_partitions &&
        !fragment.preserved_join_lineage && !fragment.aggregate_lineage && !fragment.composite_aggregate_lineage &&
        !fragment.dedup_lineage && !fragment.window_lineage && !fragment.ordered_join && !fragment.partitioned_subquery &&
        !fragment.ordered_distinct && !fragment.extended_nested_loop && !fragment.topn_codec_candidate &&
        !fragment.composite_join_keys && !fragment.composite_join_reuse && !fragment.composite_window_keys &&
        !fragment.composite_distinct_keys && !fragment.composite_set_keys && !fragment.window_frames &&
        !fragment.window_values && !fragment.window_ranges && !fragment.input_pipeline && !fragment.input_limits &&
        !fragment.input_topk && !fragment.input_sort && !fragment.zero_limit && !fragment.local_sort_lineage))
        throw std::invalid_argument("ReplicateRows mixed capability or missing row-local proof");
    if (fragment.expand && !(fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::RowLocal &&
        fragment.partitioning->keys.empty() && fragment.output_lineage.empty() && !fragment.topn && !fragment.range &&
        !fragment.offset && !fragment.rank && !fragment.state_codec && !fragment.state_window && !fragment.composition &&
        !fragment.window && !fragment.any_join && !fragment.set_operations && !fragment.subqueries && !fragment.generators &&
        !fragment.values && !fragment.join_keys && !fragment.partition_pairs && !fragment.local_pipeline &&
        !fragment.seeded_generator && !fragment.range_input && !fragment.collection_partitions &&
        !fragment.preserved_join_lineage && !fragment.aggregate_lineage && !fragment.composite_aggregate_lineage &&
        !fragment.dedup_lineage && !fragment.window_lineage && !fragment.ordered_join && !fragment.partitioned_subquery &&
        !fragment.ordered_distinct && !fragment.extended_nested_loop && !fragment.topn_codec_candidate &&
        !fragment.composite_join_keys && !fragment.composite_join_reuse && !fragment.composite_window_keys &&
        !fragment.composite_distinct_keys && !fragment.composite_set_keys && !fragment.window_frames &&
        !fragment.window_values && !fragment.window_ranges && !fragment.input_pipeline && !fragment.input_limits &&
        !fragment.input_topk && !fragment.input_sort && !fragment.zero_limit && !fragment.local_sort_lineage))
        throw std::invalid_argument("Expand mixed capability or missing row-local proof");
    if(fragment.local_sort_lineage && !(fragment.local_pipeline && fragment.partitioning &&
        fragment.partitioning->scope==NativePartitionScope::RowLocal && fragment.partitioning->keys.empty() &&
        !fragment.output_lineage.empty() && !fragment.topn && !fragment.range && !fragment.offset && !fragment.rank &&
        !fragment.composition && !fragment.window && !fragment.state_window && !fragment.any_join &&
        !fragment.set_operations && !fragment.subqueries && !fragment.generators && !fragment.values &&
        !fragment.join_keys && !fragment.partition_pairs && !fragment.aggregate_lineage && !fragment.window_lineage &&
        !fragment.dedup_lineage && !fragment.preserved_join_lineage && !fragment.partitioned_subquery &&
        !fragment.ordered_distinct && !fragment.extended_nested_loop && !fragment.topn_codec_candidate &&
        !fragment.seeded_generator && !fragment.window_frames && !fragment.window_values && !fragment.window_ranges &&
        !fragment.composite_join_keys && !fragment.composite_join_reuse && !fragment.composite_window_keys &&
        !fragment.composite_distinct_keys && !fragment.composite_set_keys && !fragment.composite_aggregate_lineage))
        throw std::invalid_argument("native local Sort lineage mixed capability or missing exact proof");
    if(!fragment.local_sort_lineage && fragment.local_pipeline && !fragment.output_lineage.empty())
        throw std::invalid_argument("legacy local pipeline cannot declare output lineage");
    NativeTaskFragment result{fragment.format_version, fragment.engine_version, native_fragment_build_id,
        fragment.payload, std::move(sources), std::move(output_schema), {}};
    result.metrics = fragment.metrics;
    if (fragment.partitioning) {
        result.format_version = fragment.partitioning->scope==NativePartitionScope::HashJoinAggregate?4:fragment.state_codec?3:2;
        result.partitioning = *fragment.partitioning;
        for (auto &key : result.partitioning.keys) {
            const auto source = std::find_if(result.sources.begin(), result.sources.end(), [&](const auto &s) { return s.port == key.port; });
            if (source == result.sources.end() || key.field >= source->schema.size())
                throw std::invalid_argument("native partition source mismatch");
            key.field = source->schema[key.field].id;
        }
    }
    if(fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::PartialGroups)result.format_version=46;
    if(fragment.topn){result.format_version=fragment.topn_codec_candidate?32:5;result.topn=fragment.topn;result.state_codec=fragment.state_codec;}
    if(fragment.composition){result.format_version=fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::HashDistinct?7:6;result.composition=true;result.state_codec=fragment.state_codec;}
    if(fragment.ordered_distinct)result.format_version=36;
    if(fragment.window){result.format_version=fragment.window_frames?9:8;result.window_frames=fragment.window_frames;result.window=true;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.any_join){result.format_version=10;result.any_join=true;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.set_operations){result.format_version=11;result.set_operations=true;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.window_values){result.format_version=12;result.window_values=true;result.set_operations=fragment.set_operations;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.window_ranges){result.format_version=13;result.window_ranges=true;result.window_values=fragment.window_values;result.set_operations=fragment.set_operations;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.values){result.format_version=14;result.values=true;result.window_ranges=fragment.window_ranges;result.window_values=fragment.window_values;result.set_operations=fragment.set_operations;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.subqueries){result.format_version=15;result.subqueries=true;result.values=fragment.values;result.window_ranges=fragment.window_ranges;result.window_values=fragment.window_values;result.set_operations=fragment.set_operations;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.generators){result.format_version=16;result.generators=true;result.subqueries=fragment.subqueries;result.values=fragment.values;result.window_ranges=fragment.window_ranges;result.window_values=fragment.window_values;result.set_operations=fragment.set_operations;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.join_keys){result.format_version=17;result.join_keys=true;result.generators=fragment.generators;result.subqueries=fragment.subqueries;result.values=fragment.values;result.window_ranges=fragment.window_ranges;result.window_values=fragment.window_values;result.set_operations=fragment.set_operations;result.any_join=fragment.any_join;result.window=fragment.window;result.window_frames=fragment.window_frames;result.composition=fragment.composition;result.state_codec=fragment.state_codec;}
    if(fragment.range){result.format_version=fragment.range->sampled?52:!fragment.range->output_keys.empty()?45:fragment.range->key_type_identity.empty()?19:33;result.state_codec=fragment.state_codec;result.range=fragment.range;}
    if(fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::PartitionedNestedLoopJoin) {
        result.format_version=fragment.state_codec?35:fragment.extended_nested_loop?34:20;
        result.state_codec=fragment.state_codec;
    }
    if(fragment.composite_join_keys) {
        result.format_version=51;result.join_keys=true;result.state_codec=fragment.state_codec;
    }
    if(!fragment.output_lineage.empty()) {
        result.format_version=fragment.preserved_join_lineage?50:fragment.state_codec?28:21;result.state_codec=fragment.state_codec;result.output_lineage=fragment.output_lineage;
        for(auto &lineage:result.output_lineage) {
            const auto source=std::find_if(result.sources.begin(),result.sources.end(),[&](const auto &s){return s.port==lineage.source.port;});
            if(source==result.sources.end() || lineage.source.field>=source->schema.size() || lineage.output>=result.output_schema.size())
                throw std::invalid_argument("native output lineage signature mismatch");
            lineage.source.field=source->schema[lineage.source.field].id;
            lineage.output=result.output_schema[lineage.output].id;
        }
    }
    if (fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::MapPipeline) result.format_version = 22;
    if (fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::UnionLocal) result.format_version = 23;
    if (fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::GroupedUnionLocal) result.format_version = 24;
    if (fragment.partitioning && fragment.partitioning->scope == NativePartitionScope::PartialWindow) result.format_version = fragment.general_window_candidates ? 97 : fragment.ordered_window_candidates ? 89 : 25;
    if(fragment.partition_pairs){
        result.partition_pairs=true;
        if (fragment.outer_skew_join==NativeOuterSkewJoin::Left) result.format_version=left_outer_skew_join_format;
        else if (fragment.outer_skew_join==NativeOuterSkewJoin::Right) result.format_version=right_outer_skew_join_format;
        else result.format_version=fragment.partitioning && fragment.partitioning->scope==NativePartitionScope::PartitionedNestedLoopJoin?53:27;
    }
    if (fragment.state_codec && fragment.window && fragment.partitioning &&
        fragment.partitioning->scope==NativePartitionScope::HashWindow) result.format_version=29;
    if (fragment.partitioning && (fragment.partitioning->scope==NativePartitionScope::HashSet ||
        (fragment.partitioning->scope==NativePartitionScope::HashDistinct && fragment.state_codec && !fragment.ordered_distinct))) result.format_version=30;
    if(fragment.partitioned_subquery)result.format_version=fragment.state_codec?38:37;
    if(fragment.local_pipeline) {result.format_version=fragment.state_codec?40:39;result.state_codec=fragment.state_codec;}
    if((fragment.input_pipeline || fragment.input_limits || fragment.input_topk || fragment.input_sort) && !fragment.range_input && !fragment.collection_partitions)
        throw std::invalid_argument("input pipeline requires its original partitioned input contract");
    if(fragment.range_input) {result.format_version=fragment.input_sort?81:fragment.input_topk?79:fragment.input_limits?75:fragment.input_pipeline?71:69;result.range_input=fragment.range_input;result.generators=true;}
    if(fragment.collection_partitions) {result.format_version=fragment.input_sort?80:fragment.input_topk?78:fragment.input_limits?74:fragment.input_pipeline?70:68;result.collection_partitions=fragment.collection_partitions;}
    if(fragment.zero_limit) {
        if(!fragment.local_pipeline || fragment.local_sort_lineage)
            throw std::invalid_argument("zero-bound capability requires an ordinary local pipeline");
        result.format_version=67;result.state_codec=fragment.state_codec;
    }
    if(fragment.ordered_left_join && !fragment.ordered_join)throw std::invalid_argument("ordered LEFT requires ordered Join capability");
    if(fragment.ordered_existence_join && (!fragment.ordered_join || fragment.ordered_left_join || fragment.ordered_existence_join>3))
        throw std::invalid_argument("ordered existence requires one exact type qualification");
    if(fragment.ordered_outer_join && (!fragment.ordered_join || fragment.ordered_left_join || fragment.ordered_existence_join || fragment.ordered_outer_join>2))
        throw std::invalid_argument("ordered outer requires one exact SMJ type qualification");
    if (fragment.ordered_join) {
        if (fragment.partition_pairs) {
            result.format_version = ordered_inner_skew_join_format;
        } else if (!fragment.output_lineage.empty()) {
            if (fragment.ordered_existence_join || fragment.ordered_outer_join == 2)
                throw std::invalid_argument("ordered Join lineage requires a qualified preserved side");
            result.format_version = fragment.ordered_left_join ? ordered_left_join_lineage_format :
                fragment.ordered_outer_join ? ordered_right_join_lineage_format : ordered_inner_join_lineage_format;
        } else {
            result.format_version = fragment.ordered_outer_join ? 91 + fragment.ordered_outer_join :
                fragment.ordered_existence_join == 3 ? ordered_mark_join_format :
                fragment.ordered_existence_join ? 75 + fragment.ordered_existence_join : fragment.ordered_left_join ? 72 : 65;
        }
        result.join_keys = true;
        result.state_codec = fragment.state_codec &&
            (fragment.ordered_left_join || ordered_join_wide_payload_format(result.format_version));
    }
    if(fragment.local_sort_lineage) {result.format_version=66;result.state_codec=fragment.state_codec;}
    if(fragment.expand) {result.format_version=82;}
    if(fragment.merge_rows) {result.format_version=100;}
    if(fragment.merge_target_id) {result.format_version=101;}
    if(fragment.replicate_rows) {result.format_version=94;result.state_codec=fragment.state_codec;}
    if(fragment.full_outer_stage) {
        if(fragment.full_outer_stage>2 || !fragment.partitioning || fragment.partitioning->scope!=NativePartitionScope::Single)throw std::invalid_argument("Full BNLJ phase requires complete Single input");
        result.format_version=94+fragment.full_outer_stage;
    }
    if(fragment.seeded_generator) {result.format_version=fragment.state_codec?42:41;result.state_codec=fragment.state_codec;}
    if(fragment.offset) {result.format_version=fragment.state_codec?44:43;result.state_codec=fragment.state_codec;result.offset=fragment.offset;result.rank=fragment.rank;}
    if(fragment.rank){result.format_version=fragment.state_codec?48:47;result.state_codec=fragment.state_codec;result.rank=fragment.rank;}
    if(fragment.state_window){result.format_version=49;result.state_codec=fragment.state_codec;}
    if(fragment.aggregate_lineage) result.format_version=fragment.partitioning->scope==NativePartitionScope::PartialAggregate?56:54;
    if(fragment.composite_window_keys) result.format_version=55;
    if(fragment.composite_distinct_keys) result.format_version=fragment.ordered_distinct?58:57;
    if(fragment.composite_set_keys) result.format_version=59;
    if(fragment.composite_join_reuse) result.format_version=60;
    if(fragment.window_lineage) result.format_version=61;
    if(fragment.composite_aggregate_lineage) result.format_version=62;
    if(fragment.dedup_lineage) result.format_version=63;
    if(fragment.left_build_nested_loop) result.format_version=64;
    if(fragment.general_window_candidates && !fragment.ordered_window_candidates)
        throw std::invalid_argument("general window candidate requires its ordered capability");
    if(fragment.ordered_window_candidates && result.format_version!=(fragment.general_window_candidates?97u:89u))
        throw std::invalid_argument("ordered window candidate cannot acquire another native capability");
    return result;
}

static void validate_native_task_signature(const NativeFragment &fragment, const NativeTaskFragment &result) {
    const bool route=fragment.range && fragment.range->role==NativeRangeRole::Route;
    const auto width=route?result.output_schema.size()-1:result.output_schema.size();
    if (fragment.types.size() != (route ? width + 2 : width))
        throw std::invalid_argument("native task output schema differs from compiled signature: output width=" +
            std::to_string(result.output_schema.size()) + " compiled width=" + std::to_string(fragment.types.size()));
    for (size_t i = 0; i < width; ++i) {
        if (result.output_schema[i].name != fragment.names[i] || !wire_type_matches(result.output_schema[i].type,fragment.types[i]))
            throw std::invalid_argument("native task output schema differs from compiled signature at slot " + std::to_string(i) +
                ": output " + result.output_schema[i].name + " compiled " + fragment.names[i] + " " + fragment.types[i].ToString());
    }

}

NativeTaskFragment native_task_fragment(const NativeFragment &fragment,
    std::vector<NativeTaskSource> sources, Schema output_schema) {
    auto result=assemble_native_task_fragment(fragment,std::move(sources),std::move(output_schema));
    validate_native_task_fragment(result);
    validate_native_task_signature(fragment,result);
    return result;
}

std::shared_ptr<const TaskComputationBase> finalize_native_task_fragment(const NativeFragment &fragment,
    std::vector<NativeTaskSource> sources, Schema output_schema) {
    auto result=make_task_computation_base(assemble_native_task_fragment(fragment,std::move(sources),std::move(output_schema)));
    validate_native_task_signature(fragment,result->fragment());
    return result;
}
} // namespace lemo
