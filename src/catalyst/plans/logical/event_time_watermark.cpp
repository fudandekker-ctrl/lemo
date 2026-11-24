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
#include "cspark/catalyst/plans/logical/event_time_watermark.hpp"
#include <sstream>
#include <iomanip>
#include <stdexcept>
namespace cspark::catalyst {
namespace {
int64_t checked_multiply(int64_t a,int64_t b) {
    int64_t result;
    if (__builtin_mul_overflow(a,b,&result)) throw std::overflow_error("watermark delay long overflow");
    return result;
}
int64_t checked_add(int64_t a,int64_t b) {
    int64_t result;
    if (__builtin_add_overflow(a,b,&result)) throw std::overflow_error("watermark delay long overflow");
    return result;
}
bool same_interval(const duckdb::interval_t &a,const duckdb::interval_t &b) {
    // CalendarInterval structural identity is component-based; native SQL
    // interval comparison is not the equality contract of a logical node.
    return a.months==b.months && a.days==b.days && a.micros==b.micros;
}
size_t interval_hash(const duckdb::interval_t &value) {
    return std::hash<int32_t>{}(value.months) ^ (std::hash<int32_t>{}(value.days)<<1) ^ (std::hash<int64_t>{}(value.micros)<<2);
}
std::string interval_string(const duckdb::interval_t &value) {
    return std::to_string(value.months)+" months "+std::to_string(value.days)+" days "+std::to_string(value.micros)+" micros";
}
AttributePtr attribute(const LogicalPlan::Expressions &expressions) {
    if(expressions.size()!=1)throw std::invalid_argument("watermark requires one event-time attribute");
    auto access = CurrentAccess::get();
    auto result=access.cast<const Attribute>(expressions[0]);
    if(!result)throw std::invalid_argument("watermark event time must remain an Attribute");
    return result;
}
}
int64_t EventTimeWatermark::get_delay_ms(const duckdb::interval_t &delay) {
    constexpr int64_t micros_per_day=86400000000LL;
    const auto months=checked_multiply(31*micros_per_day,delay.months);
    const auto days=checked_multiply(micros_per_day,delay.days);
    return checked_add(delay.micros,checked_add(days,months))/1000;
}
LogicalPlan::Attributes EventTimeWatermark::update_event_time_column(const Attributes &attributes,int64_t delay_ms,const AttributePtr &event_time) {
    if(!event_time)throw std::invalid_argument("null watermark event time");
    Attributes result;
    for(const auto &item:attributes) {
        if(item->semantic_equals(*event_time)) {
            auto metadata=MetadataBuilder().with_metadata(item->metadata()).put(delay_key,delay_ms).build();
            result.push_back(item->with_metadata(std::move(metadata)));
        } else if(item->metadata().contains(delay_key)) {
            auto metadata=MetadataBuilder().with_metadata(item->metadata()).remove(delay_key).build();
            result.push_back(item->with_metadata(std::move(metadata)));
        } else result.push_back(item);
    }
    return result;
}
EventTimeWatermark::GCArgs EventTimeWatermark::prepare(PlanningOwnerAccess &access, NodeId node_id,
        AttributePtr event_time, duckdb::interval_t delay, Ptr child) {
    Children raw_children{child};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    const auto output = update_event_time_column(child->output(), get_delay_ms(delay), event_time);
    StoredOutput stored;
    stored.reserve(output.size());
    for (const auto &attribute : output) stored.push_back(access.member(attribute));
    return {std::move(origin), std::move(children), {qualify_native(node_id), access.member(event_time),
        qualify_native(delay), std::move(stored)}};
}
EventTimeWatermark::EventTimeWatermark(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
std::string EventTimeWatermark::arg_string(size_t fields) const { return event_time()->simple_string(fields)+", "+interval_string(delay()); }
LogicalPlan::JsonFields EventTimeWatermark::json_fields() const {
    std::ostringstream id;id<<std::hex<<std::setfill('0');for(auto byte:node_id())id<<std::setw(2)<<unsigned(byte);
    return {{"nodeId",quote_json(id.str())},{"eventTime",event_time()->to_json()},{"delay",quote_json(interval_string(delay()))}};
}
LogicalPlan::Ptr EventTimeWatermark::copy_with_expressions(Expressions expressions) const { auto access = CurrentAccess::get();return NodeFactory<EventTimeWatermark>::make(access, node_id(),attribute(expressions),delay(),child()); }
LogicalPlan::Ptr EventTimeWatermark::copy_with_children(Children children) const { auto access = CurrentAccess::get();return NodeFactory<EventTimeWatermark>::make(access, node_id(),event_time(),delay(),children.at(0)); }
bool EventTimeWatermark::same_parameters(const LogicalPlan &other) const { const auto &node=static_cast<const EventTimeWatermark &>(other);return node_id()==node.node_id()&&event_time()->fast_equals(*node.event_time())&&same_interval(delay(),node.delay()); }
size_t EventTimeWatermark::parameter_hash() const { size_t hash=interval_hash(delay())^event_time()->hash_code();for(auto byte:node_id())hash=hash*31+byte;return hash; }
UpdateEventTimeWatermarkColumn::GCArgs UpdateEventTimeWatermarkColumn::prepare(PlanningOwnerAccess &access,
        AttributePtr event_time, std::optional<duckdb::interval_t> delay, Ptr child) {
    Children raw_children{std::move(child)};
    auto origin = capture_origin();
    auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
    if (!event_time) throw std::invalid_argument("null watermark event time or child");
    std::optional<QualifiedNative<duckdb::interval_t>> stored_delay;
    if (delay) stored_delay.emplace(qualify_native(*delay));
    return {std::move(origin), std::move(children), {access.member(event_time), std::move(stored_delay)}};
}
UpdateEventTimeWatermarkColumn::UpdateEventTimeWatermarkColumn(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
LogicalPlan::Attributes UpdateEventTimeWatermarkColumn::output() const {
    return delay()?EventTimeWatermark::update_event_time_column(child()->output(),EventTimeWatermark::get_delay_ms(*delay()),event_time()):child()->output();
}
std::string UpdateEventTimeWatermarkColumn::arg_string(size_t fields) const { return event_time()->simple_string(fields)+", "+(delay()?interval_string(*delay()):"None"); }
LogicalPlan::JsonFields UpdateEventTimeWatermarkColumn::json_fields() const { return {{"eventTime",event_time()->to_json()},{"delay",delay()?quote_json(interval_string(*delay())):"null"}}; }
LogicalPlan::Ptr UpdateEventTimeWatermarkColumn::copy_with_expressions(Expressions expressions) const { auto access = CurrentAccess::get();return NodeFactory<UpdateEventTimeWatermarkColumn>::make(access, attribute(expressions),delay(),child()); }
LogicalPlan::Ptr UpdateEventTimeWatermarkColumn::copy_with_children(Children children) const { auto access = CurrentAccess::get();return NodeFactory<UpdateEventTimeWatermarkColumn>::make(access, event_time(),delay(),children.at(0)); }
bool UpdateEventTimeWatermarkColumn::same_parameters(const LogicalPlan &other) const { const auto &node=static_cast<const UpdateEventTimeWatermarkColumn &>(other);return event_time()->fast_equals(*node.event_time())&&bool(delay())==bool(node.delay())&&(!delay()||same_interval(*delay(),*node.delay())); }
size_t UpdateEventTimeWatermarkColumn::parameter_hash() const { return event_time()->hash_code()^(delay()?interval_hash(*delay())^1:0); }
} // namespace cspark::catalyst
