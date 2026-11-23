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
// map/flatMap semantics also follow Scala 2.13.16 Iterator.scala.
// Copyright EPFL and Lightbend, Inc. dba Akka (Apache-2.0).
#pragma once
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>
namespace cspark::catalyst {
// Single-pass adaptation of the Iterator operations used by QueryPlanner.
// map.hasNext delegates availability; map's function runs only at next().
// Copies share a cursor. This is not a concurrent or replayable collection.
template<class T> class Iterator {
public:
    using Producer=std::function<std::optional<T>()>;
    explicit Iterator(Producer producer):state_(producer_state(std::move(producer))) {}
    static Iterator from_callbacks(std::function<bool()> has_next,std::function<T()> next) {
        if (!has_next || !next) throw std::invalid_argument("missing Iterator callback");
        return Iterator(std::make_shared<State>(std::move(has_next),std::move(next)));
    }
    static Iterator from_values(std::vector<T> values) {
        struct Values {std::vector<T> values;size_t position=0;};
        auto data=std::make_shared<Values>(Values{std::move(values),0});
        return from_callbacks([data] {return data->position<data->values.size();},
            [data] {return std::move(data->values[data->position++]);});
    }
    static Iterator singleton(T value) { return from_values({std::move(value)}); }
    static Iterator empty_iterator() { return from_values({}); }
    bool has_next() const {
        if (!state_->has_next) return false;
        if (state_->has_next()) return true;
        state_->has_next={};state_->next={};return false;
    }
    T next() const {
        if (!has_next()) throw std::out_of_range("next on empty Iterator");
        return state_->next();
    }
    template<class U,class F> Iterator<U> map(F function) const {
        return Iterator<U>::from_callbacks([input=*this] {return input.has_next();},
            [input=*this,function=std::move(function)]() mutable {return function(input.next());});
    }
    template<class U,class F> Iterator<U> flat_map(F function) const {
        struct Flat {
            Iterator input;F function;std::optional<Iterator<U>> inner;bool ready=false;
        };
        auto data=std::make_shared<Flat>(Flat{*this,std::move(function),{},false});
        return Iterator<U>::from_callbacks([data] {
            if (data->ready) return true;
            while (!data->inner || !data->inner->has_next()) {
                if (!data->input.has_next()) return false;
                data->inner.reset();
                data->inner=data->function(data->input.next());
            }
            data->ready=true;return true;
        },[data] {data->ready=false;return data->inner->next();});
    }
private:
    struct State {
        State(std::function<bool()> has,std::function<T()> value):has_next(std::move(has)),next(std::move(value)) {}
        std::function<bool()> has_next;std::function<T()> next;
    };
    struct BufferedProducer {Producer producer;std::optional<T> buffer;};
    static std::shared_ptr<State> producer_state(Producer producer) {
        if (!producer) throw std::invalid_argument("missing Iterator producer");
        auto data=std::make_shared<BufferedProducer>(BufferedProducer{std::move(producer),{}});
        return std::make_shared<State>([data] {
            if (data->buffer) return true;
            if (!data->producer) return false;
            data->buffer=data->producer();
            if (!data->buffer) data->producer={};
            return bool(data->buffer);
        },[data] {auto result=std::move(*data->buffer);data->buffer.reset();return result;});
    }
    explicit Iterator(std::shared_ptr<State> state):state_(std::move(state)) {}
    std::shared_ptr<State> state_;
};
} // namespace cspark::catalyst
