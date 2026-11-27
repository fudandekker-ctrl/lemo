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
// Nominal domains from Scala 2.13.16 IterableOnce/Iterator, fixed by Spark 4.0.1.
#pragma once
namespace lemo::execution {
// Type relationships only. No collection operations, data fields, iterator
// allocation, SQL values or execution implementation are supplied here.
class AnyIterableOnce {
public:
    virtual ~AnyIterableOnce() = 0;
protected:
    AnyIterableOnce() = default;
};
inline AnyIterableOnce::~AnyIterableOnce() = default;
class AnyIterator : public AnyIterableOnce {
public:
    ~AnyIterator() override = 0;
protected:
    AnyIterator() = default;
};
inline AnyIterator::~AnyIterator() = default;
} // namespace lemo::execution
