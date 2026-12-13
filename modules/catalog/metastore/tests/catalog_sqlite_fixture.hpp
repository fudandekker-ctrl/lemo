#pragma once
#include "gtest_runner.hpp"
#include <sqlite3.h>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <memory>
namespace lemo::test {
class CatalogSqliteFixture : public ::testing::Test {
protected:
    std::filesystem::path root;
    std::filesystem::path database;
    void SetUp() override {
        auto pattern = (std::filesystem::temp_directory_path() / "lemo-catalog-unit-XXXXXX").string();
        const auto value = mkdtemp(pattern.data()); ASSERT_NE(value, nullptr);
        root = std::filesystem::canonical(value); database = root / "catalog.sqlite";
    }
    void TearDown() override {
        if (HasFailure()) std::cerr << "Catalog UT fixture retained: " << root << '\n';
        else if (!root.empty()) { std::error_code error; std::filesystem::remove_all(root, error); EXPECT_FALSE(error) << error.message(); }
    }
    void sql(const std::string &text) const {
        sqlite3 *raw = nullptr;
        const auto opened = sqlite3_open(database.c_str(), &raw);
        std::unique_ptr<sqlite3, decltype(&sqlite3_close)> connection(raw, sqlite3_close);
        if (opened != SQLITE_OK) throw std::runtime_error("fixture SQLite open");
        char *message = nullptr;
        const auto result = sqlite3_exec(raw, text.c_str(), nullptr, nullptr, &message);
        const std::string detail = message ? message : ""; sqlite3_free(message);
        if (result != SQLITE_OK) throw std::runtime_error("fixture SQL: " + detail);
    }
};
} // namespace lemo::test
