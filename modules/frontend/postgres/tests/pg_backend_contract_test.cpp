#include "gtest_runner.hpp"
#include "../src/pg/field_contract.h"
#include <array>
#include <limits>
#include <string>

TEST(PgBackendPolicy, EveryOwnedScalarMapsToItsPublicPgCarrier) {
    const std::array<uint32_t,19> expected{
        INT8OID,NUMERICOID,BOOLOID,TEXTOID,DATEOID,INT4OID,FLOAT8OID,INT2OID,FLOAT4OID,
        UUIDOID,BYTEAOID,TIMESTAMPOID,TIMEOID,TIMESTAMPTZOID,INT2OID,INT2OID,INT4OID,INT8OID,NUMERICOID};
    for(uint32_t kind=0;kind<expected.size();++kind) {
        SCOPED_TRACE(kind);
        EXPECT_EQ(lemo_pg_owned_type_oid(kind),expected[kind]);
    }
    EXPECT_EQ(lemo_pg_owned_type_oid(19),0u);
    EXPECT_EQ(lemo_pg_owned_type_oid(std::numeric_limits<uint32_t>::max()),0u);
}

TEST(PgBackendPolicy, DeclaredDecimalAndUnsignedCarrierHaveDifferentTypmodRules) {
    LemoPgField field{};field.type=1;field.precision=12;field.scale=3;
    EXPECT_EQ(lemo_pg_declared_field_typmod(&field,4),786439);
    EXPECT_EQ(lemo_pg_public_field_typmod(&field,4),786439);
    field.precision=38;field.scale=38;
    EXPECT_EQ(lemo_pg_public_field_typmod(&field,4),2490410);
    field.type=18;
    EXPECT_EQ(lemo_pg_declared_field_typmod(&field,4),-1);
    EXPECT_EQ(lemo_pg_public_field_typmod(&field,4),1310724);
    for(uint32_t kind=0;kind<18;++kind)if(kind!=1) {
        field.type=kind;
        EXPECT_EQ(lemo_pg_public_field_typmod(&field,4),-1);
    }
}

TEST(PgBackendPolicy, WriteOperationAllowsUnsetOrExactLowercaseHexIdentity) {
    EXPECT_TRUE(lemo_pg_valid_write_operation(nullptr));
    EXPECT_TRUE(lemo_pg_valid_write_operation("0123456789abcdef0123456789abcdef"));
    for(const auto &value:{std::string(),std::string(31,'a'),std::string(33,'a'),
                           std::string(32,'A'),std::string(32,'g'),std::string(31,'0')+" "}) {
        SCOPED_TRACE(value);
        EXPECT_FALSE(lemo_pg_valid_write_operation(value.c_str()));
    }
}

TEST(PgBackendPolicy, ReadAdmissionSeparatesAutocommitReadonlyAndIsolation) {
    EXPECT_EQ(lemo_pg_read_execution_policy(1,0,0),0);
    EXPECT_EQ(lemo_pg_read_execution_policy(1,0,1),0);
    EXPECT_EQ(lemo_pg_read_execution_policy(1,1,1),0);
    EXPECT_EQ(lemo_pg_read_execution_policy(1,1,0),2);
    // Isolation refusal takes precedence over a writable transaction refusal.
    for(int transaction:{0,1})for(int readonly:{0,1})
        EXPECT_EQ(lemo_pg_read_execution_policy(0,transaction,readonly),1);
}

TEST(PgBackendPolicy, WriteAdmissionRequiresWritableReadCommittedAutocommit) {
    for(int read_committed:{0,1})for(int transaction:{0,1})for(int readonly:{0,1}) {
        SCOPED_TRACE(::testing::Message()<<read_committed<<transaction<<readonly);
        EXPECT_EQ(bool(lemo_pg_write_execution_allowed(read_committed,transaction,readonly)),
                  read_committed==1 && transaction==0 && readonly==0);
    }
}

TEST(PgBackendPolicy, ScalarRepresentabilityUsesLengthRatherThanCStringTerminator) {
    const char value[]={'a','\0','b'};
    EXPECT_FALSE(lemo_pg_scalar_has_nul(value,0));
    EXPECT_FALSE(lemo_pg_scalar_has_nul(value,1));
    EXPECT_TRUE(lemo_pg_scalar_has_nul(value,2));
    EXPECT_TRUE(lemo_pg_scalar_has_nul(value,3));
    EXPECT_FALSE(lemo_pg_scalar_has_nul("",0));
    EXPECT_FALSE(lemo_pg_scalar_has_nul("你好",6));
}

TEST(PgBackendPolicy, DdlReplyRequiresEveryIdentityCoordinate) {
    const std::array<const char *,4> expected{"operation","mapping","source","table"};
    EXPECT_TRUE(lemo_pg_ddl_identity_matches("operation","mapping","source","table",
                                            "operation","mapping","source","table"));
    for(size_t mismatch=0;mismatch<expected.size();++mismatch) {
        auto actual=expected;actual[mismatch]="foreign";
        SCOPED_TRACE(mismatch);
        EXPECT_FALSE(lemo_pg_ddl_identity_matches(actual[0],actual[1],actual[2],actual[3],
                                                  expected[0],expected[1],expected[2],expected[3]));
    }
    EXPECT_TRUE(lemo_pg_ddl_identity_matches("op","map","src","","op","map","src",""));
    EXPECT_FALSE(lemo_pg_ddl_identity_matches("op","map","src","table","op","map","src",""));
}

int main(int argc,char **argv) {
    lemo::test::initialize_googletest(argc,argv);
    return RUN_ALL_TESTS();
}
