#ifndef CSPARK_PG_INTERNAL_H
#define CSPARK_PG_INTERNAL_H
#include <postgres.h>
#include "cspark/frontend/pg_bridge.h"
#include <access/table.h>
#include <access/reloptions.h>
#include <access/xact.h>
#include <access/xlog.h>
#include <catalog/pg_foreign_table_d.h>
#include <catalog/pg_class_d.h>
#include <catalog/pg_collation_d.h>
#include <catalog/pg_namespace_d.h>
#include <catalog/pg_type_d.h>
#include <commands/defrem.h>
#include <executor/executor.h>
#include <foreign/fdwapi.h>
#include <foreign/foreign.h>
#include <fmgr.h>
#include <lib/stringinfo.h>
#include <miscadmin.h>
#include <nodes/extensible.h>
#include <nodes/makefuncs.h>
#include <nodes/nodeFuncs.h>
#include <optimizer/pathnode.h>
#include <optimizer/planmain.h>
#include <optimizer/planner.h>
#include <optimizer/restrictinfo.h>
#include <parser/analyze.h>
#include <storage/latch.h>
#include <tcop/utility.h>
#include <tcop/portal_engine.h>
#include <tcop/pquery.h>
#include <utils/portal.h>
#if PG_PORTAL_ENGINE_ABI != 2
#error "cspark requires the patched PostgreSQL Portal engine ABI"
#endif
#include <tcop/tcopprot.h>
#include <utils/builtins.h>
#include <utils/date.h>
#include <utils/datum.h>
#include <utils/datetime.h>
#include <utils/guc.h>
extern char *cspark_write_operation;
char *cspark_pg_write_scope(void);
#include <utils/lsyscache.h>
#include <utils/memutils.h>
#include <utils/pg_locale.h>
#include <utils/rel.h>
#include <utils/wait_event.h>

bool cspark_pg_schema_utility(PlannedStmt *,const char *,bool,ProcessUtilityContext,ParamListInfo,QueryEnvironment *,DestReceiver *,QueryCompletion *,ProcessUtility_hook_type);
void cspark_pg_register_ddl(void);
extern bool cspark_pg_control_command;
extern char *cspark_master_endpoint;
extern int cspark_partition_count, cspark_batch_rows, cspark_batch_bytes;
void cspark_pg_unsupported(const char *message) pg_attribute_noreturn();
void cspark_pg_abi_error(const CsparkPgError *error) pg_attribute_noreturn();
void cspark_pg_wait_fd(int fd);
bool cspark_pg_mapped(Oid relid);
const char *cspark_pg_mapped_source(Oid relid);
const char *cspark_pg_mapped_table_id(Oid relid);
bool cspark_pg_business(Query *query);
bool cspark_pg_integer_series(Node *node);
bool cspark_pg_generator(Node *node);
bool cspark_pg_local_guard(Node *node, void *context);
void cspark_pg_check_parameters(Query *query);
Oid cspark_pg_output_type(uint32_t type);
void *cspark_pg_read_sources(const char **names, uint32_t count);
PlannedStmt *cspark_pg_plan_business(Query *query, const char *text, int options, ParamListInfo params, planner_hook_type previous);
char *cspark_pg_adapt_plan(PlannedStmt *plan, ParamListInfo params);
/* Caller frees the C++ handle with cspark_pg_plan_free, including PG errors. */
void *cspark_pg_adapt_owned_plan(PlannedStmt *plan, ParamListInfo params);
void cspark_pg_register_runtime(void);
void cspark_pg_prepare_native_query(ParseState *pstate,Query *query);
void *cspark_pg_describe_native(const CsparkPgQuery *query);
#endif
