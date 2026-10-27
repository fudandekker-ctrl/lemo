# Agent Working Agreement

This file defines how agents work in this repository. Project architecture, interfaces, capabilities and document ownership are maintained in the linked documents.

## Before making changes

- Confirm the user-assigned scope. Inspect relevant source, dependencies and Git state; preserve existing uncommitted work.
- Read the [standard design](docs/design/README.md) and the detailed contracts relevant to the task. Check [module ownership](docs/reference/modules.md) before changing module boundaries or dependencies.
- Use the [document index](docs/README.md) to find authoritative information. Historical work items and past authorizations do not authorize new work.
- Batch independent read-only checks; perform dependent or risky operations in sequence.

## Making changes

- Make the smallest complete change that satisfies the task. Explain any necessary scope expansion before proceeding beyond the assigned scope.
- Work within the established architecture and technology choices. Do not independently change core responsibilities, the main execution path, public contracts or core runtime dependencies. If such a change is necessary, present source or reproduction evidence, impact and the smallest compatible alternative, then discuss it with the user.
- Investigate missing capabilities along the existing implementation before proposing structural changes. Ordinary compatible implementation work within the authorized scope does not require repeated approval.
- Follow the [document maintenance rules](docs/README.md#内容维护规则). Update the owning document when behavior or contracts change; link to existing conclusions instead of copying them.

## Protecting work and artifacts

- Do not overwrite others' changes or remove active processes, installations, builds, query data or reproducibility evidence outside the task's scope. Generated directories such as `.deps/`, `build/` and `runs/` are not automatically disposable.
- Keep dependency versions and checksums explicit. Follow the relevant deployment guide when upgrading; preserve existing installations and recovery evidence.
- Do not commit credentials or generated query data. Do not push unless authorized.

## Verification and delivery

- Select verification by affected behavior and contracts using the [testing rules](docs/testing/README.md). During iteration, run focused affected tests; prepare code, documentation, build and environment before one final scope-appropriate regression.
- Preview test registration and labels. Do not repeat quick checks covered by acceptance; broaden verification only for changed artifacts, failures, unresolved risks or an explicit repository requirement.
- Separate environment/bootstrap failures from product failures. Documentation-only changes require content, local-link and diff checks, not engine regression. Run the module-boundary check when changing ownership or includes, as specified in the module reference.
- Report the actual artifact, selected verification scope, results, remaining uncertainty and commit/push status. Distinguish design from implementation, and implementation from validation; do not extrapolate beyond the tested artifact or environment.
- Keep commits focused on complete behavior boundaries and use imperative subjects.

## Coding conventions

- Use C++17 in the main build, four-space indentation, `snake_case` functions/variables, `PascalCase` classes and trailing underscores for private members. Manage DuckDB resources with RAII.
- Extend existing tests for real behavior and failure boundaries; keep fault injection in test workers.
- Quote SQL paths with `sql_string()` and launch workers without a shell.
