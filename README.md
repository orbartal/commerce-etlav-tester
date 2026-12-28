# CommerceETLAV Tester

[← CommerceETLAV Manager](https://github.com/orbartal/commerce-etlav-manager) | [Generator](https://github.com/orbartal/commerce-etlav-generator) | [Ingestor](https://github.com/orbartal/commerce-etlav-ingestor) | [InfraGate](https://github.com/orbartal/commerce-etlav-infra-gateway)

Tester orchestrates and validates CommerceETLAV's event-processing pipeline.
It executes registered Tasks, tracks their progress, and persists final reports in PostgreSQL.
REST clients and Maven/JUnit use the same running Tester service.

This README specifies the design and implementation requirements for the MVP.
It is not a claim that the service has already been implemented.

## Table of Contents

1. [Context and Goals](#1-context-and-goals)
2. [Concepts and Model](#2-concepts-and-model)
3. [Architecture and Technology](#3-architecture-and-technology)
4. [Generic Task Execution](#4-generic-task-execution)
5. [Scenario and Test Lifecycle](#5-scenario-and-test-lifecycle)
6. [Event Validation](#6-event-validation)
7. [First E2E Test](#7-first-e2e-test)
8. [Persistence and Recovery](#8-persistence-and-recovery)
9. [Reports](#9-reports)
10. [REST APIs](#10-rest-apis)
11. [Configuration](#11-configuration)
12. [Development and Deployment](#12-development-and-deployment)
13. [Implementation Verification](#13-implementation-verification)
14. [MVP Boundaries and References](#14-mvp-boundaries-and-references)

---

## 1. Context and Goals

### 1.1 Project Context

CommerceETLAV is a local, Docker-based, open-source demonstration of Big Data, ETL, analytics, and AI/ML.
The first runnable end-to-end (E2E) Test covers only the event-processing flow:

**Generator → Kafka → Ingestor → MinIO**

Tester and InfraGate are supporting test services, not production event-processing components.
The Manager repository provides the Docker Compose environment.

```mermaid
flowchart LR
    G[Generator] --> K[(Kafka)]
    K --> I[Ingestor]
    I --> M[(MinIO)]
    T[Tester] -->|REST| G
    T -->|REST| I
    T -->|REST| IG[InfraGate]
    IG --> K
    IG --> M
    T --> DB[(Tester PostgreSQL)]
```

### 1.2 Responsibilities

- Register static Scenarios and validate their configuration, database metadata, and Java implementations.
- Admit and execute one Task at a time, with sequential nonblocking Step invocations.
- Prepare a clean event-processing environment through existing service APIs.
- Trigger event publication and verify processing, identity, selected event fields, and ordering.
- Track Task progress, record failures, and persist one final report.
- Expose Scenario definitions, Task history, reports, notes, review, and Tester operational state through REST.
- Require manual review and recovery after unsuccessful or interrupted execution.

### 1.3 Scope

MVP prioritizes a simple, reproducible demonstration rather than an optimized workflow engine.
Tester does not implement publication, Kafka consumption, MinIO persistence, or direct infrastructure cleanup.
It uses Generator and Ingestor REST APIs and accesses Kafka and MinIO exclusively through InfraGate.
Analytics and AI/ML validation will be introduced in later Test Scenarios.

## 2. Concepts and Model

| Term | Definition |
|---|---|
| Scenario | Static definition of a Task, registered using a UUID and a Java implementation. |
| ScenarioType | Type of registered Scenario; only `TEST` in MVP. |
| ParentTask | One runtime execution of a Scenario, identified by a newly generated UUID. |
| TaskStep | One logical action, query, or local computation in an ordered Task plan. |
| Invocation | One execution of a TaskStep. Repeats reuse the same logical Step instance. |
| Test | A subtype of ParentTask containing Test-specific logic and phase boundaries. |
| TestPhases | Inclusive boundaries of the Scenario phase within a Test's ordered Step list. |
| TaskReportStep | Specialized TaskStep that generates and persists the Task's final report. |
| TestTestReport | Specialized TaskReportStep for Test-specific report content. |
| TaskError | One error occurrence with a UUID and its Task or Step-invocation context. |
| Report | One final JSONB document associated with a Task. |
| Reviewed | Persistent flag that records automatic review of success or manual review of completion. |
| Trigger | Source of a Task execution request: `REST_API` or `MAVEN_TEST`. |

A Scenario is not an execution. Multiple executions of the same Scenario create different Tasks and reports.
A Tester Scenario is distinct from a Generator Scenario.
The first Tester Scenario references one Generator Scenario UUID.

Every Test is a ParentTask, but future ParentTasks may perform other operations, such as automatic cleanup.
A Step used by a Test is still a TaskStep; there is no separate ordinary TestStep subtype.
A Step implementation may appear at several positions in one Task.
Each occurrence has a distinct instance and index. Repeated invocations of that occurrence reuse its instance.

Each ParentTask is constructed with an ordered list of ordinary Steps and one final TaskReportStep.
A Test receives ordinary Steps and one TestTestReport.
The constructor appends the supplied report Step as the last Step.
The plan is fixed for that execution, and its Step count includes the final report Step.

## 3. Architecture and Technology

### 3.1 Internal Architecture

```mermaid
flowchart TD
    REST[REST Client] --> API[Tester REST API]
    MVN[Maven / JUnit] --> API
    API --> TM[TaskManager]
    API --> Q[Query and Review Services]
    TM --> SL[ScenarioLogic Factory]
    SL --> PT[ParentTask / Test]
    TM --> TE[TaskExecuter]
    PT --> TE
    TE --> TSE[TaskStepExecuter per Task]
    TSE --> STEP[TaskStep Instances]
    TE --> SCHED[Shared Scheduler]
    STEP --> TD[TaskDataService]
    TE --> TS[TaskStatusDataService]
    STEP --> TS
    STEP --> CLIENTS[Async REST Clients]
    STEP --> RS[Report Service]
    TM --> DB[(PostgreSQL)]
    Q --> DB
    RS --> DB
    CLIENTS --> G[Generator]
    CLIENTS --> I[Ingestor]
    CLIENTS --> IG[InfraGate]
```

### 3.2 Components

| Component | Responsibility |
|---|---|
| REST API | Validate input; expose Scenario, Task, report, review, note, and state resources. |
| Maven/JUnit adapter | Submit through REST, poll Task completion, and assert the terminal outcome. |
| TaskManager | Manage admission, reservation, durable Task creation, completion, and startup recovery. |
| ScenarioLogic | Spring-managed factory creating a fresh ParentTask and its Steps. |
| TaskExecuter | Stateless Spring singleton driving asynchronous generic Task execution. |
| TaskStepExecuter | Per-Task navigation, Step selection, and invocation state. |
| TaskStep | Own one logical operation; return a future and never invoke another Step directly. |
| TaskDataService | Task-scoped intermediate data, stored in memory. |
| TaskStatusDataService | Generic progress, current status, and ordered error records. |
| Report service | Common report assembly, fallback handling, and JSONB persistence. |
| Shared scheduler | Schedule asynchronous repeat delays and timeout enforcement. |
| Persistence | Scenario, Task, and Report repositories and transactional updates. |
| Async REST clients | Nonblocking requests to Generator, Ingestor, and InfraGate. |

The executor depends only on generic Task contracts.
It has no knowledge of Tests, event validation, phase boundaries, or report content.
Inject Spring services and clients into Step instances through ordinary Spring dependency injection.
Factories or prototype construction may create these instances; do not reuse mutable singleton Steps across Tasks.

### 3.3 Technology Stack

| Area | Technology |
|---|---|
| Language | Java 27 |
| Application | Spring Boot 4, Spring MVC |
| Build and test trigger | Maven 3, JUnit |
| Asynchronous execution | `CompletableFuture` |
| Scheduling | One shared `ScheduledExecutorService` |
| External calls | Asynchronous HTTP client |
| Persistence | Spring Data JPA, PostgreSQL, JSONB |
| Initial Scenario data | Python SQL initialization script |
| Health | Spring Boot Actuator |
| Packaging | Docker, Manager Docker Compose |

Use the project-wide Java and Spring Boot versions specified by Manager.
The dependency setup and Docker image selection must be consistent with the chosen versions.
No external workflow-engine framework is required for MVP.

## 4. Generic Task Execution

### 4.1 ParentTask Status

```java
enum ParentTaskStatus {
    RUNNING_SUCCESSFULLY(false, false),
    RUNNING_UNSUCCESSFULLY(false, true),
    COMPLETED_SUCCESSFULLY(true, false),
    COMPLETED_UNSUCCESSFULLY(true, true);

    private final boolean isComplete;
    private final boolean isFailure;

    ParentTaskStatus(boolean isComplete, boolean isFailure) {
        this.isComplete = isComplete;
        this.isFailure = isFailure;
    }

    public boolean isComplete() { return isComplete; }
    public boolean isFailure() { return isFailure; }
}
```

| Status | isComplete | isFailure | Meaning |
|---|---|---|---|
| RUNNING_SUCCESSFULLY | false | false | Active; no failure recorded yet. |
| RUNNING_UNSUCCESSFULLY | false | true | Active; a failure was recorded. |
| COMPLETED_SUCCESSFULLY | true | false | Finished without a recorded failure. |
| COMPLETED_UNSUCCESSFULLY | true | true | Finished with one or more failures. |

```mermaid
stateDiagram-v2
    [*] --> RUNNING_SUCCESSFULLY
    RUNNING_SUCCESSFULLY --> RUNNING_UNSUCCESSFULLY: First failure
    RUNNING_SUCCESSFULLY --> COMPLETED_SUCCESSFULLY: Execution finished
    RUNNING_UNSUCCESSFULLY --> COMPLETED_UNSUCCESSFULLY: Execution finished
    COMPLETED_SUCCESSFULLY --> [*]
    COMPLETED_UNSUCCESSFULLY --> [*]
```

Failure is sticky. Later successful Steps cannot remove an earlier failure.
Either running status represents an active Task.
On startup, either persisted running status is finalized as COMPLETED_UNSUCCESSFULLY if execution was interrupted.

### 4.2 ExecutionPolicy

```java
enum ExecutionPolicy {
    ALWAYS(true, true),
    ON_SUCCESS(true, false),
    ON_FAILURE(false, true);

    private final boolean executeOnSuccess;
    private final boolean executeOnFailure;

    ExecutionPolicy(boolean executeOnSuccess, boolean executeOnFailure) {
        this.executeOnSuccess = executeOnSuccess;
        this.executeOnFailure = executeOnFailure;
    }

    public boolean shouldExecute(ParentTaskStatus status) {
        return status.isFailure() ? executeOnFailure : executeOnSuccess;
    }
}
```

| Policy | No previous failure | Previous failure |
|---|---|---|
| ALWAYS | Execute | Execute |
| ON_SUCCESS | Execute | Skip |
| ON_FAILURE | Skip | Execute |

Every ordinary TaskStep explicitly declares its policy. There is no default ordinary Step policy.
The report interface requires ALWAYS.
The policy is evaluated against the latest status before every invocation.
A completed Task cannot execute more Steps, regardless of policy.

### 4.3 Invocation Result

```java
enum StepResult {
    SUCCESS,
    FAILURE,
    REPEAT_DELAY,
    REPEAT_IMMEDIATELY
}
```

| Result | Executor behavior |
|---|---|
| SUCCESS | Finish this logical Step and select the next eligible Step. |
| FAILURE | Record failure; advance according to the remaining execution policies. |
| REPEAT_DELAY | Schedule another invocation of the same Step after 30 seconds. |
| REPEAT_IMMEDIATELY | Schedule another invocation of the same Step without an intentional delay. |

A synchronous exception, exceptionally completed future, or invocation timeout is a failed invocation.
Preserve the original exception where available.
For an explicit FAILURE without an associated error, record a useful diagnostic identifying the failed Step.
Repeats are explicitly requested by Step logic; FAILURE does not automatically retry.

### 4.4 Core Java Contracts

These declarations specify interfaces and behavior, not complete application implementations.
Imports, concrete factories, and internal helper methods are implementation details.

```java
record StepExecutionContext(
    UUID taskId,
    int stepIndex,
    int invocationNumber
) {}

interface TaskStep {
    String getName();
    ExecutionPolicy getExecutionPolicy();
    Duration getTimeout();
    int getMaxInvocations();
    CompletableFuture<StepResult> execute(StepExecutionContext context);
}

interface ParentTask {
    UUID getTaskId();
    List<TaskStep> getSteps();
    Duration getTimeout();
    int getMaxTotalInvocations();
}

interface TaskStepExecuter {
    CompletableFuture<StepResult> executeNextStep();
    int getTaskStepIndex();
    int getStepInvocationNumber();
    void acceptResult(StepResult result);
    boolean isComplete();
}

interface TaskExecuter {
    CompletableFuture<ParentTaskStatus> execute(ParentTask parentTask);
}
```

- StepExecutionContext contains only invocation identity, not service dependencies.
- TaskStep.execute returns promptly. It starts at most one asynchronous action, normally one REST call.
- A short local computation may return a completed future.
- Never block on a future, sleep during a Step, or launch several parallel REST calls in an invocation.
- Use another Step or a subsequent invocation for additional requests.
- TaskStepExecuter is created for one ParentTask. Only TaskExecuter controls progression.
- The engine can add internal navigation methods for checking limits and skipping Steps before invocation.
- Validate the fixed plan before execution: nonempty, no null Steps, valid names, policies, and positive limits.

### 4.5 Task Data and Error Contracts

```java
interface TaskDataService {
    String get(UUID taskId, String name);
    void set(UUID taskId, String name, String responseBody);
}

record TaskError(
    UUID errorId,
    UUID taskId,
    Integer stepIndex,
    Integer invocationNumber,
    Throwable error,
    Instant occurredAt
) {}

interface TaskStatusDataService {
    ParentTaskStatus getStatus(UUID taskId);
    int getCurrentStepIndex(UUID taskId);
    void setCurrentStepIndex(UUID taskId, int index);
    void addStepError(UUID taskId, int stepIndex, int invocationNumber, Throwable error);
    void addTaskError(UUID taskId, Throwable error);
    List<TaskError> getErrors(UUID taskId);
}
```

The internal error record is illustrative; an explicit location record is also acceptable.
The Step location fields are present for Step errors and absent for Task-level errors.
Do not assign a fake Step index to a Task-level error.

TaskDataService stores Task-scoped strings, including JSON and intermediate validation results, in memory.
TaskStatusDataService also supports internal initialization and terminal-status operations.
Their lifecycle method names are implementation details.

Recording an error atomically appends a uniquely identified error and sets the active Task's failure flag.
Maintain the ordering of accepted errors in memory.
Do not overwrite earlier failures with later cleanup errors.
Full exceptions remain available for diagnostic logs, not direct JSON serialization.

Maintain in-memory Step invocation counts, sparse comments, and results for final reporting.
Remove Task-scoped temporary data after execution and required persistence are finished.
No durable Step invocation history is required in MVP.

### 4.6 Counters and Progress

| Counter | Initial value | Meaning |
|---|---|---|
| Step index | 0 before first Step | 1-based position of a logical Step in its fixed plan. |
| Invocation number | 1 on first invocation | Counts started invocations of this logical Step; resets for each new Step. |
| Total invocation count | 0 | Counts all started invocations of this Task; never resets during execution. |

Persist the index and name on a transition to an invoked Step.
Do not write SQL progress on every repeat of the same Step.
Skipped Steps do not increment invocation counts.
A started invocation counts even if it fails or times out.
Logical Step count is not invocation count.

### 4.7 Execution Algorithm

1. TaskManager atomically admits and reserves the Task, then persists its initial TASK row.
2. Initialize the Task's in-memory data and RUNNING_SUCCESSFULLY status.
3. TaskExecuter creates a per-Task TaskStepExecuter.
4. Select the next eligible Step or repeat according to current status, policy, and execution limits.
5. Persist current Step progress when entering a new invoked Step.
6. Increment the invocation counters, start the invocation timer, and call execute with its context.
7. Attach a completion handler to its future without blocking the calling thread.
8. Accept exactly one outcome: result, exception, or timeout.
9. Record accepted results and failures; advance or schedule a repeat according to StepResult.
10. Reevaluate limits and policies before the next invocation.
11. Continue until all eligible Steps are finished or skipped, including the final report Step.
12. Derive terminal status and persist Task completion through TaskManager.

```mermaid
flowchart TD
    A[Admit and persist Task] --> B[Select next candidate Step or repeat]
    B --> C{Candidate exists?}
    C -->|No| Z[Persist terminal Task state]
    C -->|Yes| D[Check limits and current execution policy]
    D --> E{Eligible?}
    E -->|No| B
    E -->|Yes| F[Persist progress on transition and invoke Step]
    F --> G[Wait asynchronously for one accepted outcome]
    G --> H{Result}
    H -->|SUCCESS| B
    H -->|FAILURE or timeout| I[Record error and set failure state]
    I --> B
    H -->|REPEAT_DELAY| J[Schedule 30 second delay]
    H -->|REPEAT_IMMEDIATELY| K[Schedule next invocation]
    J --> B
    K --> B
```

The final report Step is handled like every other Step, not by a special branch in TaskExecuter.
Report construction and persistence are described in Section 9.

### 4.8 Timeouts and Execution Limits

| Setting | Default | Scope |
|---|---|---|
| Task timeout | 60 minutes | Configurable per Task. |
| Step invocation timeout | 30 seconds | Configurable per Step. |
| Normal Step maximum invocations | 1 | Configurable per Step. |
| Polling Step maximum invocations | 20 | Includes the first invocation. |
| Delayed repeat interval | 30 seconds | Fixed in MVP. |
| Maximum total invocations | Sum of all Step limits | Configurable per Task. |

A Step timeout applies to one invocation, not the entire logical Step.
Start its timer only when that invocation begins.
The repeat delay does not consume the following invocation's timeout.
The overall Task elapsed-time budget includes all invocations and scheduled delays.

A polling Step can have at most 19 delays with a 20-invocation limit.
A repeat that would exceed the Step invocation limit fails that Step and advances.
The total invocation counter includes failure-handling invocations.

An expired Task timeout or exhausted normal Task invocation budget records a Task-level error.
Record each reached Task-wide limit once, not on every subsequent Step.
Stop accepting normal successful execution after the Task deadline.
No further ON_SUCCESS work starts after that failure.
Eligible ALWAYS and ON_FAILURE Steps may still run beyond the overall normal Task limits.
They remain bounded by their own timeouts and invocation limits; no separate cleanup budget is needed.

An invocation timeout accepts failure and allows the executor to continue.
Cancel scheduled repeats or futures when practical, but cancellation does not guarantee remote work has stopped.
Late completions must not advance the engine, overwrite accepted results, or corrupt the report.
Protect Step result commits with the same invocation-outcome acceptance rule.
Teardown verifies remote quiescence where needed.

## 5. Scenario and Test Lifecycle

### 5.1 Scenario Definition and Registration

Each Scenario has three consistent representations:

1. Spring Boot configuration containing its identity, metadata, and execution settings.
2. A registered SCENARIO row in PostgreSQL.
3. A Spring `@Component` implementing ScenarioLogic.

The Python initialization script populates the static Scenario records.
Validate all registrations before accepting Tasks.
Missing, duplicate, unsupported, or inconsistent registrations fail startup with diagnostic logs.
The UUID, type, name, description, Java implementation, and complete logical Step count must agree.
Validate the factory plan against the registered count without starting external actions.

```java
enum ScenarioType {
    TEST
}

enum TaskTrigger {
    REST_API,
    MAVEN_TEST
}

interface ScenarioLogic {
    UUID getScenarioId();
    ParentTask createTask();
}

interface Test extends ParentTask {
    TestPhases getPhases();
}

record TestPhases(int start, int end) {}

interface TaskReportStep extends TaskStep {
    @Override
    default ExecutionPolicy getExecutionPolicy() {
        return ExecutionPolicy.ALWAYS;
    }
}

interface TestTestReport extends TaskReportStep {}
```

The generic Scenario factory signature is illustrative.
A TEST factory returns a new Test with fresh Step instances and a new Task UUID.
The report Step is passed separately to the constructor and appended, rather than supplied twice in the ordinary list.
Validate that the final report Step declares ALWAYS.

Each registered Scenario (Spring Boot configuration and SQL row) has its own ScenarioLogic implementation class (a Spring Boot component). \
When a Task is requested, the selected ScenarioLogic creates the ParentTask and its ordered list of TaskStep instances using the createTask() method. \
For a TEST Scenario, the selected ScenarioLogic also defines the TestPhases and creates an instance of the generic Test implementation. \
The execution plan is defined in Java, not in PostgreSQL. There is no separate Test implementation class per Scenario. \
Each execution receives a new Task instance with new TaskStep instances.

### 5.2 Phase Boundaries

TestPhases identifies the first and last inclusive indexes of the SCENARIO phase.
For a Test with N logical Steps:

| Phase | Inclusive range | Purpose |
|---|---|---|
| SETUP | 1 through start − 1 | Establish safe initial conditions. |
| SCENARIO | start through end | Perform scenario-specific actions and validation. |
| TEARDOWN | end + 1 through N | Establish safe final conditions and report. |

The Test owns its phase boundaries. Ordinary TaskSteps have no phase property.
Phase grouping is reporting metadata, not an execution mechanism.
Each Test defines its own plan; no ordinary setup or teardown Step is universally mandatory.

The first E2E Test has 42 logical Steps and `new TestPhases(21, 36)`.
Steps 1–36 use ON_SUCCESS; Steps 37–42 use ALWAYS.
The plan includes the report Step at index 42.

### 5.3 Admission and Completion

Both trigger types use the same Task creation API and TaskManager.
MVP permits one active or reserved Task and only one active Step invocation.
No queue, parallel Test runner, or separate Maven execution engine is provided.
The admission and recovery rules in Section 8 apply to every Task type.

The first failure changes the Task to RUNNING_UNSUCCESSFULLY.
Unexecuted ON_SUCCESS Steps are skipped; later eligible failure-handling Steps continue.
A failure in teardown does not suppress later ALWAYS Steps.
The terminal status depends on all recorded failures, including report-generation or teardown failures.

Test data remains available after execution for investigation.
Do not resume an interrupted Task or automatically clean up its external data on Tester restart.
Manual recovery precedes review of an unsuccessful Task.

## 6. Event Validation

### 6.1 Expected Data

Use the configured Generator Scenario, not the downstream observed data, as the source of truth.
Read its dataset UUID, expected event count (N), paginated event identifiers, and original event details.
Source IDs are generated and retained by Generator. Tester must not regenerate them.

The first Test uses one dataset, one configured Kafka topic and partition, and one selected MinIO bucket.
Use `(datasetId, eventId)` as the identity pair.
The Generator expected collection contains N distinct events, with a well-defined logical eventSequence order.
Do not treat the page index as eventSequence.

### 6.2 Field Comparison

Only the following five original event fields are compared in MVP:

| Field | Comparison |
|---|---|
| eventId | Exact UUID identity. |
| datasetId | Exact dataset UUID. |
| eventSequence | Exact logical sequence value. |
| eventType | Exact event type. |
| retailClientId | Exact client identifier. |

Compare parsed field values, not raw JSON strings.
JSON object property order and whitespace are irrelevant.
Reject missing, invalid, or inconsistent required fields.
If the canonical event schema permits an optional selected field, compare its value or absence consistently.
UUID comparison uses parsed UUID values rather than textual formatting.
Infrastructure metadata and other payload fields are not compared.
The Test does not claim complete original-payload equality.

InfraGate returns a common event representation containing eventId, datasetId, payload, and metadata.
Compare the selected original event fields inside payload and validate the enclosing identity.
Kafka metadata supplies the partition and offset used for the ordering check.
MinIO metadata supplies bucket, objectKey, ingestedAt, and storedAt.
InfraGate validates required storage metadata during detail retrieval. Invalid metadata fails the API call.
Tester does not introduce new business comparisons for those timestamps or directly parse storage envelopes.

### 6.3 Ingestor Validation

Ingestor consumes Kafka records and writes the original events to MinIO.
Delivery may occur more than once. The Test validates successful unique processing and final stored objects.

| Counter | Successful Test requirement |
|---|---|
| consumedEventCount | Capture for diagnostics; not required to equal N. |
| storedEventCount | Capture for diagnostics; not required to equal N. |
| uniqueEventCount | Exactly N. |
| failedEventCount | Zero. |

Use the Ingestor API to compare the complete successful event identity collection with Generator.
A matching count alone does not prove correct identities.
A FAILED or invalid Ingestor fails normal Test execution.
Tester must not automatically certify or repair an invalid Ingestor.

### 6.4 Kafka and MinIO Validation

| Check | Kafka | MinIO |
|---|---|---|
| Scope | Selected topic and partition. | Selected bucket and dataset. |
| Count | Exactly N readable records. | Exactly N event objects. |
| Identity | Expected IDs only; no duplicated Kafka event ID. | Expected IDs only; one object per expected event ID. |
| Event details | Exactly one matching record per expected ID. | Exactly one matching object per expected ID. |
| Selected fields | All five equal Generator values. | All five equal Generator values. |
| Order | Actual Kafka partition-offset order equals source eventSequence order. | Objects sorted by eventSequence equal the expected logical series. |

Kafka offsets do not have to start at zero, be contiguous, or equal eventSequence.
Do not sort Kafka records by eventSequence before checking actual order.
A duplicate record in Kafka is a failure, unlike a repeated delivery of the same record to Ingestor.
MinIO may overwrite the object with the same event ID; the Test validates final objects, not a write history.
InfraGate returns MinIO event IDs in lexicographic object-key order, not necessarily eventSequence order.
Retrieve each expected event's details before sorting the projections by eventSequence in Tester.
Logical MinIO ordering does not establish chronological write order.

Use InfraGate's event-summary APIs (KG3A1, MG3A1) for IDs after successful enrichment.
Use the paginated details-by-ID APIs (KG3A2, MG3A2) for original payload and metadata.
Both response envelopes contain index, size, totalCount, responseCount, and items.
For summary pages, require totalCount=N, responseCount=items.length, and consistent paging.
For each expected ID, request details at index=0; require totalCount=1 and responseCount=1.
The default sizes are 100 for summaries and 10 for details; an explicit configured size must be from 1 through 1000.
A valid out-of-range page is empty with its unchanged totalCount; an unknown detail ID returns HTTP 404.
Do not hide duplicates by prematurely converting IDs to a set.
A missing requested event or more than one match is a validation failure in this clean Test.

A summary page of 100 MinIO IDs is not a batch payload request.
MG3A2 targets one event UUID per call, and MinIO supplies one object payload per object GET.
For 100 IDs, use one summary request when size=100 and then 100 separate detail requests.
Each detail invocation makes at most one REST request; no batch API or parallel retrieval is required.

### 6.5 Stability and Validation Policy

Disable Generator publication and Ingestor consumption and establish quiescence before cleanup.
Keep the scopes free of other writers and conflicting jobs throughout the Test.
After publication and processing, disable both again and establish quiescence before enrichment.
Keep the selected data stable during enrichment and all subsequent validation reads.
Tester is responsible for this stable-data guarantee.
InfraGate detects only changes it can observe through its own contracts.

InfraGate allows one active Build or Clean Job across Kafka and MinIO using its shared executor.
Complete Kafka cleanup and verify emptiness before submitting MinIO cleanup.
After processing finishes, build the Kafka index and wait for READY before submitting the MinIO Build Job.
Only read events after both Build Jobs succeed.

Stop normal validation at the first detected discrepancy.
Do not collect all possible mismatches in MVP.
An HTTP error, invalid response, failed job, exhausted polling limit, or event discrepancy fails the corresponding Step.
Always consider teardown Steps afterward.
Record only actual observations and completed checks in the final report.

## 7. First E2E Test

### 7.1 Scenario Configuration and Plan

The first registered Scenario has type TEST. The examples use the name `test simple events`.
Use its actual registered name and UUID consistently.
It maps to one configured Generator Scenario and event publication rate.
Its registration contains `numberOfSteps = 42`, including the report Step.

| Phase | Indexes | Count | Execution policy |
|---|---|---|---|
| SETUP | 1–20 | 20 | ON_SUCCESS |
| SCENARIO | 21–36 | 16 | ON_SUCCESS |
| TEARDOWN | 37–42 | 6 | ALWAYS |

The constructor receives 41 ordinary Steps and one TestTestReport.
Every operation in the plan uses the external service's existing REST contract.
Use the finalized InfraGate APIs, including the shared validity query and asynchronous cleanup and enrichment.

### 7.2 Step Behavior and Budget

| Behavior | Invocation contract | Repeat behavior |
|---|---|---|
| SINGLE | One REST request; evaluate HTTP and business result. | None by default. |
| PAGINATION | Request one page and validate or retain its accepted results. | REPEAT_IMMEDIATELY until complete. |
| PER EVENT | Request one expected event's details and validate or retain results. | REPEAT_IMMEDIATELY until complete. |
| POLLING | Query one service state or enrichment status and evaluate one condition. | REPEAT_DELAY while legitimately in progress. |
| LOCAL | Evaluate already collected data without a REST request. | None by default. |
| REPORT | Generate and persist one final report. | None by default. |

Configure each polling Step for 20 invocations by default.
For N expected events and page size P, the nominal pagination budget is max(1, ceil(N/P)).
Give each detail Step enough invocations for N expected detail requests.
Configure budgets from the selected Scenario's maximum expected event count and the relevant API page size.
For an empty expected series, complete the detail iteration locally without a nonexistent event request.
Step 21 uses a longer configured invocation timeout based on the event count and publication rate.
InfraGate REST operations have a 20-second default timeout; each Build or Clean Job has a 5-minute default timeout.
These are different limits. A submission or status query uses a normal invocation timeout, not the background job timeout.
The existing 30-second Step invocation timeout allows for the default InfraGate REST timeout and transport overhead.
The 20-invocation polling budget with 30-second delays covers the default 5-minute job timeout with margin.
When the InfraGate timeouts or publication rate change, configure sufficient client, Step, and Task execution budgets.
Do not hold an invocation open for the entire background job.
Generator disable requests may also need a larger invocation timeout.
These budgets are static Scenario execution configuration, not REST creation request parameters.

### 7.3 Ordered Step List

| Index | Phase | Step | Behavior | Policy | InfraGate API |
|---:|---|---|---|---|---|
| 1 | SETUP | Check Generator readiness | SINGLE | ON_SUCCESS | — |
| 2 | SETUP | Check Ingestor readiness | SINGLE | ON_SUCCESS | — |
| 3 | SETUP | Check InfraGate global validity | SINGLE | ON_SUCCESS | GG1A2 |
| 4 | SETUP | Retrieve Generator Scenario and expected dataset data | SINGLE | ON_SUCCESS | — |
| 5 | SETUP | Retrieve expected event IDs from Generator | PAGINATION | ON_SUCCESS | — |
| 6 | SETUP | Retrieve expected event details from Generator | PER EVENT | ON_SUCCESS | — |
| 7 | SETUP | Disable Generator publication | SINGLE | ON_SUCCESS | — |
| 8 | SETUP | Disable Ingestor consumption | SINGLE | ON_SUCCESS | — |
| 9 | SETUP | Verify Ingestor is stopped and valid | POLLING | ON_SUCCESS | — |
| 10 | SETUP | Reset Ingestor processing data | SINGLE | ON_SUCCESS | — |
| 11 | SETUP | Verify Ingestor data is empty | SINGLE | ON_SUCCESS | — |
| 12 | SETUP | Submit Kafka Clean Job | SINGLE | ON_SUCCESS | KG1A3 |
| 13 | SETUP | Wait for Kafka Clean Job | POLLING | ON_SUCCESS | KG2A2 |
| 14 | SETUP | Verify Kafka emptiness | SINGLE | ON_SUCCESS | KG1A2 |
| 15 | SETUP | Submit MinIO Clean Job | SINGLE | ON_SUCCESS | MG1A4 |
| 16 | SETUP | Wait for MinIO Clean Job | POLLING | ON_SUCCESS | MG2A2 |
| 17 | SETUP | Verify MinIO emptiness | SINGLE | ON_SUCCESS | MG1A3 |
| 18 | SETUP | Enable Ingestor consumption | SINGLE | ON_SUCCESS | — |
| 19 | SETUP | Verify Ingestor is running and valid | POLLING | ON_SUCCESS | — |
| 20 | SETUP | Enable Generator publication | SINGLE | ON_SUCCESS | — |
| 21 | SCENARIO | Publish Generator Scenario and validate result | SINGLE | ON_SUCCESS | — |
| 22 | SCENARIO | Disable Generator publication | SINGLE | ON_SUCCESS | — |
| 23 | SCENARIO | Wait for expected Ingestor unique-event count | POLLING | ON_SUCCESS | — |
| 24 | SCENARIO | Disable Ingestor consumption | SINGLE | ON_SUCCESS | — |
| 25 | SCENARIO | Verify Ingestor stopped and validate final counters | POLLING | ON_SUCCESS | — |
| 26 | SCENARIO | Retrieve and validate Ingestor event identities | PAGINATION | ON_SUCCESS | — |
| 27 | SCENARIO | Submit Kafka Build Job | SINGLE | ON_SUCCESS | KG2A1 |
| 28 | SCENARIO | Wait for Kafka Build Job | POLLING | ON_SUCCESS | KG2A2 |
| 29 | SCENARIO | Submit MinIO Build Job | SINGLE | ON_SUCCESS | MG2A1 |
| 30 | SCENARIO | Wait for MinIO Build Job | POLLING | ON_SUCCESS | MG2A2 |
| 31 | SCENARIO | Retrieve and validate Kafka event summaries | PAGINATION | ON_SUCCESS | KG3A1 |
| 32 | SCENARIO | Retrieve and validate Kafka event details | PER EVENT | ON_SUCCESS | KG3A2 |
| 33 | SCENARIO | Validate Kafka event ordering | LOCAL | ON_SUCCESS | — |
| 34 | SCENARIO | Retrieve and validate MinIO event summaries | PAGINATION | ON_SUCCESS | MG3A1 |
| 35 | SCENARIO | Retrieve and validate MinIO event details | PER EVENT | ON_SUCCESS | MG3A2 |
| 36 | SCENARIO | Validate MinIO logical event ordering | LOCAL | ON_SUCCESS | — |
| 37 | TEARDOWN | Disable Generator publication | SINGLE | ALWAYS | — |
| 38 | TEARDOWN | Disable Ingestor consumption | SINGLE | ALWAYS | — |
| 39 | TEARDOWN | Verify Ingestor has stopped processing | POLLING | ALWAYS | — |
| 40 | TEARDOWN | Verify no Test-initiated Kafka job remains active | POLLING | ALWAYS | KG2A2 |
| 41 | TEARDOWN | Verify no Test-initiated MinIO job remains active | POLLING | ALWAYS | MG2A2 |
| 42 | TEARDOWN | Generate and persist final report | REPORT | ALWAYS | — |

The following contracts define the actions, pass conditions, and repeat behavior for all 42 Steps.

### 7.4 Setup Step Contracts

#### Step 1 — Check Generator readiness

**Behavior:** SINGLE  
**Service:** Generator  

Call the existing readiness or health interface. Require Generator to be ready to provide its registered Scenario data.
A failed readiness check fails the Step and stops later normal execution.

#### Step 2 — Check Ingestor readiness

**Behavior:** SINGLE  
**Service:** Ingestor  

Call the existing readiness or health interface. A healthy application process does not necessarily prove that
Ingestor's event-processing state is valid. Step 09 checks that operational condition.

#### Step 3 — Check InfraGate global validity

**Behavior:** SINGLE  
**Service:** InfraGate  
**API:** GG1A2 — GET `/api/v1/state`

Require HTTP 200 and `valid=true`. A successful HTTP response containing valid=false fails the Step.
The global validity flag is independent of service health. GG1A1 is not a separate Step in this Test.
Tester cannot modify InfraGate validity. Restore invalid InfraGate manually through a successful restart after investigation.

#### Step 4 — Retrieve Generator Scenario and expected dataset data

**Behavior:** SINGLE  
**Service:** Generator  

Read the configured Generator Scenario definition. Require the Scenario to exist and be ready for publication.

Record in TaskDataService:
- Generator Scenario identity.
- Expected dataset UUID.
- Expected number of events, N.
- Required Scenario metadata.

The first simple event Test has a known, configured source dataset. Do not derive N from later Kafka or MinIO observations.

#### Step 5 — Retrieve expected event IDs from Generator

**Behavior:** PAGINATION  
**Service:** Generator  

Read the configured Scenario's event-list pages. Use one list request per invocation.

Check the response pagination information and total expected event count. Preserve all returned event identities and
their available source indexing.

Detect duplicate or missing source IDs and inconsistent count information. The complete collection must contain exactly
N distinct event IDs.

Return REPEAT_IMMEDIATELY until the required pages have been read.

#### Step 6 — Retrieve expected event details from Generator

**Behavior:** PER EVENT  
**Service:** Generator  

Retrieve the original details for one expected event ID per invocation.

Extract the approved five-field projection:
- eventId
- datasetId
- eventSequence
- eventType
- retailClientId

Validate that the event identity matches the requested identity and dataset. Reject malformed or inconsistent required fields.

Record the expected projection in TaskDataService.

Complete the expected series after collecting all N projections. Order that series by eventSequence. Ensure logical
ordering is unambiguous. Do not assume that a paging index is the same as eventSequence.

#### Step 7 — Disable Generator publication

**Behavior:** SINGLE  
**Service:** Generator  

Use the publisher runtime enable operation with enable=false.

Generator disablement waits until the active publication terminates. It prevents further publication until the publisher
is enabled again.

Do not attempt to resume a previously stopped publication.

A successful disable response establishes that Generator publication has stopped according to its approved contract.

#### Step 8 — Disable Ingestor consumption

**Behavior:** SINGLE  
**Service:** Ingestor  

Use the consumer runtime enable operation with enable=false.

The response does not wait for the current event to finish processing. It prevents the next event from starting.

Do not assume that Ingestor is already quiescent.

#### Step 9 — Verify Ingestor is stopped and valid

**Behavior:** POLLING  
**Service:** Ingestor  

Query the Ingestor operational state.

Require:
- Consumer disabled.
- No current event.
- Ingestor valid and stopped.

If the current event is still processing, return REPEAT_DELAY.

If Ingestor is invalid or FAILED, fail setup. Do not automatically certify or repair it.

Do not begin destructive resets until the required safe state is established.

#### Step 10 — Reset Ingestor processing data

**Behavior:** SINGLE  
**Service:** Ingestor  

Use the approved Ingestor reset operation while valid and stopped. Reset its in-memory tracking data and counters.

Do not confuse this reset with deletion of Kafka or MinIO data.

#### Step 11 — Verify Ingestor data is empty

**Behavior:** SINGLE  
**Service:** Ingestor  

Query the approved emptiness operation. Require a positive empty result.

#### Step 12 — Submit Kafka Clean Job

**Behavior:** SINGLE  
**Service:** InfraGate Kafka adapter  
**API:** KG1A3 — DELETE events

Submit a Clean Job for the configured topic after Generator and Ingestor are quiescent.
Record the Clean Job attempt before sending the request, even if no response is received.
The API receives no request body. Require HTTP 202 Accepted with no response body.
A job conflict, rejection, timeout, or other request failure fails the Step.
Do not wait for completion within this invocation and do not assume that HTTP 202 certifies deletion.
The worker deletes source records or objects and the associated SQL enrichment data.
Do not delete or recreate the topic or require offsets to reset to zero.

#### Step 13 — Wait for Kafka Clean Job

**Behavior:** POLLING  
**Service:** InfraGate Kafka adapter  
**API:** KG2A2 — GET enrichment status

Query the selected resource's enrichment status once per invocation.
Require HTTP 200, the requested resource identity, and a valid status response.

- DELETING: return REPEAT_DELAY.
- NOT_ENRICHED: succeed and proceed to Step 14.
- FAILED: fail and retain the diagnostic message if present.
- Any unexpected status, malformed response, request failure, or exhausted polling budget: fail.

A status response is not an emptiness confirmation.
The independent emptiness query in the next Step is mandatory.

#### Step 14 — Verify Kafka emptiness

**Behavior:** SINGLE  
**Service:** InfraGate Kafka adapter  
**API:** KG1A2 — GET empty

Query the Kafka topic directly through InfraGate's independent emptiness API.
The adapter requires equal beginning and exclusive end offsets in every partition; no SQL index or event scan is needed.
Require HTTP 200 for the requested resource and `empty=true`.
An unsuccessful query or empty=false fails the Step. Do not infer emptiness from enrichment status or SQL count.
Complete Kafka cleanup before submitting the MinIO Clean Job.

#### Step 15 — Submit MinIO Clean Job

**Behavior:** SINGLE  
**Service:** InfraGate MinIO adapter  
**API:** MG1A4 — DELETE events

Start only after Steps 12–14 succeed.
Submit a Clean Job for the configured bucket and expected dataset UUID after Generator and Ingestor are quiescent.
Record the Clean Job attempt before sending the request, even if no response is received.
The API receives no request body. Require HTTP 202 Accepted with no response body.
A job conflict, rejection, timeout, or other request failure fails the Step.
Do not wait for completion within this invocation and do not assume that HTTP 202 certifies deletion.
The worker deletes source records or objects and the associated SQL enrichment data.
Delete only the selected dataset. Preserve unrelated datasets, buckets and Generator source data.

#### Step 16 — Wait for MinIO Clean Job

**Behavior:** POLLING  
**Service:** InfraGate MinIO adapter  
**API:** MG2A2 — GET enrichment status

Query the selected resource's enrichment status once per invocation.
Require HTTP 200, the requested resource identity, and a valid status response.

- DELETING: return REPEAT_DELAY.
- NOT_ENRICHED: succeed and proceed to Step 17.
- FAILED: fail and retain the diagnostic message if present.
- Any unexpected status, malformed response, request failure, or exhausted polling budget: fail.

A status response is not an emptiness confirmation.
The independent emptiness query in the next Step is mandatory.

#### Step 17 — Verify MinIO emptiness

**Behavior:** SINGLE  
**Service:** InfraGate MinIO adapter  
**API:** MG1A3 — GET empty

Query the MinIO dataset directly through InfraGate's independent emptiness API.
It checks the exact dataset UUID prefix in the existing bucket. An absent dataset is empty; an absent bucket is an error.
Require HTTP 200 for the requested resource and `empty=true`.
An unsuccessful query or empty=false fails the Step. Do not infer emptiness from enrichment status or SQL count.
Both cleanups and emptiness checks must succeed before enabling Ingestor consumption.

#### Step 18 — Enable Ingestor consumption

**Behavior:** SINGLE  
**Service:** Ingestor  

Use the consumer enable operation with enable=true. Require successful acceptance.

#### Step 19 — Verify Ingestor is running and valid

**Behavior:** POLLING  
**Service:** Ingestor  

Query current operational state.

Require the consumer to be enabled and Ingestor ready and valid. Fail promptly if Ingestor becomes invalid or FAILED.

Return REPEAT_DELAY only while a legitimate transition is in progress.

#### Step 20 — Enable Generator publication

**Behavior:** SINGLE  
**Service:** Generator  

Use the publisher enable operation with enable=true.

This authorizes the subsequent publication request. It does not itself publish the selected Scenario.

After Step 20 completes, setup is finished.

### 7.5 Scenario Step Contracts

#### Step 21 — Publish Generator Scenario and validate result

**Behavior:** SINGLE, longer configured invocation timeout  
**Service:** Generator  

Request synchronous publication of the configured Generator Scenario. Use the configured event publication rate.

The TaskStep obtains the asynchronous client future and does not block the generic Task executor while Generator publishes.

Require successful publication completion, not merely HTTP success. Require publishedEventCount to equal N.

A STOPPED or incomplete publication result fails the Test. Record the publication outcome and observed count for the report.

#### Step 22 — Disable Generator publication

**Behavior:** SINGLE  
**Service:** Generator  

Disable the publisher and require successful termination of publication according to the service contract.

This prevents further writes to the selected Kafka topic during the subsequent processing and validation window.

#### Step 23 — Wait for expected Ingestor unique-event count

**Behavior:** POLLING  
**Service:** Ingestor  

Query the Ingestor state and counters while consumption remains enabled.

Require valid Ingestor state and failedEventCount = 0.

- uniqueEventCount < N: continue polling while valid.
- uniqueEventCount = N: succeed and proceed to Step 24.
- uniqueEventCount > N: fail immediately.

Any failed processing counter or invalid Ingestor state is a failure. Reaching N does not alone prove that all
processing is quiescent.

Store observed counter information for the report.

#### Step 24 — Disable Ingestor consumption

**Behavior:** SINGLE  
**Service:** Ingestor  

Disable the consumer so it cannot start another event.

The API response does not prove the current event has finished. Proceed to Step 25 to check final state and counters.

#### Step 25 — Verify Ingestor stopped and validate final counters

**Behavior:** POLLING  
**Service:** Ingestor  

Wait for Ingestor to complete any current event. Require the final state to be valid and stopped with consumption disabled.

Require:
- hasCurrentEvent = false.
- No active currentEventId.
- uniqueEventCount = N.
- failedEventCount = 0.

Capture all four final Ingestor counters:
- consumedEventCount.
- storedEventCount.
- uniqueEventCount.
- failedEventCount.

The consumed and stored counters are diagnostic only. They are not required to equal N.

Fail if the final unique count or failed count is incorrect. A state query timeout or exhausted polling limit is a Test failure.

#### Step 26 — Retrieve and validate Ingestor event identities

**Behavior:** PAGINATION  
**Service:** Ingestor  

Retrieve one page of processed event identities per invocation.

Compare the complete observed (datasetId, eventId) identity collection to the expected collection from Generator.

Require every expected identity and no unexpected identities. Do not substitute the unique counter for this identity comparison.

Record the comparison result if performed.

No full payload comparison is required through Ingestor. MinIO payload validation occurs through InfraGate.

#### Step 27 — Submit Kafka Build Job

**Behavior:** SINGLE  
**Service:** InfraGate Kafka adapter  
**API:** KG2A1 — POST prepare

Start only after Step 26 succeeds and the selected data is stable.
Submit a Build Job for the configured topic.
Record the Build Job attempt before sending the request, including attempts that may time out.
Require HTTP 202 Accepted with no response body. Do not wait for completion in the submission Step.
A job conflict, rejection, timeout, or other request failure fails the Step.
InfraGate shares one background job executor across both adapters.
Keep the selected source data stable through enrichment and validation.

#### Step 28 — Wait for Kafka Build Job

**Behavior:** POLLING  
**Service:** InfraGate Kafka adapter  
**API:** KG2A2 — GET enrichment status

Query the selected resource once per invocation. Require HTTP 200, matching resource identity, and valid status.

- ENRICHING: return REPEAT_DELAY.
- READY: require totalCount=N, retain the observed count, and succeed.
- FAILED: fail and retain the diagnostic message if present.
- Any unexpected status, malformed response, request failure, or exhausted polling budget: fail.

Do not submit the MinIO Build Job until this polling Step succeeds.
The background job timeout is distinct from this Step's per-invocation timeout and polling budget.

#### Step 29 — Submit MinIO Build Job

**Behavior:** SINGLE  
**Service:** InfraGate MinIO adapter  
**API:** MG2A1 — POST prepare

Start only after Step 28 succeeds.
Submit a Build Job for the selected bucket and dataset.
Record the Build Job attempt before sending the request, including attempts that may time out.
Require HTTP 202 Accepted with no response body. Do not wait for completion in the submission Step.
A job conflict, rejection, timeout, or other request failure fails the Step.
InfraGate shares one background job executor across both adapters.
Keep the selected source data stable through enrichment and validation.

#### Step 30 — Wait for MinIO Build Job

**Behavior:** POLLING  
**Service:** InfraGate MinIO adapter  
**API:** MG2A2 — GET enrichment status

Query the selected resource once per invocation. Require HTTP 200, matching resource identity, and valid status.

- ENRICHING: return REPEAT_DELAY.
- READY: require totalCount=N, retain the observed count, and succeed.
- FAILED: fail and retain the diagnostic message if present.
- Any unexpected status, malformed response, request failure, or exhausted polling budget: fail.

Do not begin event retrieval until both Build Jobs have succeeded.
The background job timeout is distinct from this Step's per-invocation timeout and polling budget.

#### Step 31 — Retrieve and validate Kafka event summaries

**Behavior:** PAGINATION  
**Service:** InfraGate Kafka adapter  
**API:** KG3A1 — GET event summaries

Read one page from the enriched Kafka event summary per invocation.

Require exactly N Kafka records in the selected topic. Compare the complete event ID collection to the expected IDs.

Detect duplicate Kafka event IDs before converting results into a set. A repeated Kafka record ID is a failure even if
its payload equals the expected event payload.

Do not confuse duplicate Kafka records with repeated delivery of one existing Kafka record to Ingestor.

Apply the summary paging contract in Section 6.4. Use REPEAT_IMMEDIATELY for the next page.

#### Step 32 — Retrieve and validate Kafka event details

**Behavior:** PER EVENT  
**Service:** InfraGate Kafka adapter  
**API:** KG3A2 — GET event details by event ID

For each expected event ID, retrieve its details using the enriched detail API.

The clean first Test requires exactly one Kafka record per expected ID. A zero-match or multiple-match result fails validation.

Extract the original payload and compare the five approved fields. Retain Kafka partition and offset metadata for the
ordering check.

Do not compare source-specific metadata to the Generator payload. Do not compare unselected payload fields.

Record the observed selected-field comparison result.

Use index=0 and the details pagination contract; require exactly one normalized event item.
Return REPEAT_IMMEDIATELY until all expected IDs have been checked, one REST call per invocation.

#### Step 33 — Validate Kafka event ordering

**Behavior:** LOCAL  

Arrange the retrieved Kafka records in increasing partition offset order.

MVP uses one configured topic and partition. The actual ordered Kafka series must match Generator's eventSequence series.

Do not sort Kafka records by eventSequence before comparing order. That could conceal out-of-order publication.

Offsets need not start at zero or match eventSequence numerically.

Record orderingMatch after performing the comparison.

#### Step 34 — Retrieve and validate MinIO event summaries

**Behavior:** PAGINATION  
**Service:** InfraGate MinIO adapter  
**API:** MG3A1 — GET event summaries

Read one enriched MinIO dataset summary page per invocation.

Require N event objects in the selected dataset. Compare the complete identity collection to the expected event IDs.

Reject missing or unexpected identities and inconsistent counts.

Repeated writes to a single eventId may overwrite its object. The first Test verifies final objects, not an exactly-once
write history.

Apply the summary paging contract in Section 6.4. Use REPEAT_IMMEDIATELY for the next page.
MinIO summary pages are in object-key order. Do not require their order to match eventSequence.

#### Step 35 — Retrieve and validate MinIO event details

**Behavior:** PER EVENT  
**Service:** InfraGate MinIO adapter  
**API:** MG3A2 — GET event details by event ID

Retrieve details for each expected event ID.

Require exactly one matching object in MVP. Compare the five selected fields from the original event payload.

Compare the logical event payload, not MinIO storage metadata or the complete storage envelope.

Record the selected-field validation result if performed.

Use index=0 and the details pagination contract; require exactly one normalized event item.
Return REPEAT_IMMEDIATELY until all expected IDs have been checked, one REST call per invocation.
InfraGate rejects malformed required storage metadata; fail on that API error, without new timestamp comparisons.

#### Step 36 — Validate MinIO logical event ordering

**Behavior:** LOCAL  

Sort MinIO event projections by eventSequence.

Compare the resulting logical series with the expected Generator series and the offset-ordered Kafka series.

This validates the final logical sequence values and their correspondence. It does not prove the historical arrival or
write order in object storage.

Record the observed ordering result.

If Step 36 succeeds, all normal event validation has completed.

### 7.6 Teardown Step Contracts

#### Step 37 — Disable Generator publication

**Behavior:** SINGLE  
**Service:** Generator  

Repeat the publisher disable operation regardless of previous Test outcome.

The same reusable Step implementation can be used at indexes 7, 22 and 37, but each occurrence has its own instance.

The operation must be safe when publication is already disabled. If publication could not be stopped, record a failure.

#### Step 38 — Disable Ingestor consumption

**Behavior:** SINGLE  
**Service:** Ingestor  

Repeat the consumer disable operation regardless of previous Test outcome.

This prevents starting another event. Do not assume it stops a current event immediately.

The same reusable implementation may be used at indexes 8, 24 and 38, with distinct Step instances.

#### Step 39 — Verify Ingestor has stopped processing

**Behavior:** POLLING  
**Service:** Ingestor  

Verify that consumption is disabled and no event is currently processing.

Allow the current event to finish when possible. Return REPEAT_DELAY while it is still processing.

An invalid Ingestor must not be automatically certified. An already failed Test may still reach a safely quiescent
Ingestor state. Preserve failure information and the requirement for manual review.

If safe state cannot be established within the limits, record the failure.

#### Step 40 — Verify no Test-initiated Kafka job remains active

**Behavior:** POLLING, or local no-op if never attempted  
**Service:** InfraGate Kafka adapter  
**API:** KG2A2 — GET enrichment status

If neither a Kafka Build nor Clean Job was attempted, complete without a REST call.
Otherwise, query the selected resource's status, including after a timed-out or lost admission response.
Poll with REPEAT_DELAY while status is ENRICHING or DELETING.
READY and NOT_ENRICHED are non-active statuses; preserve observed diagnostics.
FAILED is a terminal job failure: record it if not already recorded and retain failure evidence.
An invalid response, failed query, timeout, or exhausted polling budget that prevents confirming safety fails the Step.
Do not treat an initiating future's timeout as evidence that the remote job stopped.
Do not submit any new or destructive job during teardown.

#### Step 41 — Verify no Test-initiated MinIO job remains active

**Behavior:** POLLING, or local no-op if never attempted  
**Service:** InfraGate MinIO adapter  
**API:** MG2A2 — GET enrichment status

If neither a MinIO Build nor Clean Job was attempted, complete without a REST call.
Do not require an unknown dataset UUID for an operation never attempted.
Otherwise, query the selected resource's status, including after a timed-out or lost admission response.
Poll with REPEAT_DELAY while status is ENRICHING or DELETING.
READY and NOT_ENRICHED are non-active statuses; preserve observed diagnostics.
FAILED is a terminal job failure: record it if not already recorded and retain failure evidence.
An invalid response, failed query, timeout, or exhausted polling budget that prevents confirming safety fails the Step.
Do not treat an initiating future's timeout as evidence that the remote job stopped.
Do not submit any new or destructive job during teardown.

#### Step 42 — Generate and persist final report

**Behavior:** REPORT  
**Interface:** TestTestReport extends TaskReportStep extends TaskStep  

The final Step generates the common Task report and Test-specific sections.

The report Step receives the available Task data, invocation counts, ordered errors, Test phase boundaries and observed
event validation results.

It persists one REPORT row for the Task in PostgreSQL. Its policy is ALWAYS.

If normal report generation fails, attempt the approved minimal failure report using shared reporting logic where appropriate.

The generic TaskExecuter completes the Task after the ordered Step plan has been considered. The report Step does not
change this generic behavior.

Do not clean Kafka or MinIO at the end of the Test. Preserve the relevant evidence for inspection and failed-Test recovery.

The next permitted Test performs its own required SETUP resets.

### 7.7 Integration Contracts

Use the linked service specifications for exact external API routes, DTOs, response codes, and health checks.
Tester does not own or redefine those service contracts.

#### 7.7.1 Generator and Ingestor

| Service | Steps | Required capability |
|---|---|---|
| Generator | 1 | Service readiness or health. |
| Generator | 4–6 | Scenario metadata, paginated event identities, original event details. |
| Generator | 7, 20, 22, 37 | Runtime publisher enable or disable using the settings API. |
| Generator | 21 | Synchronous publication with configured rate; validate completed result and published count. |
| Ingestor | 2 | Service readiness or health. |
| Ingestor | 8, 18, 24, 38 | Runtime consumer enable or disable using the settings API. |
| Ingestor | 9, 19, 23, 25, 39 | Operational state query, including current event and counters. |
| Ingestor | 10–11 | Reset processing data and verify emptiness. |
| Ingestor | 26 | Paginated successful event identities. |

Generator disabling is synchronous: it stops after any current event finishes and terminates the publication.
Enabling permits a new publication; it does not resume a stopped publication.

Ingestor disabling is immediate: it prevents processing the next event but does not cancel the current one.
Use the state query to verify the consumer is disabled and hasCurrentEvent is false.
The valid normal stopped state is required before resetting Ingestor.
An invalid or FAILED state is not repaired automatically.

#### 7.7.2 InfraGate API Map

The API IDs are stable references to the operations, even if a later version changes an HTTP path.
Use the following paths relative to INFRAGATE_BASE_URL, without the old /infragate service prefix.

See the [InfraGate README](https://github.com/orbartal/commerce-etlav-infra-gateway#readme),
[Kafka adapter](https://github.com/orbartal/commerce-etlav-infra-gateway/blob/main/docs/infra-gate-kafka.md),
and [MinIO adapter](https://github.com/orbartal/commerce-etlav-infra-gateway/blob/main/docs/infra-gate-minio.md).

| API ID | Method | Path | Success | Purpose | Test Steps |
|---|---|---|---:|---|---|
| GG1A1 | GET | `/actuator/health` | 200 | Process health | Manual diagnostics only |
| GG1A2 | GET | `/api/v1/state` | 200 | Global validity | 3 |
| KG1A1 | GET | `/api/v1/kafka/topic/topics/{topic}/offsets` | 200 | Current Kafka offsets | Manual diagnostics only |
| KG1A2 | GET | `/api/v1/kafka/topic/topics/{topic}/empty` | 200 | Check topic emptiness | 14 |
| KG1A3 | DELETE | `/api/v1/kafka/topic/topics/{topic}/events` | 202 | Submit Kafka Clean Job | 12 |
| KG2A1 | POST | `/api/v1/kafka/enrichment/topics/{topic}/prepare` | 202 | Submit Kafka Build Job | 27 |
| KG2A2 | GET | `/api/v1/kafka/enrichment/topics/{topic}/status` | 200 | Kafka enrichment status | 13, 28, 40 |
| KG3A1 | GET | `/api/v1/kafka/event/summary/topics/{topic}/events` | 200 | Paginated Kafka event IDs | 31 |
| KG3A2 | GET | `/api/v1/kafka/event/details/topics/{topic}/events/{eventId}` | 200 | Paginated matching Kafka records | 32 |
| MG1A1 | GET | `/api/v1/minio/storage/buckets` | 200 | Paginated bucket names | Manual diagnostics only |
| MG1A2 | GET | `/api/v1/minio/storage/buckets/{bucket}/datasets` | 200 | Paginated dataset UUIDs | Manual diagnostics only |
| MG1A3 | GET | `/api/v1/minio/storage/buckets/{bucket}/datasets/{datasetId}/empty` | 200 | Check dataset emptiness | 17 |
| MG1A4 | DELETE | `/api/v1/minio/storage/buckets/{bucket}/datasets/{datasetId}/events` | 202 | Submit MinIO Clean Job | 15 |
| MG2A1 | POST | `/api/v1/minio/enrichment/buckets/{bucket}/datasets/{datasetId}/prepare` | 202 | Submit MinIO Build Job | 29 |
| MG2A2 | GET | `/api/v1/minio/enrichment/buckets/{bucket}/datasets/{datasetId}/status` | 200 | MinIO enrichment status | 16, 30, 41 |
| MG3A1 | GET | `/api/v1/minio/event/summary/buckets/{bucket}/datasets/{datasetId}/events` | 200 | Paginated MinIO event IDs | 34 |
| MG3A2 | GET | `/api/v1/minio/event/details/buckets/{bucket}/datasets/{datasetId}/events/{eventId}` | 200 | Paginated matching MinIO event | 35 |

The first Test uses 13 distinct InfraGate operations. The other four support manual investigation.
The four manual APIs do not require additional TaskSteps.
Kafka scopes use topic; MinIO scopes use bucket and datasetId.
All four admission commands have no request body, no query parameters, and an empty HTTP 202 success response.
The literal Build Job path suffix is `prepare`, even though the shared terminology is enrichment.
Use index and size only for the paginated APIs; see Section 6.4 for event retrieval.
The independent emptiness APIs return the requested scope identity and the Boolean property empty.
The status queries return the scope identity, status, totalCount, and optional message.

#### 7.7.3 InfraGate Job Lifecycle

InfraGate owns the SQL enrichment index, global validity flag, and asynchronous background worker.
Tester neither writes these tables nor modifies InfraGate's state or enrichment status.
The shared `EnrichmentStatus` enum is:

| Status | Meaning | totalCount |
|---|---|---|
| NOT_ENRICHED | No usable enrichment, including after successful cleanup | null |
| ENRICHING | Build Job in progress | null |
| READY | Complete usable enrichment | Exact indexed count |
| DELETING | Clean Job in progress; existing index is unusable | null |
| FAILED | Operation failed or enrichment became invalid | null |

Only READY is enabled for event retrieval, subject also to global validity.
InfraGate's internal isEnable flag is not part of the REST response.
An HTTP 200 status response may legitimately report FAILED; this is not a successful job.

| Job | Admission | Poll while | Success |
|---|---|---|---|
| Kafka Clean | KG1A3 (202) | KG2A2: DELETING | NOT_ENRICHED, then KG1A2 empty=true |
| MinIO Clean | MG1A4 (202) | MG2A2: DELETING | NOT_ENRICHED, then MG1A3 empty=true |
| Kafka Build | KG2A1 (202) | KG2A2: ENRICHING | READY and expected totalCount |
| MinIO Build | MG2A1 (202) | MG2A2: ENRICHING | READY and expected totalCount |

Do not submit overlapping jobs; conflicts return HTTP 409. InfraGate does not queue an additional accepted job.
Each submission Step records the attempt before sending the command.
A timed-out or lost HTTP response does not prove that the job did not start.
Polling is a separate Step; each invocation makes one status query and uses REPEAT_DELAY when appropriate.

The worker writes the running status at startup of the job, not during HTTP admission.
MVP accepts a brief interval in which status can still expose the preceding persisted state.
The status query is not a job-ID-based acknowledgment; do not add a new job reservation or synchronization protocol.
The independent emptiness and expected-count checks remain mandatory.
If an unexpected status, unresolved operation conflict, or later inconsistency is detected, fail and retain evidence.
A transient previous-state race is an accepted limitation, not a guarantee of exact job correlation.

For each external paginated response, verify count metadata and requested items using the service's contract.
Continue one page at a time until complete, checking consistency with the expected count.
Keep remote calls asynchronous even when the remote service implements a synchronous operation.

### 7.8 Task-Scoped Data

Store sufficient data in TaskDataService for the following operations:

- Generator Scenario UUID, expected dataset UUID, expected count, IDs, and five-field projections.
- Expected logical eventSequence series and details-retrieval progress.
- Publication response and observed published count.
- Ingestor state, all four counters, and observed identity validation.
- Separate Kafka and MinIO Build and Clean Job attempt indicators, observed statuses, counts, and failure diagnostics.
- Event summary pages, selected original fields, Kafka positions, and MinIO logical ordering.
- Paging cursors, accepted comparison results, and useful diagnostics.

Store intermediate results only in memory in MVP.
Use immutable snapshots or otherwise protect accepted results from late invocation callbacks.
Do not share mutable Test data across executions.

### 7.9 Test Outcome

The Test succeeds only when every required validation and eligible teardown/report Step succeeds without a recorded failure.
The final report records the observed validation results, including diagnostics when the Test fails.
No Kafka or MinIO destructive cleanup occurs in teardown.
An unsuccessful Test remains unreviewed and requires manual investigation and recovery.

### 7.10 Test Diagram

First Test: Event Processing Subsystem.
The Test involves four microservices (Tester, InfraGate, Generator, Ingestor) and two infrastructure services.
Tester uses REST APIs. Kafka and MinIO use their native protocols.
The lines show communication, not entity references.

The Tester initiates the test, waits for event processing to complete, and then validates the results. \
The Tester never communicates directly with Kafka or MinIO. \
Instead, it communicates with InfraGate, which acts as an adapter for both infrastructure services. \
The Tester uses pagination to retrieve events by index and verify data consistency across different services.

```mermaid
flowchart TB

    subgraph SYSTEM["Event Processing Subsystem"]
        direction LR

        subgraph TS["Tester Service"]
            T[Tester]
            TN["Tester Scenario<br/>Task / Test"]
        end

        subgraph GS["Generator Service"]
            G[Generator]
            GN["Generator Scenario<br/>Dataset / Original Events"]
        end

        subgraph IS["Ingestor Service"]
            I[Ingestor]
            IN["Processed Event IDs<br/>Event Counters"]
        end

        subgraph FS["InfraGate Service"]
            F[InfraGate]
            FN["Enrichment SQL indexes<br/>Topics / Buckets / Datasets / Event IDs<br/>Build and Clean Jobs"]
        end

        K[(Kafka)]
        M[(MinIO)]

        T -.->|1 - GET: Health / Scenario / Events| G
        T -.->|2 - GET: Health / State / Event IDs| I
        T -.->|3 - GET: Validity / Status / Empty / Events| F

        T -->|4 - POST: Publisher Control / Publish| G
        T -->|5 - POST: Consumer Control / Reset| I
        T -->|6 - DELETE / POST: Clean / Build| F

        F -.->|7 - Kafka Admin: Query offsets| K
        F -->|8 - Kafka Admin: Delete records| K
        F -.->|9 - S3 LIST / GET: Event objects| M
        F -->|10 - S3 DELETE: Dataset objects| M

        G -->|11 - Publish: Original events| K
        K -.->|12 - Consume: Original events| I
        I -->|13 - S3 PUT: Store event objects| M
        K -.->|14 - Consume: Enrichment / Details| F
    end

    subgraph LEGEND["Legend"]
        direction TB

        subgraph REST["REST API"]
            R1[Caller] -->|POST / PUT / DELETE| R2[Receiver]
            R1 -.->|GET| R2
        end

        subgraph KAFKA["Kafka Client"]
            KP[Publisher] -->|Publish| KB[(Kafka)]
            KB -.->|Consume| KC[Consumer]
            KA[Admin client] -->|Delete records| KB
            KA -.->|Query offsets| KB
        end

        subgraph S3["MinIO S3 API"]
            S1[Caller] -->|POST / PUT / DELETE| S2[(MinIO)]
            S1 -.->|GET / LIST| S2
        end

        subgraph SHAPES["Services and Information"]
            LS[Microservice]
            LI[(Infrastructure)]
            LN[Contextual Note]
        end

        ORDER["Numbers indicate first use of each line.<br/>Repeated calls reuse the same line."]
    end

    SYSTEM ~~~ LEGEND

    classDef service fill:#f8fafc,stroke:#8a9eaf,color:#152638
    classDef infra fill:#e8eff5,stroke:#8a9eaf,color:#152638
    classDef note fill:#fff3cd,stroke:#c9a227,color:#664d03

    class T,G,I,F,LS service
    class K,M,LI,KB,S2 infra
    class TN,GN,IN,FN,LN note

    linkStyle 0,1,2,3,4,5,14,15 stroke:#2563eb,stroke-width:2px
    linkStyle 6,7,10,11,13,16,17,18,19 stroke:#ea580c,stroke-width:2px
    linkStyle 8,9,12,20,21 stroke:#16a34a,stroke-width:2px
```


### 7.11 E2E Sequence Diagram

The successful path shows both adapters' Clean and Build Jobs and their independent polling Steps.
Step numbers denote logical Steps; the loop blocks represent repeated invocations.
The parallel branches represent InfraGate's background worker and Tester's status polling, not parallel TaskSteps.
A failure skips remaining ON_SUCCESS Steps and permits eligible ALWAYS Teardown Steps.

```mermaid
sequenceDiagram
    participant T as Tester
    participant G as Generator
    participant I as Ingestor
    participant F as InfraGate
    participant K as Kafka
    participant M as MinIO

    Note over T,M: SETUP - Steps 1-20
    Note over T,I: Steps 1-2 - Generator and Ingestor readiness
    T->>F: 3 - GG1A2 GET state
    F-->>T: valid=true
    Note over T,G: Steps 4-6 - Retrieve Scenario and expected events
    T->>G: 7 - Disable publication
    T->>I: 8 - Disable consumption
    T->>I: 9 - Poll until stopped and valid
    T->>I: 10 - Reset processing data
    T->>I: 11 - Verify event registry is empty
    T->>F: 12 - KG1A3 submit Clean Job
    F-->>T: 202 Accepted
    par Kafka Clean Job
        F->>K: Delete records and verify emptiness
        Note over F: Delete Kafka SQL index and parent
    and Step 13 - Separate cleanup polling
        loop Wait for completion
            T->>F: KG2A2 GET status
            F-->>T: Current status; require NOT_ENRICHED to finish
        end
    end
    T->>F: 14 - KG1A2 GET empty
    F-->>T: empty=true
    T->>F: 15 - MG1A4 submit MinIO Clean Job
    F-->>T: 202 Accepted
    par MinIO Clean Job
        F->>M: Delete dataset objects and verify emptiness
        Note over F: Delete MinIO SQL index and parent
    and Step 16 - Separate cleanup polling
        loop Wait for completion
            T->>F: MG2A2 GET status
            F-->>T: Current status; require NOT_ENRICHED to finish
        end
    end
    T->>F: 17 - MG1A3 GET empty
    F-->>T: empty=true
    T->>I: 18 - Enable consumption
    T->>I: 19 - Poll until running and valid
    T->>G: 20 - Enable publication

    Note over T,M: SCENARIO - Steps 21-36
    T->>G: 21 - Publish selected Scenario
    G->>K: Publish original events
    K-->>I: Consume original events
    I->>M: S3 PUT event objects
    G-->>T: Publication result
    T->>G: 22 - Disable publication
    T->>I: 23 - Poll expected unique-event count
    T->>I: 24 - Disable consumption
    T->>I: 25 - Verify stopped and validate counters
    T->>I: 26 - Retrieve and validate event IDs
    T->>F: 27 - KG2A1 submit Build Job
    F-->>T: 202 Accepted
    par Kafka Build Job
        K-->>F: Scan records in offset order
        Note over F: Build and commit Kafka SQL index
    and Step 28 - Separate enrichment polling
        loop Wait for completion
            T->>F: KG2A2 GET status
            F-->>T: Current status; require READY to finish
        end
    end
    T->>F: 29 - MG2A1 submit MinIO Build Job
    F-->>T: 202 Accepted
    par MinIO Build Job
        F->>M: S3 list dataset object keys
        Note over F: Build and commit MinIO SQL index
    and Step 30 - Separate enrichment polling
        loop Wait for completion
            T->>F: MG2A2 GET status
            F-->>T: Current status; require READY to finish
        end
    end
    loop Step 31 - Kafka summary pages
        T->>F: KG3A1 GET event IDs
        F-->>T: Ordered page
    end
    loop Step 32 - Kafka details for expected IDs
        T->>F: KG3A2 GET event details
        K-->>F: Read exact record offsets
        F-->>T: Payload and Kafka metadata
    end
    Note over T: 33 - Validate Kafka ordering
    loop Step 34 - MinIO summary pages
        T->>F: MG3A1 GET event IDs
        F-->>T: IDs in object-key order
    end
    loop Step 35 - MinIO details for expected IDs
        T->>F: MG3A2 GET event details
        F->>M: S3 GET event object
        M-->>F: Stored event object
        F-->>T: Payload and MinIO metadata
    end
    Note over T: 36 - Sort by eventSequence and validate logical order

    Note over T,M: TEARDOWN - Steps 37-42
    T->>G: 37 - Disable publication
    T->>I: 38 - Disable consumption
    T->>I: 39 - Poll until processing stops
    opt Step 40 - Kafka job attempted
        T->>F: KG2A2 - Poll until no active Kafka job
    end
    opt Step 41 - MinIO job attempted
        T->>F: MG2A2 - Poll until no active MinIO job
    end
    Note over T: 42 - Generate and persist final report
```

Publication and consumption may interleave. InfraGate's worker can start before the HTTP 202 reaches Tester.
The diagram illustrates the successful path; polling failures and the previous-state limitation are defined in Section 7.7.

## 8. Persistence and Recovery

### 8.1 Database Ownership

Tester owns its Scenario, Task, and Report data in PostgreSQL.
No other microservice reads or writes those tables directly.
Use a persistent database volume and environment-provided credentials.
The logical ownership is required; Manager may choose a dedicated database container or a shared PostgreSQL instance.
Do not introduce additional infrastructure solely to implement the Tester workflow.

### 8.2 SQL Entity Model

Exactly three core entities are required.

```mermaid
erDiagram
    SCENARIO ||--o{ TASK : defines
    TASK ||--o| REPORT : produces
    SCENARIO {
        uuid uuid PK
        varchar type
        varchar name
        text description
        varchar java_class
        int number_of_steps
    }
    TASK {
        uuid uuid PK
        uuid scenario_uuid FK
        varchar trigger
        varchar status
        boolean reviewed
        int step_index
        varchar step_name
        timestamptz started_at
        timestamptz ended_at
        text note
    }
    REPORT {
        uuid report_uuid PK
        uuid task_uuid FK,UK
        jsonb content
    }
```

#### SCENARIO

| Column | PostgreSQL type | Constraints and meaning |
|---|---|---|
| uuid | UUID | Primary key; static Scenario identity. |
| type | VARCHAR | NOT NULL; ScenarioType. |
| name | VARCHAR | NOT NULL. |
| description | TEXT | NOT NULL. |
| java_class | VARCHAR | NOT NULL; registered Java implementation. |
| number_of_steps | INTEGER | NOT NULL; positive complete logical Step count. |

#### TASK

| Column | PostgreSQL type | Constraints and meaning |
|---|---|---|
| uuid | UUID | Primary key; new execution identity. |
| scenario_uuid | UUID | NOT NULL, foreign key to SCENARIO.uuid. |
| trigger | VARCHAR | NOT NULL; TaskTrigger. |
| status | VARCHAR | NOT NULL; ParentTaskStatus. |
| reviewed | BOOLEAN | NOT NULL; default false. |
| step_index | INTEGER | NOT NULL; initial 0. |
| step_name | VARCHAR | NOT NULL; initial empty string. |
| started_at | TIMESTAMPTZ | NOT NULL; execution start. |
| ended_at | TIMESTAMPTZ | NULL until completion. |
| note | TEXT | NOT NULL; default empty string. |

#### REPORT

| Column | PostgreSQL type | Constraints and meaning |
|---|---|---|
| report_uuid | UUID | Primary key; internal report identity. |
| task_uuid | UUID | NOT NULL, UNIQUE; foreign key to TASK.uuid. |
| content | JSONB | NOT NULL; final report content. |

Persist enum names as strings, not Java enum ordinals.
Each Task has exactly one registered Scenario.
Every completed Task should have one report; a running Task may have zero or one internally persisted report.
The unique REPORT.task_uuid constraint prevents duplicate reports.
There are no separate TEST, STEP, TRIGGER, SETTINGS, or recovery tables.
Restrict deletion of referenced Scenario and Task rows; no history-deletion API is needed.
Physical VARCHAR lengths, indexes, and migration-tool choices remain implementation details.

### 8.3 Creation, Progress, and Completion

Before execution, persist the new TASK row with:

- Generated UUID, registered scenario_uuid, and supplied trigger.
- RUNNING_SUCCESSFULLY, reviewed=false, step_index=0, and step_name="".
- started_at set to the execution start, ended_at=NULL, note="".

Create no report placeholder. Persist progress at each new invoked Step transition, not each repeat.
Store current or last recorded Step index and name even after completion.
Maintain temporary results, invocation counts, Step comments, and detailed errors in memory.

Persist the status transition from RUNNING_SUCCESSFULLY to
RUNNING_UNSUCCESSFULLY when the first failure occurs.

The final TaskReportStep generates and persists the report near the end of execution.
The generic executor then completes the Task.
The terminal status, ended_at, and reviewed flag must be written in one SQL transaction.

| Completion outcome | Final status | Automatic reviewed |
|---|---|---|
| No recorded failure and final report successfully persisted | COMPLETED_SUCCESSFULLY | true |
| Any failure, including unsuccessful report generation | COMPLETED_UNSUCCESSFULLY | false |
| Interrupted execution recovered on startup | COMPLETED_UNSUCCESSFULLY | false |

Report persistence and terminal TASK update are separate operations.
The report remains externally invisible until Task completion.
Do not require the generic TaskExecuter to generate or persist Test-specific report content.
If report persistence or Task completion cannot be established, log the failure and block new admissions.
Startup recovery handles missing or interrupted reports.

### 8.4 Global Admission State

Tester maintains an in-memory flag, initially:

```java
boolean allowNewTasks = false;
```

It is derived operational state, not static configuration or a modifiable runtime setting.
PostgreSQL remains authoritative for review and Task status.

A new Task may be admitted only when all conditions hold:

- Startup registration checks and recovery completed successfully.
- Every persisted Task is complete and reviewed.
- Reviewed Tasks have their required reports.
- No Task is currently active or reserved for execution.
- Tester can safely query and persist the required data.

An empty Task table satisfies the completed-and-reviewed requirement.
Synchronize admission, reservation, and relevant review updates within the single Tester instance.
Atomically reserve the slot before persisting and starting a new Task.
Set allowNewTasks=false on admission; simultaneous requests must not start two Tasks.

If Task creation fails before the TASK row is persisted,
release the execution reservation and reevaluate allowNewTasks.
If the durable database state is uncertain, keep admission blocked.

| Event | Admission state |
|---|---|
| Startup or shutdown | false |
| Successful startup checks and recovery | Recompute from durable state. |
| Accepted new Task | false |
| Successful Task completion | Recompute. |
| Unsuccessful Task completion | Remain false. |
| Manual review set true or false | Recompute. |
| Required durable state unavailable | Remain false. |

Both running statuses block admission.
Marking a previous completed Task unreviewed during a newer active Task does not cancel that active Task.
It blocks later admission until review conditions are satisfied.
Do not persist an additional global recovery flag or permit a REST caller to set allowNewTasks directly.

### 8.5 Review and Manual Recovery

On successful completion, set reviewed=true automatically.
An unsuccessful or interrupted Task requires manual review.
The review flag can be updated in either direction for a completed Task.
Setting reviewed=true requires an existing final report.
Marking a Task reviewed does not change its original outcome, report, or timestamps.

For an unsuccessful Test, the user must investigate and restore safe conditions before marking it reviewed:

1. Read the Task progress, report, and application logs; preserve useful failure evidence before cleanup.
2. Stop Generator publication and disable Ingestor consumption where necessary.
3. Verify no current Ingestor event remains active and investigate attempted InfraGate Build and Clean Jobs.
4. Restore invalid Ingestor or InfraGate manually under their service contracts; InfraGate validity requires a successful restart.
5. Use GG1A2 to confirm validity and KG2A2/MG2A2 to inspect statuses and wait for active jobs to stop.
6. If necessary, clean the affected Kafka topic via KG1A3, poll KG2A2, and verify emptiness via KG1A2.
7. If necessary, clean the affected MinIO dataset via MG1A4, poll MG2A2, and verify emptiness via MG1A3.
8. Reset Ingestor tracking data only after valid quiescence. Keep all cleanup operations sequential.
9. Preserve unrelated data and Generator source data throughout recovery.
10. Optionally save a Task note describing the recovery.
11. Mark the completed Task reviewed using the REST review endpoint.

The cleanup commands are asynchronous, including when called by an operator.
Wait for NOT_ENRICHED and verify source emptiness after each relevant Clean Job.
Use the General health, Kafka offset, and MinIO listing APIs for manual diagnostics as appropriate.
Investigate any conflict or FAILED status; do not assume the original job was cancelled or automatically resumed.

Only the operator confirms that the external environment is safe.
Tester does not verify that manual cleanup actually occurred merely because the flag becomes true.
A reviewed unsuccessful Task keeps COMPLETED_UNSUCCESSFULLY status.

### 8.6 Startup and Interruption

On every start:

1. Initialize allowNewTasks=false.
2. Establish PostgreSQL connectivity and initialize required static Scenario rows.
3. Validate SQL registrations against Spring Boot configuration and Java factories.
4. Fail startup with diagnostic logs if these definitions disagree.
5. Find any persisted Task in either RUNNING status.
6. Mark interrupted Tasks COMPLETED_UNSUCCESSFULLY and reviewed=false.
7. Set ended_at to recovery/finalization time and preserve the last recorded progress.
8. Repair interrupted reports and create minimal reports for all completed Tasks lacking reports (Section 9.6).
9. Reevaluate admission based on all completed-and-reviewed Tasks and report availability.

Do not resume the original execution, replay old Steps, or run its old teardown after restart.
External actions may have continued after the crash. Manual investigation and cleanup are required.
The process cannot reconstruct lost in-memory invocation history or unrecorded observations.
If required persistence or recovery fails, do not accept new Tasks.

## 9. Reports

### 9.1 Report Step

Every ParentTask owns exactly one final TaskReportStep.
Every Test uses its TestTestReport specialization.
The report Step is always the final Step and executes with ALWAYS policy, even after earlier failures.

Use shared report services to assemble common data and persist one JSONB report.
A Test report adds its applicable Test-specific sections.
The generic executor does not inspect, build, or persist report JSON.
The report Step follows the same future, timeout, and invocation-limit contract as other Steps.

The report Step can observe its own started invocation count.
The authoritative terminal Task status is persisted after the Step finishes.
Only externally expose the report after the owning Task reaches a completed status.
No partial/live report endpoint is provided.

If normal report generation fails, record the failure and attempt a minimal report.
Retain available context and error references without inventing results.
A failed or timed-out database write may make even a minimal report impossible.
Block review until the required report exists; handle missing reports at startup.

### 9.2 Stored JSONB Structure

All report types share:

```json
{
  "steps": {
    "names": {},
    "repeat": {},
    "comment": {},
    "errors": {}
  },
  "task_errors": [],
  "error_details": {}
}
```

Test reports include phases. The first event-validation Test also includes events_validation.
Unobserved checks or service observations are omitted.

Do not repeat Task or Scenario metadata already stored in their SQL rows.
The report API joins SCENARIO, TASK, and REPORT.
The user-editable note is stored in TASK.note, not in this JSONB document.

### 9.3 Step Maps and Errors

| Property | Type and semantics |
|---|---|
| steps.names | Step index → name; all defined logical Steps, including skipped Steps and the final report Step. |
| steps.repeat | Step index → exact number of started invocations, including the first. |
| steps.comment | Step index → optional meaningful comment. Omit entries without useful comments. |
| steps.errors | Step index → invocation number → array of error UUIDs. Omit empty entries. |
| task_errors | Array of Task-level error UUIDs, without an artificial Step index. |
| error_details | Error UUID → exceptionClass and message. |

All Step indexes and invocation numbers are 1-based.
JSON map keys are strings; interpret Step-index keys numerically when displaying them.
Names need not be unique. Multiple uses of the same implementation have distinct Step indexes.
A Step invoked once has repeat=1. A Step invoked three times has repeat=3.
A skipped Step has no repeat entry, and requires no separate SKIPPED comment.

Generate a unique error UUID for every recorded occurrence.
The original TaskError identifies the Task, the Step index and invocation number when applicable, and the cause.
Store only error UUID references in the Step and Task error arrays.
The shared error_details map contains the simple exception class name and message.
Do not serialize Throwable, stack traces, SQL credentials, or other sensitive internal details into report JSON.
Each referenced UUID must have a corresponding entry in error_details.

Example of the stored error-map structure (illustrative subset):

```json
{
  "steps": {
    "names": {
      "2": "Check Ingestor readiness",
      "9": "Verify Ingestor is stopped and valid",
      "10": "Reset Ingestor processing data"
    },
    "repeat": {
      "2": 1,
      "9": 2
    },
    "comment": {},
    "errors": {
      "9": {
        "2": [
          "550e8400-e29b-41d4-a716-446655440001",
          "550e8400-e29b-41d4-a716-446655440002"
        ]
      }
    }
  },
  "task_errors": [],
  "error_details": {
    "550e8400-e29b-41d4-a716-446655440001": {
      "exceptionClass": "TimeoutException",
      "message": "Ingestor state query timed out."
    },
    "550e8400-e29b-41d4-a716-446655440002": {
      "exceptionClass": "IllegalStateException",
      "message": "Unable to establish Ingestor quiescence."
    }
  }
}
```

A normal complete 42-Step report includes all 42 names.
The example demonstrates map shapes, not a complete report.
A missing repeat entry indicates an uninvoked Step only when the available execution history is complete.

### 9.4 Test Phases

For the first Test, the report expands TestPhases(21, 36) into:

```json
{
  "phases": {
    "setup": { "start": 1, "end": 20 },
    "scenario": { "start": 21, "end": 36 },
    "teardown": { "start": 37, "end": 42 }
  }
}
```

These are inclusive indexes within the fixed plan.
Do not add separate persisted phase statuses or phase rows.
The phase ranges organize the Step maps without changing generic execution behavior.

### 9.5 Event Validation Results

The event-only Test adds the events_validation property.

Illustrative successful observations for a 100-event source dataset:

```json
{
  "events_validation": {
    "generator": {
      "expectedEventCount": 100,
      "publishedEventCount": 100
    },
    "ingestor": {
      "consumedEventCount": 101,
      "storedEventCount": 101,
      "uniqueEventCount": 100,
      "failedEventCount": 0,
      "identitiesMatch": true
    },
    "kafka": {
      "eventCount": 100,
      "identitiesMatch": true,
      "fieldsMatch": true,
      "orderingMatch": true
    },
    "minio": {
      "eventCount": 100,
      "identitiesMatch": true,
      "fieldsMatch": true,
      "orderingMatch": true
    }
  }
}
```

| Source | Observed properties |
|---|---|
| Generator | Expected count from Scenario metadata; published count from its publication response. |
| Ingestor | All four counters and successful event-identity comparison. |
| Kafka | Observed record count, identities, five-field comparison, and actual offset-order comparison. |
| MinIO | Observed object count, identities, five-field comparison, and logical eventSequence-order comparison. |

Include only reliable observed values and completed checks.
If a performed check detects a mismatch, record false for that check.
If a check was never performed, omit its property rather than reporting false.
If a service was not reached, omit its subsection.
Do not return an invented zero for an unobserved count.
An early failure can therefore leave later subsections absent.
For example, a Kafka identity failure may omit fieldsMatch, orderingMatch, and the whole MinIO subsection.
The report is not required to collect discrepancies from skipped checks.
Use existing Step comments and errors for observed Build or Clean Job failures, statuses and relevant diagnostics.
No new top-level report fields or report schema are required for InfraGate job execution.

### 9.6 Minimal Reports and Startup Repair

On ordinary report-generation failure, attempt a minimal useful report within the report Step's limits.
Record the report failure through the generic error model.
If PostgreSQL prevents report persistence, a completed Task may temporarily have no report.
Admission and review remain blocked until the relevant report requirement is satisfied.

On startup, inspect every completed Task for a missing report.
Create a minimal report with available reliable information and a Task-level diagnostic.
Use registered Step names and Test phases when reliably known for that execution.
Do not reconstruct unknown invocation counts, Step results, or validation observations.
The persisted TASK row retains last known progress and final timestamps.

For an interrupted Task with an existing report written before the process crashed:

- Finalize its TASK row as COMPLETED_UNSUCCESSFULLY and reviewed=false.
- Preserve the existing report's available content and observations.
- Append meaningful interruption information to the comment of the final report Step.
- Update that existing REPORT row rather than creating a duplicate.

Use the report UUID error model for additional reliable diagnostics when appropriate.
A minimal reconstructed report may contain empty execution maps.
Their absence of entries does not prove Steps were skipped: in-memory history may have been lost.
The user must still investigate and review an interrupted Task manually.
No new Task execution or external cleanup is triggered by startup report repair.

## 10. REST APIs

### 10.1 Conventions

All Tester application routes use the prefix /api/v1.
Manager can add deployment-specific routing independently of the application.
Do not add a separate Tester-specific prefix inside the service.

- Configuration: static Spring Boot and environment-defined values.
- Settings: runtime-modifiable parameters.
- State: current operational conditions, such as whether Tester can admit a Task.
- Status: reported Task execution outcome, represented by ParentTaskStatus.

Tester does not expose a separate configuration or settings mutation API in MVP.
Its state is derived from lifecycle and review operations, not directly writable.
Spring Boot Actuator health is independent of Task admission state.

All UUID values are JSON strings or UUID path parameters.
All timestamps are ISO-8601 UTC.
Only the two collection retrieval APIs use pagination.
JSON field names are case-sensitive; preserve the approved naming conventions of each endpoint.

### 10.2 API Overview

| Method | Path | Success HTTP | Purpose |
|---|---|---:|---|
| GET | `/api/v1/scenarios` | 200 | List Scenarios. |
| GET | `/api/v1/scenarios/{scenarioId}` | 200 | Retrieve one Scenario. |
| POST | `/api/v1/tasks` | 202 | Create and start a Task. |
| GET | `/api/v1/tasks` | 200 | List Tasks. |
| GET | `/api/v1/tasks/{taskId}` | 200 | Retrieve one Task. |
| GET | `/api/v1/tasks/{taskId}/report` | 200 | Retrieve a completed Task's report. |
| PUT | `/api/v1/tasks/{taskId}/reviewed` | 200 | Update Task review. |
| PUT | `/api/v1/tasks/{taskId}/note` | 204 | Update Task note. |
| GET | `/api/v1/tasks/{taskId}/note` | 200 | Retrieve Task note. |
| GET | `/api/v1/state` | 200 | Retrieve Tester state. |

No search, filters, user-specified sorting, deletion, pause/resume, or cancellation APIs are included.
GET requests have no request body.

### 10.3 Common Pagination

| Query parameter | Type | Default | Constraints |
|---|---|---:|---|
| index | Integer | 0 | Nonnegative zero-based page index. |
| size | Integer | 10 | 1 through 1000 inclusive. |

Select results starting at index × size in their deterministic ordering.
Both Scenario and Task collections use the following response envelope:

```json
{
  "totalCount": 7,
  "responseCount": 0,
  "items": []
}
```

totalCount is the number of records in the full collection.
responseCount is the actual number of items returned; it must equal items.length.
A valid out-of-range page or an empty collection returns HTTP 200 with an empty items array.
For an empty collection, both counts are zero.
Invalid index, size, or non-integer values return HTTP 400.
Only index and size are supported as list parameters.

### 10.4 Scenario Retrieval

**GET /api/v1/scenarios/{scenarioId}**

Successful response, HTTP 200:

```json
{
  "scenarioId": "550e8400-e29b-41d4-a716-446655440000",
  "name": "test simple events",
  "type": "TEST",
  "description": "Verify the event pipeline from Generator through Kafka and Ingestor to MinIO.",
  "numberOfSteps": 42
}
```

The single-resource response includes the full description.
The Java implementation class is internal registration data.
numberOfSteps counts the complete fixed logical Step plan, including Setup and Teardown.
The example UUID is illustrative; the real registered UUID comes from configuration and initialization.

**GET /api/v1/scenarios?index=0&size=10**

Successful response, HTTP 200:

```json
{
  "totalCount": 1,
  "responseCount": 1,
  "items": [
    {
      "scenarioId": "550e8400-e29b-41d4-a716-446655440000",
      "name": "test simple events",
      "type": "TEST",
      "description": "Verify the event pip...",
      "numberOfSteps": 42
    }
  ]
}
```

List items use the same fields as individual retrieval, but truncate descriptions longer than 20 characters.
Return the first 20 characters followed by "..."; leave shorter descriptions unchanged.
Sort by Scenario name ascending, then UUID as a tie-breaker.
Scenarios are read-only through the MVP API.

### 10.5 Task Creation

**POST /api/v1/tasks**

Request body:

```json
{
  "scenarioId": "550e8400-e29b-41d4-a716-446655440000",
  "trigger": "REST_API"
}
```

Both fields are required.
scenarioId selects a registered Scenario; trigger is REST_API or MAVEN_TEST.
The caller does not supply Task UUID, event data, runtime overrides, or execution limits.
The registered Scenario defines the complete execution plan and budgets.

After successful admission and durable creation, return HTTP 202 Accepted without waiting for completion:

```json
{
  "taskId": "a7f00000-0000-4000-8000-000000000042",
  "scenarioId": "550e8400-e29b-41d4-a716-446655440000",
  "scenarioName": "test simple events"
}
```

An accepted Task may later succeed or fail.
An active/reserved Task, incomplete startup, or unresolved review condition blocks admission.
Apply the TaskManager admission rules and standard error contract.

### 10.6 Task Retrieval

**GET /api/v1/tasks/{taskId}**

Successful response, HTTP 200, for an active Task:

```json
{
  "taskId": "a7f00000-0000-4000-8000-000000000042",
  "scenarioId": "550e8400-e29b-41d4-a716-446655440000",
  "scenarioName": "test simple events",
  "numberOfSteps": 42,
  "trigger": "REST_API",
  "status": "RUNNING_SUCCESSFULLY",
  "reviewed": false,
  "stepIndex": 23,
  "stepName": "Wait for expected Ingestor unique-event count",
  "startedAt": "2026-12-25T15:00:00Z",
  "endedAt": null
}
```

Scenario information comes from the associated SCENARIO row.
Before any Step starts, stepIndex=0 and stepName="".
Current or last durably recorded Step progress is returned.
Both running statuses have endedAt=null; both completed statuses have a recorded endedAt timestamp.
Task retrieval does not depend on successful completion or review.
The full note and report are separate resources, and the report UUID is internal.

**GET /api/v1/tasks?index=0&size=10**

Successful response, HTTP 200:

```json
{
  "totalCount": 1,
  "responseCount": 1,
  "items": [
    {
      "taskId": "a7f00000-0000-4000-8000-000000000042",
      "scenarioId": "550e8400-e29b-41d4-a716-446655440000",
      "scenarioName": "test simple events",
      "numberOfSteps": 42,
      "trigger": "MAVEN_TEST",
      "status": "COMPLETED_UNSUCCESSFULLY",
      "reviewed": false,
      "stepIndex": 42,
      "stepName": "Generate and persist final report",
      "startedAt": "2026-12-25T15:00:00Z",
      "endedAt": "2026-12-25T15:10:00Z"
    }
  ]
}
```

Every item has exactly the same fields as individual Task retrieval.
Sort by startedAt descending, then UUID as a tie-breaker.
Include all active and completed Tasks, regardless of review or outcome.
No filters are provided, including no reviewed filter.
A client can traverse pages and inspect the reviewed values.

### 10.7 Report Retrieval

**GET /api/v1/tasks/{taskId}/report**

Return HTTP 200 for a completed Task with a persisted report, even if it failed or remains unreviewed.
Check Task existence and completion before checking the report's existence.
A running Task returns HTTP 409 TASK_NOT_COMPLETE, even if its report Step already persisted data.
A completed Task without a report returns HTTP 404 REPORT_NOT_FOUND.

The response is assembled from SCENARIO, TASK, and REPORT.
It is not wrapped inside another report property.

| Top-level property | Source and purpose |
|---|---|
| scenario | SCENARIO.uuid, name, number_of_steps. |
| task | TASK.uuid, trigger, status, step_index, started_at, ended_at; stored task_errors as errors. |
| phases | Test-specific inclusive phase ranges. |
| steps | Stored names, repeat, comment, and errors maps. |
| error_details | Shared error detail map. |
| events_validation | Observed validation results of the event-only Test. |

The scenario object has exactly uuid, name, and number_of_steps.
The task object has exactly uuid, trigger, status, step_index, start_time, end_time, and errors.
Map started_at to start_time, ended_at to end_time, and REPORT.content.task_errors to task.errors.
Do not expose top-level task_errors, report_uuid, step_name, reviewed, or note in this response.
The error reference arrays and detail map follow Section 9.
The two Test-specific sections apply only to the relevant Task types.
If a minimal report cannot establish an observation or historical phase boundary reliably, do not fabricate one.

The following is a complete example response for the first 42-Step Test.
This example failed at Step 9, skipped remaining normal Steps, and ran eligible teardown Steps.

```json
{
  "scenario": {
    "uuid": "550e8400-e29b-41d4-a716-446655440000",
    "name": "test simple events",
    "number_of_steps": 42
  },
  "task": {
    "uuid": "a7f00000-0000-4000-8000-000000000042",
    "trigger": "MAVEN_TEST",
    "status": "COMPLETED_UNSUCCESSFULLY",
    "step_index": 42,
    "start_time": "2026-12-25T15:00:00Z",
    "end_time": "2026-12-25T15:10:00Z",
    "errors": []
  },
  "phases": {
    "setup": {
      "start": 1,
      "end": 20
    },
    "scenario": {
      "start": 21,
      "end": 36
    },
    "teardown": {
      "start": 37,
      "end": 42
    }
  },
  "steps": {
    "names": {
      "1": "Check Generator readiness",
      "2": "Check Ingestor readiness",
      "3": "Check InfraGate global validity",
      "4": "Retrieve Generator Scenario and expected dataset data",
      "5": "Retrieve expected event IDs from Generator",
      "6": "Retrieve expected event details from Generator",
      "7": "Disable Generator publication",
      "8": "Disable Ingestor consumption",
      "9": "Verify Ingestor is stopped and valid",
      "10": "Reset Ingestor processing data",
      "11": "Verify Ingestor data is empty",
      "12": "Submit Kafka Clean Job",
      "13": "Wait for Kafka Clean Job",
      "14": "Verify Kafka emptiness",
      "15": "Submit MinIO Clean Job",
      "16": "Wait for MinIO Clean Job",
      "17": "Verify MinIO emptiness",
      "18": "Enable Ingestor consumption",
      "19": "Verify Ingestor is running and valid",
      "20": "Enable Generator publication",
      "21": "Publish Generator Scenario and validate result",
      "22": "Disable Generator publication",
      "23": "Wait for expected Ingestor unique-event count",
      "24": "Disable Ingestor consumption",
      "25": "Verify Ingestor stopped and validate final counters",
      "26": "Retrieve and validate Ingestor event identities",
      "27": "Submit Kafka Build Job",
      "28": "Wait for Kafka Build Job",
      "29": "Submit MinIO Build Job",
      "30": "Wait for MinIO Build Job",
      "31": "Retrieve and validate Kafka event summaries",
      "32": "Retrieve and validate Kafka event details",
      "33": "Validate Kafka event ordering",
      "34": "Retrieve and validate MinIO event summaries",
      "35": "Retrieve and validate MinIO event details",
      "36": "Validate MinIO logical event ordering",
      "37": "Disable Generator publication",
      "38": "Disable Ingestor consumption",
      "39": "Verify Ingestor has stopped processing",
      "40": "Verify no Test-initiated Kafka job remains active",
      "41": "Verify no Test-initiated MinIO job remains active",
      "42": "Generate and persist final report"
    },
    "repeat": {
      "1": 1,
      "2": 1,
      "3": 1,
      "4": 1,
      "5": 2,
      "6": 20,
      "7": 1,
      "8": 1,
      "9": 2,
      "37": 1,
      "38": 1,
      "39": 1,
      "40": 1,
      "41": 1,
      "42": 1
    },
    "comment": {
      "9": "Ingestor did not reach the required valid stopped condition."
    },
    "errors": {
      "9": {
        "2": [
          "550e8400-e29b-41d4-a716-446655440001"
        ]
      }
    }
  },
  "error_details": {
    "550e8400-e29b-41d4-a716-446655440001": {
      "exceptionClass": "TimeoutException",
      "message": "Ingestor state query timed out."
    }
  },
  "events_validation": {
    "generator": {
      "expectedEventCount": 20
    }
  }
}
```

All 42 defined Step names are present.
Steps 10–36 have no repeat entry because normal execution stopped at Step 9.
The report does not claim that publication or any downstream validation occurred.

### 10.8 Task Review

**PUT /api/v1/tasks/{taskId}/reviewed**

Request:

```json
{
  "reviewed": true
}
```

The Boolean is required and can be true or false.
The Task must exist and be complete.
Setting reviewed=true requires a persisted final report.
Setting it false does not require a report.
Updating review does not alter the Task status, report, or user note.
Reevaluate admission after either successful update.

Successful response, HTTP 200:

```json
{
  "taskId": "a7f00000-0000-4000-8000-000000000042",
  "reviewed": true
}
```

### 10.9 Task Note

**PUT /api/v1/tasks/{taskId}/note**

Request:

```json
{
  "note": "Kafka and MinIO were manually cleaned."
}
```

Only a completed Task's note can be modified.
The note is non-null free text. An empty string clears the note.
Persist it in TASK.note without changing status, review, or report content.

Successful response: HTTP 204 No Content, with no response body.

**GET /api/v1/tasks/{taskId}/note**

Return HTTP 200 for any existing Task, including an active Task:

```json
{
  "taskId": "a7f00000-0000-4000-8000-000000000042",
  "note": "Kafka and MinIO were manually cleaned."
}
```

If an existing Task has no note, return note="" rather than null.
An unknown Task is still HTTP 404 TASK_NOT_FOUND.

### 10.10 Tester State

**GET /api/v1/state**

No query parameters or request body.
Successful response: HTTP 200.

Idle and available:

```json
{
  "allowNewTasks": true,
  "activeTaskId": null
}
```

Active Task (either running status):

```json
{
  "allowNewTasks": false,
  "activeTaskId": "a7f00000-0000-4000-8000-000000000042"
}
```

Idle but blocked, for example due to an unreviewed completed Task or startup processing:

```json
{
  "allowNewTasks": false,
  "activeTaskId": null
}
```

allowNewTasks is a Boolean; activeTaskId is a UUID string or null.
Keep both properties present in every successful response.
This operational state is not the same as application health.
There is no second general status endpoint or direct state mutation API.

### 10.11 Common HTTP Errors

All Tester API errors use the same JSON structure:

```json
{
  "errorCode": "TASK_NOT_FOUND",
  "message": "The requested Task does not exist."
}
```

The HTTP status is conveyed by the response itself.
errorCode is a stable machine-readable string, and message provides a human-readable explanation.
Do not include HTTP status, internal SQL errors, or stack traces in this body.

| HTTP status | errorCode | Condition |
|---:|---|---|
| 400 | INVALID_REQUEST | Invalid UUID, required body field, parameter, or value. |
| 404 | SCENARIO_NOT_FOUND | Valid UUID identifying no registered Scenario. |
| 404 | TASK_NOT_FOUND | Valid UUID identifying no existing Task. |
| 404 | REPORT_NOT_FOUND | Complete Task has no associated persisted report. |
| 409 | TASK_ADMISSION_BLOCKED | New Task cannot be admitted. |
| 409 | TASK_NOT_COMPLETE | Operation requires a completed Task. |
| 409 | TASK_REPORT_MISSING | Cannot mark a completed Task reviewed without its report. |
| 500 | INTERNAL_ERROR | Unexpected server or database failure. |

All endpoints may return INTERNAL_ERROR.
Endpoints taking UUIDs, body fields, or pagination arguments return INVALID_REQUEST for invalid input.
A valid but empty paginated collection or out-of-range page is HTTP 200.

| Endpoint (relative to /api/v1) | Additional domain-specific errors |
|---|---|
| GET /scenarios | None for an empty collection. |
| GET /scenarios/{scenarioId} | SCENARIO_NOT_FOUND |
| POST /tasks | SCENARIO_NOT_FOUND, TASK_ADMISSION_BLOCKED |
| GET /tasks | None for an empty collection. |
| GET /tasks/{taskId} | TASK_NOT_FOUND |
| GET /tasks/{taskId}/report | TASK_NOT_FOUND, TASK_NOT_COMPLETE, REPORT_NOT_FOUND |
| PUT /tasks/{taskId}/reviewed | TASK_NOT_FOUND, TASK_NOT_COMPLETE, TASK_REPORT_MISSING |
| PUT /tasks/{taskId}/note | TASK_NOT_FOUND, TASK_NOT_COMPLETE |
| GET /tasks/{taskId}/note | TASK_NOT_FOUND |
| GET /state | None. |

For report retrieval, check completion before checking whether its report exists.
For review, TASK_REPORT_MISSING applies only to reviewed=true.
A successful HTTP 202 means admitted, not successfully executed.
An unsuccessful completed Task can still be queried with HTTP 200.
Execution failures belong to Task status and the report; API failures mean the API operation itself failed.

## 11. Configuration

### 11.1 Static Settings and Environment

Use Spring Boot configuration and environment variables for:

- Server port, PostgreSQL URL, schema/database, username, and password.
- Generator, Ingestor, and InfraGate base URLs.
- Registered Scenario metadata and Java factory identity.
- Configured Generator Scenario UUID, publication rate, Kafka topic, and MinIO bucket.
- Task timeout, Step invocation timeouts and limits, and pagination size.
- Shared scheduler, client connection/request timeouts, and logging.

No deployment hostnames or credentials are hard-coded in Java.
Use the default execution limits in Section 4.8.
The delayed repeat interval is fixed at 30 seconds for MVP.
Client timeouts should cooperate with invocation timeout enforcement.
For InfraGate, use the documented 20-second REST timeout and 5-minute Build/Clean Job timeout when sizing budgets.
The defaults of 30 seconds per invocation and 20 polling invocations with fixed 30-second delays remain sufficient.
The actual background job must finish within its own timeout; do not increase the REST request timeout to wait for it.
Configure page-size from 1 through 1000 for InfraGate summary requests; the existing example size of 10 is an explicit override.

### 11.2 Scenario Registration Example

The following is an illustrative Spring Boot property layout.
Property names, example UUIDs, class name, rate, maximum count, topic, and bucket must be aligned with the actual integration.
The example does not establish new service contracts.

```yaml
tester:
  services:
    generator:
      base-url: "${GENERATOR_BASE_URL}"
    ingestor:
      base-url: "${INGESTOR_BASE_URL}"
    infragate:
      base-url: "${INFRAGATE_BASE_URL}"
  execution:
    task-timeout: 60m
    step-timeout: 30s
    default-max-invocations: 1
    polling-max-invocations: 20
  scenarios:
    - uuid: "550e8400-e29b-41d4-a716-446655440000"
      type: TEST
      name: "test simple events"
      description: "Verify the event pipeline from Generator through Kafka and Ingestor to MinIO."
      java-class: "SimpleEventsScenarioLogic"
      number-of-steps: 42
      generator-scenario-id: "${GENERATOR_SCENARIO_ID}"
      events-per-second: 10
      kafka-topic: "${TEST_KAFKA_TOPIC}"
      minio-bucket: "${TEST_MINIO_BUCKET}"
      max-expected-events: 100
      page-size: 10
      publication-step-timeout: 5m
```

Choose the real registered UUID once and keep it consistent across Spring Boot configuration, SQL, and Java.
Use the actual Generator Scenario UUID, not the Tester Scenario UUID, for publication and source retrieval.
Generator returns the expected dataset UUID and actual event count.
Choose per-Step timeout and invocation limits sufficient for that Scenario.
The illustrative 5-minute publication timeout is a maximum duration, not a fixed post-publication wait.

The static Scenario SQL initialization script writes the same UUID, type, name, description, Java identity, and Step count.
The Spring-managed ScenarioLogic factory must produce the corresponding plan with actual execution limits.
MVP has one registered simple-event Test; the registration architecture supports later Scenario definitions.

## 12. Development and Deployment

### 12.1 Project Structure

Suggested logical Java packages:

| Package | Purpose |
|---|---|
| api | REST controllers, DTOs, and exception handling. |
| config | Spring Boot configuration and service clients. |
| scenario | Static registration and ScenarioLogic factories. |
| task | ParentTask, execution engine, admission, and generic lifecycle. |
| step | Reusable TaskStep implementations and invocation context. |
| report | Report interfaces, common JSON format, and Test-specific report generation. |
| persistence | SQL entities, repositories, initialization, and transactions. |
| integration | Generator, Ingestor, and InfraGate clients. |
| error | Task errors and application error handling. |

Keep generic workflow execution separate from the first E2E Test implementation.
The names of concrete implementation classes and internal package subdivisions are flexible.

### 12.2 Startup and Docker Compose

Manager runs Tester and the required event pipeline components.
Tester needs PostgreSQL and reachable Generator, Ingestor, and InfraGate APIs.
Kafka and MinIO are accessed indirectly by Tester through InfraGate.
The configured topic and bucket must exist; their creation belongs to Manager infrastructure initialization.
InfraGate is a single service with shared validity and worker coordination across the adapters.
Its operational state must be valid before the first Test's remote cleanup and enrichment can proceed.
Configure service base URLs, credentials, readiness dependencies, and persistent database volumes in the deployment.

Initialize static Scenario data using the Python SQL script.
Start Tester and complete startup validation and recovery.
Check Actuator health and GET /api/v1/state before creating Tasks.
Health alone does not mean that an unreviewed Task permits execution.
Do not add a second executor or a separate service solely for Maven/JUnit.

On shutdown, reject new Task creation.
Unexpected process interruption is handled through the next startup's recovery procedure.

### 12.3 Run the First Test

This example assumes the services are already running and TESTER_BASE_URL points to Tester.
Use the actual registered Scenario UUID in the request.

1. GET /api/v1/state; require allowNewTasks=true and activeTaskId=null.
2. GET /api/v1/scenarios; identify the first registered Test.
3. POST /api/v1/tasks using that scenarioId and trigger=REST_API.
4. Retain the taskId from HTTP 202.
5. Poll GET /api/v1/tasks/{taskId} until either completed status is returned.
6. GET /api/v1/tasks/{taskId}/report; inspect the validation observations and errors.
7. If unsuccessful, complete manual recovery before setting reviewed=true.
8. Check Tester state before starting another Task.

Example REST calls:

```bash
curl "${TESTER_BASE_URL}/api/v1/state"
curl "${TESTER_BASE_URL}/api/v1/scenarios?index=0&size=10"

curl -X POST "${TESTER_BASE_URL}/api/v1/tasks" \
  -H 'Content-Type: application/json' \
  -d '{"scenarioId":"550e8400-e29b-41d4-a716-446655440000","trigger":"REST_API"}'

curl "${TESTER_BASE_URL}/api/v1/tasks/${TASK_ID}"
curl "${TESTER_BASE_URL}/api/v1/tasks/${TASK_ID}/report"
```

TASK_ID is the UUID returned by Task creation, not the Scenario UUID.
Poll Task retrieval at a reasonable bounded interval instead of busy-waiting.
The sample commands are illustrative; they do not require adding an automation script to MVP.

### 12.4 Maven and JUnit

A Maven/JUnit integration test assumes a running Tester service.
It submits POST /api/v1/tasks with trigger=MAVEN_TEST and polls the same Task retrieval API.
It asserts COMPLETED_SUCCESSFULLY and can retrieve the final report as diagnostic evidence.
Use a finite caller-side wait compatible with the configured Task and cleanup limits.
A client-side timeout does not cancel server-side execution.
The JUnit adapter uses no parallel executor, direct infrastructure access, or special admission exception.
Maven build/test targets and environment variables can be chosen during implementation.

### 12.5 Logging and Tracing

Log sufficient information for investigation:

- Task UUID, Tester Scenario UUID, Generator Scenario UUID, and trigger.
- Logical Step index/name and invocation number.
- Start, accepted outcome, duration, timeout, limits, and failure transitions.
- Relevant external service, dataset ID, and event ID when available.
- Unique error UUID, underlying exception, and useful failure context.
- Build and Clean Job attempts, API IDs, enrichment status observations, admission decisions, and startup recovery.

The log may contain detailed exceptions, unlike the public error response.
Avoid logging credentials or sensitive data unnecessarily.
Support the project-wide transaction ID and trigger ID conventions as defined by Manager.
Centralized logging, distributed tracing, and production monitoring extensions can follow the first working flow.

## 13. Implementation Verification

Implement automated tests for these required contracts.

| Area | Required validation |
|---|---|
| Scenario registration | Missing or inconsistent config/SQL/Java definitions fail startup; the first plan has 42 Steps. |
| Admission | Simultaneous REST/Maven requests admit at most one Task; an unreviewed Task blocks later admission. |
| Instances | Fresh Task UUIDs and distinct per-occurrence Step instances; repeats reuse the appropriate instance. |
| Execution | One active invocation, correct indexes, explicit policy selection, nonblocking future completion. |
| Repeats | Immediate pagination repeats and delayed polling repeats respect invocation counts. |
| Timeouts | Independent Task and invocation limits; delayed repeat excluded from the following invocation timer. |
| Failure | First failure remains sticky; ON_SUCCESS skipped; eligible ALWAYS and ON_FAILURE continue. |
| Late completion | Timed-out or obsolete callbacks cannot advance execution or corrupt accepted results. |
| Progress | Initial index 0; persist logical Step transitions; count repeats in memory. |
| Reports | One report row, correct Step maps, error UUID references, observed results only, report visibility after completion. |
| Report failure | Minimal fallback attempted; missing report prevents review; no false successful completion. |
| Review | Successful Tasks automatically reviewed; completed Tasks allow both manual flag values; no status change. |
| Recovery | Both running statuses finalized unsuccessfully; reports repaired; no resumed execution or automatic cleanup. |
| Pagination | Defaults, deterministic order, consistent counts, short Scenario descriptions, valid empty pages. |
| REST errors | Invalid UUID versus missing resource, conflict codes, common JSON body, separate Task note. |
| State | Available idle, active, and blocked idle responses use correct Boolean/null/UUID values. |
| E2E setup | GG1A2 requires valid=true; quiescence before resets; scoped cleanup; failed Ingestor requires manual recovery. |
| E2E cleanup | Separate 202 admission, NOT_ENRICHED polling, and empty=true verification for each adapter. |
| InfraGate errors | Job conflict, FAILED status, invalid service, request timeout, and mismatched counts fail normal execution. |
| E2E validation | Exact identities, five fields, Kafka ordering, MinIO logical order, diagnostic consumed/stored counters. |
| E2E enrichment | Sequential Kafka and MinIO Build Jobs, separate READY polling, exact counts, and stable data. |
| E2E retrieval | Summary and per-ID paging, duplicate detection, missing detail errors, and MinIO object-key order. |
| E2E teardown | Disable publication and consumption; poll attempted Build/Clean Jobs, including lost responses; preserve evidence. |
| E2E reporting | All 42 names; phase boundaries 21 and 36; report Step 42; omit unobserved validations. |

Run the complete event-only Test in the Manager Docker Compose environment.
Exercise at least one successful execution and one unsuccessful execution requiring manual review.
Confirm another Task can be admitted once the recovery and review conditions are satisfied.
Mock or stub async client responses for deterministic generic-executor and failure-path unit tests.

## 14. MVP Boundaries and References

### 14.1 Included in MVP

- One registered event-only Test with 42 logical Steps.
- A generic, sequential asynchronous Task executor and reusable Step contracts.
- Explicit failure-handling policies and bounded invocation limits.
- One active Task across REST and Maven/JUnit triggers.
- PostgreSQL Scenario, Task, and Report ownership.
- In-memory intermediate data, invocation counts, and errors.
- Shared InfraGate validity, asynchronous Build and Clean Jobs, and unified Kafka and MinIO paginated reads.
- Separate submission, polling, and emptiness verification Steps for each cleanup.
- Fail-fast selected-field and identity validation.
- Final JSONB reports, manual review, and startup interruption handling.
- Ten REST operations with standard pagination and error responses.

### 14.2 Future Extensions

- Additional Scenario types, automated cleanup Tasks, and more advanced recovery.
- Parallel Tasks, parallel Step operations, scheduling, and queueing.
- Pause, continuation, cancellation, or durable execution resumption.
- Job completion notifications, explicit job correlation, and automatic recovery in later InfraGate/Tester versions.
- More efficient batch retrieval and validation of full payloads or all mismatches.
- Durable Step invocation history, richer error details, and partial/live reports.
- Search, filters, selectable sorting, and richer operational queries.
- Workflow frameworks where justified by future requirements.
- Analytics, data warehouse/lakehouse, and AI/ML Test Scenarios.

Do not implement these future features simply to anticipate later work.
The current priority is a working, demonstrable first event-processing pipeline.

### 14.3 Related Repositories

| Component | Repository |
|---|---|
| Manager | [commerce-etlav-manager](https://github.com/orbartal/commerce-etlav-manager) |
| Generator | [commerce-etlav-generator](https://github.com/orbartal/commerce-etlav-generator) |
| Ingestor | [commerce-etlav-ingestor](https://github.com/orbartal/commerce-etlav-ingestor) |
| InfraGate | [commerce-etlav-infra-gateway](https://github.com/orbartal/commerce-etlav-infra-gateway) |
| Tester | [commerce-etlav-tester](https://github.com/orbartal/commerce-etlav-tester) |

### 14.4 Documentation Contracts

This README integrates the approved Task Execution, Test Lifecycle, Event Validation, Persistence, Reports, REST APIs,
and First E2E Test Step Plan design summaries, aligned with the finalized InfraGate Kafka and MinIO specifications.

The latest approved design supersedes older definitions for Tester.
Each external service's README remains authoritative for its REST paths, request and response schemas, and behavior.
Manager remains authoritative for the project-wide event schema and deployment architecture.
Verify matching cross-repository contracts before generating implementation code.
