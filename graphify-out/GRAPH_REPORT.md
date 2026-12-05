# Graph Report - FleetRight  (2026-10-11)

## Corpus Check
- 117 files · ~122,053 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 14 file(s) not represented in the graph (top: (none) 3, .proto 3, .pb 3)

## Summary
- 1568 nodes · 4366 edges · 56 communities (50 shown, 6 thin omitted)
- Extraction: 95% EXTRACTED · 5% INFERRED · 0% AMBIGUOUS · INFERRED: 215 edges (avg confidence: 0.9)
- Token cost: 0 input · 0 output

## Community Hubs (Navigation)
- Placement Optimization
- Kubernetes Workload Controller
- Execution Target Adapters
- API Contracts and Forecasts
- Control API Routes
- Evacuation Safety Verification
- Build and Deployment
- Execution Fence Recovery
- Capacity Characterization
- Database and Reconciliation
- Target System Architecture
- Demo Run Manifest
- Core Safety Tests
- Plan Authorization
- Execution Evidence and Limits
- Benchmark and Contract Tools
- Placement Safety Verification
- Execution State Machine
- Planner Benchmark Manifest
- Demo and Exact Oracle
- Scaling Baseline Policies
- Evacuation Plan Actions
- Evacuation Candidate Placement
- Workload HTTP Service
- Native Benchmark Tools
- Contract Hashing
- Objective Risk Scoring
- Trace Simulation
- Planner CLI and Fuzzing
- Resource Quantity Types
- Execution Journal Transitions
- Core Test Fixtures
- Capacity Evidence Checks
- Protobuf Contract Encoding
- Python Resource Units
- Capacity Run Manifest
- Verification Result Reporting
- CPU Capacity Profile
- API Request Limits
- Verified Objective Components
- Memory Capacity Profile
- Queue Capacity Profile
- Characterization Host Metadata
- Evacuation Profile Selection
- Verified Workload Risk
- Kind Workload Deployment
- Project Goals and Scope
- Measured Resource Allocation
- Node Usage Accounting
- Evacuation Plan Fixtures
- Stateless Service Scope
- Bootstrap Script
- Characterization Script
- Benchmark Script
- Demo Script
- Python Package Metadata

## God Nodes (most connected - your core abstractions)
1. `Repository` - 88 edges
2. `ExecutionController` - 61 edges
3. `create_app()` - 58 edges
4. `TEST()` - 53 edges
5. `TargetPreconditionFailed` - 51 edges
6. `reconcile_workload()` - 42 edges
7. `PlanWithProfileOverride()` - 37 edges
8. `FakeAPI` - 37 edges
9. `ControlError` - 36 edges
10. `Database` - 36 edges

## Surprising Connections (you probably didn't know these)
- `Immutable content-hashed snapshots and evidence` --semantically_similar_to--> `Sealed snapshot and independent verification`  [INFERRED] [semantically similar]
  docs/adr/004-immutable-snapshots.md → README.md
- `Approved Node name and UID placement` --semantically_similar_to--> `Allowed Node names with UID revalidation`  [INFERRED] [semantically similar]
  deploy/kubernetes/fleetrightworkload-crd.yaml → README.md
- `Immutable monotonic scale-up protocol` --semantically_similar_to--> `Immutable content-hashed snapshots and evidence`  [INFERRED] [semantically similar]
  deploy/kubernetes/fleetrightworkload-crd.yaml → docs/adr/004-immutable-snapshots.md
- `Wilson latency success bound` --semantically_similar_to--> `Paired benchmark protocol`  [INFERRED] [semantically similar]
  FleetRight_Project_Architecture_v2_10of10_Target/FleetRight_Project_Architecture/17_CAPACITY_AND_SLO_MODEL.md → FleetRight_Project_Architecture_v2_10of10_Target/FleetRight_Project_Architecture/11_BENCHMARKING_AND_METRICS.md
- `Container CPU and memory limits` --conceptually_related_to--> `Measured capacity eligibility`  [INFERRED]
  docker-compose.yml → README.md

## Import Cycles
- None detected.

## Hyperedges (group relationships)
- **Trustworthy replay and verification** — docs_adr_001_deterministic_planner_deterministic_planner, docs_adr_003_independent_verifier_independent_verifier, docs_adr_004_immutable_snapshots_content_hashed_evidence, docs_adr_002_cpp_python_boundary_language_boundary [INFERRED 0.85]
- **Destructive execution safety blockers** — docs_v2_execution_progress_stale_pod_create, docs_v2_execution_progress_eviction_fence_gap, docs_v2_execution_progress_source_ownership_mismatch, docs_v2_execution_progress_pdb_reserve_mismatch, docs_v2_execution_progress_destructive_execution_disabled [EXTRACTED 1.00]
- **V2 destructive execution blockers** — docs_adr_008_staged_evacuation_execution_bounded_evacuation_proof, docs_evidence_execution_authority_race_2026_10_08_unready_eviction_counterexample, docs_adr_008_staged_evacuation_execution_delayed_create_race, docs_adr_008_staged_evacuation_execution_owner_pdb_mismatch [EXTRACTED 1.00]

## Communities (56 total, 6 thin omitted)

### Community 0 - "Placement Optimization"
Cohesion: 0.05
Nodes (115): CeilDivide(), AddCost(), AddResource(), BasicPlacementFeasible(), BoundaryRiskInput, concurrency_demand, effective_concurrency_per_replica, effective_qps_per_replica_milli (+107 more)

### Community 1 - "Kubernetes Workload Controller"
Cohesion: 0.05
Nodes (81): Decimal, HTTPRedirectHandler, logging, _allowed_nodes(), ApiError, _check_existing_pod(), _condition(), _ensure_pdb() (+73 more)

### Community 2 - "Execution Target Adapters"
Cohesion: 0.06
Nodes (65): contextlib, fcntl, pytest, ActionBlocked, _checked_name(), CommandResult, DockerComposeTarget, FleetRightWorkloadTarget (+57 more)

### Community 3 - "API Contracts and Forecasts"
Cohesion: 0.05
Nodes (74): BaseModel, dataclasses, Exception, fastapi_responses, field_validator, hashlib, hmac, json (+66 more)

### Community 4 - "Control API Routes"
Cohesion: 0.06
Nodes (59): FastAPI, fastapi_testclient, multiprocessing, psycopg_conninfo, create_app(), approve_plan(), cancel_plan(), get_plan() (+51 more)

### Community 5 - "Evacuation Safety Verification"
Cohesion: 0.09
Nodes (71): cmath, HasUnknownFieldsDeep(), Message, AddChecked(), AddInvariant(), AddPod(), CapabilityListValid(), CheckPlacementOutcomes() (+63 more)

### Community 6 - "Build and Deployment"
Cohesion: 0.06
Nodes (48): FleetRight foundation CI, Tests, sanitizers and fuzz gates, Planner and verifier core library, Native core benchmark, fleetright-plan executable, Generated versioned protobuf contracts, fleetright-verify executable, C++20 native build (+40 more)

### Community 7 - "Execution Fence Recovery"
Cohesion: 0.11
Nodes (35): TargetNotFound, clean_database(), Database, execution_database(), FakeFleetRightWorkloadTarget, FakeHealth, FakeScaleTarget, _prepare_controller() (+27 more)

### Community 8 - "Capacity Characterization"
Cohesion: 0.10
Nodes (35): bisect, concurrent_futures, math, characterize(), _host_metadata(), main(), _one_run(), worker() (+27 more)

### Community 9 - "Database and Reconciliation"
Cohesion: 0.12
Nodes (20): collections_abc, psycopg, psycopg_rows, psycopg_types_json, ControlError, ExecutionConflict, IdempotencyConflict, LeaseConflict (+12 more)

### Community 10 - "Target System Architecture"
Cohesion: 0.06
Nodes (44): C++ Planning Engine, Decision Journal, Forecast Engine, Immutable Snapshot Builder, Independent Plan Verifier, Outcome Verifier, Reconciler Executor, C++ Python PostgreSQL stack (+36 more)

### Community 11 - "Demo Run Manifest"
Cohesion: 0.05
Nodes (43): capacity_measurement_kind, capacity_profile_sha256, completed_at_utc, docker_capacity_calibration, git_commit, host, build_type, cpu (+35 more)

### Community 12 - "Core Safety Tests"
Cohesion: 0.05
Nodes (43): AcceptsAConstraintPlanAndReplaysDeterministically, BindsObjectiveRiskToSelectedProfilePoint, BindsReportedCurrentReplicasToSnapshotBeforeScaleIn, CeilingAndPpmFactorsRoundDownOnce, TEST(), CurrentRiskUsesOnlyEvidenceWithinReplicaBounds, EnforcesPerWorkloadMoveBudgetWithoutScaleDown, EvacuationV2Test (+35 more)

### Community 13 - "Plan Authorization"
Cohesion: 0.12
Nodes (25): JSONResponse, _audit_denial(), _binding(), execute_plan(), optimize(), _database_now_ms(), _mutate_plan(), Connection (+17 more)

### Community 14 - "Execution Evidence and Limits"
Cohesion: 0.09
Nodes (33): V2 bounded evacuation proof, Delayed stale Pod CREATE race, Disabled staged evacuation execution, Schema v1 exact replica movement, Monotonic scale-up v1, V2 owner and PDB contract mismatch, Simulated baseline policies, Benchmark methodology (+25 more)

### Community 15 - "Benchmark and Contract Tools"
Cohesion: 0.11
Nodes (27): argparse, copy, datetime, platform, _host(), _invoke(), _json(), main() (+19 more)

### Community 16 - "Placement Safety Verification"
Cohesion: 0.20
Nodes (31): AddChecked(), AllowedTaints(), CatalogMatchesNodes(), CheckNMinusOne(), CheckState(), CostOfNodes(), map, NodeState (+23 more)

### Community 17 - "Execution State Machine"
Cohesion: 0.23
Nodes (4): Event, ExecutionController, Any, One bounded PostgreSQL-backed reconciliation pass per active execution.

### Community 18 - "Planner Benchmark Manifest"
Cohesion: 0.07
Nodes (28): benchmark_method, capacity_profile_sha256, completed_at_utc, core_benchmark_iterations, git_commit, host, build_type, cpu (+20 more)

### Community 19 - "Demo and Exact Oracle"
Cohesion: 0.15
Nodes (24): CompletedProcess, itertools, _blocks(), _field(), _host(), _json(), main(), Path (+16 more)

### Community 20 - "Scaling Baseline Policies"
Cohesion: 0.17
Nodes (17): collections, _ceil_div(), FixedTarget, HpaLikeBaseline, lookahead_schedule(), LookaheadTarget, MetricWindow, Offline forecast with modeled SLO headroom and action/startup delays. (+9 more)

### Community 21 - "Evacuation Plan Actions"
Cohesion: 0.17
Nodes (24): AddAction(), AddResource(), CapacityPoint, EvacuationOperation, EvacuationPlan, map, optional, ProtoResource (+16 more)

### Community 22 - "Evacuation Candidate Placement"
Cohesion: 0.28
Nodes (24): AppendReplica(), CandidateStateSafe(), CompleteCandidate(), CountWorkload(), ControllerIdentity, EvacuationSnapshot, NodeState, OptimizationSnapshot (+16 more)

### Community 23 - "Workload HTTP Service"
Cohesion: 0.12
Nodes (18): BaseHTTPRequestHandler, http_server, io, os, pathlib, _handler(), test_prometheus_workload_counts_rejections_and_errors(), resource (+10 more)

### Community 24 - "Native Benchmark Tools"
Cohesion: 0.14
Nodes (19): charconv, chrono, Message, string, vector, main(), PrintSamples(), ReadMessage() (+11 more)

### Community 25 - "Contract Hashing"
Cohesion: 0.17
Nodes (18): coded_stream, DeterministicBytes(), Message, string, MessageSha256(), Sha256(), EvacuationPlanSha256(), EvacuationResultSha256() (+10 more)

### Community 26 - "Objective Risk Scoring"
Cohesion: 0.14
Nodes (21): CapacityPoint, optional, UInt128, uint64_t, IndependentlyScore(), PenaltyInput, coefficient, divisor (+13 more)

### Community 27 - "Trace Simulation"
Cohesion: 0.18
Nodes (16): heapq, Controller, Protocol, _latency_near_capacity(), simulate(), SimulationConfig, SimulationResult, SimulationWindow (+8 more)

### Community 28 - "Planner CLI and Fuzzing"
Cohesion: 0.14
Nodes (16): size_t, LLVMFuzzerTestOneInput(), Message, string, main(), ReadMessage(), WriteMessage(), cstddef (+8 more)

### Community 29 - "Resource Quantity Types"
Cohesion: 0.14
Nodes (17): CheckedAdd(), ConcurrencyTag, CpuTag, Fits(), optional, MemoryTag, NetworkTag, NonNegative() (+9 more)

### Community 30 - "Execution Journal Transitions"
Cohesion: 0.23
Nodes (12): List active executions with enough plan and lease data for restart recovery., Persist a pause/cancel request for the controller to honor at a safe point., Transition an action; retry evidence is the controller's target observation., _claim(), _insert_plan(), Connection, test_compensation_is_persisted_once_before_dispatch(), test_pause_and_cancel_wait_for_known_action_outcomes() (+4 more)

### Community 31 - "Core Test Fixtures"
Cohesion: 0.16
Nodes (17): algorithm, CapacityProfile, EvacuationSnapshot, OptimizationPlan, OptimizationSnapshot, EvacuationFixture(), Fixture(), SealEvacuationSnapshot() (+9 more)

### Community 32 - "Capacity Evidence Checks"
Cohesion: 0.25
Nodes (18): uint32_t, uint64_t, MultiplyPpmFloor(), CompatibleProfile(), CapacityProfile, uint32_t, WorkloadSpec, CurrentRiskFor() (+10 more)

### Community 33 - "Protobuf Contract Encoding"
Cohesion: 0.37
Nodes (17): Block, _catalog_fields(), encode_evacuation_snapshot(), encode_profile(), encode_snapshot(), encode_text(), EnumToken, finalize_catalog() (+9 more)

### Community 34 - "Python Resource Units"
Cohesion: 0.20
Nodes (8): Concurrency, CpuMillicores, _integer(), LatencyMs, MemoryMiB, NetworkMbps, RequestsPerSecondMilli, ResourceVector

### Community 35 - "Capacity Run Manifest"
Cohesion: 0.14
Nodes (13): completed_at_utc, concurrency_steps, docker_daemon, available, detail, hold_seconds_per_run, manifest_sha256, measurement_kind (+5 more)

### Community 36 - "Verification Result Reporting"
Cohesion: 0.17
Nodes (12): AddResult(), CatalogHashMatches(), vector, VerificationResult, ImprovementInput, after, before, minimum_ppm (+4 more)

### Community 37 - "CPU Capacity Profile"
Cohesion: 0.20
Nodes (10): enforceable_resource_limits, image_digest, measurement_kind, points, profile_sha256, request_mix_id, runtime_config_class, status (+2 more)

### Community 38 - "API Request Limits"
Cohesion: 0.28
Nodes (5): ASGIApp, RequestSizeLimit, Receive, Scope, Send

### Community 39 - "Verified Objective Components"
Cohesion: 0.22
Nodes (9): VerifiedObjective, boundary, churn, current, current_boundary, current_uncertainty, movement, proposed (+1 more)

### Community 40 - "Memory Capacity Profile"
Cohesion: 0.22
Nodes (9): enforceable_resource_limits, image_digest, measurement_kind, points, profile_sha256, request_mix_id, runtime_config_class, status (+1 more)

### Community 41 - "Queue Capacity Profile"
Cohesion: 0.22
Nodes (9): enforceable_resource_limits, image_digest, measurement_kind, points, profile_sha256, request_mix_id, runtime_config_class, status (+1 more)

### Community 42 - "Characterization Host Metadata"
Cohesion: 0.25
Nodes (8): host, cpu, git_commit, kernel, logical_cpu_count, memory_bytes, platform, python

### Community 43 - "Evacuation Profile Selection"
Cohesion: 0.29
Nodes (7): CapacityProfile, ProfileChoice, concurrency, point_index, profile, qps, required_replicas

### Community 44 - "Verified Workload Risk"
Cohesion: 0.29
Nodes (7): VerifiedWorkloadRisk, boundary_ppm, effective_concurrency, effective_qps, point_index, profile, uncertainty_ppm

### Community 45 - "Kind Workload Deployment"
Cohesion: 0.43
Nodes (5): FleetRight Kind control plane and three workers, V1 cpu-api Deployment, cpu-api disruption budget, cpu-api Service, Hard hostname topology spread

### Community 46 - "Project Goals and Scope"
Cohesion: 0.33
Nodes (6): FleetRight — SLO-Constrained Autonomous Capacity Optimizer, FleetRight, 1. Problem, Scope and Engineering Goals, Stateless replicated services, Control loop architecture, 2. System Architecture

### Community 47 - "Measured Resource Allocation"
Cohesion: 0.60
Nodes (6): resource_allocation, resource_allocation, resource_allocation, cpu_millicores, memory_mib, network_mbps

### Community 48 - "Node Usage Accounting"
Cohesion: 0.50
Nodes (4): Usage, limit, node, used

### Community 49 - "Evacuation Plan Fixtures"
Cohesion: 0.67
Nodes (3): EvacuationPlan, FeasibleEvacuationPlan(), SealEvacuationPlan()

## Knowledge Gaps
- **232 isolated node(s):** `value`, `CpuTag`, `MemoryTag`, `NetworkTag`, `RequestRateTag` (+227 more)
  These have ≤1 connection - possible missing edges or undocumented components. (Counts symbols only; 456 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **6 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `TEST()` connect `Core Safety Tests` to `Evacuation Plan Fixtures`, `Resource Quantity Types`, `Core Test Fixtures`?**
  _High betweenness centrality (0.069) - this node is a cross-community bridge._
- **Are the 30 inferred relationships involving `Repository` (e.g. with `_audit_denial()` and `_mutate_plan()`) actually correct?**
  _`Repository` has 30 INFERRED edges - model-reasoned connections that need verification._
- **Are the 11 inferred relationships involving `ExecutionController` (e.g. with `ControlError` and `LeaseConflict`) actually correct?**
  _`ExecutionController` has 11 INFERRED edges - model-reasoned connections that need verification._
- **Are the 6 inferred relationships involving `create_app()` (e.g. with `start_execution_worker_fn()` and `stop_execution_worker_fn()`) actually correct?**
  _`create_app()` has 6 INFERRED edges - model-reasoned connections that need verification._
- **Are the 15 inferred relationships involving `TargetPreconditionFailed` (e.g. with `ExecutionController` and `test_docker_fails_closed_when_compose_ports_cannot_be_verified()`) actually correct?**
  _`TargetPreconditionFailed` has 15 INFERRED edges - model-reasoned connections that need verification._
- **What connects `value`, `CpuTag`, `MemoryTag` to the rest of the system?**
  _232 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `Placement Optimization` be split into smaller, more focused modules?**
  _Cohesion score 0.051874062968515745 - nodes in this community are weakly interconnected._
## Extraction Limitations

- SQL AST extraction skipped migrations/001_control_plane.sql and migrations/002_execution_journal.sql because tree_sitter_sql is not installed.
- Graph health: 307 dangling-endpoint edges, 2 self-loop edges, and 341 collapsed undirected edges (337 would collapse in directed mode). The graph may be incomplete; parallel relationships may lose detail.
- Host semantic extraction token usage is unavailable from the collaboration tools. Reported zero token counts are placeholders, not measured zero usage or zero cost.
- Architecture documents describe target requirements; extracted relationships do not prove runtime behavior.
