use asrv_storage::{SqliteStorageBackend, StorageBackend};
use tempfile::TempDir;

type Factory = fn(&TempDir) -> Box<dyn StorageBackend>;

/// A `jobs` row as an older version could have written it.
pub struct LegacyRow {
    key: &'static str,
    kind: &'static str,
    state: &'static str,
    attempts: i64,
    max_attempts: i64,
    leased_until: Option<i64>,
}

/// `(state, attempts, max_attempts, error_class)` of one job.
type JobRow = (String, i64, i64, Option<String>);

/// Raw-driver fixture access, for legacy rows the storage API can no longer produce.
pub struct RawJobs {
    seed: fn(&TempDir, &[LegacyRow]),
    read: fn(&TempDir, &str) -> JobRow,
}

const INSERT_LEGACY: &str =
    "INSERT INTO jobs(dedupe_key, kind, state, available_at, leased_until, attempts, max_attempts)
     VALUES ($1, $2, $3, 0, $4, $5, $6)";
const READ_NOTE_SQLITE: &str = "SELECT kind, task FROM amem_entries WHERE entry_id = ?1";
#[cfg(feature = "postgres")]
const READ_NOTE_POSTGRES: &str =
    "SELECT note_kind, note_task FROM items WHERE kind = 'amem' AND item_id = $1";
const READ_JOB: &str =
    "SELECT state, attempts, max_attempts, error_class FROM jobs WHERE dedupe_key = $1";

#[path = "suite/adec.rs"]
mod adec;
#[path = "suite/advanced.rs"]
mod advanced;
#[path = "suite/ahub.rs"]
mod ahub;
#[path = "suite/ahub_execution.rs"]
mod ahub_execution;
#[path = "suite/ares.rs"]
mod ares;
#[path = "suite/arev.rs"]
mod arev;
#[path = "suite/core.rs"]
mod core;

fn sqlite(data: &TempDir) -> Box<dyn StorageBackend> {
    Box::new(SqliteStorageBackend::open(data.path()).unwrap())
}

macro_rules! backend_tests {
    ($group:ident, $factory:path, $enabled:expr, $($case:ident),+ $(,)?) => {
        $(
            #[test]
            fn $case() {
                if $enabled { crate::$group::$case($factory); }
            }
        )+
    };
}

macro_rules! core_cases {
    ($factory:path, $enabled:expr) => {
        core_cases!(@run $factory, $enabled,
            deduplicates_jobs_and_fences_expired_leases_across_reopen,
            retries_failed_jobs_and_dead_letters_exhausted_crash_leases,
            clamps_enrichment_budgets_persisted_by_older_versions,
            terminalizes_legacy_rows_at_the_ceiling_including_held_leases,
            recovers_many_expired_legacy_leases_concurrently,
            extending_a_lease_never_shortens_it,
            finishes_report_the_committed_outcome,
            dead_letters_report_reasons_and_retry_keeps_the_lease_fence,
            summarizes_llm_usage_since_a_time,
            reports_embedding_coverage_per_namespace,
            dead_letters_failed_legacy_rows_at_the_ceiling,
            extend_job_lease_rejects_invalid_durations,
            advances_scoped_cursors_monotonically,
            ingests_vmem_with_replay_and_revision_fences,
            embeds_exact_float32_vectors_with_stable_ties,
            put_vectors_keeps_namespaces_separate,
            amem_dedupe_preserves_attribution_and_fences_tier_changes,
            ingests_large_bodies_and_preserves_embedding_input,
            rejects_blank_ingest_attribution,
            cjk_search_preserves_runs_and_latin_ranking,
        );
    };
    (@run $factory:path, $enabled:expr, $($case:ident),+ $(,)?) => {
        $(
            #[test]
            fn $case() {
                if $enabled {
                    crate::core::$case($factory);
                }
            }
        )+
    };
}

macro_rules! advanced_cases {
    ($factory:path, $enabled:expr) => {
        backend_tests!(
            advanced,
            $factory,
            $enabled,
            dead_revision_reuses_the_job_and_preserves_the_lease_fence,
            worker_skips_enrichment_without_a_provider_and_prefers_later_embedding_jobs,
            amem_reconciliation_fences_stale_manifests_and_only_withdraws_the_selected_slice,
            proposals_commit_only_for_current_sources,
            proposal_lifecycle_preserves_rejection_and_link_binding,
            rescreen_and_delete_remove_current_rows,
            hygiene_requires_times_and_preserves_pair_provenance,
            skill_mining_inputs_include_fail_and_arev_ledger_rows,
            arev_descriptor_vectors_are_isolated_by_namespace_and_hash,
            skill_candidates_persist_decisions_freshness_and_recipe_deduplication,
            skill_candidate_jobs_requeue_only_without_a_model_answer,
            skill_candidate_purges_remove_drafts_and_ordinary_reconcile_reports_stale,
            distill_completion_retains_capture_provenance,
            usage_round_trips_operational_metadata,
            inserts_proposal_with_binding_and_scope,
            lineage_filters_scopes_and_deletes_edges,
            lineage_bounds_depth_and_node_count_including_cycles,
            vmem_ownership_fences_regression_and_propagates_takeover_manifest,
        );
    };
}

mod sqlite_backend {
    use super::*;

    mod core {
        use super::sqlite;
        core_cases!(sqlite, true);
    }

    #[test]
    fn ahub_legacy_fixture_rows_persist_verbatim() {
        crate::ahub::ahub_legacy_fixture_rows_persist_verbatim(sqlite, stored_ahub);
    }

    #[test]
    fn ahub_receipt_rows_persist_verbatim() {
        crate::ahub::ahub_receipt_rows_persist_verbatim(sqlite, stored_ahub);
    }

    #[test]
    fn ahub_legacy_hash_replay_preserves_the_receipt() {
        crate::ahub::ahub_legacy_hash_replay_preserves_the_receipt(sqlite, stored_ahub);
    }

    #[test]
    fn ahub_specs_covering_replays_persist_the_fuller_row() {
        crate::ahub::ahub_specs_covering_replays_persist_the_fuller_row(sqlite, stored_ahub);
    }

    #[test]
    fn ahub_specs_freshness_replays_persist_the_fuller_row() {
        crate::ahub::ahub_specs_freshness_replays_persist_the_fuller_row(sqlite, stored_ahub);
    }

    #[test]
    fn ahub_adec_route_replays_persist_the_fuller_row() {
        crate::ahub::ahub_adec_route_replays_persist_the_fuller_row(sqlite, stored_ahub);
    }

    #[test]
    fn ahub_executions_keep_the_original_on_every_identity_conflict() {
        crate::ahub_execution::ahub_executions_keep_the_original_on_every_identity_conflict(
            sqlite,
            stored_executions,
        );
    }

    #[test]
    fn ahub_executions_refuse_malformed_batches() {
        crate::ahub_execution::ahub_executions_refuse_malformed_batches(sqlite, stored_executions);
    }

    #[test]
    fn ahub_executions_stay_unique_across_concurrent_writers() {
        crate::ahub_execution::ahub_executions_stay_unique_across_concurrent_writers(
            sqlite,
            stored_executions,
        );
    }

    fn stored_executions(data: &TempDir) -> Vec<(String, String)> {
        connection(data)
            .prepare("SELECT row, machine_id FROM ahub_executions ORDER BY project_id, epoch, byte_offset")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    fn stored_ahub(data: &TempDir, project: &str, offset: u64) -> Option<(String, String)> {
        use rusqlite::OptionalExtension;
        connection(data)
            .query_row(
                "SELECT content_sha256, row FROM ahub_events WHERE project_id=?1 AND byte_offset=?2",
                rusqlite::params![project, offset as i64],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .unwrap()
    }

    fn connection(data: &TempDir) -> rusqlite::Connection {
        rusqlite::Connection::open(data.path().join("server.db")).unwrap()
    }

    #[test]
    fn normalizes_seeded_legacy_rows_identically() {
        crate::core::normalizes_seeded_legacy_rows_identically(
            sqlite,
            RawJobs {
                seed: |data, rows| {
                    let connection = connection(data);
                    for row in rows {
                        connection
                            .execute(
                                INSERT_LEGACY,
                                rusqlite::params![
                                    row.key,
                                    row.kind,
                                    row.state,
                                    row.leased_until,
                                    row.attempts,
                                    row.max_attempts
                                ],
                            )
                            .unwrap();
                    }
                },
                read: |data, key| {
                    connection(data)
                        .query_row(READ_JOB, [key], |row| {
                            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                        })
                        .unwrap()
                },
            },
        );
    }

    mod advanced {
        use super::sqlite;
        advanced_cases!(sqlite, true);
    }

    #[test]
    fn amem_kind_and_task_backfill_without_reembedding() {
        crate::advanced::amem_kind_and_task_backfill_without_reembedding(sqlite, |data, id| {
            connection(data)
                .query_row(READ_NOTE_SQLITE, [id], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap()
        });
    }

    mod arev {
        use super::sqlite;
        backend_tests!(
            arev,
            sqlite,
            true,
            arev_rows_dedupe_and_cursor_advances_only_from_its_expected_value
        );
    }

    mod ahub {
        use super::sqlite;
        backend_tests!(
            ahub,
            sqlite,
            true,
            adec_dataset_seeks_routes_tasks_and_loss_ends,
            ahub_losses_are_scoped_idempotent_and_atomic,
            ahub_events_dedupe_and_cursor_advances_only_from_its_expected_value,
            ahub_replay_promotes_new_fields_and_dedupes_older_rows,
            ahub_replay_conflicts_on_remaining_row_and_shared_field_differences,
            ahub_replay_conflicts_on_incomparable_new_field_sets,
            ahub_replay_covers_adec_route_fields,
            ahub_kind_pages_read_only_one_project_and_its_kinds,
            ahub_kind_pages_keep_task_history_and_usage_rows,
            ahub_kind_pages_cross_epochs_without_gaps
        );
    }

    mod adec {
        use super::sqlite;
        backend_tests!(
            adec,
            sqlite,
            true,
            adec_snapshot_reconstructs_proposals_and_batched_labels,
            adec_legacy_hash_replay_preserves_the_proposal_and_outcome,
            adec_shadows_keep_pii_and_outcomes_and_fence_the_cursor
        );
    }

    mod ares {
        use super::sqlite;
        backend_tests!(
            ares,
            sqlite,
            true,
            ares_snapshots_replace_the_study_and_fence_the_cursor
        );
    }
}

#[cfg(feature = "postgres")]
mod postgres_backend {
    use super::*;
    use asrv_storage::{EmbeddingNamespace, PostgresStorageBackend, SearchFilter, StorageError};
    use sha2::{Digest, Sha256};

    fn enabled() -> bool {
        std::env::var_os("ASRV_TEST_PG_URL").is_some()
    }

    fn postgres(data: &TempDir) -> Box<dyn StorageBackend> {
        let url =
            std::env::var("ASRV_TEST_PG_URL").expect("postgres tests require ASRV_TEST_PG_URL");
        Box::new(
            PostgresStorageBackend::connect(&url, &schema(data))
                .unwrap_or_else(|error| panic!("open PostgreSQL fixture: {error}")),
        )
    }

    mod core {
        use super::{enabled, postgres};
        core_cases!(postgres, enabled());
    }

    fn schema(data: &TempDir) -> String {
        let hash = format!(
            "{:x}",
            Sha256::digest(data.path().as_os_str().as_encoded_bytes())
        );
        format!("asrv_test_{}", &hash[..24])
    }

    #[test]
    fn ahub_legacy_fixture_rows_persist_verbatim() {
        if enabled() {
            crate::ahub::ahub_legacy_fixture_rows_persist_verbatim(postgres, stored_ahub);
        }
    }

    #[test]
    fn ahub_receipt_rows_persist_verbatim() {
        if enabled() {
            crate::ahub::ahub_receipt_rows_persist_verbatim(postgres, stored_ahub);
        }
    }

    #[test]
    fn ahub_legacy_hash_replay_preserves_the_receipt() {
        if enabled() {
            crate::ahub::ahub_legacy_hash_replay_preserves_the_receipt(postgres, stored_ahub);
        }
    }

    #[test]
    fn ahub_specs_covering_replays_persist_the_fuller_row() {
        if enabled() {
            crate::ahub::ahub_specs_covering_replays_persist_the_fuller_row(postgres, stored_ahub);
        }
    }

    #[test]
    fn ahub_specs_freshness_replays_persist_the_fuller_row() {
        if enabled() {
            crate::ahub::ahub_specs_freshness_replays_persist_the_fuller_row(postgres, stored_ahub);
        }
    }

    #[test]
    fn ahub_adec_route_replays_persist_the_fuller_row() {
        if enabled() {
            crate::ahub::ahub_adec_route_replays_persist_the_fuller_row(postgres, stored_ahub);
        }
    }

    #[test]
    fn ahub_executions_keep_the_original_on_every_identity_conflict() {
        if enabled() {
            crate::ahub_execution::ahub_executions_keep_the_original_on_every_identity_conflict(
                postgres,
                stored_executions,
            );
        }
    }

    #[test]
    fn ahub_executions_refuse_malformed_batches() {
        if enabled() {
            crate::ahub_execution::ahub_executions_refuse_malformed_batches(
                postgres,
                stored_executions,
            );
        }
    }

    #[test]
    fn ahub_executions_stay_unique_across_concurrent_writers() {
        if enabled() {
            crate::ahub_execution::ahub_executions_stay_unique_across_concurrent_writers(
                postgres,
                stored_executions,
            );
        }
    }

    fn stored_executions(data: &TempDir) -> Vec<(String, String)> {
        client(data)
            .query(
                "SELECT \"row\", machine_id FROM ahub_executions ORDER BY project_id, epoch, byte_offset",
                &[],
            )
            .unwrap()
            .into_iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect()
    }

    fn stored_ahub(data: &TempDir, project: &str, offset: u64) -> Option<(String, String)> {
        client(data)
            .query_opt(
                "SELECT content_sha256, \"row\" FROM ahub_events WHERE project_id=$1 AND byte_offset=$2",
                &[&project, &(offset as i64)],
            )
            .unwrap()
            .map(|row| (row.get(0), row.get(1)))
    }

    fn client(data: &TempDir) -> ::postgres::Client {
        let url = std::env::var("ASRV_TEST_PG_URL").unwrap();
        let mut client = ::postgres::Client::connect(&url, ::postgres::NoTls).unwrap();
        client
            .batch_execute(&format!("SET search_path = \"{}\", public", schema(data)))
            .unwrap();
        client
    }

    #[test]
    fn normalizes_seeded_legacy_rows_identically() {
        if !enabled() {
            return;
        }
        crate::core::normalizes_seeded_legacy_rows_identically(
            postgres,
            RawJobs {
                seed: |data, rows| {
                    let mut client = client(data);
                    for row in rows {
                        client
                            .execute(
                                INSERT_LEGACY,
                                &[
                                    &row.key,
                                    &row.kind,
                                    &row.state,
                                    &row.leased_until,
                                    &row.attempts,
                                    &row.max_attempts,
                                ],
                            )
                            .unwrap();
                    }
                },
                read: |data, key| {
                    let row = client(data).query_one(READ_JOB, &[&key]).unwrap();
                    (row.get(0), row.get(1), row.get(2), row.get(3))
                },
            },
        );
    }

    mod advanced {
        use super::{enabled, postgres};
        advanced_cases!(postgres, enabled());
    }

    #[test]
    fn amem_kind_and_task_backfill_without_reembedding() {
        if !enabled() {
            return;
        }
        crate::advanced::amem_kind_and_task_backfill_without_reembedding(postgres, |data, id| {
            let row = client(data).query_one(READ_NOTE_POSTGRES, &[&id]).unwrap();
            (row.get(0), row.get(1))
        });
    }

    mod arev {
        use super::{enabled, postgres};
        backend_tests!(
            arev,
            postgres,
            enabled(),
            arev_rows_dedupe_and_cursor_advances_only_from_its_expected_value
        );
    }

    mod ahub {
        use super::{enabled, postgres};
        backend_tests!(
            ahub,
            postgres,
            enabled(),
            adec_dataset_seeks_routes_tasks_and_loss_ends,
            ahub_losses_are_scoped_idempotent_and_atomic,
            ahub_events_dedupe_and_cursor_advances_only_from_its_expected_value,
            ahub_replay_promotes_new_fields_and_dedupes_older_rows,
            ahub_replay_conflicts_on_remaining_row_and_shared_field_differences,
            ahub_replay_conflicts_on_incomparable_new_field_sets,
            ahub_replay_covers_adec_route_fields,
            ahub_kind_pages_read_only_one_project_and_its_kinds,
            ahub_kind_pages_keep_task_history_and_usage_rows,
            ahub_kind_pages_cross_epochs_without_gaps
        );
    }

    mod adec {
        use super::{enabled, postgres};
        backend_tests!(
            adec,
            postgres,
            enabled(),
            adec_snapshot_reconstructs_proposals_and_batched_labels,
            adec_legacy_hash_replay_preserves_the_proposal_and_outcome,
            adec_shadows_keep_pii_and_outcomes_and_fence_the_cursor
        );
    }

    mod ares {
        use super::{enabled, postgres};
        backend_tests!(
            ares,
            postgres,
            enabled(),
            ares_snapshots_replace_the_study_and_fence_the_cursor
        );
    }

    #[test]
    fn postgres_concurrent_workers_lease_distinct_jobs() {
        if !enabled() {
            return;
        }
        use asrv_storage::NewJob;
        use std::{sync::Barrier, time::Duration};

        let dir = tempfile::tempdir().unwrap();
        let first = postgres(&dir);
        let second = postgres(&dir);
        for dedupe_key in ["fixture-a", "fixture-b"] {
            first
                .enqueue_job(
                    NewJob {
                        dedupe_key,
                        kind: "fixture",
                        max_attempts: 3,
                    },
                    100,
                )
                .unwrap();
        }
        let both_ready = Barrier::new(2);
        let ids = std::thread::scope(|threads| {
            let lease = |storage: &dyn StorageBackend| {
                both_ready.wait();
                storage
                    .lease_next_job(100, Duration::from_secs(10))
                    .unwrap()
                    .unwrap()
                    .id
            };
            let left = threads.spawn(move || lease(first.as_ref()));
            let right = threads.spawn(move || lease(second.as_ref()));
            [left.join().unwrap(), right.join().unwrap()]
        });
        assert_ne!(ids[0], ids[1]);
    }

    #[test]
    fn postgres_refuses_oversize_vectors_and_sqlite_lifecycle() {
        if !enabled() {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let backend = postgres(&dir);
        let ns = EmbeddingNamespace {
            model: "fixture",
            version: "1",
            dimensions: 16001,
        };
        let stage = asrv_storage::EmbeddingStage::new("fixture".into(), &ns, true);
        let rejected = backend.stage_embedding(&stage, 100).unwrap_err();
        assert!(matches!(
            rejected.downcast_ref::<StorageError>(),
            Some(StorageError::PostgresDimensions)
        ));
        assert_eq!(backend.stats().unwrap().jobs.queued, 0);
        let limit = backend
            .vector_search(&ns, &[], SearchFilter::default(), 1)
            .unwrap_err();
        assert!(matches!(
            limit.downcast_ref::<StorageError>(),
            Some(StorageError::PostgresDimensions)
        ));
        let opening = PostgresStorageBackend::open(dir.path())
            .err()
            .expect("expected driver error");
        assert!(matches!(
            opening.downcast_ref::<StorageError>(),
            Some(StorageError::PostgresUseConnect)
        ));
        let message = opening.to_string();
        assert!(message.contains("connect") && message.contains("storage.url"));
        let unsupported = backend
            .backup(dir.path().join("backup").as_path())
            .unwrap_err();
        assert!(matches!(
            unsupported.downcast_ref::<StorageError>(),
            Some(StorageError::PostgresUsePgDump)
        ));
        assert!(unsupported.to_string().contains("pg_dump"));
    }
}
