use asrv_storage::{SqliteStorageBackend, StorageBackend};
use tempfile::TempDir;

type Factory = fn(&TempDir) -> Box<dyn StorageBackend>;

#[path = "suite/advanced.rs"]
mod advanced;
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
            rescreen_and_delete_remove_current_rows,
            hygiene_requires_times_and_preserves_pair_provenance,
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

    mod advanced {
        use super::sqlite;
        advanced_cases!(sqlite, true);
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
        let hash = format!(
            "{:x}",
            Sha256::digest(data.path().as_os_str().as_encoded_bytes())
        );
        let schema = format!("asrv_test_{}", &hash[..24]);
        Box::new(
            PostgresStorageBackend::connect(&url, &schema)
                .unwrap_or_else(|error| panic!("open PostgreSQL fixture: {error}")),
        )
    }

    mod core {
        use super::{enabled, postgres};
        core_cases!(postgres, enabled());
    }

    mod advanced {
        use super::{enabled, postgres};
        advanced_cases!(postgres, enabled());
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
