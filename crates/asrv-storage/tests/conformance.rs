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
    ($group:ident, $factory:path, $($case:ident),+ $(,)?) => {
        $(
            #[test]
            fn $case() {
                $group::$case($factory);
            }
        )+
    };
}

mod sqlite_backend {
    use super::*;

    mod core {
        use super::{super::core, sqlite};
        backend_tests!(
            core,
            sqlite,
            deduplicates_jobs_and_fences_expired_leases_across_reopen,
            retries_failed_jobs_and_dead_letters_exhausted_crash_leases,
            advances_scoped_cursors_monotonically,
            ingests_vmem_with_replay_and_revision_fences,
            embeds_exact_float32_vectors_with_stable_ties,
            put_vectors_keeps_namespaces_separate,
        );
    }

    mod advanced {
        use super::{super::advanced, sqlite};
        backend_tests!(
            advanced,
            sqlite,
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
        );
    }
}
