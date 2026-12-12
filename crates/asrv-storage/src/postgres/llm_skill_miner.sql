ALTER TABLE llm_usage DROP CONSTRAINT IF EXISTS llm_usage_task_class_check;
ALTER TABLE llm_usage ADD CONSTRAINT llm_usage_task_class_check
    CHECK(task_class IN ('distill_session','amem_hygiene','vmem_enrich','skill_miner'));
