ALTER TABLE llm_usage ADD COLUMN recorded_at bigint;
CREATE INDEX llm_usage_provider_time ON llm_usage(provider, recorded_at);
