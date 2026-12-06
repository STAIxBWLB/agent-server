CREATE TABLE vault_owners (vault_id text PRIMARY KEY, machine_id text);
CREATE TABLE vault_takeovers (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    vault_id text NOT NULL REFERENCES vault_owners,
    previous_machine_id text,
    machine_id text NOT NULL,
    changed_at bigint NOT NULL
);
INSERT INTO vault_owners
SELECT vault_id, CASE WHEN count(*)=1 THEN min(machine_id) END
FROM (
    SELECT scope_id AS vault_id,machine_id FROM items WHERE kind='vmem'
    UNION SELECT scope_id,machine_id FROM cursors WHERE stream='vmem'
) AS evidence
GROUP BY vault_id;
