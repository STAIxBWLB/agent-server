CREATE SEQUENCE index_sequence AS bigint;
ALTER TABLE items ADD COLUMN inserted_at_seq bigint NOT NULL DEFAULT 0;
ALTER TABLE items ALTER COLUMN inserted_at_seq SET DEFAULT nextval('index_sequence');

CREATE TABLE reconciliations (
    machine_id text NOT NULL, project_id text NOT NULL, barrier bigint NOT NULL,
    finished boolean NOT NULL DEFAULT false, PRIMARY KEY(machine_id,project_id)
);
CREATE TABLE purged_fingerprints (
    fingerprint bytea PRIMARY KEY CHECK(octet_length(fingerprint)=32)
);
INSERT INTO purged_fingerprints
SELECT sha256(convert_to(array_to_json(ARRAY[kind,scope_id,item_id,content_sha256])::text,'UTF8'))
FROM purged_revisions;
DROP TABLE purged_revisions;

CREATE TABLE proposals (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    target text NOT NULL CHECK(target IN ('amem','vmem')),
    scope_id text NOT NULL,
    status text NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','pulled','applied','rejected','stale')),
    draft text NOT NULL CHECK(jsonb_typeof(draft::jsonb)='object'),
    receipt text
);
CREATE INDEX proposals_scope ON proposals(target,scope_id,id);
CREATE TABLE proposal_sources (
    proposal_id bigint NOT NULL REFERENCES proposals(id) ON DELETE CASCADE,
    source_id text NOT NULL, sha text NOT NULL CHECK(length(sha)=64),
    PRIMARY KEY(proposal_id,source_id)
);
CREATE VIEW current_proposals AS
SELECT p.*, CASE WHEN p.status IN ('pending','pulled') AND EXISTS(
    SELECT 1 FROM proposal_sources s WHERE s.proposal_id=p.id
    AND NOT EXISTS (SELECT 1 FROM items i
        WHERE i.kind=p.target AND i.scope_id=p.scope_id AND i.item_id=s.source_id AND i.content_sha256=s.sha)
) THEN 'stale' ELSE p.status END AS current_status FROM proposals p;

CREATE TABLE llm_usage (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    job_id bigint NOT NULL REFERENCES jobs ON DELETE CASCADE,
    task_class text NOT NULL CHECK(task_class IN ('distill_session','amem_hygiene','vmem_enrich')),
    provider text NOT NULL, model text NOT NULL,
    prompt_tokens bigint CHECK(prompt_tokens>=0), completion_tokens bigint CHECK(completion_tokens>=0),
    latency_ms bigint NOT NULL CHECK(latency_ms>=0), status text NOT NULL
        CHECK(status IN ('generated','low_margin','off_prem','invalid_input','provider_error','provider_model_mismatch','invalid_output'))
);
CREATE INDEX llm_usage_job ON llm_usage(job_id,id);

CREATE TABLE vmem_enrichment_jobs (
    job_id bigint PRIMARY KEY REFERENCES jobs ON DELETE CASCADE,
    recipe text NOT NULL, item_id bigint NOT NULL REFERENCES items ON DELETE CASCADE,
    sha text NOT NULL, tier text NOT NULL,
    UNIQUE(recipe,item_id,sha,tier)
);
CREATE INDEX vmem_enrichment_item ON vmem_enrichment_jobs(item_id);
CREATE TABLE amem_hygiene_jobs (
    job_id bigint PRIMARY KEY REFERENCES jobs ON DELETE CASCADE,
    recipe text NOT NULL, namespace_id text NOT NULL, project_id text NOT NULL,
    left_item bigint NOT NULL REFERENCES items ON DELETE CASCADE,
    right_item bigint NOT NULL REFERENCES items ON DELETE CASCADE,
    left_sha text NOT NULL, right_sha text NOT NULL,
    left_tier text NOT NULL, right_tier text NOT NULL
);
CREATE INDEX hygiene_left ON amem_hygiene_jobs(left_item);
CREATE INDEX hygiene_right ON amem_hygiene_jobs(right_item);

CREATE TABLE lineage_nodes (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ref text NOT NULL, scope text NOT NULL, UNIQUE(ref,scope)
);
CREATE TABLE lineage_edges (
    src bigint NOT NULL REFERENCES lineage_nodes ON DELETE CASCADE,
    dst bigint NOT NULL REFERENCES lineage_nodes ON DELETE CASCADE,
    PRIMARY KEY(src,dst)
);
CREATE INDEX lineage_edges_dst ON lineage_edges(dst,src);
CREATE VIEW indexed_lineage_sources AS
    SELECT id, kind, scope_id, item_id, content_sha256,
           CASE kind WHEN 'amem' THEN 'mem:' || item_id ELSE 'vault:' || scope_id || ':' || item_id END AS ref,
           CASE kind WHEN 'amem' THEN 'project:' ELSE 'vault:' END || scope_id AS scope
    FROM items;
INSERT INTO lineage_nodes(ref,scope) SELECT ref,scope FROM indexed_lineage_sources ON CONFLICT DO NOTHING;

CREATE FUNCTION sync_item_lineage() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO lineage_nodes(ref,scope) SELECT ref,scope FROM indexed_lineage_sources WHERE id=NEW.id
            ON CONFLICT DO NOTHING;
    ELSIF NEW.content_sha256 <> OLD.content_sha256 THEN
        DELETE FROM lineage_edges e USING indexed_lineage_sources s, lineage_nodes n, lineage_nodes p
            WHERE s.id=NEW.id AND n.ref=s.ref AND n.scope=s.scope AND e.dst=n.id
              AND p.id=e.src AND p.ref LIKE 'proposal:%';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER sync_item_lineage AFTER INSERT OR UPDATE OF content_sha256 ON items
FOR EACH ROW EXECUTE FUNCTION sync_item_lineage();

CREATE FUNCTION sync_proposal_lineage() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO lineage_nodes(ref,scope)
          VALUES ('proposal:' || NEW.id, CASE NEW.target WHEN 'amem' THEN 'project:' ELSE 'vault:' END || NEW.scope_id);
        RETURN NEW;
    END IF;
    DELETE FROM lineage_nodes WHERE ref='proposal:' || OLD.id
        AND scope=CASE OLD.target WHEN 'amem' THEN 'project:' ELSE 'vault:' END || OLD.scope_id;
    RETURN OLD;
END;
$$;
CREATE TRIGGER sync_proposal_lineage AFTER INSERT OR DELETE ON proposals
FOR EACH ROW EXECUTE FUNCTION sync_proposal_lineage();

CREATE FUNCTION remove_item_dependents() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM proposals p WHERE p.target=OLD.kind AND p.scope_id=OLD.scope_id
        AND EXISTS (SELECT 1 FROM proposal_sources s WHERE s.proposal_id=p.id AND s.source_id=OLD.item_id);
    DELETE FROM lineage_nodes n USING indexed_lineage_sources s
        WHERE s.id=OLD.id AND n.ref=s.ref AND n.scope=s.scope;
    DELETE FROM jobs WHERE id IN (
       SELECT job_id FROM vmem_enrichment_jobs WHERE item_id=OLD.id
       UNION SELECT job_id FROM amem_hygiene_jobs WHERE left_item=OLD.id OR right_item=OLD.id
    );
    RETURN OLD;
END;
$$;
CREATE TRIGGER remove_item_dependents BEFORE DELETE ON items FOR EACH ROW EXECUTE FUNCTION remove_item_dependents();
