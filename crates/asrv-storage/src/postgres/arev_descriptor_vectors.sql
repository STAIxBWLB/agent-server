CREATE TABLE IF NOT EXISTS arev_descriptor_vectors (
    namespace_id text NOT NULL REFERENCES namespaces(id) ON DELETE CASCADE,
    descriptor_sha256 text NOT NULL CHECK(descriptor_sha256 ~ '^[0-9a-f]{64}$'),
    vector vector NOT NULL,
    PRIMARY KEY(namespace_id, descriptor_sha256)
);
