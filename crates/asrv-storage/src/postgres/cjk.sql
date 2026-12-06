ALTER TABLE items
    ADD COLUMN cjk_document tsvector NOT NULL DEFAULT ''::tsvector,
    ADD COLUMN cjk_text text NOT NULL DEFAULT '',
    ADD COLUMN cjk_exact text NOT NULL DEFAULT '';
CREATE INDEX items_cjk_document_gin ON items USING gin (cjk_document);
