-- Authored amem kind and task. items.kind already names the item kind (amem or vmem).
ALTER TABLE items ADD COLUMN note_kind text;
ALTER TABLE items ADD COLUMN note_task text;
