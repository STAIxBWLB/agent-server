use super::*;

fn validate(item: &IndexItem<'_>) -> Result<()> {
    if item.content_sha256.len() != 64
        || !item
            .content_sha256
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(invalid("content SHA-256 must be 64 hexadecimal digits"));
    }
    if item.key.scope == ItemScope::Amem && item.session_id.is_none_or(|id| id.trim().is_empty()) {
        return Err(invalid("amem session ID is required"));
    }
    if item.key.item_id.trim().is_empty()
        || item.key.scope_id.trim().is_empty()
        || item.machine_id.trim().is_empty()
    {
        return Err(invalid("scope, item, and machine IDs are required"));
    }
    Ok(())
}

struct Prior {
    id: i64,
    sha: String,
    tier: String,
    attributed: bool,
}

fn prior(tx: &mut Transaction<'_>, item: &IndexItem<'_>) -> Result<Option<Prior>> {
    let key = item.key;
    let row = tx.query_opt(
        "SELECT id,content_sha256,privacy_tier,
                scope_id=$2 AND machine_id=$4 AND session_id IS NOT DISTINCT FROM $5::text
         FROM items WHERE kind=$1 AND item_id=$3 AND (kind='amem' OR scope_id=$2) FOR UPDATE",
        &[
            &kind(key.scope),
            &key.scope_id,
            &key.item_id,
            &item.machine_id,
            &item.session_id,
        ],
    )?;
    Ok(row.map(|r| Prior {
        id: r.get(0),
        sha: r.get(1),
        tier: r.get(2),
        attributed: r.get(3),
    }))
}

fn purged(tx: &mut Transaction<'_>, item: &IndexItem<'_>) -> Result<bool> {
    let fingerprint = super::maintenance::fingerprint(
        kind(item.key.scope),
        &item.key.scope_id,
        &item.key.item_id,
        item.content_sha256,
    );
    Ok(tx
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM purged_fingerprints WHERE fingerprint=$1)",
            &[&&fingerprint[..]],
        )?
        .get(0))
}

fn clear_vectors(tx: &mut Transaction<'_>, id: i64) -> Result<()> {
    for sql in [
        "DELETE FROM vectors WHERE item_id=$1",
        "DELETE FROM outcomes WHERE item_id=$1",
        "DELETE FROM deltas WHERE item_id=$1",
    ] {
        tx.execute(sql, &[&id])?;
    }
    Ok(())
}

pub(crate) fn lexical_document(body: &str) -> String {
    // A tsvector has a 1 MiB lexeme budget including per-token overhead.
    // Leave headroom and keep the full original body for non-lexical use.
    const MAX_LEXICAL_BYTES: usize = 64 * 1024;
    let prefix_end = body.floor_char_boundary(MAX_LEXICAL_BYTES);
    body[..prefix_end].replace('\0', " ")
}

fn save(tx: &mut Transaction<'_>, item: &IndexItem<'_>, at: Option<&str>) -> Result<i64> {
    let key = item.key;
    let document = lexical_document(item.body);
    let cjk = cjk::document(&document);
    Ok(tx.query_one(
        "INSERT INTO items(kind,scope_id,item_id,machine_id,session_id,authored_at,content_sha256,privacy_tier,body,document,cjk_document,cjk_text,cjk_exact)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,to_tsvector('simple',$10),strip(to_tsvector('simple',$11)),$12,$13)
         ON CONFLICT(kind,scope_id,item_id) DO UPDATE SET
           machine_id=excluded.machine_id,content_sha256=excluded.content_sha256,privacy_tier=excluded.privacy_tier,
           body=excluded.body,document=excluded.document,cjk_document=excluded.cjk_document,
           cjk_text=excluded.cjk_text,cjk_exact=excluded.cjk_exact RETURNING id",
        &[&kind(key.scope),&key.scope_id,&key.item_id,&item.machine_id,&item.session_id,&at,
          &item.content_sha256,&tier(item.privacy_tier),&item.body.as_bytes(),&document,&cjk.grams,&cjk.text,&cjk.exact],
    )?.get(0))
}

fn pending(tx: &mut Transaction<'_>, id: i64) -> Result<usize> {
    Ok(usize::try_from(tx.execute(
        "INSERT INTO pending(namespace_id,item_id)
         SELECT s.namespace_id,$1 FROM stages s JOIN jobs j ON j.id=s.job_id
         LEFT JOIN active_namespace a ON a.namespace_id=s.namespace_id
         WHERE a.singleton OR j.state IN ('queued','leased','failed') ON CONFLICT DO NOTHING",
        &[&id],
    )?)?)
}

fn wake(tx: &mut Transaction<'_>, now: i64) -> Result<()> {
    tx.execute(
        "UPDATE jobs SET state='queued',max_attempts=attempts+3,error_class=NULL,available_at=$1
         WHERE state IN ('completed','dead_letter') AND id IN (
             SELECT s.job_id FROM stages s JOIN pending p ON p.namespace_id=s.namespace_id
         )",
        &[&now],
    )?;
    Ok(())
}

pub(super) fn machine(db: &mut impl ::postgres::GenericClient, id: &str, seen: i64) -> Result<()> {
    db.execute(
        "INSERT INTO machines VALUES ($1,$2) ON CONFLICT(machine_id) DO UPDATE SET
         last_seen_at=greatest(machines.last_seen_at,excluded.last_seen_at)",
        &[&id, &seen],
    )?;
    Ok(())
}

pub(super) fn amem(
    tx: &mut Transaction<'_>,
    items: &[IndexItem<'_>],
    notes: &[crate::AmemNote<'_>],
    now: i64,
) -> Result<IngestReport> {
    if !notes.is_empty() && notes.len() != items.len() {
        return Err(invalid("authored timestamps do not align with amem items"));
    }
    let mut report = IngestReport::default();
    for (i, item) in items.iter().enumerate() {
        if item.key.scope != ItemScope::Amem {
            return Err(invalid("expected an amem item"));
        }
        validate(item)?;
        if purged(tx, item)? {
            report.blocked_purged += 1;
            continue;
        }
        let note = notes.get(i);
        let at = note.map(|note| note.authored_at);
        let note_kind = note.and_then(|note| note.kind);
        let note_task = note.and_then(|note| note.task);
        let privacy = tier(item.privacy_tier);
        let id = if let Some(old) = prior(tx, item)? {
            if !old.attributed || old.sha != item.content_sha256 {
                return Err(IndexError::Conflict(item.key.clone()).into());
            }
            if old.tier == privacy {
                if note.is_some() {
                    tx.execute(
                        "UPDATE items SET authored_at=coalesce(authored_at,$2),
                             note_kind=coalesce(note_kind,$3),note_task=coalesce(note_task,$4) WHERE id=$1",
                        &[&old.id, &at, &note_kind, &note_task],
                    )?;
                }
                report.deduped += 1;
                continue;
            }
            if !matches!(
                (old.tier.as_str(), privacy),
                ("standard", "private" | "pii") | ("private", "pii")
            ) {
                return Err(IndexError::Conflict(item.key.clone()).into());
            }
            tx.execute(
                "UPDATE items SET privacy_tier=$2,authored_at=coalesce(authored_at,$3),
                     note_kind=coalesce(note_kind,$4),note_task=coalesce(note_task,$5) WHERE id=$1",
                &[&old.id, &privacy, &at, &note_kind, &note_task],
            )?;
            clear_vectors(tx, old.id)?;
            old.id
        } else {
            let id = save(tx, item, at)?;
            tx.execute(
                "UPDATE items SET note_kind=$2,note_task=$3 WHERE id=$1",
                &[&id, &note_kind, &note_task],
            )?;
            id
        };
        machine(tx, item.machine_id, now)?;
        report.queued_embeddings += pending(tx, id)?;
        report.uploaded += 1;
    }
    if report.uploaded > 0 {
        wake(tx, now)?;
    }
    Ok(report)
}

pub(super) fn vmem(
    tx: &mut Transaction<'_>,
    bundle: VmemIngest<'_>,
    now: i64,
) -> Result<IngestReport> {
    let mut report = IngestReport::default();
    if bundle.items.iter().any(|item| {
        item.key.scope != ItemScope::Vmem
            || item.key.scope_id != bundle.vault_id
            || item.machine_id != bundle.machine_id
    }) {
        return Err(invalid(
            "snapshot attribution does not match the vault bundle",
        ));
    }
    vault::claim_for_push(tx, bundle.vault_id, bundle.machine_id)?;
    let position = bundle.revision.to_be_bytes();
    if let Some(old) = cursor(tx, bundle.machine_id, "vmem", bundle.vault_id)? {
        if old > bundle.revision {
            return Err(IngestRevisionConflict.into());
        }
        if old == bundle.revision {
            if tx
                .query_opt(
                    "SELECT digest FROM fingerprints WHERE machine_id=$1 AND scope_id=$2",
                    &[&bundle.machine_id, &bundle.vault_id],
                )?
                .is_some_and(|r| r.get::<_, Vec<u8>>(0) != bundle.fingerprint)
            {
                return Err(IngestRevisionConflict.into());
            }
            report.deduped = bundle.items.len();
            return Ok(report);
        }
    }
    machine(tx, bundle.machine_id, now)?;
    for item in bundle.items {
        validate(item)?;
        if purged(tx, item)? {
            report.blocked_purged += 1;
            continue;
        }
        if prior(tx, item)?.is_some_and(|old| {
            old.sha == item.content_sha256 && old.tier == tier(item.privacy_tier)
        }) {
            report.deduped += 1;
            continue;
        }
        let id = save(tx, item, None)?;
        clear_vectors(tx, id)?;
        report.queued_embeddings += pending(tx, id)?;
        report.uploaded += 1;
    }
    tx.execute(
        "DELETE FROM items WHERE kind='vmem' AND scope_id=$1
         AND (item_id=ANY($2) OR ($3::text[] IS NOT NULL AND NOT(item_id=ANY($3))))",
        &[&bundle.vault_id, &bundle.remove, &bundle.manifest],
    )?;
    if report.uploaded > 0 {
        wake(tx, now)?;
    }
    advance(tx, bundle.machine_id, "vmem", bundle.vault_id, &position)?;
    tx.execute(
        "INSERT INTO fingerprints VALUES ($1,$2,$3) ON CONFLICT(machine_id,scope_id)
        DO UPDATE SET digest=excluded.digest",
        &[
            &bundle.machine_id,
            &bundle.vault_id,
            &&bundle.fingerprint[..],
        ],
    )?;
    Ok(report)
}

pub(super) fn upsert(tx: &mut Transaction<'_>, items: &[IndexItem<'_>]) -> Result<()> {
    for item in items {
        validate(item)?;
        let existing = prior(tx, item)?;
        if item.key.scope == ItemScope::Amem
            && existing.as_ref().is_some_and(|old| {
                !old.attributed
                    || old.sha != item.content_sha256
                    || old.tier != tier(item.privacy_tier)
            })
        {
            return Err(IndexError::Conflict(item.key.clone()).into());
        }
        let id = save(tx, item, None)?;
        if existing.is_some_and(|old| old.sha != item.content_sha256) {
            clear_vectors(tx, id)?;
        }
    }
    Ok(())
}

fn decode_position(raw: &[u8]) -> Result<u64> {
    Ok(u64::from_be_bytes(raw.try_into()?))
}

pub(super) fn cursor(
    db: &mut impl ::postgres::GenericClient,
    machine: &str,
    stream: &str,
    scope: &str,
) -> Result<Option<u64>> {
    db.query_opt(
        "SELECT position FROM cursors WHERE machine_id=$1 AND stream=$2 AND scope_id=$3",
        &[&machine, &stream, &scope],
    )?
    .map(|r| decode_position(r.get(0)))
    .transpose()
}

pub(super) fn cursors(db: &mut Client, machine: &str) -> Result<Vec<IngestCursor>> {
    db.query(
        "SELECT stream,scope_id,position FROM cursors WHERE machine_id=$1 ORDER BY stream,scope_id",
        &[&machine],
    )?
    .into_iter()
    .map(|r| {
        Ok(IngestCursor {
            stream: r.get(0),
            scope_id: r.get(1),
            revision: decode_position(r.get(2))?,
        })
    })
    .collect()
}

pub(super) fn advance(
    db: &mut impl ::postgres::GenericClient,
    machine: &str,
    stream: &str,
    scope: &str,
    position: &[u8],
) -> Result<()> {
    db.execute(
        "INSERT INTO cursors VALUES ($1,$2,$3,$4) ON CONFLICT(machine_id,stream,scope_id)
         DO UPDATE SET position=greatest(cursors.position,excluded.position)",
        &[&machine, &stream, &scope, &position],
    )?;
    Ok(())
}
