---
name: asrv
description: Search indexed agent notes, inspect lineage and review server proposals.
---

# Agent server

- Use `asrv_status` to check the server, `asrv_search` to find indexed notes and `asrv_lineage` to trace attested links.
- Use `asrv_proposals_list` to inspect pending model-derived proposals in a project or vault. Keep their source hashes and provenance with the review.
- Use `asrv_proposal_ack` for a pulled or rejected proposal when instructed. Apply approved changes using the source tool's own review workflow.
- Register the stdio server using `asuite sync --tools asrv`. Use `asrv setup` to print the entry for manual registration.
