use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

use asrv_server::{DeltaResponse, ingest::valid_id};
use clap::Args;

use crate::{
    Failure,
    api_client::{ApiClient, ConnectionArgs},
};

#[derive(Args)]
pub struct VmemSyncCommand {
    #[command(flatten)]
    connection: ConnectionArgs,
    vault: String,
    #[arg(long)]
    namespace: String,
    #[arg(long, default_value_t = 0)]
    since: i64,
    /// Convert the page to vault-mem v0.22.0 embedding intake inputs.
    #[arg(long)]
    intake: bool,
}

pub async fn run(cmd: &VmemSyncCommand) -> Result<(), Failure> {
    if !valid_id(&cmd.vault) {
        return Err(Failure::new(
            "invalid vault ID",
            "expected a vault identifier",
            "Supply a valid vault ID.",
        ));
    }
    let client = ApiClient::new(&cmd.connection)?;
    let mut url = client.url(&format!("/v1/vmem/{}/enrichment-delta", cmd.vault))?;
    url.query_pairs_mut()
        .append_pair("namespace", &cmd.namespace)
        .append_pair("since", &cmd.since.to_string());
    let response: DeltaResponse = client.get(url).await.map_err(|error| error.failure())?;
    if cmd.intake {
        crate::output_json(&intake_page(&cmd.vault, response)?)
    } else {
        crate::output_json(&response)
    }
}

fn intake_page(vault: &str, page: DeltaResponse) -> Result<Value, Failure> {
    use crate::proposals::export::{intake_path, valid_producer, valid_sha, valid_timestamp};

    let invalid = || {
        Failure::new(
            "could not export embeddings for vmem intake",
            "the delta has an invalid vector, source binding or producer record",
            "Verify the active embedding configuration and regenerate the affected vectors.",
        )
    };
    let missing = || {
        Failure::new(
            "could not export embeddings for vmem intake",
            "the delta predates recorded embedding provenance",
            "Rebuild a new embedding namespace and request its delta.",
        )
    };
    let mut items = Vec::with_capacity(page.items.len());
    for item in page.items {
        let (Some(producer), Some(created_at)) = (item.producer, item.created_at) else {
            return Err(missing());
        };
        let path = intake_path(&item.stem).ok_or_else(invalid)?;
        if !valid_sha(&item.expected_sha)
            || !valid_producer(&producer.model, &producer.version)
            || producer.skill != "asrv-embedding"
            || producer.version != item.version
            || !valid_timestamp(&created_at)
            || !(1..=4096).contains(&item.dimensions)
        {
            return Err(invalid());
        }
        let bytes = STANDARD
            .decode(item.vector_float32_base64)
            .map_err(|_| invalid())?;
        if bytes.len() != item.dimensions as usize * 4 {
            return Err(invalid());
        }
        let vector: Vec<_> = bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|chunk| f32::from_le_bytes(*chunk))
            .collect();
        if !vector.iter().all(|entry| entry.is_finite()) || vector.iter().all(|entry| *entry == 0.0)
        {
            return Err(invalid());
        }
        // Widen decoded Float32 values before JSON serialization; vmem will round them back to Float32.
        let vector: Vec<_> = vector.into_iter().map(f64::from).collect();
        items.push(json!({
            "vault":vault, "path":path, "contentHash":item.expected_sha,"kind":"embedding",
            "producer":producer, "createdAt":created_at, "value":vector,
        }));
    }
    Ok(json!({"nextCursor":page.next_cursor,"items":items}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedding_delta_matches_pinned_vmem_intake_fixture() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/vault-mem-v0.22.0.json"))
                .unwrap();
        let expected = &fixture["embedding"];
        let bytes = [0.25_f32.to_le_bytes(), (-0.5_f32).to_le_bytes()].concat();
        let mut delta = json!({
            "nextCursor":1,"items":[{
                "stem":"source","expectedSha":expected["contentHash"],"model":"embed-configured",
                "version":"2","dimensions":2,"vectorFloat32Base64":STANDARD.encode(bytes),
                "producer":expected["producer"],"createdAt":expected["createdAt"],
            }]
        });
        let page = serde_json::from_value(delta.clone()).unwrap();
        let output = intake_page("vault", page).unwrap_or_else(|error| panic!("{}", error.why));
        assert_eq!(&output["items"][0], expected);
        assert_eq!(output["nextCursor"], 1);
        delta["items"][0]["dimensions"] = json!(3);
        assert!(intake_page("vault", serde_json::from_value(delta.clone()).unwrap()).is_err());
        delta["items"][0]
            .as_object_mut()
            .unwrap()
            .remove("createdAt");
        assert!(intake_page("vault", serde_json::from_value(delta).unwrap()).is_err());
    }
}
