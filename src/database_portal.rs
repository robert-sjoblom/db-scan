use std::time::Duration;

use anyhow::Context as _;
use serde::{Deserialize, Serialize};
use tracing::instrument;

use crate::{config::get_config, errors, v2::node::Node};

const ONE_DAY_IN_SECONDS: u64 = 86_400;
const CACHE_PATH: &str = "/tmp/nodes_response.json";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Covers the whole exchange, response body included.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Serialize, Deserialize)]
struct NodesResponse {
    pub items: Vec<serde_json::Value>,
    pub count: i32,
}

#[derive(Debug)]
struct ParsedNodes {
    nodes: Vec<Node>,
    skipped: usize,
}

/// Fails when the portal returned items and none of them is a usable node.
fn parse_nodes(items: Vec<serde_json::Value>) -> anyhow::Result<ParsedNodes> {
    let total = items.len();
    let nodes: Vec<Node> = items
        .into_iter()
        .filter_map(|v| match serde_json::from_value::<Node>(v.clone()) {
            Ok(node) => Some(node),
            Err(e) => {
                tracing::warn!(error = %e, raw = %v, "skipping node that failed to deserialize");
                None
            }
        })
        .collect();

    if total > 0 && nodes.is_empty() {
        anyhow::bail!("none of the {total} node(s) from the portal could be parsed");
    }

    Ok(ParsedNodes {
        skipped: total - nodes.len(),
        nodes,
    })
}

fn skipped_message(skipped: usize) -> String {
    format!("skipped {skipped} node(s) from the portal that could not be parsed")
}

fn usable_nodes(items: Vec<serde_json::Value>) -> anyhow::Result<Vec<Node>> {
    let parsed = parse_nodes(items)?;
    if parsed.skipped > 0 {
        eprintln!("{}", skipped_message(parsed.skipped));
    }
    Ok(parsed.nodes)
}

#[instrument(skip_all, level = "INFO")]
pub(crate) async fn nodes() -> anyhow::Result<Vec<Node>> {
    // Check if cache exists and is less than 1 day old
    let use_cache = std::fs::metadata(CACHE_PATH)
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.elapsed().ok())
        .is_some_and(|e| e.as_secs() < ONE_DAY_IN_SECONDS);

    if use_cache && let Ok(json) = std::fs::read_to_string(CACHE_PATH) {
        tracing::info!(source = "file", "reading nodes from cache");
        let nodes_response: NodesResponse = serde_json::from_str(&json)
            .map_err(errors::serde_err)
            .with_context(|| format!("cache_path: {CACHE_PATH}"))
            .context("attempting: deserialize cached nodes response")?;
        tracing::info!(
            node_count = nodes_response.count,
            source = "file",
            "loaded nodes from cache"
        );
        return usable_nodes(nodes_response.items);
    }

    let url = &get_config().database_portal_url;
    tracing::info!(source = "api", url = %url, "fetching nodes from API");
    let client = reqwest::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(REQUEST_TIMEOUT)
        .build()
        .context("attempting: build database portal HTTP client")?;
    let response = client
        .get(url)
        .send()
        .await
        .with_context(|| format!("url: {url}"))
        .context("attempting: GET database portal API")?;

    let nodes_response: NodesResponse = response
        .json()
        .await
        .with_context(|| format!("url: {url}"))
        .context("attempting: deserialize database portal response body")?;

    // Write the response to a json file in /tmp
    let json = serde_json::to_string(&nodes_response)
        .map_err(errors::serde_err)
        .context("attempting: serialize nodes response for cache")?;
    std::fs::write(CACHE_PATH, &json)
        .with_context(|| format!("cache_path: {CACHE_PATH}"))
        .context("attempting: write nodes cache file")?;
    tracing::info!(file = CACHE_PATH, "cached nodes to file");

    tracing::info!(
        node_count = nodes_response.count,
        source = "api",
        "fetched nodes from API"
    );
    usable_nodes(nodes_response.items)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn valid(name: &str) -> serde_json::Value {
        serde_json::to_value(Node {
            name: name.to_owned(),
            ..Node::fixture()
        })
        .unwrap()
    }

    #[test]
    fn all_items_parse() {
        let parsed = parse_nodes(vec![
            valid("prod-pg-app007-db001.sto1.example.com"),
            valid("prod-pg-app007-db002.sto2.example.com"),
        ])
        .unwrap();

        assert_eq!(parsed.nodes.len(), 2);
        assert_eq!(parsed.skipped, 0);
    }

    #[test]
    fn unparseable_items_are_counted() {
        let parsed = parse_nodes(vec![
            valid("prod-pg-app007-db001.sto1.example.com"),
            json!({"node_name": "prod-pg-app007-db002.sto2.example.com"}),
            json!("garbage"),
        ])
        .unwrap();

        assert_eq!(parsed.nodes.len(), 1);
        assert_eq!(parsed.skipped, 2);
        assert_eq!(
            skipped_message(parsed.skipped),
            "skipped 2 node(s) from the portal that could not be parsed"
        );
    }

    #[test]
    fn no_parseable_item_is_an_error() {
        let error = parse_nodes(vec![json!({"node_name": 1}), json!("garbage")])
            .expect_err("a list with no usable node must fail");

        assert_eq!(
            error.to_string(),
            "none of the 2 node(s) from the portal could be parsed"
        );
    }

    #[test]
    fn empty_list_is_an_empty_success() {
        let parsed = parse_nodes(vec![]).unwrap();

        assert!(parsed.nodes.is_empty());
        assert_eq!(parsed.skipped, 0);
    }
}
