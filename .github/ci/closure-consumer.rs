use std::sync::Arc;
use futures_util::future::BoxFuture;
use laravel_lighthouse::{Context, DataSource, DocumentCacheConfig, GraphQL, Lighthouse, MemoryDocumentCache, Mutation, MutationOutput, Result, Row};
use laravel_lighthouse::query::{Aggregate, QuerySpec};
use serde_json::{Value, json};

struct NoDatabase;
impl DataSource for NoDatabase {
    fn select(&self, _: QuerySpec) -> BoxFuture<'_, Result<Vec<Row>>> { panic!("unexpected database query") }
    fn aggregate(&self, _: QuerySpec, _: Aggregate, _: String, _: Option<String>) -> BoxFuture<'_, Result<Vec<(Value, Value)>>> { panic!("unexpected aggregation") }
    fn mutate(&self, _: Vec<Mutation>) -> BoxFuture<'_, Result<Vec<MutationOutput>>> { panic!("unexpected mutation") }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let cache = Arc::new(MemoryDocumentCache::new(16));
    let build = |namespace: &str| GraphQL::build(
        Lighthouse::new()
            .schema_sdl(r#"type Query { answer: Int! @field(resolver: "Answer") }"#)
            .document_cache(DocumentCacheConfig {
                validation_enabled: true,
                store: "shared".into(),
                namespace: namespace.into(),
                ..Default::default()
            })
            .document_cache_store("shared", cache.clone())
            .resolver("Answer", |_| async { Ok(json!(42)) }),
    ).unwrap();
    for (namespace, expected_checks) in [("first", 1), ("first", 0), ("different", 1)] {
        let graphql = build(namespace);
        let response = graphql.execute_json("{ answer }", Context::new(Arc::new(NoDatabase))).await;
        assert_eq!(response, json!({"data":{"answer":42}}));
        assert_eq!(graphql.document_cache_stats().structural_validation_calls, expected_checks);
    }
    println!("ordinary immutable Git dependency: execution, equivalent rebuild hit, namespace miss passed");
}
