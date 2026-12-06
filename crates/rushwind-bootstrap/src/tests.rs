//! The bootstrap assembly tests, verbatim from the pre-split
//! lib.rs inline module (private access preserved: a root child
//! still sees the crate root's items).

use super::*;
use crate::wire::*;

use rushwind_ai::AiError;
use rushwind_authn::{AuthClaims, AuthnError};
use rushwind_authz::{
    Action, AuthzError, Pairs, PolicyMap, Project, Projects, Resource, RoleMap, Subject, Subjects,
};
use rushwind_registry::{BoxFuture, RegistryError, Watcher};
use rushwind_transport::Instance;
use rushwind_transport_cron::CronSpec;
use std::collections::HashMap;
use std::sync::Mutex;

/// A registry mock recording every registration and deregistration.
#[derive(Default)]
struct MockRegistry {
    registered: Mutex<Vec<Registration>>,
    deregistered: Mutex<Vec<Registration>>,
}

impl Registrar for MockRegistry {
    fn register<'a>(
        &'a self,
        registration: Registration,
    ) -> BoxFuture<'a, Result<RegistrationHandle, RegistryError>> {
        Box::pin(async move {
            self.registered.lock().unwrap().push(registration.clone());
            Ok(RegistrationHandle::from_cancel(|| {}))
        })
    }

    fn deregister<'a>(
        &'a self,
        registration: Registration,
    ) -> BoxFuture<'a, Result<(), RegistryError>> {
        Box::pin(async move {
            self.deregistered.lock().unwrap().push(registration);
            Ok(())
        })
    }
}

impl Discovery for MockRegistry {
    fn get_service<'a>(
        &'a self,
        _service_name: &'a str,
    ) -> BoxFuture<'a, Result<Vec<Instance>, RegistryError>> {
        Box::pin(async move { Ok(Vec::new()) })
    }

    fn watch<'a>(
        &'a self,
        _service_name: &'a str,
    ) -> BoxFuture<'a, Result<Box<dyn Watcher>, RegistryError>> {
        Box::pin(async move { Ok(Box::new(MockWatcher { first: true }) as Box<dyn Watcher>) })
    }
}

struct MockWatcher {
    first: bool,
}

impl Watcher for MockWatcher {
    fn next<'a>(&'a mut self) -> BoxFuture<'a, Result<Vec<Instance>, RegistryError>> {
        Box::pin(async move {
            if self.first {
                self.first = false;
                return Ok(Vec::new());
            }
            Err(RegistryError::Failed("watcher stopped".to_string()))
        })
    }

    fn stop(&mut self) {}
}

const CONFIG: &str = r#"
app:
  name: demo
  version: v0.1.0
registry:
  engine: mock
  settings: {}
servers:
  - kind: http
    bind: 127.0.0.1:0
"#;

const NO_IDENTITY: &str = r#"
registry:
  engine: mock
  settings: {}
servers:
  - kind: http
    bind: 127.0.0.1:0
"#;

/// The registry section parses.
#[test]
fn registry_section_parses() {
    let config: BootstrapConfig = serde_yaml::from_str(CONFIG).expect("config must parse");
    assert_eq!(
        config.registry.as_ref().expect("registry section").engine,
        "mock"
    );
}

/// The announcement, the exposure, and the shutdown
/// deregistration: a configured backend receives the identity and
/// every assembled endpoint at build time, the discovery half is
/// exposed, and a full shutdown run deregisters through the
/// before-stop hook.
#[tokio::test]
async fn announcement_exposure_and_deregistration() {
    let mock = Arc::new(MockRegistry::default());
    let factory_mock = Arc::clone(&mock);
    let bootstrapped = Bootstrap::from_yaml_str(CONFIG)
        .expect("bootstrap parses")
        .registry_factory("mock", move |_settings| {
            let registrar = Arc::clone(&factory_mock) as Arc<dyn Registrar>;
            let discovery = Arc::clone(&factory_mock) as Arc<dyn Discovery>;
            async move {
                Ok(RegistryEndpoint {
                    registrar: Some(registrar),
                    discovery: Some(discovery),
                })
            }
        })
        .build()
        .await
        .expect("assembly must succeed");

    {
        let registered = mock.registered.lock().unwrap();
        assert_eq!(registered.len(), 1, "exactly one announcement");
        let instance = &registered[0].instance;
        assert_eq!(instance.name, "demo");
        assert_eq!(instance.version, "v0.1.0");
        assert_eq!(instance.endpoints, bootstrapped.endpoints);
        assert!(!instance.id.is_empty());
    }
    assert!(bootstrapped.registration.is_some());
    assert!(bootstrapped.discovery.is_some());

    bootstrapped.app.stop();
    let _ = bootstrapped
        .app
        .run(rushwind_transport::StopSignal::new())
        .await;
    assert_eq!(
        mock.deregistered.lock().unwrap().len(),
        1,
        "the shutdown hook deregisters"
    );
}

/// Without identity there is no announcement — but the discovery
/// half is still exposed.
#[tokio::test]
async fn no_identity_no_announcement() {
    let mock = Arc::new(MockRegistry::default());
    let factory_mock = Arc::clone(&mock);
    let bootstrapped = Bootstrap::from_yaml_str(NO_IDENTITY)
        .expect("bootstrap parses")
        .registry_factory("mock", move |_settings| {
            let registrar = Arc::clone(&factory_mock) as Arc<dyn Registrar>;
            let discovery = Arc::clone(&factory_mock) as Arc<dyn Discovery>;
            async move {
                Ok(RegistryEndpoint {
                    registrar: Some(registrar),
                    discovery: Some(discovery),
                })
            }
        })
        .build()
        .await
        .expect("assembly must succeed");

    assert!(mock.registered.lock().unwrap().is_empty());
    assert!(bootstrapped.registration.is_none());
    assert!(bootstrapped.discovery.is_some());
}

/// A registry section naming an unregistered engine fails the
/// assembly.
#[tokio::test]
async fn unknown_registry_engine_fails() {
    let result = Bootstrap::from_yaml_str(CONFIG)
        .expect("bootstrap parses")
        .build()
        .await;
    assert!(matches!(
        result,
        Err(BootstrapError::UnknownRegistryEngine(name)) if name == "mock"
    ));
}

// -----------------------------------------------------------------
// Engine-family assembly: mock engines proving every family's
// factory registry, instance maps, and single-instance exposures.
// -----------------------------------------------------------------

struct MockAuthn;
impl Authenticator for MockAuthn {
    fn scheme(&self) -> &'static str {
        "mock"
    }
    fn authenticate_token(&self, _token: &str) -> Result<AuthClaims, AuthnError> {
        Ok(AuthClaims::default())
    }
    fn create_identity(&self, _claims: &AuthClaims) -> Result<String, AuthnError> {
        Ok("mock".to_string())
    }
}

struct MockAuthz;
impl rushwind_authz::Engine for MockAuthz {
    fn name(&self) -> String {
        "mock".to_string()
    }
    fn is_authorized(
        &self,
        _subject: Subject,
        _action: Action,
        _resource: Resource,
        _project: Project,
    ) -> Result<bool, AuthzError> {
        Ok(true)
    }
    fn projects_authorized(
        &self,
        _subjects: Subjects,
        _action: Action,
        _resource: Resource,
        projects: Projects,
    ) -> Result<Projects, AuthzError> {
        Ok(projects)
    }
    fn filter_authorized_pairs(
        &self,
        _subjects: Subjects,
        pairs: Pairs,
    ) -> Result<Pairs, AuthzError> {
        Ok(pairs)
    }
    fn filter_authorized_projects(&self, _subjects: Subjects) -> Result<Projects, AuthzError> {
        Ok(Vec::new())
    }
    fn set_policies(&self, _policies: PolicyMap, _roles: RoleMap) -> Result<(), AuthzError> {
        Ok(())
    }
}

struct MockSubscriber;
impl rushwind_broker::Subscriber for MockSubscriber {
    fn topic(&self) -> &str {
        "mock"
    }
    fn unsubscribe(
        &mut self,
    ) -> rushwind_broker::BoxFuture<'_, Result<(), rushwind_broker::BrokerError>> {
        Box::pin(async { Ok(()) })
    }
}

struct MockBroker;
impl rushwind_broker::Broker for MockBroker {
    fn name(&self) -> &'static str {
        "mock"
    }
    fn connect(&self) -> rushwind_broker::BoxFuture<'_, Result<(), rushwind_broker::BrokerError>> {
        Box::pin(async { Ok(()) })
    }
    fn disconnect(
        &self,
    ) -> rushwind_broker::BoxFuture<'_, Result<(), rushwind_broker::BrokerError>> {
        Box::pin(async { Ok(()) })
    }
    fn publish<'a>(
        &'a self,
        _topic: &'a str,
        _message: rushwind_broker::Message,
    ) -> rushwind_broker::BoxFuture<'a, Result<(), rushwind_broker::BrokerError>> {
        Box::pin(async { Ok(()) })
    }
    fn subscribe<'a>(
        &'a self,
        _topic: &'a str,
        _handler: rushwind_broker::Handler,
    ) -> rushwind_broker::BoxFuture<
        'a,
        Result<Box<dyn rushwind_broker::Subscriber>, rushwind_broker::BrokerError>,
    > {
        let _ = _handler;
        Box::pin(async { Ok(Box::new(MockSubscriber) as Box<dyn rushwind_broker::Subscriber>) })
    }
}

struct MockCache;
impl rushwind_cache::Cache for MockCache {
    fn get<'a>(
        &'a self,
        _key: &'a str,
    ) -> rushwind_cache::BoxFuture<'a, Result<Option<Vec<u8>>, rushwind_cache::CacheError>> {
        Box::pin(async { Ok(None) })
    }
    fn set<'a>(
        &'a self,
        _key: &'a str,
        _value: &'a [u8],
        _ttl: Option<Duration>,
    ) -> rushwind_cache::BoxFuture<'a, Result<(), rushwind_cache::CacheError>> {
        Box::pin(async { Ok(()) })
    }
    fn set_nx<'a>(
        &'a self,
        _key: &'a str,
        _value: &'a [u8],
        _ttl: Option<Duration>,
    ) -> rushwind_cache::BoxFuture<'a, Result<bool, rushwind_cache::CacheError>> {
        Box::pin(async { Ok(true) })
    }
    fn delete<'a>(
        &'a self,
        _key: &'a str,
    ) -> rushwind_cache::BoxFuture<'a, Result<(), rushwind_cache::CacheError>> {
        Box::pin(async { Ok(()) })
    }
    fn has<'a>(
        &'a self,
        _key: &'a str,
    ) -> rushwind_cache::BoxFuture<'a, Result<bool, rushwind_cache::CacheError>> {
        Box::pin(async { Ok(false) })
    }
    fn get_multi<'a>(
        &'a self,
        _keys: &'a [String],
    ) -> rushwind_cache::BoxFuture<'a, Result<Vec<Option<Vec<u8>>>, rushwind_cache::CacheError>>
    {
        let _ = _keys;
        Box::pin(async { Ok(Vec::new()) })
    }
    fn set_multi<'a>(
        &'a self,
        _items: &'a [rushwind_cache::Item],
    ) -> rushwind_cache::BoxFuture<'a, Result<(), rushwind_cache::CacheError>> {
        let _ = _items;
        Box::pin(async { Ok(()) })
    }
    fn close(&self) -> rushwind_cache::BoxFuture<'_, Result<(), rushwind_cache::CacheError>> {
        Box::pin(async { Ok(()) })
    }
}

struct MockCircuitBreaker;
impl rushwind_circuitbreaker::CircuitBreaker for MockCircuitBreaker {
    fn allow(&self) -> Result<(), rushwind_circuitbreaker::CircuitError> {
        Ok(())
    }
    fn mark_success(&self) {}
    fn mark_failure(&self) {}
    fn state(&self) -> rushwind_circuitbreaker::State {
        rushwind_circuitbreaker::State::Closed
    }
    fn close(&self) {}
}

struct MockLimiter;
impl rushwind_ratelimit::Limiter for MockLimiter {
    fn allow(&self) -> bool {
        true
    }
    fn wait(
        &self,
    ) -> rushwind_ratelimit::BoxFuture<'_, Result<(), rushwind_ratelimit::RateLimitError>> {
        Box::pin(async { Ok(()) })
    }
    fn close(&self) {}
}

struct MockLock;
impl rushwind_lock::LockManager for MockLock {
    fn acquire<'a>(
        &'a self,
        _key: &'a str,
        _ttl: std::time::Duration,
    ) -> rushwind_lock::BoxFuture<
        'a,
        Result<Option<rushwind_lock::LockHandle>, rushwind_lock::LockError>,
    > {
        Box::pin(async { Ok(None) })
    }
    fn release<'a>(
        &'a self,
        _lock: &'a rushwind_lock::LockHandle,
    ) -> rushwind_lock::BoxFuture<'a, Result<bool, rushwind_lock::LockError>> {
        Box::pin(async { Ok(false) })
    }
    fn extend<'a>(
        &'a self,
        _lock: &'a rushwind_lock::LockHandle,
        _ttl: std::time::Duration,
    ) -> rushwind_lock::BoxFuture<'a, Result<bool, rushwind_lock::LockError>> {
        Box::pin(async { Ok(false) })
    }
    fn close(&self) -> rushwind_lock::BoxFuture<'_, Result<(), rushwind_lock::LockError>> {
        Box::pin(async { Ok(()) })
    }
}

struct MockVector;
impl rushwind_vector::VectorIndex for MockVector {
    fn upsert<'a>(
        &'a self,
        _collection: &'a str,
        _id: &'a str,
        _field: &'a str,
        _vector: &'a [f32],
    ) -> rushwind_vector::BoxFuture<'a, Result<(), rushwind_vector::VectorError>> {
        Box::pin(async { Ok(()) })
    }
    fn search<'a>(
        &'a self,
        _collection: &'a str,
        _query: &'a rushwind_vector::VectorQuery,
    ) -> rushwind_vector::BoxFuture<
        'a,
        Result<rushwind_vector::SearchResult, rushwind_vector::VectorError>,
    > {
        Box::pin(async { Ok(rushwind_vector::SearchResult::default()) })
    }
    fn delete<'a>(
        &'a self,
        _collection: &'a str,
        _id: &'a str,
    ) -> rushwind_vector::BoxFuture<'a, Result<(), rushwind_vector::VectorError>> {
        Box::pin(async { Ok(()) })
    }
    fn close(&self) -> rushwind_vector::BoxFuture<'_, Result<(), rushwind_vector::VectorError>> {
        Box::pin(async { Ok(()) })
    }
}

struct MockMetrics;
impl rushwind_metrics::Metrics for MockMetrics {
    fn counter(&self, _name: &str, _value: f64, _labels: &[(&str, &str)]) {}
    fn histogram(&self, _name: &str, _value: f64, _labels: &[(&str, &str)]) {}
    fn gauge(&self, _name: &str, _value: f64, _labels: &[(&str, &str)]) {}
}

struct MockChatModel;
impl rushwind_ai::ChatModel for MockChatModel {
    fn chat<'a>(
        &'a self,
        _request: rushwind_ai::ChatRequest,
    ) -> rushwind_ai::BoxFuture<'a, Result<rushwind_ai::ChatResponse, AiError>> {
        let _ = _request;
        Box::pin(async { Err(AiError::Request("mock".to_string())) })
    }
}

struct MockObjectStorage;
impl rushwind_oss::ObjectStorage for MockObjectStorage {
    fn put<'a>(
        &'a self,
        _key: &'a str,
        _body: &'a [u8],
        _content_type: Option<&'a str>,
    ) -> rushwind_oss::BoxFuture<'a, Result<(), rushwind_oss::StorageError>> {
        Box::pin(async { Ok(()) })
    }
    fn get<'a>(
        &'a self,
        _key: &'a str,
    ) -> rushwind_oss::BoxFuture<'a, Result<Vec<u8>, rushwind_oss::StorageError>> {
        Box::pin(async { Err(rushwind_oss::StorageError::NotFound) })
    }
    fn delete<'a>(
        &'a self,
        _key: &'a str,
    ) -> rushwind_oss::BoxFuture<'a, Result<(), rushwind_oss::StorageError>> {
        Box::pin(async { Ok(()) })
    }
    fn list<'a>(
        &'a self,
        _prefix: &'a str,
        _after: &'a str,
        _limit: usize,
    ) -> rushwind_oss::BoxFuture<
        'a,
        Result<Vec<rushwind_oss::ListedObject>, rushwind_oss::StorageError>,
    > {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn multipart_begin<'a>(
        &'a self,
        _key: &'a str,
    ) -> rushwind_oss::BoxFuture<
        'a,
        Result<rushwind_oss::MultipartUploadId, rushwind_oss::StorageError>,
    > {
        Box::pin(async { Ok(rushwind_oss::MultipartUploadId("mock".to_string())) })
    }
    fn multipart_put<'a>(
        &'a self,
        _key: &'a str,
        _upload: &'a rushwind_oss::MultipartUploadId,
        _part_number: usize,
        _body: &'a [u8],
    ) -> rushwind_oss::BoxFuture<'a, Result<String, rushwind_oss::StorageError>> {
        Box::pin(async { Ok("0".to_string()) })
    }
    fn multipart_complete<'a>(
        &'a self,
        _key: &'a str,
        _upload: &'a rushwind_oss::MultipartUploadId,
        _parts: &'a [(usize, String)],
    ) -> rushwind_oss::BoxFuture<'a, Result<(), rushwind_oss::StorageError>> {
        Box::pin(async { Ok(()) })
    }
    fn multipart_abort<'a>(
        &'a self,
        _key: &'a str,
        _upload: &'a rushwind_oss::MultipartUploadId,
    ) -> rushwind_oss::BoxFuture<'a, Result<(), rushwind_oss::StorageError>> {
        Box::pin(async { Ok(()) })
    }
}

/// A config-source mock answering from a fixed map; one instance
/// answers nothing, the other one key.
struct MockSource {
    values: HashMap<String, Vec<u8>>,
}
impl rushwind_config::Source for MockSource {
    fn load<'a>(
        &'a self,
        key: &'a str,
    ) -> rushwind_config::BoxFuture<'a, Result<Option<Vec<u8>>, rushwind_config::ConfigError>> {
        let value = self.values.get(key).cloned();
        Box::pin(async move { Ok(value) })
    }
}

/// A workflow-client mock: a fixed handle, a fixed Succeeded
/// status, and a close flag the sweep test observes.
struct MockWorkflow {
    closed: std::sync::atomic::AtomicBool,
}
impl rushwind_workflow::WorkflowClient for MockWorkflow {
    fn submit<'a>(
        &'a self,
        _spec: &'a rushwind_workflow::WorkflowSpec,
    ) -> rushwind_workflow::BoxFuture<
        'a,
        Result<rushwind_workflow::WorkflowHandle, rushwind_workflow::WorkflowError>,
    > {
        Box::pin(async {
            Ok(rushwind_workflow::WorkflowHandle {
                name: "w-1".to_string(),
                namespace: String::new(),
            })
        })
    }
    fn status<'a>(
        &'a self,
        _handle: &'a rushwind_workflow::WorkflowHandle,
    ) -> rushwind_workflow::BoxFuture<
        'a,
        Result<rushwind_workflow::WorkflowStatus, rushwind_workflow::WorkflowError>,
    > {
        Box::pin(async {
            Ok(rushwind_workflow::WorkflowStatus {
                handle: rushwind_workflow::WorkflowHandle {
                    name: "w-1".to_string(),
                    namespace: String::new(),
                },
                phase: rushwind_workflow::Phase::Succeeded,
            })
        })
    }
    fn cancel<'a>(
        &'a self,
        _handle: &'a rushwind_workflow::WorkflowHandle,
    ) -> rushwind_workflow::BoxFuture<'a, Result<(), rushwind_workflow::WorkflowError>> {
        Box::pin(async { Ok(()) })
    }
    fn close(&self) -> Result<(), rushwind_workflow::WorkflowError> {
        self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

/// A transaction-client mock recording that close ran.
struct MockTransaction {
    closed: std::sync::atomic::AtomicBool,
}
impl rushwind_transaction::TransactionClient for MockTransaction {
    fn close<'a>(
        &'a self,
    ) -> rushwind_transaction::BoxFuture<'a, Result<(), rushwind_transaction::TransactionError>>
    {
        self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}

const FAMILIES_YAML: &str = r#"
authn:
  a1: { engine: mockauthn, settings: {} }
authz:
  z1: { engine: mockauthz, settings: {} }
brokers:
  b1: { engine: mockbroker, settings: {} }
caches:
  c1: { engine: mockcache, settings: {} }
circuitbreakers:
  cb1: { engine: mockcb, settings: {} }
limiters:
  l1: { engine: mocklimiter, settings: {} }
locks:
  k1: { engine: mocklock, settings: {} }
vectors:
  v1: { engine: mockvector, settings: {} }
workflows:
  wf1: { engine: mockworkflow, settings: {} }
transactions:
  tx1: { engine: mocktransaction, settings: {} }
metrics:
  engine: mockmetrics
  settings: {}
ai:
  engine: mockchat
  settings: {}
oss:
  engine: mockoss
  settings: {}
config_sources:
  - engine: mocksource-empty
    settings: {}
  - engine: mocksource-primed
    settings: {}
servers: []
"#;

/// Every family assembles from its registered factory into its
/// exposure: the named families into their instance maps, the
/// single-instance families into their options, and the config
/// source list into the priority fallback.
#[tokio::test]
async fn families_assemble_into_their_exposures() {
    let bootstrapped = Bootstrap::from_yaml_str(FAMILIES_YAML)
        .expect("yaml must parse")
        .authn_factory("mockauthn", |_settings| {
            Box::pin(async move { Ok(Arc::new(MockAuthn) as Arc<dyn Authenticator>) })
        })
        .authz_factory("mockauthz", |_settings| {
            Box::pin(async move { Ok(Arc::new(MockAuthz) as Arc<dyn AuthzEngine>) })
        })
        .broker_factory("mockbroker", |_settings| {
            Box::pin(async move { Ok(Arc::new(MockBroker) as Arc<dyn Broker>) })
        })
        .cache_factory("mockcache", |_settings| {
            Box::pin(async move { Ok(Arc::new(MockCache) as Arc<dyn Cache>) })
        })
        .circuitbreaker_factory("mockcb", |_settings| {
            Box::pin(async move { Ok(Arc::new(MockCircuitBreaker) as Arc<dyn CircuitBreaker>) })
        })
        .limiter_factory("mocklimiter", |_settings| {
            Box::pin(async move { Ok(Arc::new(MockLimiter) as Arc<dyn Limiter>) })
        })
        .lock_factory("mocklock", |_settings| {
            Box::pin(async move { Ok(Arc::new(MockLock) as Arc<dyn LockManager>) })
        })
        .vector_factory("mockvector", |_settings| {
            Box::pin(async move { Ok(Arc::new(MockVector) as Arc<dyn VectorIndex>) })
        })
        .workflow_factory("mockworkflow", |_settings| {
            Box::pin(async move {
                Ok(Arc::new(MockWorkflow {
                    closed: std::sync::atomic::AtomicBool::new(false),
                })
                    as Arc<dyn rushwind_workflow::WorkflowClient>)
            })
        })
        .transaction_factory("mocktransaction", |_settings| {
            Box::pin(async move {
                Ok(Arc::new(MockTransaction {
                    closed: std::sync::atomic::AtomicBool::new(false),
                })
                    as Arc<dyn rushwind_transaction::TransactionClient>)
            })
        })
        .metrics_factory("mockmetrics", |_settings| {
            Box::pin(async move { Ok(Arc::new(MockMetrics) as Arc<dyn Metrics>) })
        })
        .ai_factory("mockchat", |_settings| {
            Box::pin(async move { Ok(Arc::new(MockChatModel) as Arc<dyn ChatModel>) })
        })
        .oss_factory("mockoss", |_settings| {
            Box::pin(async move { Ok(Arc::new(MockObjectStorage) as Arc<dyn ObjectStorage>) })
        })
        .config_source_factory("mocksource-empty", |_settings| {
            Box::pin(async move {
                Ok(Arc::new(MockSource {
                    values: HashMap::new(),
                }) as Arc<dyn rushwind_config::Source>)
            })
        })
        .config_source_factory("mocksource-primed", |_settings| {
            Box::pin(async move {
                let mut values = HashMap::new();
                values.insert("k".to_string(), b"from-primed".to_vec());
                Ok(Arc::new(MockSource { values }) as Arc<dyn rushwind_config::Source>)
            })
        })
        .build()
        .await
        .expect("assembly must succeed");

    assert_eq!(bootstrapped.authn.len(), 1, "authn instance map");
    assert!(bootstrapped.authn.contains_key("a1"));
    assert_eq!(bootstrapped.authz.len(), 1, "authz instance map");
    assert!(bootstrapped.authz.contains_key("z1"));
    assert_eq!(bootstrapped.brokers.len(), 1, "broker instance map");
    assert!(bootstrapped.brokers.contains_key("b1"));
    assert_eq!(bootstrapped.caches.len(), 1, "cache instance map");
    assert!(bootstrapped.caches.contains_key("c1"));
    assert_eq!(
        bootstrapped.circuitbreakers.len(),
        1,
        "circuitbreaker instance map"
    );
    assert!(bootstrapped.circuitbreakers.contains_key("cb1"));
    assert_eq!(bootstrapped.limiters.len(), 1, "limiter instance map");
    assert!(bootstrapped.limiters.contains_key("l1"));
    assert_eq!(bootstrapped.locks.len(), 1, "lock instance map");
    assert!(bootstrapped.locks.contains_key("k1"));
    assert_eq!(bootstrapped.vectors.len(), 1, "vector instance map");
    assert!(bootstrapped.vectors.contains_key("v1"));
    assert_eq!(bootstrapped.workflows.len(), 1, "workflow instance map");
    assert!(bootstrapped.workflows.contains_key("wf1"));
    assert_eq!(
        bootstrapped.transactions.len(),
        1,
        "transaction instance map"
    );
    assert!(bootstrapped.transactions.contains_key("tx1"));
    assert!(bootstrapped.ai.is_some(), "ai single instance");
    assert!(
        bootstrapped.object_storage.is_some(),
        "object storage single instance"
    );
    assert!(bootstrapped.metrics.is_some(), "metrics single instance");

    // The fallback walks in priority order: the empty source
    // answers nothing, the primed one answers; a key no source
    // answers is the unresolved error.
    let source = bootstrapped.config.expect("fallback must assemble");
    let answered = source
        .load("k")
        .await
        .expect("the primed source answers")
        .expect("the value is present");
    assert_eq!(answered, b"from-primed".to_vec());
    assert!(
        source.load("missing").await.is_err(),
        "all-absent resolves to the unresolved error"
    );
}

/// Workflow and transaction clients assemble into their instance
/// maps, and the shutdown sweep calls each one's close.
#[tokio::test]
async fn workflows_and_transactions_close_on_shutdown() {
    let workflow_closed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let transaction_closed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let wf_flag = Arc::clone(&workflow_closed);
    let tx_flag = Arc::clone(&transaction_closed);

    let yaml = r#"
workflows:
  wf1: { engine: mockworkflow, settings: {} }
transactions:
  tx1: { engine: mocktransaction, settings: {} }
servers: []
"#;
    let bootstrapped = Bootstrap::from_yaml_str(yaml)
        .expect("yaml must parse")
        .workflow_factory("mockworkflow", move |_settings| {
            let flag = Arc::clone(&wf_flag);
            Box::pin(async move {
                Ok(Arc::new(MockWorkflowWith(flag)) as Arc<dyn rushwind_workflow::WorkflowClient>)
            })
        })
        .transaction_factory("mocktransaction", move |_settings| {
            let flag = Arc::clone(&tx_flag);
            Box::pin(async move {
                Ok(Arc::new(MockTransactionWith(flag))
                    as Arc<dyn rushwind_transaction::TransactionClient>)
            })
        })
        .build()
        .await
        .expect("assembly must succeed");

    assert_eq!(bootstrapped.workflows.len(), 1);
    assert_eq!(bootstrapped.transactions.len(), 1);

    bootstrapped.app.stop();
    let _ = bootstrapped
        .app
        .run(rushwind_transport::StopSignal::new())
        .await;
    assert!(
        workflow_closed.load(std::sync::atomic::Ordering::SeqCst),
        "the shutdown sweep closes workflow clients"
    );
    assert!(
        transaction_closed.load(std::sync::atomic::Ordering::SeqCst),
        "the shutdown sweep closes transaction clients"
    );
}

/// A workflow-client mock whose close records into a shared flag.
struct MockWorkflowWith(Arc<std::sync::atomic::AtomicBool>);
impl rushwind_workflow::WorkflowClient for MockWorkflowWith {
    fn submit<'a>(
        &'a self,
        _spec: &'a rushwind_workflow::WorkflowSpec,
    ) -> rushwind_workflow::BoxFuture<
        'a,
        Result<rushwind_workflow::WorkflowHandle, rushwind_workflow::WorkflowError>,
    > {
        Box::pin(async {
            Ok(rushwind_workflow::WorkflowHandle {
                name: "w-1".to_string(),
                namespace: String::new(),
            })
        })
    }
    fn status<'a>(
        &'a self,
        handle: &'a rushwind_workflow::WorkflowHandle,
    ) -> rushwind_workflow::BoxFuture<
        'a,
        Result<rushwind_workflow::WorkflowStatus, rushwind_workflow::WorkflowError>,
    > {
        Box::pin(async move {
            Ok(rushwind_workflow::WorkflowStatus {
                handle: handle.clone(),
                phase: rushwind_workflow::Phase::Running,
            })
        })
    }
    fn cancel<'a>(
        &'a self,
        _handle: &'a rushwind_workflow::WorkflowHandle,
    ) -> rushwind_workflow::BoxFuture<'a, Result<(), rushwind_workflow::WorkflowError>> {
        Box::pin(async { Ok(()) })
    }
    fn close(&self) -> Result<(), rushwind_workflow::WorkflowError> {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

/// A transaction-client mock whose close records into a shared flag.
struct MockTransactionWith(Arc<std::sync::atomic::AtomicBool>);
impl rushwind_transaction::TransactionClient for MockTransactionWith {
    fn close<'a>(
        &'a self,
    ) -> rushwind_transaction::BoxFuture<'a, Result<(), rushwind_transaction::TransactionError>>
    {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
}

/// An engine name with no registered factory fails the assembly
/// with the family-named error.
#[tokio::test]
async fn unknown_engine_is_an_error() {
    let yaml = r#"
brokers:
  b1: { engine: nope, settings: {} }
servers: []
"#;
    let error = Bootstrap::from_yaml_str(yaml)
        .expect("yaml must parse")
        .build()
        .await
        .expect_err("unknown engine must fail");
    assert!(matches!(
        error,
        BootstrapError::UnknownEngine { domain, name }
            if domain == "broker engine" && name == "nope"
    ));
}

/// A route-pack reference naming an authn instance that was never
/// assembled fails the assembly.
#[tokio::test]
async fn unknown_authn_instance_is_an_error() {
    let yaml = r#"
servers:
  - kind: http
    bind: 127.0.0.1:0
    route_packs:
      - name: p
        authn: ghost
"#;
    let error = Bootstrap::from_yaml_str(yaml)
        .expect("yaml must parse")
        .route_pack("p", |_settings, _input| {
            Ok(RouteSurface::new(Router::new()))
        })
        .build()
        .await
        .expect_err("unknown instance must fail");
    assert!(matches!(
        error,
        BootstrapError::UnknownEngine { domain, name }
            if domain == "authn instance" && name == "ghost"
    ));
}

/// A permission point carrying both project axes is a config
/// error.
#[tokio::test]
async fn project_axes_are_mutually_exclusive() {
    let yaml = r#"
authz:
  z1: { engine: mockauthz, settings: {} }
servers:
  - kind: http
    bind: 127.0.0.1:0
    route_packs:
      - name: p
        authz:
          engine: z1
          action: a
          resource: r
          project: fixed
          project_claim: claim
"#;
    let error = Bootstrap::from_yaml_str(yaml)
        .expect("yaml must parse")
        .authz_factory("mockauthz", |_settings| {
            Box::pin(async move { Ok(Arc::new(MockAuthz) as Arc<dyn AuthzEngine>) })
        })
        .route_pack("p", |_settings, _input| {
            Ok(RouteSurface::new(Router::new()))
        })
        .build()
        .await
        .expect_err("both project axes must fail");
    assert!(matches!(error, BootstrapError::Config(_)));
}

/// The bind wire parses the standard socket-address form and the
/// host-any `":port"` form, and rejects hostnames and malformed
/// text.
#[test]
fn bind_wires_parse_both_forms() {
    assert!(matches!(
        parse_bind(":7788"),
        Some(addr) if addr.port() == 7788 && addr.ip().is_unspecified()
    ));
    assert!(matches!(
        parse_bind("127.0.0.1:8080"),
        Some(addr) if addr.port() == 8080 && addr.ip().is_loopback()
    ));
    assert_eq!(parse_bind("localhost:8080"), None);
    assert_eq!(parse_bind("nope"), None);
}

/// Duration strings parse into seconds across the unit set.
#[test]
fn duration_strings_parse_to_seconds() {
    assert_eq!(parse_duration_string("300s"), Some(300.0));
    assert_eq!(parse_duration_string("90m"), Some(5400.0));
    assert_eq!(parse_duration_string("1.5h"), Some(5400.0));
    assert_eq!(parse_duration_string("0.4s"), Some(0.4));
}

/// Malformed duration strings reject.
#[test]
fn malformed_durations_reject() {
    assert_eq!(parse_duration_string(""), None);
    assert_eq!(parse_duration_string("abc"), None);
    assert_eq!(parse_duration_string("12q"), None);
}

/// The edge wire takes its request budget as a duration string or
/// a plain second count; an absent field leaves no budget.
#[test]
fn edge_wires_accept_both_budget_forms() {
    let string_form: EdgeWire =
        serde_yaml::from_str("timeout: 10s").expect("duration-string form must parse");
    assert!(matches!(string_form.timeout, Some(d) if d.0.as_secs() == 10));
    let count_form: EdgeWire =
        serde_yaml::from_str("timeout: 10").expect("second-count form must parse");
    assert!(matches!(count_form.timeout, Some(d) if d.0.as_secs() == 10));
    let absent: EdgeWire = serde_yaml::from_str("{}").expect("empty edge must parse");
    assert!(absent.timeout.is_none());
}

/// The storage endpoint's viewer policy parses: `all` is the explicit
/// all-access opt-in, absence keeps the deny default, and an unknown
/// value fails the parse loudly.
#[test]
fn storage_endpoint_viewer_policy_parses() {
    let all: StorageEndpointConfig = serde_yaml::from_str("nest: /widgets\napi: crud\nviewer: all")
        .expect("the all policy must parse");
    assert_eq!(all.viewer, Some(ViewerPolicy::All));

    let absent: StorageEndpointConfig =
        serde_yaml::from_str("nest: /widgets\napi: crud").expect("absence must parse");
    assert_eq!(absent.viewer, None, "no policy means deny by default");

    let unknown =
        serde_yaml::from_str::<StorageEndpointConfig>("nest: /widgets\napi: crud\nviewer: nobody");
    assert!(unknown.is_err(), "an unknown policy must fail the parse");
}

/// Registered cron jobs mount by name on the `cron` server kind,
/// and the server reports its configured endpoint.
#[tokio::test]
async fn cron_jobs_mount_on_cron_servers() {
    let yaml = r#"
servers:
  - kind: cron
    endpoint: cron://unit
    jobs: [tick]
"#;
    let bootstrapped = Bootstrap::from_yaml_str(yaml)
        .expect("yaml must parse")
        .cron_job(
            "tick",
            CronJob::new(
                "tick",
                CronSpec::parse("* * * * *").expect("spec must parse"),
                || Box::pin(async {}),
            ),
        )
        .build()
        .await
        .expect("assembly must succeed");
    assert_eq!(bootstrapped.endpoints, vec!["cron://unit".to_string()]);
}

/// A cron job name that was never registered fails the assembly.
#[tokio::test]
async fn unknown_cron_job_is_an_error() {
    let yaml = r#"
servers:
  - kind: cron
    endpoint: cron://unit
    jobs: [ghost]
"#;
    let error = Bootstrap::from_yaml_str(yaml)
        .expect("yaml must parse")
        .build()
        .await
        .expect_err("unknown job must fail");
    assert!(matches!(
        error,
        BootstrapError::UnknownEngine { domain, name }
            if domain == "cron job" && name == "ghost"
    ));
}

/// Script instances assemble through the script domain's own
/// factory registry into the manager, and the shutdown sweep
/// closes and clears them.
#[tokio::test]
async fn scripts_assemble_and_close_on_shutdown() {
    rushwind_script_lua::register();
    let yaml = r#"
scripts:
  s1: { engine: lua }
"#;
    let bootstrapped = Bootstrap::from_yaml_str(yaml)
        .expect("yaml must parse")
        .build()
        .await
        .expect("assembly must succeed");
    let manager = bootstrapped.scripts.expect("manager must assemble");
    assert!(
        manager.get("s1").is_some(),
        "the instance must be registered"
    );

    bootstrapped.app.stop();
    let _ = bootstrapped
        .app
        .run(rushwind_transport::StopSignal::new())
        .await;
    assert!(
        manager.get("s1").is_none(),
        "the shutdown sweep closes and clears"
    );
}

/// The health section fails loudly when the feature is compiled
/// out.
#[cfg(not(feature = "health"))]
#[tokio::test]
async fn health_section_requires_the_feature() {
    let yaml = "health:\n  timeout_ms: 1\nservers: []\n";
    let error = Bootstrap::from_yaml_str(yaml)
        .expect("yaml must parse")
        .build()
        .await
        .expect_err("featureless health must fail");
    assert!(matches!(
        error,
        BootstrapError::Failed(msg) if msg.contains("feature 'health'")
    ));
}

/// The health mount fails loudly when the feature is compiled out.
#[cfg(not(feature = "health"))]
#[tokio::test]
async fn health_mount_requires_the_feature() {
    let yaml = "servers:\n  - kind: http\n    bind: 127.0.0.1:0\n    mounts:\n      health: true\n";
    let error = Bootstrap::from_yaml_str(yaml)
        .expect("yaml must parse")
        .build()
        .await
        .expect_err("featureless health mount must fail");
    assert!(matches!(
        error,
        BootstrapError::Failed(msg) if msg.contains("feature 'health'")
    ));
}

/// The tracer section fails loudly when the feature is compiled
/// out.
#[cfg(not(feature = "trace"))]
#[tokio::test]
async fn tracer_section_requires_the_feature() {
    let yaml = "tracer:\n  endpoint: 127.0.0.1:4317\nservers: []\n";
    let error = Bootstrap::from_yaml_str(yaml)
        .expect("yaml must parse")
        .build()
        .await
        .expect_err("featureless tracer must fail");
    assert!(matches!(
        error,
        BootstrapError::Failed(msg) if msg.contains("feature 'trace'")
    ));
}

/// The panic-reporting section parses, and its absence keeps the
/// default-on behavior.
#[test]
fn panic_reporting_config_defaults_on() {
    let absent: BootstrapConfig =
        serde_yaml::from_str("app: {}").expect("an absent section must parse");
    assert!(absent.panic_reporting.as_ref().map_or(true, |p| p.enabled));

    let off: BootstrapConfig = serde_yaml::from_str("panic_reporting:\n  enabled: false")
        .expect("the explicit section must parse");
    assert!(!off.panic_reporting.as_ref().expect("section").enabled);
}

/// Assembly plugs the default reporter per the toggle: on by default,
/// unplugged under `enabled: false`.
#[tokio::test]
async fn panic_reporting_guard_rides_the_assembly() {
    let on = Bootstrap::from_yaml_str("app:\n  name: panic-on\nservers: []")
        .expect("yaml must parse")
        .build()
        .await
        .expect("assembly must succeed");
    assert!(on.panic_reporting.is_some());

    let off = Bootstrap::from_yaml_str(
        "app:\n  name: panic-off\nservers: []\npanic_reporting:\n  enabled: false",
    )
    .expect("yaml must parse")
    .build()
    .await
    .expect("assembly must succeed");
    assert!(off.panic_reporting.is_none());
}

/// A server whose start fails immediately — the non-cooperative
/// terminal outcome's fixture.
struct FailingServer;

impl rushwind_transport::Server for FailingServer {
    fn endpoint(&self) -> Result<String, ServerError> {
        Ok("tcp://127.0.0.1:0".to_owned())
    }

    fn start(&self, _stop: StopSignal) -> rushwind_transport::ServerFuture<'_> {
        Box::pin(async { Err(ServerError::Failed("failing fixture".to_owned())) })
    }

    fn stop(&self) -> rushwind_transport::ServerFuture<'_> {
        Box::pin(async { Ok(()) })
    }
}

/// `run_logged` passes the cooperative terminal through untouched: a
/// pre-fired external stop over an empty application ends `Ok`.
#[tokio::test]
async fn run_logged_passes_the_cooperative_outcome_through() {
    let bootstrapped = Bootstrap::from_yaml_str("servers: []")
        .expect("yaml must parse")
        .build()
        .await
        .expect("assembly must succeed");

    let external = StopSignal::new();
    external.signal();
    let outcome = bootstrapped.run_logged(external).await;
    assert!(outcome.is_ok());
}

/// `run_logged` surfaces the non-cooperative terminal — the log line
/// rides the same observation (tracing to no subscriber is a no-op).
#[tokio::test]
async fn run_logged_surfaces_the_non_cooperative_outcome() {
    let bootstrapped = Bootstrap::from_yaml_str("servers:\n  - kind: failing\n")
        .expect("yaml must parse")
        .server_factory(
            "failing",
            |_settings: serde_json::Value, _input: RouteInput| async {
                Ok(Arc::new(FailingServer) as Arc<dyn rushwind_transport::Server>)
            },
        )
        .build()
        .await
        .expect("assembly must succeed");

    let outcome = bootstrapped.run_logged(StopSignal::new()).await;
    assert!(
        matches!(outcome, Err(ServerError::Failed(message)) if message.contains("failing fixture"))
    );
}

/// A guarded vector instance rejects a vector of the wrong width before
/// the engine sees it; an unguarded one forwards unchanged.
#[tokio::test]
async fn the_vector_guard_setting_wraps_the_index() {
    const GUARDED: &str = r#"
vectors:
  guarded: { engine: mockvector, settings: {}, guard: true }
  plain: { engine: mockvector, settings: {} }
servers: []
"#;
    let bootstrapped = Bootstrap::from_yaml_str(GUARDED)
        .expect("bootstrap parses")
        .vector_factory("mockvector", |_settings| {
            Box::pin(async move { Ok(Arc::new(MockVector) as Arc<dyn VectorIndex>) })
        })
        .build()
        .await
        .expect("bootstraps");

    let guarded = &bootstrapped.vectors["guarded"];
    guarded
        .upsert("docs", "a", "embedding", &[1.0, 2.0])
        .await
        .expect("the first upsert fixes the width");
    assert!(matches!(
        guarded
            .upsert("docs", "b", "embedding", &[1.0, 2.0, 3.0])
            .await,
        Err(rushwind_vector::VectorError::DimensionMismatch { .. })
    ));

    // The unguarded instance forwards whatever it is given.
    let plain = &bootstrapped.vectors["plain"];
    plain
        .upsert("docs", "a", "embedding", &[1.0, 2.0])
        .await
        .expect("accepts");
    plain
        .upsert("docs", "b", "embedding", &[1.0, 2.0, 3.0])
        .await
        .expect("still accepts a different width");
}

/// `settings.parentColumn` mounts the crud pack's hierarchy routes;
/// an absent one leaves them unmounted (501), and a non-string is a
/// loud configuration error rather than a silently ignored typo.
#[tokio::test]
async fn the_crud_pack_mounts_hierarchy_from_settings() {
    use rushwind_storage::{ColumnKind, Repository, Schema};
    use rushwind_storage_memory::MemoryRepo;
    use tower::ServiceExt;

    let schema = Schema::builder("widgets", "id")
        .column("parent_id", ColumnKind::Int)
        .build()
        .expect("schema");
    let repository: Arc<dyn Repository> = Arc::new(MemoryRepo::new(schema).expect("repo"));
    let input = || RouteInput {
        repository: Some(Arc::clone(&repository)),
        authn: HashMap::new(),
        authz: HashMap::new(),
        brokers: HashMap::new(),
        caches: HashMap::new(),
        circuitbreakers: HashMap::new(),
        limiters: HashMap::new(),
        locks: HashMap::new(),
        vectors: HashMap::new(),
        ai: None,
        object_storage: None,
        config: None,
        metrics: None,
        scripts: None,
    };
    let endpoint = |settings: serde_json::Value| StorageEndpointConfig {
        nest: "/widgets".to_string(),
        api: "crud".to_string(),
        settings,
        viewer: Some(ViewerPolicy::All),
        authn: None,
        authz: None,
    };

    // Mounted: the route exists (the engine has no rows, so the walk
    // answers an empty list rather than 404/501).
    let mounted = Router::new().nest(
        "/widgets",
        crud_api_pack(
            &endpoint(serde_json::json!({ "parentColumn": "parent_id" })),
            input(),
        )
        .expect("mounts"),
    );
    let response = mounted
        .oneshot(
            axum::http::Request::builder()
                .uri("/widgets/1/descendants")
                .body(axum::body::Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), 200);

    // Absent: the route still exists but answers 501 (unmounted).
    let bare = Router::new().nest(
        "/widgets",
        crud_api_pack(&endpoint(serde_json::Value::Null), input()).expect("mounts"),
    );
    let response = bare
        .oneshot(
            axum::http::Request::builder()
                .uri("/widgets/1/descendants")
                .body(axum::body::Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), 501);

    // A non-string is refused at assembly time.
    let broken = crud_api_pack(&endpoint(serde_json::json!({ "parentColumn": 7 })), input());
    assert!(broken.is_err(), "a non-string parentColumn must fail");
}
