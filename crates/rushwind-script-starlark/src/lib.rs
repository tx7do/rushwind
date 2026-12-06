//! The Starlark engine for the Rust script contract, built over Meta's
//! [`starlark`]
//! crate (starlark-rust).
//!
//! Semantics:
//!
//! - `load`/`load_multi`/`load_string` queue (name, source) pairs;
//!   `execute` runs every queued script in order over one shared
//!   environment, later scripts seeing earlier scripts' globals;
//!   `execute_from_key`/`execute_string` run one fetched or inline
//!   script the same way. Results are discarded — every execution
//!   answers `Null`.
//! - Globals accumulate across runs. The engine accumulates every
//!   successfully run script — queued and ad-hoc
//!   alike — and re-runs the whole set on each evaluation,
//!   reproducing an accumulated environment observably (starlark-rust
//!   cannot carry values between its
//!   per-evaluation heaps without `unsafe` conversions). The frozen
//!   successor of the latest run backs `get_global`'s readback.
//! - `register_global` populates the host environment;
//!   `register_module` flattens its entries into `name_key` globals.
//!   `get_global` reads the
//!   frozen environment first, then the host map.
//! - `call_function` invokes a script-defined function — the
//!   accumulated script set defines it again in the run's module —
//!   with bridged arguments and a bridged result.
//! - `start_watch`/`stop_watch` requeue the watched key on change
//!   ticks — reload only, never execution.
//!
//! Divergences and limits:
//!
//! - `register_function` binds a custom `function`-typed value, not a
//!   `NativeFunction` (starlark-rust keeps that constructor
//!   `pub(crate)`). Calls run the host closure on the inline executor,
//!   so host functions must complete without parking on runtime
//!   resources; arguments and result bridge positionally through
//!   [`ScriptValue`].
//! - Every evaluation re-runs the accumulated script set rather than
//!   carrying a globals dict forward: for deterministic scripts the
//!   resulting environment is identical, but a
//!   script with side effects (output, mutation of host-injected
//!   data) re-runs those effects on every evaluation. A finer
//!   origin split between script-owned and host-owned globals — each
//!   with its own
//!   precedence — is likewise unrecoverable; fresh host
//!   registrations land on top of the merged state each run.
//! - Integer globals clamp to Starlark's 32-bit range — arbitrary-
//!   precision integers have no counterpart here —
//!   and byte strings bridge as lossy UTF-8.
//! - The bridge-out rides the value JSON serializer: data values
//!   cross exactly as they do inbound, and anything the serializer
//!   rejects (functions, types) bridges as `Null`.
//! - Every run evaluates against `Globals::standard()`, the crate's
//!   Starlark standard environment. The sandbox face narrows the
//!   *dialect* (what parses) rather than the globals set (what is
//!   bound) — the two are different surfaces, and `load` is the one
//!   switch that actually gates escape.
//! - The quota maps to starlark-rust's tick counter, its nearest
//!   instruction budget. A run is synchronous and cannot be
//!   interrupted by a clock, so a timeout-only quota has no effect.
//!
//! # Engine matrix
//!
//! | Capability | Status |
//! |:---|:---|
//! | loader / executor / globals / modules / watch / lifecycle | implemented |
//! | host functions (`register_function`) | implemented as a custom `function`-typed value (starlark-rust's native constructor is crate-private); inline-executor call, positional bridging |
//! | sandbox | offered — narrows the parse dialect (`def`/`lambda`/`load` switches) |
//! | runtime hooks | implemented (inline before each run) |
//! | sync executor | implemented (the native path — starlark-rust is synchronous) |
//! | quota | instruction budget only (starlark-rust's tick counter); a timeout-only quota is not representable |

// Allowed rather than denied crate-wide: the host-callable value below
// needs an `unsafe impl` for starlark's `Trace`/`Freeze` traits, which
// the derive macros emit — and a macro expansion cannot carry an item
// `#[allow]` that outranks a crate-level `deny`. No other item here is
// unsafe.
#![allow(unsafe_code)]
#![deny(missing_docs)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};

use starlark::environment::{FrozenModule, Globals, Module};
use starlark::eval::Evaluator;
use starlark::syntax::{AstModule, Dialect};
use starlark::values::dict::AllocDict;
use starlark::values::list::AllocList;
use starlark::values::{AllocValue, Heap, StarlarkValue, Value};
use tokio::task::AbortHandle;

use rushwind_script::HostFunction;
use rushwind_script::{
    register_factory, BoxFuture, GlobalAccessor, Quota, QuotaController, RuntimeHook,
    RuntimeHookRegistrar, SandboxConfigurator, ScriptEngine, ScriptError, ScriptExecutor,
    ScriptLoader, ScriptValue, ScriptWatcher, SharedEngine, SharedScriptSource, SyncExecutor,
};

/// The registry name.
pub const NAME: &str = "starlark";

/// A host function bound into a run's module.
///
/// starlark-rust's native-function constructor is crate-private, so the
/// callable is a custom value of `function` type instead: [`invoke`]
/// runs the host closure on the inline executor and bridges arguments
/// and result positionally through [`ScriptValue`].
///
/// [`invoke`]: StarlarkValue::invoke
#[derive(
    starlark::values::NoSerialize, starlark::any::ProvidesStaticType, allocative::Allocative,
)]
struct HostCallable {
    #[allocative(skip)]
    function: HostFunction,
}

// The fields hold no starlark value, so tracing is a no-op; starlark
// marks the trait `unsafe` with no safe declaration form.
unsafe impl<'v> starlark::values::Trace<'v> for HostCallable {
    fn trace(&mut self, _tracer: &starlark::values::Tracer<'v>) {}
}

impl std::fmt::Debug for HostCallable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("HostCallable")
    }
}

impl std::fmt::Display for HostCallable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<host function>")
    }
}

impl starlark::values::Freeze for HostCallable {
    type Frozen = HostCallable;

    fn freeze(
        self,
        _freezer: &starlark::values::Freezer,
    ) -> starlark::values::FreezeResult<Self::Frozen> {
        Ok(self)
    }
}

impl<'v> AllocValue<'v> for HostCallable {
    fn alloc_value(self, heap: Heap<'v>) -> Value<'v> {
        heap.alloc_simple(self)
    }
}

#[starlark::values::starlark_value(type = "function")]
impl<'v> StarlarkValue<'v> for HostCallable {
    fn invoke(
        &self,
        _me: Value<'v>,
        args: &starlark::eval::Arguments<'v, '_>,
        _eval: &mut Evaluator<'v, '_, '_>,
    ) -> starlark::Result<Value<'v>> {
        let heap = _eval.heap();
        let mut bridged: Vec<ScriptValue> = Vec::new();
        for value in args.positions(heap)? {
            bridged.push(bridge::from_starlark(value));
        }
        let result = futures::executor::block_on((self.function)(bridged.as_slice()))
            .map_err(|err| starlark::Error::new_other(anyhow::Error::msg(err.to_string())))?;
        Ok(bridge::to_heap(heap, &result))
    }
}

/// The `starlark` engine: [`starlark`] — starlark-rust — behind a
/// frozen-module accumulation of the script globals.
pub struct StarlarkEngine {
    initialized: Mutex<bool>,
    source: Mutex<Option<SharedScriptSource>>,
    scripts: Mutex<Vec<(String, String)>>,
    host_globals: Mutex<HashMap<String, ScriptValue>>,
    /// Host functions by name, bound as globals at each run.
    host_functions: Mutex<HashMap<String, HostFunction>>,
    frozen_globals: Mutex<Option<FrozenModule>>,
    watchers: Mutex<HashMap<String, AbortHandle>>,
    weak: Mutex<Weak<Self>>,
    last_error: Mutex<Option<ScriptError>>,
    /// Dialect switches narrowed by the open-lib allow-list; the
    /// standard dialect until `set_open_libs` narrows it.
    dialect: Mutex<Dialect>,
    /// The instruction budget for subsequent runs, if set.
    quota: Mutex<Option<u64>>,
    /// Hooks replayed before every run — starlark-rust evaluates
    /// synchronously, so "the runtime" is each run's module.
    runtime_hooks: Mutex<Vec<RuntimeHook>>,
}

impl StarlarkEngine {
    /// Builds the engine uninitialized; call [`ScriptEngine::init`]
    /// before use. Prefer [`factory`], which also arms the weak
    /// self-reference the watch tasks need.
    pub fn new() -> Self {
        Self {
            initialized: Mutex::new(false),
            source: Mutex::new(None),
            scripts: Mutex::new(Vec::new()),
            host_globals: Mutex::new(HashMap::new()),
            host_functions: Mutex::new(HashMap::new()),
            frozen_globals: Mutex::new(None),
            watchers: Mutex::new(HashMap::new()),
            weak: Mutex::new(Weak::new()),
            last_error: Mutex::new(None),
            dialect: Mutex::new(Dialect::Standard),
            quota: Mutex::new(None),
            runtime_hooks: Mutex::new(Vec::new()),
        }
    }

    fn set_last_error(&self, error: ScriptError) {
        *self
            .last_error
            .lock()
            .expect("starlark engine last-error lock") = Some(error);
    }

    fn clear_last_error(&self) {
        *self
            .last_error
            .lock()
            .expect("starlark engine last-error lock") = None;
    }

    fn guard_initialized(&self) -> Result<(), ScriptError> {
        if !*self.initialized.lock().expect("starlark engine init lock") {
            let err = ScriptError::Failed("starlark engine: not initialized".to_string());
            self.set_last_error(err.clone());
            return Err(err);
        }
        Ok(())
    }

    fn stop_all_watchers(&self) {
        let watchers: Vec<AbortHandle> = {
            let mut watchers = self.watchers.lock().expect("starlark engine watcher lock");
            watchers.drain().map(|(_, handle)| handle).collect()
        };
        for handle in watchers {
            handle.abort();
        }
    }

    /// The source-fetch step — shared by
    /// [`ScriptLoader::load`] and
    /// [`ScriptExecutor::execute_from_key`], which each fetch
    /// independently.
    async fn load_code(&self, key: &str) -> Result<String, ScriptError> {
        self.guard_initialized()?;
        let source = self
            .source
            .lock()
            .expect("starlark engine source lock")
            .clone();
        let Some(source) = source else {
            let err = ScriptError::Failed("starlark engine: no source bound".to_string());
            self.set_last_error(err.clone());
            return Err(err);
        };
        match source.load(key).await {
            Ok(code) => Ok(code),
            Err(err) => {
                self.set_last_error(err.clone());
                Err(err)
            }
        }
    }

    /// The predeclared merge, host side: the host
    /// registrations into the run's module. The script side — the
    /// persistent script globals — is covered by
    /// the accumulated script set re-running; see the crate docs for
    /// that design note.
    /// Binds the host functions into the run's module.
    fn bind_functions<'v>(module: &Module<'v>, functions: &HashMap<String, HostFunction>) {
        for (name, function) in functions {
            module.set(
                name,
                module.heap().alloc(HostCallable {
                    function: function.clone(),
                }),
            );
        }
    }

    fn inject_globals<'v>(module: &Module<'v>, host: &HashMap<String, ScriptValue>) {
        for (name, value) in host {
            module.set(name, bridge::to_starlark(module, value));
        }
    }

    /// Arms the evaluator's instruction budget. starlark-rust counts
    /// "ticks" (loop-backed evaluation steps), the closest primitive
    /// it has to an instruction budget; a run without a quota stays
    /// unmetered.
    fn meter(eval: &mut Evaluator, quota: Option<u64>) -> Result<(), ScriptError> {
        if let Some(limit) = quota {
            eval.set_max_tick_count(limit)
                .map_err(|err| ScriptError::Failed(format!("starlark engine: quota: {err}")))?;
        }
        Ok(())
    }

    /// Maps an evaluation error, surfacing an exhausted budget as
    /// [`ScriptError::QuotaExceeded`] rather than a generic failure.
    fn map_eval_error(name: &str, err: starlark::Error) -> ScriptError {
        let text = err.to_string();
        if text.contains("ticks has been exceeded") {
            ScriptError::QuotaExceeded
        } else {
            ScriptError::Failed(format!("starlark engine: exec failed: {name}: {err}"))
        }
    }

    /// The execution loop: every script runs in order
    /// over one module — later scripts seeing earlier scripts'
    /// globals — and the module's frozen successor, the readback
    /// snapshot, comes back. A failing script aborts the loop with
    /// nothing accumulated.
    fn run_scripts(
        host: &HashMap<String, ScriptValue>,
        functions: &HashMap<String, HostFunction>,
        scripts: &[(String, String)],
        dialect: &Dialect,
        quota: Option<u64>,
    ) -> Result<FrozenModule, ScriptError> {
        Module::with_temp_heap(|module| {
            Self::inject_globals(&module, host);
            Self::bind_functions(&module, functions);
            let globals = Globals::standard();
            {
                let mut eval = Evaluator::new(&module);
                Self::meter(&mut eval, quota)?;
                for (name, src) in scripts {
                    let ast = AstModule::parse(name, src.clone(), dialect).map_err(|err| {
                        ScriptError::Failed(format!("starlark engine: exec failed: {name}: {err}"))
                    })?;
                    eval.eval_module(ast, &globals)
                        .map_err(|err| Self::map_eval_error(name, err))?;
                }
            }
            module
                .freeze()
                .map_err(|_| ScriptError::Failed("starlark engine: freeze failed".to_string()))
        })
    }

    /// Runs the accumulated script set plus `extra`, stores the
    /// frozen successor for readback, and — on success — folds
    /// `extra` into the accumulated set: the
    /// accumulate-then-clear-errors tail, answering `Null` for the
    /// run itself.
    fn run_and_store(&self, extra: &[(String, String)]) -> Result<ScriptValue, ScriptError> {
        let mut scripts = self
            .scripts
            .lock()
            .expect("starlark engine script lock")
            .clone();
        scripts.extend_from_slice(extra);
        let host = self
            .host_globals
            .lock()
            .expect("starlark engine host-global lock")
            .clone();
        let dialect = self
            .dialect
            .lock()
            .expect("starlark engine dialect lock")
            .clone();
        let quota = *self.quota.lock().expect("starlark engine quota lock");
        let hooks: Vec<RuntimeHook> = self
            .runtime_hooks
            .lock()
            .expect("starlark engine hook lock")
            .clone();
        for hook in hooks {
            if let Err(err) = futures::executor::block_on(hook()) {
                self.set_last_error(err.clone());
                return Err(err);
            }
        }
        let functions = self
            .host_functions
            .lock()
            .expect("starlark engine host-function lock")
            .clone();
        let outcome = Self::run_scripts(&host, &functions, &scripts, &dialect, quota);
        let frozen = match outcome {
            Ok(frozen) => frozen,
            Err(err) => {
                self.set_last_error(err.clone());
                return Err(err);
            }
        };
        if !extra.is_empty() {
            self.scripts
                .lock()
                .expect("starlark engine script lock")
                .extend_from_slice(extra);
        }
        *self
            .frozen_globals
            .lock()
            .expect("starlark engine frozen-global lock") = Some(frozen);
        self.clear_last_error();
        Ok(ScriptValue::Null)
    }
}

impl Default for StarlarkEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl ScriptEngine for StarlarkEngine {
    fn engine_type(&self) -> &'static str {
        NAME
    }

    fn init(&self) -> BoxFuture<'_, Result<(), ScriptError>> {
        Box::pin(async move {
            {
                let mut initialized = self.initialized.lock().expect("starlark engine init lock");
                if *initialized {
                    let err =
                        ScriptError::Failed("starlark engine: already initialized".to_string());
                    self.set_last_error(err.clone());
                    return Err(err);
                }
                *initialized = true;
            }
            // Init resets the whole engine state.
            self.scripts
                .lock()
                .expect("starlark engine script lock")
                .clear();
            self.host_globals
                .lock()
                .expect("starlark engine host-global lock")
                .clear();
            *self
                .frozen_globals
                .lock()
                .expect("starlark engine frozen-global lock") = None;
            self.clear_last_error();
            Ok(())
        })
    }

    fn close(&self) -> Result<(), ScriptError> {
        {
            let mut initialized = self.initialized.lock().expect("starlark engine init lock");
            if !*initialized {
                let err = ScriptError::Failed("starlark engine: not initialized".to_string());
                self.set_last_error(err.clone());
                return Err(err);
            }
            *initialized = false;
        }
        self.stop_all_watchers();
        *self.source.lock().expect("starlark engine source lock") = None;
        self.scripts
            .lock()
            .expect("starlark engine script lock")
            .clear();
        self.host_globals
            .lock()
            .expect("starlark engine host-global lock")
            .clear();
        *self
            .frozen_globals
            .lock()
            .expect("starlark engine frozen-global lock") = None;
        self.clear_last_error();
        Ok(())
    }

    fn is_initialized(&self) -> bool {
        *self.initialized.lock().expect("starlark engine init lock")
    }

    fn last_error(&self) -> Option<ScriptError> {
        self.last_error
            .lock()
            .expect("starlark engine last-error lock")
            .clone()
    }

    fn clear_error(&self) {
        self.clear_last_error();
    }

    fn as_loader(self: Arc<Self>) -> Option<Arc<dyn ScriptLoader>> {
        Some(self)
    }

    fn as_executor(self: Arc<Self>) -> Option<Arc<dyn ScriptExecutor>> {
        Some(self)
    }

    fn as_global_accessor(self: Arc<Self>) -> Option<Arc<dyn GlobalAccessor>> {
        Some(self)
    }

    fn as_function_registrar(
        self: Arc<Self>,
    ) -> Option<Arc<dyn rushwind_script::FunctionRegistrar>> {
        Some(self)
    }

    fn as_module_registrar(self: Arc<Self>) -> Option<Arc<dyn rushwind_script::ModuleRegistrar>> {
        Some(self)
    }

    fn as_watcher(self: Arc<Self>) -> Option<Arc<dyn ScriptWatcher>> {
        Some(self)
    }

    fn as_sandbox_configurator(self: Arc<Self>) -> Option<Arc<dyn SandboxConfigurator>> {
        Some(self)
    }

    fn as_runtime_hook_registrar(self: Arc<Self>) -> Option<Arc<dyn RuntimeHookRegistrar>> {
        Some(self)
    }

    fn as_sync_executor(self: Arc<Self>) -> Option<Arc<dyn SyncExecutor>> {
        Some(self)
    }

    fn as_quota_controller(self: Arc<Self>) -> Option<Arc<dyn QuotaController>> {
        Some(self)
    }
}

impl SandboxConfigurator for StarlarkEngine {
    /// Narrows the parse dialect to the named language features. The
    /// names are starlark-rust's dialect switches, not library
    /// namespaces: a Starlark script can only reach what it can
    /// *parse*, and `load` (the one escape toward other modules) is
    /// the switch that matters most. An empty list restores the
    /// standard dialect.
    fn set_open_libs(&self, libs: &[&str]) {
        let mut dialect = self.dialect.lock().expect("starlark engine dialect lock");
        *dialect = Dialect::Standard;
        if libs.is_empty() {
            return;
        }
        dialect.enable_def = false;
        dialect.enable_lambda = false;
        dialect.enable_load = false;
        for lib in libs {
            match *lib {
                "def" => dialect.enable_def = true,
                "lambda" => dialect.enable_lambda = true,
                "load" => dialect.enable_load = true,
                _ => {}
            }
        }
        self.clear_last_error();
    }
}

impl RuntimeHookRegistrar for StarlarkEngine {
    /// Hooks accumulate and replay before every run — starlark-rust
    /// builds a fresh module per evaluation, so "the runtime" is the
    /// run itself and a hook runs at its head.
    fn add_runtime_hook(&self, hook: RuntimeHook) -> Result<(), ScriptError> {
        self.runtime_hooks
            .lock()
            .expect("starlark engine hook lock")
            .push(hook);
        self.clear_last_error();
        Ok(())
    }
}

impl SyncExecutor for StarlarkEngine {
    /// The native path: starlark-rust evaluates synchronously, so the
    /// async face is already a wrapped call — no task or channel is
    /// involved either way.
    fn execute_sync(&self) -> BoxFuture<'_, Result<ScriptValue, ScriptError>> {
        self.execute()
    }
}

impl QuotaController for StarlarkEngine {
    /// A default quota (all-`None`) removes the bound.
    fn set_quota(&self, quota: Quota) {
        *self.quota.lock().expect("starlark engine quota lock") = quota.max_instructions;
        self.clear_last_error();
    }
}

/// The value bridge: contract values and Starlark values meeting over
/// the crate's allocation and JSON-serialization surfaces.
mod bridge {
    use super::*;

    /// Converts a JSON value back into a contract value.
    pub fn from_json(value: serde_json::Value) -> ScriptValue {
        match value {
            serde_json::Value::Null => ScriptValue::Null,
            serde_json::Value::Bool(v) => ScriptValue::Bool(v),
            serde_json::Value::Number(v) => {
                if let Some(i) = v.as_i64() {
                    ScriptValue::Int(i)
                } else if let Some(u) = v.as_u64() {
                    ScriptValue::UInt(u)
                } else if let Some(f) = v.as_f64() {
                    ScriptValue::Float(f)
                } else {
                    ScriptValue::Null
                }
            }
            serde_json::Value::String(v) => ScriptValue::String(v),
            serde_json::Value::Array(items) => {
                ScriptValue::Array(items.into_iter().map(from_json).collect())
            }
            serde_json::Value::Object(map) => {
                ScriptValue::Map(map.into_iter().map(|(k, v)| (k, from_json(v))).collect())
            }
        }
    }

    /// Clamps a contract integer into Starlark's 32-bit integer
    /// range — a documented divergence from
    /// arbitrary-precision integers.
    fn clamp_int(value: i128) -> i32 {
        value.clamp(i32::MIN as i128, i32::MAX as i128) as i32
    }

    /// Bridges a contract value into a Starlark value on the module's
    /// heap. Integers clamp to 32 bits; byte strings bridge as lossy
    /// UTF-8.
    pub fn to_starlark<'v>(module: &Module<'v>, value: &ScriptValue) -> Value<'v> {
        to_heap(module.heap(), value)
    }

    /// The heap-taking core of [`to_starlark`].
    pub fn to_heap<'v>(heap: Heap<'v>, value: &ScriptValue) -> Value<'v> {
        match value {
            ScriptValue::Null => Value::new_none(),
            ScriptValue::Bool(v) => heap.alloc(*v),
            ScriptValue::Int(v) => heap.alloc(clamp_int(*v as i128)),
            ScriptValue::UInt(v) => heap.alloc(clamp_int(*v as i128)),
            ScriptValue::Float(v) => heap.alloc(*v),
            ScriptValue::String(v) => heap.alloc(v.as_str()),
            ScriptValue::Bytes(v) => {
                let lossy = String::from_utf8_lossy(v);
                heap.alloc(lossy.as_ref())
            }
            ScriptValue::Array(items) => heap.alloc(AllocList(
                items
                    .iter()
                    .map(|item| to_heap(heap, item))
                    .collect::<Vec<Value>>(),
            )),
            ScriptValue::Map(map) => heap.alloc(AllocDict(
                map.iter()
                    .map(|(k, v)| {
                        (
                            to_heap(heap, &ScriptValue::String(k.clone())),
                            to_heap(heap, v),
                        )
                    })
                    .collect::<Vec<(Value, Value)>>(),
            )),
            _ => Value::new_none(),
        }
    }

    /// Bridges a Starlark value back through the value JSON
    /// serializer. Whatever the serializer rejects — functions, types
    /// — bridges as `Null`.
    pub fn from_starlark(value: Value<'_>) -> ScriptValue {
        match value.to_json_value() {
            Ok(json) => from_json(json),
            Err(_) => ScriptValue::Null,
        }
    }
}

impl ScriptLoader for StarlarkEngine {
    fn set_source(&self, source: Option<SharedScriptSource>) {
        *self.source.lock().expect("starlark engine source lock") = source;
    }

    fn get_source(&self) -> Option<SharedScriptSource> {
        self.source
            .lock()
            .expect("starlark engine source lock")
            .clone()
    }

    fn load<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), ScriptError>> {
        Box::pin(async move {
            // Fetch, then queue — LoadString's
            // append step.
            let code = self.load_code(key).await?;
            self.scripts
                .lock()
                .expect("starlark engine script lock")
                .push((key.to_string(), code));
            self.clear_last_error();
            Ok(())
        })
    }

    fn load_multi<'a>(&'a self, keys: &'a [String]) -> BoxFuture<'a, Result<(), ScriptError>> {
        Box::pin(async move {
            for key in keys {
                self.load(key).await?;
            }
            Ok(())
        })
    }

    fn load_string<'a>(
        &'a self,
        name: &'a str,
        code: &'a str,
    ) -> BoxFuture<'a, Result<(), ScriptError>> {
        let outcome = (|| {
            self.guard_initialized()?;
            self.scripts
                .lock()
                .expect("starlark engine script lock")
                .push((name.to_string(), code.to_string()));
            self.clear_last_error();
            Ok(())
        })();
        Box::pin(async move { outcome })
    }
}

impl ScriptExecutor for StarlarkEngine {
    fn execute(&self) -> BoxFuture<'_, Result<ScriptValue, ScriptError>> {
        Box::pin(async move {
            self.guard_initialized()?;
            let scripts = self
                .scripts
                .lock()
                .expect("starlark engine script lock")
                .clone();
            if scripts.is_empty() {
                let err = ScriptError::Failed("starlark engine: no script loaded".to_string());
                self.set_last_error(err.clone());
                return Err(err);
            }
            self.run_and_store(&[])
        })
    }

    /// From-key execution: the fetched script runs
    /// alone, its globals accumulating like any other run.
    fn execute_from_key<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<ScriptValue, ScriptError>> {
        Box::pin(async move {
            self.guard_initialized()?;
            let code = self.load_code(key).await?;
            let adhoc = [(key.to_string(), code)];
            self.run_and_store(&adhoc)
        })
    }

    fn execute_from_keys<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<ScriptValue>, ScriptError>> {
        Box::pin(async move {
            let mut results = Vec::with_capacity(keys.len());
            for key in keys {
                results.push(self.execute_from_key(key).await?);
            }
            Ok(results)
        })
    }

    fn execute_string<'a>(
        &'a self,
        name: &'a str,
        code: &'a str,
    ) -> BoxFuture<'a, Result<ScriptValue, ScriptError>> {
        Box::pin(async move {
            self.guard_initialized()?;
            let adhoc = [(name.to_string(), code.to_string())];
            self.run_and_store(&adhoc)
        })
    }
}

impl GlobalAccessor for StarlarkEngine {
    fn register_global(&self, name: &str, value: ScriptValue) -> Result<(), ScriptError> {
        self.guard_initialized()?;
        self.host_globals
            .lock()
            .expect("starlark engine host-global lock")
            .insert(name.to_string(), value);
        self.clear_last_error();
        Ok(())
    }

    fn get_global(&self, name: &str) -> Result<ScriptValue, ScriptError> {
        self.guard_initialized()?;
        // The frozen environment first, then the host map.
        let frozen = self
            .frozen_globals
            .lock()
            .expect("starlark engine frozen-global lock")
            .clone();
        if let Some(frozen) = frozen {
            if let Ok(Some(value)) = frozen.get_option(name) {
                let bridged = bridge::from_starlark(value.value());
                self.clear_last_error();
                return Ok(bridged);
            }
        }
        let host = self
            .host_globals
            .lock()
            .expect("starlark engine host-global lock")
            .get(name)
            .cloned();
        if let Some(value) = host {
            self.clear_last_error();
            return Ok(value);
        }
        let err = ScriptError::Failed(format!("starlark engine: global not found: {name}"));
        self.set_last_error(err.clone());
        Err(err)
    }
}

impl rushwind_script::FunctionRegistrar for StarlarkEngine {
    /// Always fails — see the crate docs: starlark-rust keeps its
    /// native-function constructor crate-private, so a runtime host
    /// callable cannot be built.
    /// Stores the function; it binds as a global at the next run,
    /// beside the registered globals.
    ///
    /// starlark-rust keeps its native-function constructor
    /// crate-private, so the function is bound as a custom
    /// `StarlarkValue` of `function` type instead: calling it runs the
    /// host closure on the inline executor (the run is synchronous, so
    /// host functions must complete without parking on runtime
    /// resources) and bridges arguments and result through
    /// [`ScriptValue`] positionally. A later registration under the
    /// same name replaces the earlier one.
    fn register_function(&self, name: &str, function: HostFunction) -> Result<(), ScriptError> {
        self.guard_initialized()?;
        self.host_functions
            .lock()
            .expect("starlark engine host-function lock")
            .insert(name.to_string(), function);
        self.clear_last_error();
        Ok(())
    }

    fn call_function<'a>(
        &'a self,
        name: &'a str,
        args: &'a [ScriptValue],
    ) -> BoxFuture<'a, Result<ScriptValue, ScriptError>> {
        Box::pin(async move {
            self.guard_initialized()?;
            let scripts = self
                .scripts
                .lock()
                .expect("starlark engine script lock")
                .clone();
            let host = self
                .host_globals
                .lock()
                .expect("starlark engine host-global lock")
                .clone();
            let dialect = self
                .dialect
                .lock()
                .expect("starlark engine dialect lock")
                .clone();
            let quota = *self.quota.lock().expect("starlark engine quota lock");
            let functions = self
                .host_functions
                .lock()
                .expect("starlark engine host-function lock")
                .clone();
            let outcome = Module::with_temp_heap(|module| {
                Self::inject_globals(&module, &host);
                Self::bind_functions(&module, &functions);
                // The accumulated script set defines the function
                // again in this run's module.
                {
                    let globals = Globals::standard();
                    let mut eval = Evaluator::new(&module);
                    Self::meter(&mut eval, quota)?;
                    for (script_name, src) in &scripts {
                        let ast = AstModule::parse(script_name, src.clone(), &dialect).map_err(
                            |err| {
                                ScriptError::Failed(format!(
                                    "starlark engine: exec failed: {script_name}: {err}"
                                ))
                            },
                        )?;
                        eval.eval_module(ast, &globals)
                            .map_err(|err| Self::map_eval_error(script_name, err))?;
                    }
                }
                let Some(function) = module.get(name) else {
                    return Err(ScriptError::Failed(format!(
                        "starlark engine: function not found: {name}"
                    )));
                };
                let starlark_args: Vec<_> = args
                    .iter()
                    .map(|arg| bridge::to_starlark(&module, arg))
                    .collect();
                let mut eval = Evaluator::new(&module);
                let result = eval
                    .eval_function(function, &starlark_args, &[])
                    .map_err(|err| {
                        ScriptError::Failed(format!("starlark engine: call failed: {name}: {err}"))
                    })?;
                Ok(bridge::from_starlark(result))
            });
            match outcome {
                Ok(value) => {
                    self.clear_last_error();
                    Ok(value)
                }
                Err(err) => {
                    self.set_last_error(err.clone());
                    Err(err)
                }
            }
        })
    }
}

impl rushwind_script::ModuleRegistrar for StarlarkEngine {
    /// Flattening: every module entry
    /// becomes a `name_key` host global.
    fn register_module(&self, name: &str, module: ScriptValue) -> Result<(), ScriptError> {
        self.guard_initialized()?;
        let ScriptValue::Map(map) = module else {
            let err = ScriptError::Failed("starlark engine: module must be a map".to_string());
            self.set_last_error(err.clone());
            return Err(err);
        };
        {
            let mut host = self
                .host_globals
                .lock()
                .expect("starlark engine host-global lock");
            for (key, value) in map {
                host.insert(format!("{name}_{key}"), value);
            }
        }
        self.clear_last_error();
        Ok(())
    }
}

impl ScriptWatcher for StarlarkEngine {
    fn start_watch<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), ScriptError>> {
        Box::pin(async move {
            self.guard_initialized()?;
            let source = self
                .source
                .lock()
                .expect("starlark engine source lock")
                .clone();
            let Some(source) = source else {
                let err = ScriptError::Failed("starlark engine: no source bound".to_string());
                self.set_last_error(err.clone());
                return Err(err);
            };
            let stream = match source.watch(key).await {
                Ok(stream) => stream,
                Err(err) => {
                    self.set_last_error(err.clone());
                    return Err(err);
                }
            };
            let weak = self.weak.lock().expect("starlark engine weak lock").clone();
            if weak.upgrade().is_none() {
                let err =
                    ScriptError::Failed("starlark engine: engine handle unavailable".to_string());
                self.set_last_error(err.clone());
                return Err(err);
            }
            let key_owned = key.to_string();
            let handle = tokio::spawn(async move {
                let mut stream = stream;
                loop {
                    if stream.next().await.is_none() {
                        break;
                    }
                    let Some(engine) = weak.upgrade() else {
                        break;
                    };
                    let _ = engine.load(&key_owned).await;
                }
            })
            .abort_handle();
            self.watchers
                .lock()
                .expect("starlark engine watcher lock")
                .insert(key.to_string(), handle);
            self.clear_last_error();
            Ok(())
        })
    }

    fn stop_watch(&self, key: &str) -> Result<(), ScriptError> {
        let handle = self
            .watchers
            .lock()
            .expect("starlark engine watcher lock")
            .remove(key);
        if let Some(handle) = handle {
            handle.abort();
        }
        Ok(())
    }
}

/// Builds an engine, arming the weak self-reference the watch tasks
/// need. [`register`] installs it in the factory registry under
/// [`NAME`].
pub fn factory() -> Result<SharedEngine, ScriptError> {
    let engine = Arc::new(StarlarkEngine::new());
    *engine.weak.lock().expect("starlark engine weak lock") = Arc::downgrade(&engine);
    Ok(engine)
}

/// Installs the engine factory in the registry under [`NAME`]. Call
/// once at startup.
pub fn register() {
    let factory_fn: rushwind_script::EngineFactory = Arc::new(factory);
    let _ = register_factory(NAME, factory_fn);
}

#[cfg(test)]
mod tests;
