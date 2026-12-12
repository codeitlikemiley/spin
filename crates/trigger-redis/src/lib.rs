use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Context;
use futures::{StreamExt, TryFutureExt};
use redis::{Client, Msg};
use serde::Deserialize;
use spin_factor_variables::VariablesFactor;
use spin_factors::RuntimeFactors;
use spin_trigger::{App, Trigger, TriggerApp, cli::NoCliArgs};
use spin_world::exports::fermyon::spin::inbound_redis as v1;
use spin_world::exports::spin::redis::inbound_redis as v3;
use tokio::{
    sync::{Mutex, Semaphore, mpsc},
    task::JoinSet,
};
use tracing::{Level, instrument};

const MAX_CONCURRENCY_ENV: &str = "SPIN_REDIS_MAX_CONCURRENCY";
const MAX_INSTANCE_COUNT_ENV: &str = "SPIN_MAX_INSTANCE_COUNT";
const MAX_INSTANCE_REUSE_COUNT_ENV: &str = "SPIN_REDIS_MAX_INSTANCE_REUSE_COUNT";
const MAX_IDLE_ACTORS_ENV: &str = "SPIN_REDIS_MAX_IDLE_ACTORS";
const ACTOR_IDLE_TIMEOUT_SECS_ENV: &str = "SPIN_REDIS_ACTOR_IDLE_TIMEOUT_SECS";
const WASMTIME_INSTANCE_COUNT_ENV: &str = "SPIN_WASMTIME_INSTANCE_COUNT";
const DEFAULT_POOL_INSTANCE_LIMIT: usize = 1_000;
const MIN_DEFAULT_CONCURRENCY: usize = 16;
const MAX_DEFAULT_CONCURRENCY: usize = 64;
/// Default number of messages a WASIp3 Redis actor may handle before it is retired.
/// Guest globals and linear memory persist across those messages; set
/// `SPIN_REDIS_MAX_INSTANCE_REUSE_COUNT=1` to restore a fresh instance per message.
const DEFAULT_REDIS_INSTANCE_REUSE_COUNT: usize = 128;
const DEFAULT_MAX_IDLE_ACTORS: usize = MAX_DEFAULT_CONCURRENCY;
const DEFAULT_ACTOR_IDLE_TIMEOUT_SECS: u64 = 60;

fn default_max_concurrency() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .saturating_mul(4)
        .clamp(MIN_DEFAULT_CONCURRENCY, MAX_DEFAULT_CONCURRENCY)
}

fn parse_positive_usize(val: Option<&str>, env_name: &str, fallback: usize) -> usize {
    match val {
        Some(raw) => match raw.trim().parse::<usize>() {
            Ok(n) if n > 0 => n,
            _ => {
                tracing::warn!("Ignoring invalid {env_name}={raw:?}; using default {fallback}");
                fallback
            }
        },
        None => fallback,
    }
}

fn parse_max_concurrency(
    concurrency_val: Option<&str>,
    wasmtime_instance_count: Option<&str>,
    max_instance_count: Option<&str>,
) -> usize {
    let requested = parse_positive_usize(
        concurrency_val,
        MAX_CONCURRENCY_ENV,
        default_max_concurrency(),
    );
    let base_pool_limit = parse_positive_usize(
        max_instance_count,
        MAX_INSTANCE_COUNT_ENV,
        DEFAULT_POOL_INSTANCE_LIMIT,
    );
    let pool_limit = parse_positive_usize(
        wasmtime_instance_count,
        WASMTIME_INSTANCE_COUNT_ENV,
        base_pool_limit,
    );
    requested
        .min(pool_limit)
        .min(Semaphore::MAX_PERMITS.min(u32::MAX as usize))
        .max(1)
}

fn parse_max_instance_reuse_count(value: Option<&str>) -> usize {
    parse_positive_usize(
        value,
        MAX_INSTANCE_REUSE_COUNT_ENV,
        DEFAULT_REDIS_INSTANCE_REUSE_COUNT,
    )
}

fn max_instance_reuse_count() -> usize {
    parse_max_instance_reuse_count(std::env::var(MAX_INSTANCE_REUSE_COUNT_ENV).ok().as_deref())
}

fn max_idle_actors() -> usize {
    parse_positive_usize(
        std::env::var(MAX_IDLE_ACTORS_ENV).ok().as_deref(),
        MAX_IDLE_ACTORS_ENV,
        DEFAULT_MAX_IDLE_ACTORS,
    )
}

fn actor_idle_timeout() -> Duration {
    Duration::from_secs(parse_positive_usize(
        std::env::var(ACTOR_IDLE_TIMEOUT_SECS_ENV).ok().as_deref(),
        ACTOR_IDLE_TIMEOUT_SECS_ENV,
        DEFAULT_ACTOR_IDLE_TIMEOUT_SECS as usize,
    ) as u64)
}

fn use_v3_actor_pool(instance_reuse_count: usize, is_v3: bool) -> bool {
    instance_reuse_count > 1 && is_v3
}

fn reusable_actor_result(result: &anyhow::Result<()>, uses: usize, max_reuse_count: usize) -> bool {
    result.is_ok() && uses < max_reuse_count
}

fn max_concurrency() -> usize {
    let concurrency_val = std::env::var(MAX_CONCURRENCY_ENV).ok();
    let wasmtime_instance_count = std::env::var(WASMTIME_INSTANCE_COUNT_ENV).ok();
    let max_instance_count = std::env::var(MAX_INSTANCE_COUNT_ENV).ok();
    parse_max_concurrency(
        concurrency_val.as_deref(),
        wasmtime_instance_count.as_deref(),
        max_instance_count.as_deref(),
    )
}

/// Redis trigger.
///
/// WASIp3 Redis actors are reused for up to `SPIN_REDIS_MAX_INSTANCE_REUSE_COUNT`
/// messages (default 128), so guest globals and linear memory persist across
/// those messages. Set it to `1` for a fresh instance per message. Idle actors
/// are bounded by `SPIN_REDIS_MAX_IDLE_ACTORS` (default 64) and are discarded
/// after `SPIN_REDIS_ACTOR_IDLE_TIMEOUT_SECS` seconds (default 60).
pub struct RedisTrigger;

/// Redis trigger metadata.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct TriggerMetadata {
    address: String,
}

/// Redis trigger configuration.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct TriggerConfig {
    /// Component ID to invoke
    component: String,
    /// Channel to subscribe to
    channel: String,
    /// Optionally override address for trigger
    address: Option<String>,
}

impl<F: RuntimeFactors> Trigger<F> for RedisTrigger {
    const TYPE: &'static str = "redis";

    type CliArgs = NoCliArgs;

    type InstanceState = ();

    fn new(_cli_args: Self::CliArgs, _app: &App) -> anyhow::Result<Self> {
        Ok(Self)
    }

    async fn run(self, trigger_app: spin_trigger::TriggerApp<Self, F>) -> anyhow::Result<()> {
        let app_variables = trigger_app
            .configured_app()
            .app_state::<VariablesFactor>()
            .context("RedisTrigger depends on VariablesFactor")?;

        let app = trigger_app.app();
        let trigger_type = <Self as Trigger<F>>::TYPE;
        let metadata = app
            .get_trigger_metadata::<TriggerMetadata>(trigger_type)?
            .unwrap_or_default();
        let default_address_expr = &metadata.address;
        let default_address = app_variables
            .resolve_expression(default_address_expr.clone())
            .await
            .with_context(|| {
                format!("failed to resolve redis trigger default address {default_address_expr:?}")
            })?;

        // Maps <server address> -> <channel> -> <component IDs>
        let mut server_channel_components: HashMap<String, ChannelComponents> = HashMap::new();

        // Resolve trigger configs before starting any subscribers
        for (_, config) in app
            .trigger_configs::<TriggerConfig>(trigger_type)?
            .into_iter()
            .collect::<Vec<_>>()
        {
            let component_id = config.component;

            let address_expr = config.address.as_ref().unwrap_or(&default_address);
            let address = app_variables
                .resolve_expression(address_expr.clone())
                .await
                .with_context(|| {
                    format!(
                        "failed to resolve redis trigger address {address_expr:?} for component {component_id}"
                    )
                })?;

            let channel_expr = &config.channel;
            let channel = app_variables
                .resolve_expression(channel_expr.clone())
                .await
                .with_context(|| {
                    format!(
                        "failed to resolve redis trigger channel {channel_expr:?} for component {component_id}"
                    )
                })?;

            server_channel_components
                .entry(address)
                .or_default()
                .entry(channel)
                .or_default()
                .push(component_id);
        }

        // Start subscriber(s) sharing a single instance-concurrency budget so
        // concurrent bursts never exceed the Wasmtime pooling allocator limit.
        let trigger_app = Arc::new(trigger_app);
        let concurrency = max_concurrency();
        let semaphore = Arc::new(Semaphore::new(concurrency));
        let mut subscriber_tasks = Vec::new();
        for (address, channel_components) in server_channel_components {
            let subscriber = Subscriber::new(
                address,
                trigger_app.clone(),
                channel_components,
                concurrency,
                semaphore.clone(),
            )?;
            let task = tokio::spawn(subscriber.run_listener());
            subscriber_tasks.push(task);
        }

        // Wait for any task to complete
        let (res, _, _) = futures::future::select_all(subscriber_tasks).await;
        res?
    }
}

/// Maps <channel> -> <component IDs>
type ChannelComponents = HashMap<String, Vec<String>>;

/// Subscribes to channels from a single Redis server.
struct Subscriber<F: RuntimeFactors> {
    client: Client,
    trigger_app: Arc<TriggerApp<RedisTrigger, F>>,
    channel_components: ChannelComponents,
    handlers: HashMap<String, Arc<HandlerType>>,
    v3_pools: HashMap<String, Arc<V3ActorPool<F>>>,
    concurrency: usize,
    semaphore: Arc<Semaphore>,
}

impl<F: RuntimeFactors> Subscriber<F> {
    fn new(
        address: String,
        trigger_app: Arc<TriggerApp<RedisTrigger, F>>,
        channel_components: ChannelComponents,
        concurrency: usize,
        semaphore: Arc<Semaphore>,
    ) -> anyhow::Result<Self> {
        let client = Client::open(address)?;
        let mut handlers = HashMap::new();
        let mut v3_pools = HashMap::new();
        let instance_reuse_count = max_instance_reuse_count();
        for components in channel_components.values() {
            for component_id in components {
                if !handlers.contains_key(component_id) {
                    let pre = trigger_app.get_instance_pre(component_id)?;
                    let handler_type =
                        Arc::new(HandlerType::from_instance_pre(pre).with_context(|| {
                            format!(
                                "failed to resolve Redis handler for component {component_id:?}"
                            )
                        })?);
                    if use_v3_actor_pool(
                        instance_reuse_count,
                        matches!(&*handler_type, HandlerType::V3(_)),
                    ) {
                        v3_pools.insert(
                            component_id.clone(),
                            Arc::new(V3ActorPool::new(
                                trigger_app.clone(),
                                component_id.clone(),
                                handler_type.clone(),
                                instance_reuse_count,
                            )),
                        );
                    }
                    handlers.insert(component_id.clone(), handler_type);
                }
            }
        }
        Ok(Self {
            client,
            trigger_app,
            channel_components,
            handlers,
            v3_pools,
            concurrency,
            semaphore,
        })
    }

    async fn run_listener(self) -> anyhow::Result<()> {
        let server_addr = self.client.get_connection_info().addr().to_string();

        tracing::info!("Connecting to Redis server at {server_addr}");
        let mut pubsub = self
            .client
            .get_async_pubsub()
            .await
            .with_context(|| format!("Redis trigger failed to connect to {server_addr}"))?;

        println!("Active Channels on {server_addr}:");

        // Subscribe to channels
        for (channel, components) in &self.channel_components {
            tracing::info!("Subscribing to {channel:?} on {server_addr}");
            pubsub.subscribe(channel).await.with_context(|| {
                format!("Redis trigger failed to subscribe to channel {channel:?} on {server_addr}")
            })?;
            println!("\t{server_addr}/{channel}: [{}]", components.join(","));
        }

        let concurrency = self.concurrency;
        let mut message_stream = pubsub.on_message();

        if concurrency == 1 {
            while let Some(msg) = message_stream.next().await {
                let _permit = self
                    .semaphore
                    .acquire()
                    .await
                    .expect("concurrency semaphore is never closed");
                if let Err(err) = self.handle_message(msg, 1).await {
                    tracing::error!("Error handling message from {server_addr}: {err}");
                }
            }
            return Err(anyhow::anyhow!("disconnected from {server_addr}"));
        }

        let subscriber = Arc::new(self);
        let mut in_flight = JoinSet::new();

        while let Some(msg) = message_stream.next().await {
            while in_flight.try_join_next().is_some() {}
            let needed = subscriber
                .channel_components
                .get(msg.get_channel_name())
                .map_or(1, |c| c.len().max(1))
                .min(concurrency);
            let permit = subscriber
                .semaphore
                .clone()
                .acquire_many_owned(needed as u32)
                .await
                .expect("concurrency semaphore is never closed");
            let subscriber = Arc::clone(&subscriber);
            let server_addr = server_addr.clone();
            in_flight.spawn(async move {
                let _permit = permit;
                if let Err(err) = subscriber.handle_message(msg, needed).await {
                    tracing::error!("Error handling message from {server_addr}: {err}");
                }
            });
        }

        while in_flight.join_next().await.is_some() {}
        Err(anyhow::anyhow!("disconnected from {server_addr}"))
    }

    #[instrument(name = "spin_trigger_redis.handle_message", skip_all, err(level = Level::INFO), fields(
        otel.name = format!("{} receive", msg.get_channel_name()),
        otel.kind = "consumer",
        messaging.operation = "receive",
        messaging.system = "redis"
    ))]
    async fn handle_message(&self, msg: Msg, max_parallel_components: usize) -> anyhow::Result<()> {
        let server_addr = self.client.get_connection_info().addr();
        let channel = msg.get_channel_name();
        tracing::trace!(%server_addr, %channel, "Received message");

        let Some(component_ids) = self.channel_components.get(channel) else {
            anyhow::bail!("message from unexpected channel {channel:?}");
        };

        let chunk_size = max_parallel_components.max(1);
        for chunk in component_ids.chunks(chunk_size) {
            let dispatch_futures = chunk.iter().map(|component_id| {
                tracing::trace!("Executing Redis component {component_id}");
                self.dispatch_handler(&msg, component_id)
                    .inspect_err(move |err| {
                        tracing::info!("Component {component_id} handler failed: {err}");
                    })
            });
            futures::future::join_all(dispatch_futures).await;
        }

        Ok(())
    }

    async fn dispatch_handler(&self, msg: &Msg, component_id: &str) -> anyhow::Result<()> {
        spin_telemetry::metrics::counter!(
            spin.request_count = 1,
            trigger_type = "redis",
            app_id = self.trigger_app.app().id().to_string(),
            component_id = component_id.to_string()
        );

        let handler_type = self.handlers.get(component_id).with_context(|| {
            format!("no pre-resolved Redis handler for component {component_id:?}")
        })?;

        if matches!(&**handler_type, HandlerType::V3(_))
            && let Some(pool) = self.v3_pools.get(component_id)
        {
            return pool.dispatch(msg.get_payload_bytes().to_vec()).await;
        }

        let (instance, mut store) = self
            .trigger_app
            .prepare(component_id)?
            .instantiate(())
            .await?;

        match &**handler_type {
            HandlerType::V1(guest_indices) => {
                let guest = guest_indices.load(&mut store, &instance)?;

                let payload = msg.get_payload_bytes().to_vec();

                guest
                    .call_handle_message(&mut store, &payload)
                    .await?
                    .context("Redis handler returned an error")
            }
            HandlerType::V3(guest_indices) => {
                let guest = guest_indices.load(&mut store, &instance)?;

                let payload = msg.get_payload_bytes().to_vec();
                let res = std::pin::pin!(store.as_mut().run_concurrent(async |accessor| {
                    guest.call_handle_message(accessor, payload).await
                }))
                .await;

                res.map_err(|e| anyhow::anyhow!("{e}"))
                    .context("Redis handler returned an error (run_concurrent)")?
                    .map_err(|e| anyhow::anyhow!("{e}"))
                    .context("Redis handler returned an error")?
                    .context("Redis handler returned an error")
            }
        }
    }
}

type RedisJobResult = (anyhow::Result<()>, bool);

struct V3Actor {
    tx: mpsc::Sender<Vec<u8>>,
    result_rx: mpsc::Receiver<RedisJobResult>,
    idle_since: Option<Instant>,
}

struct IdleV3Actors {
    actors: Vec<V3Actor>,
    capacity: usize,
    idle_timeout: Duration,
}

impl IdleV3Actors {
    fn new(capacity: usize, idle_timeout: Duration) -> Self {
        Self {
            actors: Vec::new(),
            capacity,
            idle_timeout,
        }
    }

    fn checkout(&mut self) -> Option<V3Actor> {
        while let Some(mut actor) = self.actors.pop() {
            let idle_for = actor.idle_since.map(|since| since.elapsed());
            if idle_for.is_none_or(|idle_for| idle_for < self.idle_timeout) {
                actor.idle_since = None;
                return Some(actor);
            }
        }
        None
    }

    fn checkin(&mut self, mut actor: V3Actor) {
        if self.actors.len() >= self.capacity {
            return;
        }
        actor.idle_since = Some(Instant::now());
        self.actors.push(actor);
    }
}

struct V3ActorPool<F: RuntimeFactors> {
    trigger_app: Arc<TriggerApp<RedisTrigger, F>>,
    component_id: String,
    handler_type: Arc<HandlerType>,
    max_reuse_count: usize,
    idle: Mutex<IdleV3Actors>,
}

impl<F: RuntimeFactors> V3ActorPool<F> {
    fn new(
        trigger_app: Arc<TriggerApp<RedisTrigger, F>>,
        component_id: String,
        handler_type: Arc<HandlerType>,
        max_reuse_count: usize,
    ) -> Self {
        Self {
            trigger_app,
            component_id,
            handler_type,
            max_reuse_count,
            idle: Mutex::new(IdleV3Actors::new(max_idle_actors(), actor_idle_timeout())),
        }
    }

    async fn checkout(self: &Arc<Self>) -> V3Actor {
        if let Some(actor) = self.idle.lock().await.checkout() {
            return actor;
        }

        let (tx, rx) = mpsc::channel(1);
        let (result_tx, result_rx) = mpsc::channel(1);
        tokio::spawn(run_v3_actor(
            self.trigger_app.clone(),
            self.component_id.clone(),
            self.handler_type.clone(),
            self.max_reuse_count,
            rx,
            result_tx,
        ));
        V3Actor {
            tx,
            result_rx,
            idle_since: None,
        }
    }

    async fn checkin(&self, actor: V3Actor) {
        self.idle.lock().await.checkin(actor);
    }

    async fn dispatch(self: &Arc<Self>, payload: Vec<u8>) -> anyhow::Result<()> {
        let mut actor = self.checkout().await;
        if actor.tx.send(payload).await.is_err() {
            anyhow::bail!("Redis actor stopped before receiving message");
        }
        let (result, reusable) = actor
            .result_rx
            .recv()
            .await
            .ok_or_else(|| anyhow::anyhow!("Redis actor stopped while handling message"))?;
        if reusable && result.is_ok() {
            self.checkin(actor).await;
        }
        result
    }
}

async fn fail_v3_actor_start(
    mut rx: mpsc::Receiver<Vec<u8>>,
    result_tx: mpsc::Sender<RedisJobResult>,
    error: anyhow::Error,
) {
    if rx.recv().await.is_some() {
        let _ = result_tx.send((Err(error), false)).await;
    }
}

async fn run_v3_actor<F: RuntimeFactors>(
    trigger_app: Arc<TriggerApp<RedisTrigger, F>>,
    component_id: String,
    handler_type: Arc<HandlerType>,
    max_reuse_count: usize,
    mut rx: mpsc::Receiver<Vec<u8>>,
    result_tx: mpsc::Sender<RedisJobResult>,
) {
    let HandlerType::V3(guest_indices) = &*handler_type else {
        return;
    };

    let builder = match trigger_app.prepare(&component_id) {
        Ok(builder) => builder,
        Err(e) => {
            let error = anyhow::anyhow!("failed to prepare Redis actor {component_id}: {e}");
            tracing::error!(%error);
            fail_v3_actor_start(rx, result_tx, error).await;
            return;
        }
    };
    let (instance, mut store) = match builder.instantiate(()).await {
        Ok(instantiated) => instantiated,
        Err(e) => {
            let error = anyhow::anyhow!("failed to instantiate Redis actor {component_id}: {e}");
            tracing::error!(%error);
            fail_v3_actor_start(rx, result_tx, error).await;
            return;
        }
    };
    let guest = match guest_indices.load(&mut store, &instance) {
        Ok(guest) => guest,
        Err(e) => {
            let error = anyhow::anyhow!("failed to load Redis actor guest {component_id}: {e}");
            tracing::error!(%error);
            fail_v3_actor_start(rx, result_tx, error).await;
            return;
        }
    };

    let mut uses = 0usize;
    let _ = std::pin::pin!(store.as_mut().run_concurrent(async |accessor| {
        while let Some(payload) = rx.recv().await {
            uses += 1;
            let call = guest.call_handle_message(accessor, payload).await;
            let result = match call {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(anyhow::anyhow!("Redis handler returned an error: {e:?}")),
                Err(e) => Err(anyhow::anyhow!("Redis handler call failed: {e}")),
            };
            let reusable = reusable_actor_result(&result, uses, max_reuse_count);
            let _ = result_tx.send((result, reusable)).await;
            if !reusable {
                break;
            }
        }
    }))
    .await;
}

/// The type of Redis handler export used by a component.
pub enum HandlerType /*<S: HandlerState>*/ {
    V1(v1::GuestIndices),
    V3(v3::GuestIndices),
}

impl HandlerType {
    /// Determine the handler type from the exports of a component.
    pub fn from_instance_pre<T: 'static>(
        pre: &spin_factors::wasmtime::component::InstancePre<T>, /*, handler_state: S*/
    ) -> anyhow::Result<Self> {
        let mut candidates = Vec::new();
        if let Ok(indices) = v1::GuestIndices::new(pre) {
            candidates.push(HandlerType::V1(indices));
        }
        if let Ok(indices) = v3::GuestIndices::new(pre) {
            candidates.push(HandlerType::V3(indices));
        }

        match candidates.len() {
            0 => anyhow::bail!("component does not export a Redis interface"),
            1 => Ok(candidates.pop().unwrap()),
            _ => anyhow::bail!("component exports multiple Redis interfaces"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_max_concurrency_defaults_and_overrides() {
        let default = default_max_concurrency();
        assert!((MIN_DEFAULT_CONCURRENCY..=MAX_DEFAULT_CONCURRENCY).contains(&default));
        assert_eq!(parse_max_concurrency(None, None, None), default);
        assert_eq!(parse_max_concurrency(Some("1"), None, None), 1);
        assert_eq!(parse_max_concurrency(Some(" 32 "), None, None), 32);
        assert_eq!(parse_max_concurrency(Some("0"), None, None), default);
        assert_eq!(parse_max_concurrency(Some("-4"), None, None), default);
        assert_eq!(
            parse_max_concurrency(Some("not-a-number"), None, None),
            default
        );
    }

    #[test]
    fn parse_max_concurrency_clamps_to_pool_instance_limits() {
        assert_eq!(parse_max_concurrency(Some("64"), None, Some("8")), 8);
        assert_eq!(parse_max_concurrency(Some("64"), Some("4"), Some("16")), 4);
        assert_eq!(parse_max_concurrency(None, Some("2"), None), 2);
        assert_eq!(parse_max_concurrency(Some("64"), Some("1"), None), 1);
        assert_eq!(parse_max_concurrency(Some("8"), Some("32"), Some("16")), 8);
    }

    #[test]
    fn parse_max_instance_reuse_count_defaults_and_overrides() {
        assert_eq!(parse_max_instance_reuse_count(None), 128);
        assert_eq!(parse_max_instance_reuse_count(Some("1")), 1);
        assert_eq!(parse_max_instance_reuse_count(Some(" 32 ")), 32);
        assert_eq!(parse_max_instance_reuse_count(Some("0")), 128);
        assert_eq!(parse_max_instance_reuse_count(Some("invalid")), 128);
    }

    #[test]
    fn max_instance_reuse_count_uses_default_and_environment_override() {
        static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _guard = ENV_LOCK.lock().unwrap();
        // SAFETY: this test is the only test in the crate that mutates this
        // variable, and the lock serializes repeated test invocations.
        unsafe {
            std::env::remove_var(MAX_INSTANCE_REUSE_COUNT_ENV);
        }
        assert_eq!(max_instance_reuse_count(), 128);
        // SAFETY: same as above.
        unsafe {
            std::env::set_var(MAX_INSTANCE_REUSE_COUNT_ENV, "1");
        }
        assert_eq!(max_instance_reuse_count(), 1);
        // SAFETY: same as above.
        unsafe {
            std::env::remove_var(MAX_INSTANCE_REUSE_COUNT_ENV);
        }
    }

    #[test]
    fn v3_actor_pool_only_created_for_reusable_v3_handlers() {
        assert!(use_v3_actor_pool(2, true));
        assert!(use_v3_actor_pool(128, true));
        assert!(!use_v3_actor_pool(1, true));
        assert!(!use_v3_actor_pool(128, false));
    }

    #[test]
    fn actor_reuse_retires_at_limit_and_after_error() {
        let ok: anyhow::Result<()> = Ok(());
        assert!(reusable_actor_result(&ok, 1, 128));
        assert!(reusable_actor_result(&ok, 127, 128));
        assert!(!reusable_actor_result(&ok, 128, 128));

        let err: anyhow::Result<()> = Err(anyhow::anyhow!("handler failed"));
        assert!(!reusable_actor_result(&err, 1, 128));
    }

    fn dummy_actor() -> V3Actor {
        let (tx, _rx) = mpsc::channel(1);
        let (_result_tx, result_rx) = mpsc::channel(1);
        V3Actor {
            tx,
            result_rx,
            idle_since: None,
        }
    }

    #[test]
    fn idle_actor_list_is_capped() {
        let mut idle = IdleV3Actors::new(1, Duration::from_secs(60));
        idle.checkin(dummy_actor());
        idle.checkin(dummy_actor());
        assert_eq!(idle.actors.len(), 1);
        assert!(idle.checkout().is_some());
        assert!(idle.checkout().is_none());
    }

    #[test]
    fn idle_actor_list_evicts_expired_actors() {
        let mut idle = IdleV3Actors::new(4, Duration::from_secs(60));
        idle.checkin(dummy_actor());
        idle.actors[0].idle_since = Some(Instant::now() - Duration::from_secs(120));
        assert!(idle.checkout().is_none());
        assert!(idle.actors.is_empty());
    }

    #[tokio::test]
    async fn actor_start_failure_returns_cause_to_dispatcher() {
        let (tx, rx) = mpsc::channel(1);
        let (result_tx, mut result_rx) = mpsc::channel(1);
        tx.send(vec![1, 2, 3]).await.unwrap();

        fail_v3_actor_start(rx, result_tx, anyhow::anyhow!("missing test import")).await;

        let (result, reusable) = result_rx.recv().await.unwrap();
        assert!(!reusable);
        let error = result.unwrap_err();
        assert!(error.to_string().contains("missing test import"));
    }
}
