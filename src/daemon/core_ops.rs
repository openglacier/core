//! Core, Fabric, LLM, Agent, Mail and database administration requests.
#![cfg_attr(rustfmt, rustfmt_skip)]

use super::*;
use super::serve::{diverged, ensure_operation_resource_authorized, failed, reply, require_identity, routing_error, Handled, Stop};

pub(super) fn handle_core_operation(writer: &mut Writer, settings: &ConnectionSettings, engine: Option<&Engine>, authentication: &ConnectionAuth, operation: RoutedOperation) -> Handled {
    match operation {
        RoutedOperation::CoreHealth(Routed { id, .. }) => {
            reply(writer, id, serde_json::json!({ "healthy": true, "version": PROTOCOL_VERSION, "authRequired": settings.authorization_mode.is_enforced(), "classicAuthEnabled": settings.classic_auth_enabled, "allowPublic": settings.allow_public, "classicAuthEmail": settings.classic_auth_enabled && settings.classic_auth_email, "passwordReset": settings.password_reset_available(), "capabilities": settings.service_capabilities.names(), "publishedCapabilities": settings.published_capabilities.names(), "compiledCapabilities": ServiceCapabilities::compiled().names(), "buildFeatures": build_profile::feature_names(), }))?;
        }
        RoutedOperation::CoreDiscover(Routed { id, .. }) => {
            // Public hello: the Core options a client needs before choosing its entry flow.
            reply(writer, id, serde_json::json!({ "version": PROTOCOL_VERSION, "authRequired": settings.authorization_mode.is_enforced(), "enrollmentMode": settings.enrollment_mode.as_str(), "classicAuthEnabled": settings.classic_auth_enabled, "allowPublic": settings.allow_public, "classicAuthEmail": settings.classic_auth_enabled && settings.classic_auth_email, "passwordReset": settings.password_reset_available(), "capabilities": settings.service_capabilities.names(), "publishedCapabilities": settings.published_capabilities.names(), }))?;
        }
        RoutedOperation::CoreOperations(Routed { id, .. }) => {
            let operations = OPERATION_CATALOG
                .iter()
                .filter(|operation| operation.kind.is_compiled() && settings.service_capabilities.contains_all(operation.kind.required_capabilities()))
                .map(|operation| serde_json::json!({
                    "name": operation.name,
                    "capability": operation.kind.provider_capability().map(ServiceCapability::as_str),
                    "access": operation.access.as_str(),
                    "transport": operation.transport.as_str(),
                    "connection": operation.connection.as_str(),
                }))
                .collect::<Vec<_>>();
            reply(writer, id, serde_json::json!({ "operations": operations }))?;
        }
        RoutedOperation::NodeStatus(Routed { id, .. }) => {
            let state = *lock_unpoisoned(&settings.gateway_state);
            reply(writer, id, serde_json::json!({ "upstream": settings.upstream.as_deref(), "state": state, "capabilities": settings.service_capabilities.names(), "publishedCapabilities": settings.published_capabilities.names(), "compiledCapabilities": ServiceCapabilities::compiled().names(), "buildFeatures": build_profile::feature_names(), }))?;
        }
        RoutedOperation::Ping(Routed { id, .. }) => {
            reply(writer, id, serde_json::json!({ "data": "pong", "version": PROTOCOL_VERSION, }))?;
        }
        #[cfg(feature = "db-engine")]
        operation @ (RoutedOperation::FabricResourceList(_) | RoutedOperation::FabricResourceSet(_) | RoutedOperation::FabricResourceRemove(_)) =>
            return handle_fabric_resource_operation(writer, settings, engine.expect("database-backed operation routed without db-engine"), authentication, operation),
        other => return Err(routing_error(other.id(), "core operation routed without its compiled implementation").into()),
    }
    Ok(())
}

#[cfg(feature = "db-engine")]
fn handle_fabric_resource_operation(writer: &mut Writer, settings: &ConnectionSettings, engine: &Engine, authentication: &ConnectionAuth, operation: RoutedOperation) -> Handled {
    let cx = Cx { engine, id: operation.id() };
    let principal = &authentication.principal;
    let (id, assignments, capability) = match operation {
        RoutedOperation::FabricResourceList(Routed { id, .. }) => {
            require_identity(principal, id, "an authenticated identity is required to inspect Fabric defaults")?;
            let assignments = load_fabric_defaults(cx)?;
            let eligible_devices = active_devices_for_assignments(cx, &assignments);
            let can_manage = !settings.authorization_mode.is_enforced()
                || authorize_connection(engine, principal, AuthorizationAction::FabricManage, "_fabric_resources");
            reply(writer, id, serde_json::json!({
                "fabricId": FABRIC_DEFAULTS_ID,
                "assignments": assignments,
                "eligibleDevices": eligible_devices,
                "canManage": can_manage,
            }))?;
            return Ok(());
        }
        RoutedOperation::FabricResourceSet(Routed { id, input: FabricResourceSetInput { identity_id: node_identity_id, device_id: node_device_id, capability, role, service_role, storage_role } }) => {
            let assigned_by = require_identity(principal, id, "an authenticated identity is required to manage Fabric defaults")?;
            if !valid_resource_capability(&capability) {
                reject!(id, "fabric.resource.invalid_capability", "invalid resource capability");
            }
            if capability == "auth" {
                reject!(id, "fabric.resource.auth_reserved", "auth authorities are managed by Fabric trust and cannot be configured as a resource default");
            }
            let _node_device = load_device_credential(cx, &node_identity_id, &node_device_id)?;
            let current = load_fabric_defaults(cx)?;
            let assignments = upsert_resource_assignment(
                current, assigned_by, &node_identity_id, &node_device_id, &capability,
                role.as_deref(), service_role.as_deref(), storage_role.as_deref(),
            ).map_err(|error| super::serve::request_error(id, format!("fabric.{}", error.code), error.message))?;
            (id, assignments, capability)
        }
        RoutedOperation::FabricResourceRemove(Routed { id, input: FabricResourceRemoveInput { identity_id: node_identity_id, device_id: node_device_id, capability } }) => {
            require_identity(principal, id, "an authenticated identity is required to manage Fabric defaults")?;
            if capability == "auth" {
                reject!(id, "fabric.resource.auth_reserved", "auth authorities are managed by Fabric trust and cannot be configured as a resource default");
            }
            let current = load_fabric_defaults(cx)?;
            (id, remove_resource_assignment(current, &node_identity_id, &node_device_id, &capability), capability)
        }
        other => return diverged(other.id()),
    };
    save_fabric_defaults(cx, &assignments)?;
    publish_durable_event(engine, Audience::Global, "fabric.resources.updated", serde_json::json!({"fabricId": FABRIC_DEFAULTS_ID, "capability": capability}));
    Ok(reply(writer, id, serde_json::json!({ "fabricId": FABRIC_DEFAULTS_ID, "assignments": assignments }))?)
}

/// Streams `result` to its end: the terminal frame, or the error of a failed run.
/// A write failure met while streaming wins over the run's own outcome.
#[cfg(any(feature = "llm", feature = "agent"))]
fn finish_stream<T, E: fmt::Display>(writer: &mut Writer, id: RequestId, stream_error: Option<ConnectionError>, result: Result<T, E>, code: impl FnOnce(&E) -> String, complete: impl FnOnce(T) -> JsonValue) -> Handled {
    if let Some(error) = stream_error { return Err(error.into()); }
    let response = match result {
        Ok(value) => StreamResponse::complete(id, Some(complete(value))),
        Err(error) => StreamResponse::error(Some(id), WireError::new(code(&error), error.to_string())),
    };
    Ok(write_stream_response(writer, &response)?)
}

/// Writes one partial frame from inside a streaming callback, keeping the first failure.
#[cfg(any(feature = "llm", feature = "agent"))]
fn stream_partial(writer: &mut Writer, id: RequestId, partial: JsonValue, stream_error: &mut Option<ConnectionError>) -> bool {
    match write_stream_response(writer, &StreamResponse::partial(id, partial)) {
        Ok(()) => true,
        Err(error) => {
            *stream_error = Some(error);
            false
        }
    }
}

#[cfg(feature = "llm")]
pub(super) fn handle_llm_operation(writer: &mut Writer, settings: &ConnectionSettings, authentication: &ConnectionAuth, delegation: Option<&GatewayDelegation>, operation: RoutedOperation) -> Handled {
    let service = settings.llm_service.as_ref()
        .expect("llm operation routed without an enabled llm provider");
    match operation {
        RoutedOperation::LlmStatus(Routed { id, .. }) => {
            reply(writer, id, serde_json::to_value(service.status()).expect("llm status serializes"))?;
        }
        RoutedOperation::LlmGenerate(Routed { id, input }) => {
            super::activity::note_fields(|| serde_json::json!({"model": service.status().model}));
            let owner = llm_run_owner(authentication, delegation);
            let mut run = match service.schedule(owner, input.background) {
                Ok(run) => run,
                Err(error) => {
                    write_stream_response(writer, &StreamResponse::error(Some(id), WireError::new(error.code(), error.to_string())))?;
                    return Ok(());
                }
            };
            let run_id = run.run_id;
            write_stream_response(writer, &StreamResponse::partial(id, serde_json::json!({
                "type": "run",
                "runId": run_id,
                "state": run.initial_state(),
            })))?;
            let mut stream_error = None;
            let result = service.generate(&mut run, &input, |event| {
                let partial = match event {
                    LlmGenerationEvent::Draft(text) => serde_json::json!({"type": "draft", "runId": run_id, "text": text}),
                    LlmGenerationEvent::Text(text) => serde_json::json!({
                        "type":"token",
                        "runId":run_id,
                        "text":text
                    }),
                    LlmGenerationEvent::ToolCall { id: tool_call_id, name, arguments } => serde_json::json!({
                        "type":"toolCall",
                        "runId":run_id,
                        "id":tool_call_id,
                        "name":name,
                        "arguments":arguments
                    }),
                };
                stream_partial(writer, id, partial, &mut stream_error)
            });
            return finish_stream(writer, id, stream_error, result, |error| error.code().to_owned(), |statistics| serde_json::json!({
                "runId": run_id,
                "promptTokens": statistics.prompt_tokens,
                "cachedPromptTokens": statistics.cached_prompt_tokens,
                "completionTokens": statistics.completion_tokens,
                "elapsedMs": statistics.elapsed_ms,
                "finishReason": statistics.finish_reason,
                "draftTokens": statistics.draft_tokens,
                "acceptedDraftTokens": statistics.accepted_tokens,
            }));
        }
        RoutedOperation::LlmEmbed(Routed { id, input }) => {
            let owner = llm_run_owner(authentication, delegation);
            let result = service.schedule(owner, false).and_then(|mut run| service.embed(&mut run, &input.input, input.normalize));
            super::activity::note_fields(|| serde_json::json!({"model": service.status().model, "promptTokens": result.as_ref().ok().map(|embeddings| embeddings.prompt_tokens)}));
            match result {
                Ok(embeddings) => reply(writer, id, serde_json::json!({
                    "model": service.status().model,
                    "dimensions": embeddings.vectors.first().map_or(0, Vec::len),
                    "embeddings": embeddings.vectors,
                    "promptTokens": embeddings.prompt_tokens,
                    "elapsedMs": embeddings.elapsed_ms,
                }))?,
                Err(error) => write_stream_response(writer, &StreamResponse::error(Some(id), WireError::new(error.code(), error.to_string())))?,
            }
        }
        RoutedOperation::LlmCancel(Routed { id, input }) => {
            let owner = llm_run_owner(authentication, delegation);
            let cancelled = service.cancel(input.run_id, &owner);
            reply(writer, id, serde_json::json!({
                "runId": input.run_id,
                "cancelled": cancelled,
            }))?;
        }
        other => return diverged(other.id()),
    }
    Ok(())
}

#[cfg(feature = "agent")]
pub(super) fn handle_agent_operation(writer: &mut Writer, settings: &ConnectionSettings, engine: Option<&Engine>, authentication: &ConnectionAuth, delegation: Option<&GatewayDelegation>, operation: RoutedOperation) -> Handled {
    let service = settings.agent_service.as_ref()
        .expect("agent operation routed without an enabled agent provider");
    let (id, input) = match operation {
        RoutedOperation::AgentStatus(Routed { id, .. }) => {
            return Ok(reply(writer, id, serde_json::to_value(service.status()).expect("agent status serializes"))?);
        }
        RoutedOperation::AgentRun(Routed { id, input }) => (id, AgentWork::Run(input)),
        RoutedOperation::AgentApp(Routed { id, input }) => (id, AgentWork::App(input)),
        other => return diverged(other.id()),
    };
    let requested = match &input { AgentWork::Run(input) => &input.context, AgentWork::App(input) => &input.context };
    let execution_context = if let Some(delegated) = delegation {
        if delegated.capability != "agent"
            || delegated.place_id.as_deref() != Some(requested.place_id.as_str())
            || delegated.app_instance_id.as_deref() != requested.app_instance_id.as_deref()
        {
            reject!(id, "agent.context_mismatch", "agent.run context does not match the Gateway delegation");
        }
        let Some(place_role) = delegated.place_role else {
            reject!(id, "agent.context_missing_role", "agent.run requires a delegated Place role");
        };
        ExecutionContext {
            principal: delegated.principal.clone(),
            place_id: requested.place_id.clone(),
            app_instance_id: requested.app_instance_id.clone(),
            access: PlaceAccess::Role(place_role),
            filters: delegated.filters.clone(),
        }
    } else {
        let Some(engine) = engine else {
            reject!(id, "agent.context_unavailable", "standalone agent.run requires a local database engine to validate its execution context");
        };
        resolve_query_execution_context(Cx { engine, id }, &authentication.principal, requested.clone())?
    };

    let mut invoker = if let Some(delegated) = delegation {
        let Some(token) = delegated.token.as_deref() else {
            reject!(id, "agent.gateway_delegation_missing", "Gateway did not provide an Agent sub-call delegation token");
        };
        #[cfg(feature = "fabric")]
        match DelegatedAgentInvoker::new(LocalAgentInvoker { settings, engine, context: &execution_context, owner: agent_owner(&execution_context.principal, &execution_context) }, delegated.local, token) {
            Ok(invoker) => OgdAgentInvoker::Delegated(Box::new(invoker)),
            Err(error) => {
                write_stream_response(writer, &StreamResponse::error(Some(id), WireError::new(error.code(), error.to_string())))?;
                return Ok(());
            }
        }
        #[cfg(not(feature = "fabric"))]
        return Err(routing_error(id, "Gateway-delegated agent.run requires the fabric feature").into());
    } else {
        OgdAgentInvoker::Local(LocalAgentInvoker { settings, engine, context: &execution_context, owner: agent_owner(&authentication.principal, &execution_context) })
    };

    write_stream_response(writer, &StreamResponse::partial(id, serde_json::json!({
        "type":"run",
        "state":"running",
        "stateless":true,
    })))?;
    let mut stream_error = None;
    // The model of a Place is kept per reader: what place.schema shows depends on who asks.
    let reader = delegation.map_or_else(|| format!("{:?}", authentication.principal), |delegated| format!("{:?}|{:?}", delegated.principal, delegated.place_role));
    match input {
        AgentWork::Run(input) => {
            let result = service.run_in(&input, Some(&reader), &mut invoker, |event| stream_partial(writer, id, event, &mut stream_error));
            finish_stream(writer, id, stream_error, result, |error| error.code().to_owned(), |statistics| serde_json::to_value(statistics).expect("agent statistics serialize"))
        }
        AgentWork::App(input) => {
            let result = crate::service::generate::run(&input, &reader, &mut invoker, |event| stream_partial(writer, id, event, &mut stream_error));
            finish_stream(writer, id, stream_error, result, |error| error.code().to_owned(), |result| result)
        }
    }
}

#[cfg(feature = "agent")]
enum AgentWork { Run(crate::operation::AgentRunInput), App(crate::operation::AgentAppInput) }

#[cfg(feature = "database")]
pub(super) fn handle_database_operation(writer: &mut Writer, settings: &ConnectionSettings, engine: &Engine, authentication: &ConnectionAuth, delegation: Option<&GatewayDelegation>, operation: RoutedOperation) -> Handled {
    let cx = Cx { engine, id: operation.id() };
    match operation {
        RoutedOperation::QueryStages(Routed { id, .. }) => {
            use crate::query::{Arguments, Effect, Flow, STAGE_CATALOG};
            let stages = STAGE_CATALOG.iter().map(|entry| serde_json::json!({
                "name": entry.name,
                "aliases": entry.aliases,
                "simple": entry.simple.map(Arguments::as_str),
                "compound": entry.compound.map(Arguments::as_str),
                "placement": entry.placement.as_str(),
                "terminal": entry.is_terminal(),
                "writes": entry.effect == Effect::Write,
                "blocking": entry.flow == Flow::GovernedBlocking,
                "summary": entry.summary,
            })).collect::<Vec<_>>();
            reply(writer, id, serde_json::json!({ "stages": stages }))?;
        }
        RoutedOperation::CollectionsList(Routed { id, input: CollectionsListInput { stats, place_id, app_instance_id } }) => {
            if let Some(place_id) = place_id.as_deref() {
                let delegated = delegation.is_some_and(|value| {
                    value.capability == "database"
                        && value.place_id.as_deref() == Some(place_id)
                        && value.app_instance_id.as_deref() == app_instance_id.as_deref()
                });
                if !delegated {
                    resolve_query_execution_context(
                        cx,
                        &authentication.principal,
                        RequestedExecutionContext {
                            place_id: place_id.to_owned(),
                            app_instance_id: app_instance_id.clone(),
                            as_profile: None,
                            as_of: None,
                        },
                    )?;
                }
            } else {
                ensure_operation_resource_authorized(settings, cx, &authentication.principal, OperationKind::CollectionsList, "*")?;
            }

            let collections = list_storage_collections(
                engine, stats, place_id.as_deref(), app_instance_id.as_deref(),
            ).map_err(failed(id, "collections.failed"))?;
            reply(writer, id, serde_json::json!({"collections": collections}))?;
        }
        RoutedOperation::CollectionsDescribe(Routed { id, input: CollectionsDescribeInput { collection, place_id, app_instance_id } }) => {
            let requested = place_id.map(|place_id| RequestedExecutionContext { place_id, app_instance_id, ..RequestedExecutionContext::default() });
            let context = super::query_ops::execution_context(cx, &authentication.principal, delegation, requested)?;
            if context.is_none() {
                ensure_operation_resource_authorized(settings, cx, &authentication.principal, OperationKind::CollectionsDescribe, "*")?;
            }
            let scope = context.as_ref().map(ExecutionContext::scope);
            let (profile, stale) = crate::describe::describe(engine, scope.as_ref(), &collection).map_err(failed(id, "collections.describe_failed"))?;
            let profile = crate::describe::to_json(&profile, stale);
            reply(writer, id, match &context { Some(context) => super::place_ops::with_declared_fields(cx, &context.principal, &context.place_id, &collection, profile), None => profile })?;
        }
        RoutedOperation::PlaceLinks(Routed { id, input: PlaceLinksInput { place_id, app_instance_id, collections: only, from, to } }) => {
            let requested = RequestedExecutionContext { place_id: place_id.clone(), app_instance_id: app_instance_id.clone(), ..RequestedExecutionContext::default() };
            let context = super::query_ops::execution_context(cx, &authentication.principal, delegation, Some(requested))?;
            let input = PlaceLinksInput { place_id, app_instance_id, collections: only, from, to };
            reply(writer, id, super::place_ops::place_links_for(cx, context.as_ref(), &input)?)?;
        }
        RoutedOperation::StorageStats(Routed { id, .. }) => {
            let data = if let Some(storage) = settings.glacier_storage.as_ref() {
                serde_json::json!({
                    "backend": "glacier",
                    "store": storage.stats().unwrap_or_default(),
                    "write": storage.write_metrics().unwrap_or_default(),
                })
            } else {
                let snapshot = engine.storage().read().map_err(failed(id, "storage.stats_failed"))?;
                let mut documents = 0u64;
                let mut collections = 0u64;
                if let Ok(names) = snapshot.collections() {
                    collections = names.len() as u64;
                    for collection in names {
                        documents = documents.saturating_add(
                            snapshot.count(&collection).unwrap_or_default(),
                        );
                    }
                }
                serde_json::json!({
                    "backend": settings.storage_backend.as_str(),
                    "collections": collections,
                    "documents": documents,
                })
            };
            reply(writer, id, data)?;
        }
        // Maintenance of the store, run nightly like a backup: pending rows go to segments, segments an older ogd
        // wrote are written again in the current format, then the history gives back the versions no Place reads
        // any more (`historyDays` or `historyVersions` of its pool, wip/HISTORIQUE_RETENTION.md, wip/RETENTION_AUDIT.md), and the
        // files the versions and trashed entries their pool keeps no more.
        RoutedOperation::StorageCompact(Routed { id, .. }) => {
            let Some(storage) = settings.glacier_storage.as_ref() else { reject!(id, "storage.compact_unsupported", "storage.compact needs the glacier storage") };
            storage.checkpoint().map_err(failed(id, "storage.compact_failed"))?;
            let upgraded = storage.upgrade().map_err(failed(id, "storage.compact_failed"))?;
            let history = if storage.keeps_history() {
                #[cfg(feature = "auth")]
                let floors = super::policy_ops::history_floors(cx)?;
                #[cfg(not(feature = "auth"))]
                let floors = std::collections::HashMap::<String, crate::storage::history::Retention>::new();
                // The states the snapshots of each Place keep.
                let mut snapshots = std::collections::HashMap::<String, Vec<u64>>::new();
                for snapshot in cx.documents("on _snapshots | select placeId, generation")? {
                    if let (Some(place), Some(generation)) = (snapshot.str_field("placeId"), snapshot.u64_field("generation")) { snapshots.entry(place.to_owned()).or_default().push(generation); }
                }
                // The past of the system collections (the audit of the administration) is kept as long as `_activity`.
                let system = crate::storage::history::Retention::Since(crate::helpers::now_millis().saturating_sub(i64::try_from(super::activity::keep_days()).unwrap_or(i64::MAX / 86_400_000).saturating_mul(86_400_000)));
                let purged = storage.purge_history(&|place| place.and_then(|place| if place.starts_with('_') { Some(system) } else { floors.get(place).copied() }), &|place| snapshots.get(place).cloned().unwrap_or_default()).map_err(failed(id, "storage.compact_failed"))?;
                #[cfg(feature = "auth")]
                super::policy_ops::record_history_floors(cx, &purged.floors)?;
                // The head of the chain after the purge: og-compact logs the reply, a copy outside the store.
                let chain = storage.history_head().map_err(failed(id, "storage.compact_failed"))?.map(|head| serde_json::json!({"generation": head.generation, "head": head.head}));
                serde_json::json!({"places": floors.len(), "versions": purged.versions, "files": purged.files, "bytes": purged.bytes, "chain": chain})
            } else {
                JsonValue::Null
            };
            // The files each pool keeps: replaced versions and the trash (`fileVersionDays` or `fileVersions`, `trashDays`).
            #[cfg(all(feature = "files", feature = "auth"))]
            let files = super::file_ops::purge_files(cx, settings, &super::policy_ops::file_retentions(cx)?)?;
            #[cfg(not(all(feature = "files", feature = "auth")))]
            let files = JsonValue::Null;
            super::activity::note_fields(|| serde_json::json!({"upgraded": upgraded, "versions": history["versions"], "freedBytes": history["bytes"], "fileVersions": files["versions"], "trashed": files["trashed"], "fileBytes": files["bytes"]}));
            reply(writer, id, serde_json::json!({"backend": "glacier", "upgraded": upgraded, "history": history, "files": files, "store": storage.stats().unwrap_or_default()}))?;
        }
        // The history read again against its chain (`hist/CHAIN`, wip/RETENTION_AUDIT.md R7): what was rewritten
        // behind the store's back.
        RoutedOperation::HistoryVerify(Routed { id, .. }) => {
            let Some(storage) = settings.glacier_storage.as_ref() else { reject!(id, "history.verify_unsupported", "history.verify needs the glacier storage") };
            let check = storage.verify_history().map_err(failed(id, "history.verify_failed"))?;
            let whole = check.broken.is_none() && check.altered.is_empty() && check.unchained.is_empty();
            super::activity::note_fields(|| serde_json::json!({"whole": whole, "commits": check.commits, "altered": check.altered.len(), "unchained": check.unchained.len()}));
            reply(writer, id, serde_json::json!({"whole": whole, "from": check.from, "generation": check.generation, "head": check.head, "commits": check.commits, "verified": check.verified, "altered": check.altered, "unchained": check.unchained, "broken": check.broken, "before": check.before}))?;
        }
        RoutedOperation::BackupCreate(Routed { id, input: BackupCreateInput { name, parent, history } }) => {
            let path = backup_path(settings, id, &name)?;
            let metadata = backup_metadata(&settings.instance_id);
            let summary = match &parent {
                Some(_) if history => return Err(super::serve::request_error(id, "backup.invalid_input", "a diff holds no history: history goes with a full backup")),
                Some(parent) => backup::create_diff(engine.storage(), &path, metadata, &backup_path(settings, id, parent)?),
                None if history => backup::create_with_history(engine.storage(), &path, metadata),
                None => backup::create(engine.storage(), &path, metadata),
            }.map_err(failed(id, "backup.create_failed"))?;
            super::activity::note_fields(|| serde_json::json!({"backupKind": if parent.is_some() { "diff" } else { "full" }, "collections": summary.collections, "documents": summary.documents}));
            reply(writer, id, serde_json::json!({"name": name, "kind": if parent.is_some() { "diff" } else { "full" }, "parent": parent, "history": history, "collections": summary.collections, "documents": summary.documents, "removed": summary.removed, "events": summary.events}))?;
        }
        RoutedOperation::BackupInspect(Routed { id, input: BackupNameInput { name } }) => {
            let path = backup_path(settings, id, &name)?;
            let summary = backup::inspect(&path).map_err(failed(id, "backup.inspect_failed"))?;
            reply(writer, id, serde_json::json!({
                "name": name,
                "format": summary.format,
                "version": summary.version,
                "createdAt": summary.created_at,
                "sizeBytes": summary.size_bytes,
                "collections": summary.collections,
                "documents": summary.documents,
                "removed": summary.removed,
                "events": summary.events,
                "source": summary.source,
                "chain": summary.chain,
            }))?;
        }
        RoutedOperation::BackupRestore(Routed { id, input: BackupRestoreInput { name, replace } }) => {
            let path = backup_path(settings, id, &name)?;
            let summary = backup::restore(engine.storage(), &path, replace).map_err(failed(id, "backup.restore_failed"))?;
            super::activity::note_fields(|| serde_json::json!({"collections": summary.collections, "documents": summary.documents}));
            let payload = serde_json::json!({"name": name, "replace": replace, "collections": summary.collections, "documents": summary.documents});
            publish_durable_event(engine, Audience::Global, "backup.restored", payload);
            reply(writer, id, serde_json::json!({"restored": true, "name": name, "collections": summary.collections, "documents": summary.documents, "removed": summary.removed}))?;
        }
        other => return diverged(other.id()),
    }
    Ok(())
}

#[cfg(feature = "database")]
fn backup_path(settings: &ConnectionSettings, id: RequestId, name: &str) -> Result<PathBuf, Stop> {
    backup_file_path(&settings.backup_path, name)
        .ok_or_else(|| super::serve::request_error(id, "backup.invalid_name", "backup name must be a simple file name"))
}

/// `mail.send` needs write access to the Place through a member identity, never through its public policy.
#[cfg(feature = "mailsend")]
pub(super) fn handle_mail_operation(writer: &mut Writer, settings: &ConnectionSettings, engine: Option<&Engine>, authentication: &ConnectionAuth, delegation: Option<&GatewayDelegation>, operation: RoutedOperation) -> Handled {
    let service = settings.mail_service.as_ref()
        .expect("mail operation routed without an enabled mail provider");
    let RoutedOperation::MailSend(Routed { id, input }) = operation else { return diverged(operation.id()) };
    let writer_of = |principal: &Principal, access: Option<PlaceAccess>| matches!(principal, Principal::Identity { .. }) && matches!(access, Some(PlaceAccess::Role(role)) if role.can_write());
    let allowed = match delegation {
        Some(delegated) => {
            if delegated.capability != "mail" || delegated.place_id.as_deref() != Some(input.context.place_id.as_str()) {
                reject!(id, "mail.context_mismatch", "mail.send context does not match the Gateway delegation");
            }
            writer_of(&delegated.principal, delegated.access())
        }
        None if !settings.authorization_mode.is_enforced() => true,
        None => {
            let Some(engine) = engine else {
                reject!(id, "mail.context_unavailable", "standalone mail.send requires a local database engine to validate its Place");
            };
            let context = resolve_query_execution_context(Cx { engine, id }, &authentication.principal, input.context.clone())?;
            writer_of(&context.principal, Some(context.access))
        }
    };
    if !allowed {
        reject!(id, "authorization.denied", "mail.send requires write access to the Place");
    }
    match service.send(&input) {
        Ok(message_id) => Ok(reply(writer, id, serde_json::json!({ "messageId": message_id, "recipients": input.to.len() + input.cc.len() + input.bcc.len() }))?),
        Err(error) => reject!(id, error.code(), error.to_string()),
    }
}
