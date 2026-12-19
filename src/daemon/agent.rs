//! Agent capability invokers: local calls, or sub-calls through the Gateway.
#![cfg_attr(rustfmt, rustfmt_skip)]

use super::*;

#[cfg(all(feature = "agent", feature = "fabric"))]
pub(super) fn connect_delegated_gateway_client( endpoint: &str, token: &str, read_timeout: Duration, write_timeout: Duration, ) -> Result<NodeWebSocket, AgentError> {
    let mut websocket = websocket_connect(endpoint)
        .map_err(|error| AgentError::capability("gateway.delegation.open", error.to_string()))?;
    configure_websocket_timeouts(&mut websocket, read_timeout, write_timeout)
        .map_err(|error| AgentError::capability("gateway.delegation.open", error.to_string()))?;

    loop {
        let Some(message) = read_gateway_message(&mut websocket)
            .map_err(|error| AgentError::capability("gateway.delegation.open", error))?
        else {
            return Err(AgentError::capability(
                "gateway.delegation.open",
                "Gateway closed before gateway.ready",
            ));
        };
        if message.str_field("kind") == Some("event")
            && message.str_field("type") == Some("gateway.ready")
        {
            break;
        }
    }

    let request = OperationRequest::new(
        RequestId::Number(1),
        "gateway.delegation.open",
        serde_json::json!({"token": token}),
    );
    let response = gateway_response_for_request(&mut websocket, &request)
        .map_err(|error| AgentError::capability("gateway.delegation.open", error))?;
    if let Some(error) = response.get("error") {
        return Err(AgentError::capability(
            "gateway.delegation.open",
            error.to_string(),
        ));
    }
    if response.str_field("status") != Some("ok") {
        return Err(AgentError::capability(
            "gateway.delegation.open",
            "Gateway did not accept the delegated Agent session",
        ));
    }
    Ok(websocket)
}

#[cfg(all(feature = "agent", feature = "fabric"))]
pub(super) fn connect_delegated_gateway_client_any( settings: &ConnectionSettings, token: &str, ) -> Result<NodeWebSocket, AgentError> {
    let endpoints = gateway_client_endpoints(settings);
    if endpoints.is_empty() {
        return Err(AgentError::capability(
            "gateway.delegation.open",
            "Gateway client endpoint is unavailable",
        ));
    }
    let mut last_error = None;
    for endpoint in endpoints {
        match connect_delegated_gateway_client(
            &endpoint,
            token,
            settings.agent_provider_read_timeout,
            settings.write_timeout,
        ) {
            Ok(websocket) => return Ok(websocket),
            Err(error) => last_error = Some(error),
        }
    }
    Err(last_error.unwrap_or_else(|| AgentError::capability(
        "gateway.delegation.open",
        "No Gateway accepted the delegated Agent session",
    )))
}

#[cfg(feature = "agent")]
pub(super) struct LocalAgentInvoker<'a> {
    pub(super) settings: &'a ConnectionSettings,
    pub(super) engine: Option<&'a Engine>,
    pub(super) context: &'a ExecutionContext,
    pub(super) owner: String,
}

#[cfg(feature = "agent")]
impl fmt::Debug for LocalAgentInvoker<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LocalAgentInvoker")
            .field("place_id", &self.context.place_id)
            .field("app_instance_id", &self.context.app_instance_id)
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "agent")]
impl LocalAgentInvoker<'_> {
    /// The local database, when the node serves it.
    fn database(&self, operation: &str) -> Result<&Engine, AgentError> {
        if !self.settings.service_capabilities.contains(ServiceCapability::Database) {
            return Err(AgentError::capability(operation, "local database capability is disabled"));
        }
        self.engine.ok_or_else(|| AgentError::capability(operation, "local database engine is unavailable"))
    }
}

/// `operation` failed with `error`.
#[cfg(feature = "agent")]
fn failed<E: fmt::Display>(operation: &str) -> impl Fn(E) -> AgentError + '_ {
    move |error| AgentError::capability(operation, error.to_string())
}

/// `operation` answered by a refusal: its message.
#[cfg(feature = "agent")]
fn refused(operation: &str, response: QueryResponse) -> AgentError {
    AgentError::capability(operation, match response { QueryResponse::Error { error, .. } => error.message, other => format!("{other:?}") })
}

#[cfg(feature = "agent")]
impl AgentCapabilityInvoker for LocalAgentInvoker<'_> {
    fn changes(&mut self, queries: &[String]) -> Option<JsonValue> {
        let engine = self.database("query.execute").ok()?;
        let (scope, mut reads) = (self.context.scope(), Vec::new());
        for query in queries {
            // Prepared as `query.execute` prepares it: a view is the collections it reads.
            let query = crate::view::prepare(engine, Some(&scope), query, &Default::default()).and_then(|query| crate::view::literals(engine, &query)).ok()?;
            let planned = engine.plan(&parse_pipeline(&query).ok()?).ok()?;
            reads.push(planned.physical().source.collection.to_string());
            crate::view::collect_reads(planned.physical().operators(), &mut reads);
        }
        reads.sort();
        reads.dedup();
        reads.iter().map(|read| engine.change_token(read, Some(&self.context.place_id)).map(|token| serde_json::json!([read, token]))).collect::<Option<Vec<_>>>().map(JsonValue::from)
    }

    fn invoke(&mut self, operation: &str, data: JsonValue) -> Result<AgentCapabilityResponse, AgentError> { self.invoke_drafting(operation, data, &mut |_| true) }

    fn invoke_drafting(&mut self, operation: &str, data: JsonValue, draft: &mut dyn FnMut(String) -> bool) -> Result<AgentCapabilityResponse, AgentError> {
        #[cfg(not(feature = "llm"))]
        let _ = draft;
        match operation {
            "llm.generate" => {
                #[cfg(feature = "llm")]
                {
                    if !self.settings.service_capabilities.contains(ServiceCapability::Llm) {
                        return Err(AgentError::capability(operation, "local llm capability is disabled"));
                    }
                    let service = self.settings.llm_service.as_ref()
                        .ok_or_else(|| AgentError::capability(operation, "local llm provider is unavailable"))?;
                    let input: crate::operation::LlmGenerateInput = serde_json::from_value(data)
                        .map_err(failed(operation))?;
                    let mut run = service.schedule(self.owner.clone(), input.background)
                        .map_err(failed(operation))?;
                    let run_id = run.run_id;
                    let mut partials = Vec::new();
                    let statistics = service.generate(&mut run, &input, |event| {
                        partials.push(match event {
                            LlmGenerationEvent::Draft(text) => return draft(text),
                            LlmGenerationEvent::Text(text) => serde_json::json!({
                                "type":"token",
                                "runId":run_id,
                                "text":text,
                            }),
                            LlmGenerationEvent::ToolCall { id, name, arguments } => serde_json::json!({
                                "type":"toolCall",
                                "runId":run_id,
                                "id":id,
                                "name":name,
                                "arguments":arguments,
                            }),
                        });
                        true
                    }).map_err(failed(operation))?;
                    return Ok(AgentCapabilityResponse::stream(
                        partials,
                        Some(serde_json::json!({
                            "runId":run_id,
                            "promptTokens":statistics.prompt_tokens,
                            "cachedPromptTokens":statistics.cached_prompt_tokens,
                            "completionTokens":statistics.completion_tokens,
                            "elapsedMs":statistics.elapsed_ms,
                            "finishReason":statistics.finish_reason,
                        })),
                    ));
                }
                #[cfg(not(feature = "llm"))]
                {
                    let _ = data;
                    Err(AgentError::capability(operation, "ogd was built without the llm feature"))
                }
            }
            "place.schema" => {
                let engine = self.engine
                    .ok_or_else(|| AgentError::capability(operation, "local database engine is unavailable"))?;
                if data.str_field("placeId") != Some(self.context.place_id.as_str()) {
                    return Err(AgentError::capability(operation, "the Agent reads the schema of its own Place only"));
                }
                super::place_ops::place_schema_for(Cx::node(engine), &self.context.principal, &self.context.place_id)
                    .map(AgentCapabilityResponse::message)
                    .map_err(|error| refused(operation, error))
            }
            "place.search" => {
                #[cfg(feature = "search")]
                {
                    let engine = self.engine
                        .ok_or_else(|| AgentError::capability(operation, "local database engine is unavailable"))?;
                    let mut input: crate::operation::PlaceSearchInput = serde_json::from_value(data)
                        .map_err(failed(operation))?;
                    if input.place_id != self.context.place_id {
                        return Err(AgentError::capability(operation, "the Agent searches its own Place only"));
                    }
                    crate::operation::OperationPayload::validate(&mut input, operation)
                        .map_err(failed(operation))?;
                    super::place_ops::place_search_for(Cx::node(engine), Some(&self.settings.files_path), &self.context.principal, None, Some(self.context), &input)
                        .map(AgentCapabilityResponse::message)
                        .map_err(|error| refused(operation, error))
                }
                #[cfg(not(feature = "search"))]
                {
                    let _ = data;
                    Err(AgentError::capability(operation, "ogd was built without the search feature"))
                }
            }
            "collections.list" => {
                let engine = self.database(operation)?;
                let collections = list_storage_collections(
                    engine,
                    false,
                    Some(&self.context.place_id),
                    self.context.app_instance_id.as_deref(),
                ).map_err(failed(operation))?;
                // With those its Apps declare and no row holds yet: the client referential asked for is there, empty.
                let stored = collections.iter().filter_map(|item| item.str_field("name").map(str::to_owned)).collect::<Vec<_>>();
                let schema = super::place_ops::place_schema_for(Cx::node(engine), &self.context.principal, &self.context.place_id).unwrap_or_default();
                let declared = super::place_ops::declared_only(&schema, &stored).into_iter().map(|name| serde_json::json!({"name": name, "system": false, "rows": "none: declared by an App, never imported"}));
                Ok(AgentCapabilityResponse::message(
                    serde_json::json!({"collections": collections.into_iter().chain(declared).collect::<Vec<_>>()}),
                ))
            }
            "place.links" => {
                let engine = self.database(operation)?;
                let mut input: crate::operation::PlaceLinksInput = serde_json::from_value(data).map_err(failed(operation))?;
                crate::operation::OperationPayload::validate(&mut input, operation).map_err(failed(operation))?;
                if input.place_id != self.context.place_id || input.app_instance_id != self.context.app_instance_id {
                    return Err(AgentError::capability(operation, "the Agent reads the links of its own Place only"));
                }
                super::place_ops::place_links_for(Cx::node(engine), Some(self.context), &input)
                    .map(AgentCapabilityResponse::message)
                    .map_err(|error| refused(operation, error))
            }
            "collections.describe" => {
                let engine = self.database(operation)?;
                let collection = data.str_field("collection").ok_or_else(|| AgentError::capability(operation, "collection is required"))?;
                let (profile, stale) = crate::describe::describe(engine, Some(&self.context.scope()), collection).map_err(failed(operation))?;
                Ok(AgentCapabilityResponse::message(super::place_ops::with_declared_fields(Cx::node(engine), &self.context.principal, &self.context.place_id, collection, crate::describe::to_json(&profile, stale))))
            }
            "query.execute" => {
                let engine = self.database(operation)?;
                let query = data.str_field("query")
                    .ok_or_else(|| AgentError::capability(operation, "query is required"))?;
                // What the Agent asks for may not read a system collection; a view of the Place, prepared into what it
                // reads, may. The queries of its `let`s are held to the same before they run, the query they bind after.
                let allowed = |query: &str| {
                    if query.trim_start().starts_with("on view ") { return Ok(()); }
                    let access = QueryAccess::analyze(query).map_err(failed(operation))?;
                    if access.collection.starts_with('_') { return Err(AgentError::capability(operation, "Agent queries cannot access system collections")); }
                    Ok(())
                };
                let (lets, bound) = crate::query::let_queries(query).map_err(|message| AgentError::capability(operation, message))?;
                let plain = !query.trim_start().starts_with("let");
                if plain { allowed(query)?; }
                for query in &lets { allowed(query)?; }
                // Prepared as query.execute prepares a Place read: its views and `let` queries within the Agent's scope,
                // with the parameters a view takes (`$end` of the finance indicators).
                let params = data.get("params").and_then(JsonValue::as_object).cloned().unwrap_or_default();
                let query = crate::view::prepare(engine, Some(&self.context.scope()), query, &params)
                    .and_then(|query| crate::view::literals(engine, &query))
                    .map_err(|message| AgentError::capability(operation, message))?;
                let query = query.as_str();
                if !plain && !bound.starts_with("on view ") { allowed(query)?; }
                if data.bool_field("readOnly") != Some(true) {
                    return Err(AgentError::capability(operation, "Agent database queries must set readOnly=true"));
                }
                let pipeline = parse_pipeline(query)
                    .map_err(failed(operation))?;
                let plan = crate::query::Planner::new().plan(&pipeline)
                    .map_err(failed(operation))?;
                if plan.is_write() {
                    return Err(AgentError::capability(operation, "read-only Agent query attempted to mutate storage"));
                }
                match execute_request_scoped(
                    engine,
                    QueryRequest::new(0, query),
                    Some(self.context),
                ) {
                    QueryResponse::Ok { documents, statistics, .. } => {
                        Ok(AgentCapabilityResponse::stream(documents, statistics))
                    }
                    QueryResponse::Error { error, .. } => {
                        Err(AgentError::capability(operation, format!("{}: {}", error.code, error.message)))
                    }
                }
            }
            "file.list" => {
                #[cfg(feature = "files")]
                {
                    if !self.settings.service_capabilities.contains(ServiceCapability::Files) {
                        return Err(AgentError::capability(operation, "local files capability is disabled"));
                    }
                    let engine = self.engine
                        .ok_or_else(|| AgentError::capability(operation, "local files database is unavailable"))?;
                    let instance_id = self.context.app_instance_id.as_deref()
                        .ok_or_else(|| AgentError::capability(operation, "files.list requires an AppInstance scope"))?;
                    let parent_id = data.str_field("parentId");
                    let entries = list_file_entries(
                        Cx::node(engine),
                        &self.context.place_id,
                        instance_id,
                        parent_id,
                    ).map_err(|response| AgentError::capability(operation, format!("{response:?}")))?;
                    return Ok(AgentCapabilityResponse::message(JsonValue::Array(entries)));
                }
                #[cfg(not(feature = "files"))]
                {
                    let _ = data;
                    Err(AgentError::capability(operation, "ogd was built without the files feature"))
                }
            }
            _ => Err(AgentError::capability(operation, "operation is not exposed to the Agent")),
        }
    }
}

#[cfg(all(feature = "agent", feature = "fabric"))]
pub(super) struct GatewayAgentInvoker {
    pub(super) websocket: NodeWebSocket,
    pub(super) next_id: u64,
}

#[cfg(all(feature = "agent", feature = "fabric"))]
impl fmt::Debug for GatewayAgentInvoker {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GatewayAgentInvoker")
            .field("next_id", &self.next_id)
            .finish_non_exhaustive()
    }
}

#[cfg(all(feature = "agent", feature = "fabric"))]
impl GatewayAgentInvoker {
    pub(super) fn connect(settings: &ConnectionSettings, token: &str) -> Result<Self, AgentError> {
        let websocket = connect_delegated_gateway_client_any(settings, token)?;
        Ok(Self { websocket, next_id: 2 })
    }
}

#[cfg(all(feature = "agent", feature = "fabric"))]
impl AgentCapabilityInvoker for GatewayAgentInvoker {
    fn invoke( &mut self, operation: &str, data: JsonValue, ) -> Result<AgentCapabilityResponse, AgentError> {
        let id = RequestId::Number(self.next_id);
        self.next_id = self.next_id.saturating_add(1);
        let request_id = serde_json::to_value(id)
            .map_err(failed(operation))?;
        let request = OperationRequest::new(id, operation, data);
        let value = serde_json::to_value(&request)
            .map_err(failed(operation))?;
        write_gateway_message(&mut self.websocket, &value)
            .map_err(failed(operation))?;

        let mut partials = Vec::new();
        loop {
            let Some(message) = read_gateway_message(&mut self.websocket)
                .map_err(failed(operation))?
            else {
                return Err(AgentError::capability(operation, "Gateway closed before capability response completed"));
            };
            if message.str_field("kind") != Some("response")
                || message.get("id") != Some(&request_id)
            {
                continue;
            }
            if let Some(error) = message.get("error") {
                return Err(AgentError::capability(operation, error.to_string()));
            }
            match message.str_field("status") {
                Some("partial") => {
                    if let Some(data) = message.get("data") {
                        partials.push(data.clone());
                    }
                }
                Some("complete") => {
                    return Ok(AgentCapabilityResponse::stream(
                        partials,
                        message.get("statistics").cloned().filter(|value| !value.is_null()),
                    ));
                }
                Some("ok") => {
                    return Ok(AgentCapabilityResponse::message(
                        message.get("data").cloned().unwrap_or(JsonValue::Null),
                    ));
                }
                Some(other) => {
                    return Err(AgentError::capability(operation, format!("unexpected Gateway response status {other:?}")));
                }
                None => {
                    return Err(AgentError::capability(operation, "Gateway response has no status"));
                }
            }
        }
    }
}

/// The capability of the Place each sub-call of a delegated Agent needs, as the Gateway routes it (og-gateway
/// `handleDelegatedAgentOperation`; `place.schema` is read on the Authority): the eight operations of the delegation.
#[cfg(all(feature = "agent", feature = "fabric"))]
const SUB_CALLS: [(&str, ServiceCapability); 8] = [
    ("llm.generate", ServiceCapability::Llm), ("query.execute", ServiceCapability::Database), ("place.search", ServiceCapability::Database),
    ("collections.list", ServiceCapability::Database), ("collections.describe", ServiceCapability::Database), ("place.links", ServiceCapability::Database),
    ("file.list", ServiceCapability::Files), ("place.schema", ServiceCapability::Auth),
];

/// An Agent the Gateway delegated here. The sub-calls whose capability this node provides for the Place (the
/// delegation's `localCapabilities`) run here, under the delegated context, as the provider would run them; the others
/// go through the Gateway as before. With all of them here, no Gateway connection is opened: a sub-call no longer makes
/// a round trip through it, twice over the network when it is on another machine (wip/ASK_LATENCE_R730.md, lever 2).
#[cfg(all(feature = "agent", feature = "fabric"))]
#[derive(Debug)]
pub(super) struct DelegatedAgentInvoker<'a> {
    local: LocalAgentInvoker<'a>,
    here: ServiceCapabilities,
    gateway: Option<GatewayAgentInvoker>,
}

#[cfg(all(feature = "agent", feature = "fabric"))]
impl<'a> DelegatedAgentInvoker<'a> {
    pub(super) fn new(local: LocalAgentInvoker<'a>, here: ServiceCapabilities, token: &str) -> Result<Self, AgentError> {
        let gateway = if SUB_CALLS.iter().all(|(_, capability)| here.contains(*capability)) { None } else { Some(GatewayAgentInvoker::connect(local.settings, token)?) };
        Ok(Self { local, here, gateway })
    }
}

#[cfg(all(feature = "agent", feature = "fabric"))]
impl AgentCapabilityInvoker for DelegatedAgentInvoker<'_> {
    fn changes(&mut self, queries: &[String]) -> Option<JsonValue> { self.here.contains(ServiceCapability::Database).then(|| self.local.changes(queries)).flatten() }

    fn invoke(&mut self, operation: &str, data: JsonValue) -> Result<AgentCapabilityResponse, AgentError> { self.invoke_drafting(operation, data, &mut |_| true) }

    fn invoke_drafting(&mut self, operation: &str, mut data: JsonValue, draft: &mut dyn FnMut(String) -> bool) -> Result<AgentCapabilityResponse, AgentError> {
        let here = SUB_CALLS.iter().any(|(name, capability)| *name == operation && self.here.contains(*capability));
        match &mut self.gateway {
            Some(gateway) if !here => {
                // A provider before them refuses these fields; they only save a recomputation, a wait or a wait to read.
                if let Some(data) = data.as_object_mut().filter(|_| operation == "llm.generate") { for field in ["cacheSeed", "background", "drafts"] { data.remove(field); } }
                gateway.invoke(operation, data)
            }
            _ => self.local.invoke_drafting(operation, data, draft),
        }
    }
}

/// Who runs an Agent's LLM generations: `principal` in the Place (and App) of `context`.
#[cfg(feature = "agent")]
pub(super) fn agent_owner(principal: &Principal, context: &ExecutionContext) -> String {
    let principal = match principal { Principal::Anonymous => "anonymous".to_owned(), Principal::Identity { identity_id, device_id } => format!("{identity_id}/{device_id}") };
    format!("agent:{principal}|{}|{}", context.place_id, context.app_instance_id.as_deref().unwrap_or(""))
}

#[cfg(feature = "agent")]
pub(super) enum OgdAgentInvoker<'a> {
    Local(LocalAgentInvoker<'a>),
    #[cfg(feature = "fabric")]
    Delegated(Box<DelegatedAgentInvoker<'a>>),
}

#[cfg(feature = "agent")]
impl fmt::Debug for OgdAgentInvoker<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local(value) => value.fmt(formatter),
            #[cfg(feature = "fabric")]
            Self::Delegated(value) => value.fmt(formatter),
        }
    }
}

#[cfg(feature = "agent")]
impl AgentCapabilityInvoker for OgdAgentInvoker<'_> {
    fn changes(&mut self, queries: &[String]) -> Option<JsonValue> {
        match self {
            Self::Local(value) => value.changes(queries),
            #[cfg(feature = "fabric")]
            Self::Delegated(value) => value.changes(queries),
        }
    }

    fn invoke(&mut self, operation: &str, data: JsonValue) -> Result<AgentCapabilityResponse, AgentError> { self.invoke_drafting(operation, data, &mut |_| true) }

    fn invoke_drafting(&mut self, operation: &str, data: JsonValue, draft: &mut dyn FnMut(String) -> bool) -> Result<AgentCapabilityResponse, AgentError> {
        let provider = match self {
            Self::Local(_) => "local",
            #[cfg(feature = "fabric")]
            Self::Delegated(_) => "delegated",
        };
        let response = match self {
            Self::Local(value) => value.invoke_drafting(operation, data, draft),
            #[cfg(feature = "fabric")]
            Self::Delegated(value) => value.invoke_drafting(operation, data, draft),
        }?;
        if operation == "llm.generate" && debug::enabled(DebugTopic::Agent) {
            let mut output = String::new();
            let mut tool_calls = Vec::new();
            for partial in &response.partials {
                match partial.str_field("type") {
                    Some("token") => {
                        if let Some(text) = partial.str_field("text") {
                            output.push_str(text);
                        }
                    }
                    Some("toolCall") => tool_calls.push(partial.clone()),
                    _ => {}
                }
            }
            debug::log( DebugTopic::Agent, None, format!( "llm.generate provider={provider} output={output:?} toolCalls={tool_calls:?}" ), );
        }
        Ok(response)
    }
}
