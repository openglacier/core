#![cfg_attr(rustfmt, rustfmt_skip)]
use std::{
    collections::HashMap,
    error::Error,
    path::Path,
    sync::{Arc, Mutex},
    time::Instant,
};

use encoding_rs::UTF_8;
use llama_cpp_2::{
    list_llama_ggml_backend_devices, GrammarError,
    context::{params::{KvCacheType, LlamaContextParams, LlamaContextType, LlamaPoolingType}, LlamaContext},
    context::session::{LlamaStateSeqFlags, SeqState},
    llama_backend::LlamaBackend,
    llama_batch::LlamaBatch,
    model::{params::{LlamaModelParams, LlamaSplitMode}, AddBos, LlamaChatMessage, LlamaChatTemplate, LlamaModel},
    sampling::LlamaSampler,
    speculative::{MtpSpeculative, MtpSpeculativeParams},
    token::{data::LlamaTokenData, data_array::LlamaTokenDataArray, LlamaToken},
};
use og_llama_common_chat::{
    self as common_chat, CommonChatPlan, CommonChatThinkingMode, CommonChatToolChoice,
};
use serde_json::{json, Value as JsonValue};

use crate::{
    debug::{self, DebugTopic},
    helpers::elapsed_millis,
    operation::{LlmGenerateInput, LlmMessageInput, LlmToolChoice, LlmToolDefinition},
};

use super::{
    config::{LlmConfig, LlmDevice, LlmGpuLayers, LlmKvCache, LlmPooling, LlmSplit, LlmThinking},
    scheduler::{LlmScheduler, ScheduledRun},
};

const MIN_PREFIX_CACHE_TOKENS: usize = 128;
/// The tokens a prompt is decoded by (llama.cpp's micro-batch), between which a background run lets a waiting
/// interactive one go first: a step's prompt, thousands of tokens, took ~15 s at once.
const PROMPT_CHUNK: usize = 512;

pub struct LlmRuntime {
    backend: LlamaBackend,
    model: LlamaModel,
    template: LlamaChatTemplate,
    tool_template: Option<LlamaChatTemplate>,
    pub(crate) model_name: String,
    context_size: std::num::NonZeroU32,
    threads: Option<i32>,
    max_tokens: u32,
    seed: u32,
    add_bos: AddBos,
    gpu_offload: bool,
    thinking: LlmThinking,
    prefix_cache: Mutex<PromptPrefixCache>,
    scheduler: LlmScheduler,
    pooling: Option<LlmPooling>,
    kv_cache: LlmKvCache,
    swa_full: bool,
    /// The assistant drafting the model's next tokens (`OGD_LLM_DRAFT_MODEL`) and how many it drafts per step.
    draft: Option<(LlamaModel, u32)>,
}

/// Vectors of `llm.embed`, one per input, in the order of the inputs.
#[derive(Debug, Clone, PartialEq)]
pub struct LlmEmbeddings {
    pub vectors: Vec<Vec<f32>>,
    pub prompt_tokens: usize,
    pub elapsed_ms: u64,
}

impl LlmRuntime {
    pub fn load(config: &LlmConfig) -> Result<Self, LlmError> {
        let path = config.model_path.as_ref().ok_or(LlmError::Unconfigured)?;
        if !path.is_file() {
            return Err(LlmError::Model(format!(
                "GGUF model does not exist or is not a file: {}",
                path.display()
            )));
        }
        let backend = LlamaBackend::init().map_err(|error| LlmError::Backend(error.to_string()))?;
        let (model_params, device) = model_params_for_config(&backend, config)?;
        log_device_selection(&backend, config, &device);
        let model = LlamaModel::load_from_file(&backend, path, &model_params)
            .map_err(|error| LlmError::Model(error.to_string()))?;
        let draft = config.draft_model_path.as_ref().map(|path| LlamaModel::load_from_file(&backend, path, &model_params).map_err(|error| LlmError::Model(format!("draft model {}: {error}", path.display())))).transpose()?;
        if let (Some(draft), Some(path)) = (&draft, &config.draft_model_path) {
            eprintln!("[llm] draft model={} architecture={} tokens={}", model_name(path), draft.meta_val_str("general.architecture").unwrap_or_default(), config.draft_tokens);
        }
        eprintln!(
            "[llm] model.layers={} gpuLayers.requested={}",
            model.n_layer(),
            config.gpu_layers.label()
        );
        let (template, tool_template) = match config.chat_template.as_deref() {
            Some(template) => (
                LlamaChatTemplate::new(template)
                    .map_err(|error| LlmError::Template(error.to_string()))?,
                None,
            ),
            None => (
                model.chat_template(None).map_err(|error| {
                    LlmError::Template(format!(
                        "model has no usable default chat template ({error}); set OGD_LLM_CHAT_TEMPLATE"
                    ))
                })?,
                model.chat_template(Some("tool_use")).ok(),
            ),
        };
        let add_bos = model
            .meta_val_str("tokenizer.ggml.add_bos_token")
            .ok()
            .and_then(|value| value.parse::<bool>().ok())
            .map_or(AddBos::Always, |enabled| {
                if enabled {
                    AddBos::Always
                } else {
                    AddBos::Never
                }
            });
        let prefix_cache_max_bytes = usize::try_from(config.prefix_cache_max_bytes)
            .unwrap_or(usize::MAX);
        eprintln!(
            "[llm] prefixCache.max={} MiB",
            bytes_to_mib(prefix_cache_max_bytes)
        );
        eprintln!("[llm] kvCache={} swaFull={}", config.kv_cache.as_str(), if config.swa_full { "on" } else { "off" });
        eprintln!(
            "[llm] thinking.requested={} autoPolicy=template-native-without-tools,off-with-tools",
            config.thinking.as_str()
        );
        Ok(Self {
            backend,
            model,
            template,
            tool_template,
            model_name: model_name(path),
            context_size: config.context_size,
            threads: config.threads,
            max_tokens: config.max_tokens,
            seed: config.seed,
            add_bos,
            gpu_offload: !device.is_empty(),
            thinking: config.thinking,
            prefix_cache: Mutex::new(PromptPrefixCache::new(prefix_cache_max_bytes)),
            scheduler: LlmScheduler::new(config.max_parallel, config.queue_size),
            pooling: config.pooling,
            kv_cache: config.kv_cache,
            swa_full: config.swa_full,
            draft: draft.map(|draft| (draft, config.draft_tokens)),
        })
    }

    pub const fn context_size(&self) -> u32 {
        self.context_size.get()
    }

    #[must_use]
    pub fn active_requests(&self) -> usize {
        self.scheduler.active_requests()
    }

    #[must_use]
    pub fn queued_requests(&self) -> usize {
        self.scheduler.queued_requests()
    }

    #[must_use]
    pub fn max_parallel(&self) -> u32 {
        self.scheduler.max_parallel()
    }

    #[must_use]
    pub fn queue_size(&self) -> u32 {
        self.scheduler.queue_size()
    }

    pub fn schedule(&self, owner: String, background: bool) -> Result<ScheduledRun, LlmError> {
        self.scheduler.schedule(owner, background)
    }

    #[must_use]
    pub fn cancel(&self, run_id: u64, owner: &str) -> bool {
        self.scheduler.cancel(run_id, owner)
    }

    /// Context parameters shared by generation and embeddings: the configured context, batch, cache, devices and threads.
    fn context_params(&self, batch: u32) -> LlamaContextParams {
        let kv = match self.kv_cache { LlmKvCache::F16 => KvCacheType::F16, LlmKvCache::Q8_0 => KvCacheType::Q8_0, LlmKvCache::Q4_0 => KvCacheType::Q4_0 };
        let mut params = LlamaContextParams::default().with_n_ctx(Some(self.context_size)).with_n_batch(batch).with_swa_full(self.swa_full).with_type_k(kv).with_type_v(kv);
        if !self.gpu_offload {
            params = params.with_offload_kqv(false).with_op_offload(false);
        }
        if let Some(threads) = self.threads {
            params = params.with_n_threads(threads).with_n_threads_batch(threads);
        }
        params
    }

    /// One vector per text, each text its own sequence of one batch: the model's pooling, or `OGD_LLM_POOLING`.
    /// Normalised to unit length when asked (cosine distance then reads as a dot product, `near` compares them).
    pub fn embed(&self, run: &mut ScheduledRun, texts: &[String], normalize: bool) -> Result<LlmEmbeddings, LlmError> {
        let started = Instant::now();
        if !run.wait_until_active()? || run.is_cancelled() {
            return Err(LlmError::Request("embedding cancelled".to_owned()));
        }
        // A model pooled on its last token reads it on the end-of-text marker (Qwen3-Embedding), as llama.cpp's server does.
        let pooled_last = self.pooling.map_or_else(|| self.model.meta_val_str(&format!("{}.pooling_type", self.model.meta_val_str("general.architecture").unwrap_or_default())).ok().as_deref() == Some("3"), |pooling| pooling == LlmPooling::Last);
        let eos = self.model.token_eos();
        let tokens = texts.iter().map(|text| {
            let mut tokens = self.model.str_to_token(text, self.add_bos).map_err(|error| LlmError::Request(error.to_string()))?;
            if pooled_last && tokens.last() != Some(&eos) { tokens.push(eos); }
            Ok(tokens)
        }).collect::<Result<Vec<_>, LlmError>>()?;
        let total: usize = tokens.iter().map(Vec::len).sum();
        if tokens.iter().any(Vec::is_empty) {
            return Err(LlmError::Request("an input gives no token".to_owned()));
        }
        if total > usize::try_from(self.context_size.get()).unwrap_or(usize::MAX) {
            return Err(LlmError::Request(format!("the inputs hold {total} tokens but the context size is {}", self.context_size.get())));
        }
        let (batch_size, sequences) = (u32::try_from(total).unwrap_or(u32::MAX), u32::try_from(texts.len()).unwrap_or(u32::MAX));
        let mut params = self.context_params(batch_size).with_n_ubatch(batch_size).with_n_seq_max(sequences).with_embeddings(true);
        if let Some(pooling) = self.pooling {
            params = params.with_pooling_type(match pooling { LlmPooling::None => LlamaPoolingType::None, LlmPooling::Mean => LlamaPoolingType::Mean, LlmPooling::Cls => LlamaPoolingType::Cls, LlmPooling::Last => LlamaPoolingType::Last });
        }
        let mut context = self.model.new_context(&self.backend, params).map_err(|error| LlmError::Runtime(error.to_string()))?;
        let mut batch = LlamaBatch::new(total, i32::try_from(sequences).unwrap_or(i32::MAX));
        for (sequence, text) in (0..).zip(&tokens) {
            batch.add_sequence(text, sequence, true).map_err(|error| LlmError::Runtime(error.to_string()))?;
        }
        context.decode(&mut batch).map_err(|error| LlmError::Runtime(error.to_string()))?;
        let mut vectors = Vec::with_capacity(texts.len());
        for sequence in (0..).take(texts.len()) {
            let mut vector = context.embeddings_seq_ith(sequence).map_err(|error| LlmError::Runtime(format!("no pooled embedding ({error}): use an embedding model, or set OGD_LLM_POOLING")))?.to_vec();
            if normalize {
                let norm = vector.iter().map(|value| value * value).sum::<f32>().sqrt();
                if norm > 0.0 { vector.iter_mut().for_each(|value| *value /= norm); }
            }
            vectors.push(vector);
        }
        Ok(LlmEmbeddings { vectors, prompt_tokens: total, elapsed_ms: elapsed_millis(started) })
    }

    /// Puts `prompt_tokens[..stable]` in the prefix cache under `key`, unless it holds that start already.
    fn warm(&self, run: &mut ScheduledRun, key: &str, prompt_tokens: &[LlamaToken], stable: usize, started: Instant) -> Result<LlmGenerationStats, LlmError> {
        let stats = |cached: usize, finish_reason| LlmGenerationStats { prompt_tokens: prompt_tokens.len() as u64, cached_prompt_tokens: cached as u64, completion_tokens: 0, elapsed_ms: elapsed_millis(started), finish_reason, draft_tokens: 0, accepted_tokens: 0 };
        let kept = self.prefix_cache.lock().ok().and_then(|cache| cache.entries.get(key).map(|entry| (entry.prefix_tokens, crate::helpers::common_prefix_len(&entry.reference_tokens, prompt_tokens))));
        if let Some((prefix, _)) = kept.filter(|(prefix, common)| *prefix >= stable && common >= prefix) { return Ok(stats(prefix, "cached")); }
        let mut target = Target::Plain(self.model.new_context(&self.backend, self.context_params(PROMPT_CHUNK as u32)).map_err(|error| LlmError::Runtime(error.to_string()))?);
        if !decode_yielding(&mut target, &mut LlamaBatch::new(PROMPT_CHUNK, 1), &prompt_tokens[..stable], 0, run)? { return Ok(stats(0, "cancelled")); }
        let state = capture_sequence_state(target.context()).map_err(LlmError::Runtime)?;
        if let Ok(mut cache) = self.prefix_cache.lock() { cache.store(key.to_owned(), prompt_tokens.to_vec(), stable, state); }
        Ok(stats(0, "warmed"))
    }

    pub fn generate<F>( &self, run: &mut ScheduledRun, request: &LlmGenerateInput, mut emit: F, ) -> Result<LlmGenerationStats, LlmError> where F: FnMut(LlmGenerationEvent) -> bool, {
        let started = Instant::now();
        if !run.wait_until_active()? || run.is_cancelled() {
            return Ok(cancelled(started));
        }

        // A caller's grammar is checked before any decoding: an invalid one is the request's error, not the daemon's.
        let grammar = request.grammar.as_deref().map(|grammar| LlamaSampler::grammar(&self.model, grammar, "root").map_err(|error| LlmError::Request(format!("invalid grammar: {error}")))).transpose()?;
        let (native_plan, prompt) = self.render(request)?;
        // Without tools and without reasoning, the text is the answer itself: it is sent as it comes.
        let stream = native_plan.is_none() || (!request_uses_tools(request) && request.thinking == Some(false));

        let prompt_add_bos = if native_plan.is_some() && matches!(self.add_bos, AddBos::Always) {
            let bos = self.special_token_piece(self.model.token_bos());
            if !bos.is_empty() && prompt.starts_with(&bos) {
                AddBos::Never
            } else {
                self.add_bos
            }
        } else {
            self.add_bos
        };
        let prompt_tokens = self
            .model
            .str_to_token(&prompt, prompt_add_bos)
            .map_err(|error| LlmError::Request(error.to_string()))?;
        if prompt_tokens.is_empty() {
            return Err(LlmError::Request(
                "chat template produced an empty prompt".to_owned(),
            ));
        }

        // A request asking for more than this node gives gets what it gives: its answer ends on `length`.
        let max_tokens = request.max_tokens.map_or(self.max_tokens, |asked| asked.min(self.max_tokens));
        let context_size =
            usize::try_from(self.context_size.get()).expect("u32 context size fits usize");
        let required = prompt_tokens
            .len()
            .saturating_add(usize::try_from(max_tokens).expect("u32 max tokens fits usize"));
        if required > context_size {
            return Err(LlmError::Request(format!(
                "prompt plus generation budget requires {required} tokens but context size is {context_size}"
            )));
        }

        let cache_capture_allowed = request.cache_key.is_some()
            && request.tool_choice != LlmToolChoice::None
            && prompt_tokens.len() >= MIN_PREFIX_CACHE_TOKENS;
        // A kept cache, or a seed, is captured at the end of the system message, the part of the prompt its next requests share.
        let stable_tokens = if (request.keep_cache || request.cache_seed.is_some()) && request.messages.len() > 1 && request.messages[0].role.eq_ignore_ascii_case("system") {
            // The system message and an empty request (templates such as Qwen3.5's refuse a conversation without one): the
            // prompt they render shares with the real one everything up to the request's text. A template that cannot
            // render it leaves the cache to find the shared part itself.
            let empty = LlmMessageInput { role: "user".into(), content: String::new(), tool_calls: Vec::new(), tool_call_id: None };
            let probe = LlmGenerateInput { messages: vec![request.messages[0].clone(), empty], ..request.clone() };
            self.render(&probe).ok().and_then(|(_, system)| self.model.str_to_token(&system, prompt_add_bos).ok()).map_or(0, |system| crate::helpers::common_prefix_len(&system, &prompt_tokens))
        } else { 0 };
        if request.warm {
            let key = request.cache_seed.as_deref().or(request.cache_key.as_deref().filter(|_| request.keep_cache)).filter(|_| (MIN_PREFIX_CACHE_TOKENS..prompt_tokens.len()).contains(&stable_tokens))
                .ok_or_else(|| LlmError::Request("warm needs keepCache or cacheSeed, a system message and a request after it".to_owned()))?;
            return self.warm(run, key, &prompt_tokens, stable_tokens, started);
        }
        // The key the plan read (`cacheSeed` while `cacheKey` holds nothing yet), the one the captured state goes under, and
        // whether a seed restored is followed by the whole prompt kept for the request's next turns.
        let (mut planned_key, mut store_key, mut capture_end) = (request.cache_key.clone(), request.cache_key.clone(), false);
        let cache_plan = match request.cache_key.as_deref() {
            Some(cache_key) => match self.prefix_cache.lock() {
                Ok(mut cache) => match request.cache_seed.as_deref().filter(|_| cache_capture_allowed && !cache.entries.contains_key(cache_key)) {
                    Some(seed) => {
                        planned_key = Some(seed.to_owned());
                        let plan = cache.plan(seed, &prompt_tokens, cache_capture_allowed, stable_tokens);
                        if matches!(plan, PrefixCachePlan::Hit { .. }) { capture_end = true } else { store_key = planned_key.clone() }
                        plan
                    }
                    None => cache.plan(cache_key, &prompt_tokens, cache_capture_allowed, if request.keep_cache { stable_tokens } else { 0 }),
                },
                Err(_) => PrefixCachePlan::Disabled,
            },
            None => PrefixCachePlan::Disabled,
        };

        let prompt_batch_size = u32::try_from(prompt_tokens.len())
            .map_err(|_| LlmError::Request("prompt token count exceeds u32::MAX".to_owned()))?;
        // The model's context, and with an assistant its own, bound to it: it reads the model's cache and hidden states.
        let make_context = || -> Result<Target<'_>, LlmError> {
            let runtime = |error: &dyn std::fmt::Display| LlmError::Runtime(error.to_string());
            let context = self.model.new_context(&self.backend, self.context_params(prompt_batch_size.max(1))).map_err(|error| runtime(&error))?;
            let Some((draft, tokens)) = self.draft.as_ref() else { return Ok(Target::Plain(context)) };
            let params = self.context_params(prompt_batch_size.max(1)).with_context_type(LlamaContextType::Mtp).with_n_rs_seq(0);
            let assistant = draft.new_context_with_ctx_other(&self.backend, params, &context).map_err(|error| runtime(&error))?;
            let params = MtpSpeculativeParams { n_max: i32::try_from(*tokens).unwrap_or(i32::MAX), n_min: 0, p_min: 0.0 };
            MtpSpeculative::new(context, assistant, params).map(|drafted| Target::Drafted(Box::new(drafted))).map_err(|error| runtime(&error))
        };
        let mut target = make_context()?;
        let mut next_position = i32::try_from(prompt_tokens.len())
            .map_err(|_| LlmError::Request("prompt token count exceeds i32::MAX".to_owned()))?;

        let mut batch = LlamaBatch::new(prompt_tokens.len().max(self.draft.as_ref().map_or(1, |(_, tokens)| *tokens as usize + 1)), 1);
        let mut cached_prompt_tokens = 0usize;
        let mut cache_hit = false;
        let mut pending_cache_state: Option<(usize, Arc<SeqState>)> = None;

        match cache_plan {
            PrefixCachePlan::Disabled => {
                if !decode_yielding(&mut target, &mut batch, &prompt_tokens, 0, run)? { return Ok(cancelled(started)); }
            }
            PrefixCachePlan::Miss {
                capture_tokens,
                common_prefix_tokens,
            } => {
                if debug::enabled(DebugTopic::Llm) && request.cache_key.is_some() {
                    debug::log(
                        DebugTopic::Llm,
                        None,
                        format!(
                            "prefix cache miss commonPrefixTokens={common_prefix_tokens} captureTokens={capture_tokens} promptTokens={}",
                            prompt_tokens.len(),
                        ),
                    );
                }

                if capture_tokens > 0 && capture_tokens < prompt_tokens.len() {
                    if !decode_yielding(&mut target, &mut batch, &prompt_tokens[..capture_tokens], 0, run)? { return Ok(cancelled(started)); }
                    match capture_sequence_state(target.context()) {
                        Ok(state) => pending_cache_state = Some((capture_tokens, state)),
                        Err(error) if debug::enabled(DebugTopic::Llm) => {
                            debug::log(
                                DebugTopic::Llm,
                                None,
                                format!("prefix cache snapshot failed: {error}"),
                            );
                        }
                        Err(_) => {}
                    }

                    if !decode_yielding(&mut target, &mut batch, &prompt_tokens[capture_tokens..], capture_tokens, run)? { return Ok(cancelled(started)); }
                } else {
                    if !decode_yielding(&mut target, &mut batch, &prompt_tokens, 0, run)? { return Ok(cancelled(started)); }
                    if capture_tokens == prompt_tokens.len() && capture_tokens > 0 {
                        match capture_sequence_state(target.context()) {
                            Ok(state) => pending_cache_state = Some((capture_tokens, state)),
                            Err(error) if debug::enabled(DebugTopic::Llm) => {
                                debug::log(
                                    DebugTopic::Llm,
                                    None,
                                    format!("prefix cache snapshot failed: {error}"),
                                );
                            }
                            Err(_) => {}
                        }
                    }
                }
            }
            PrefixCachePlan::Hit {
                prefix_tokens,
                state,
                state_bytes,
            } => {
                match target.context_mut().state_seq_set(state.as_ref(), 0) {
                    Ok(()) => {
                        cached_prompt_tokens = prefix_tokens;
                        cache_hit = true;
                        if !decode_yielding(&mut target, &mut batch, &prompt_tokens[prefix_tokens..], prefix_tokens, run)? { return Ok(cancelled(started)); }
                        if capture_end {
                            if let Ok(state) = capture_sequence_state(target.context()) { pending_cache_state = Some((prompt_tokens.len(), state)); }
                        }
                        if debug::enabled(DebugTopic::Llm) {
                            debug::log(
                                DebugTopic::Llm,
                                None,
                                format!(
                                    "prefix cache hit seeded={capture_end} reusedTokens={prefix_tokens} suffixTokens={} stateMiB={} promptTokens={}",
                                    prompt_tokens.len().saturating_sub(prefix_tokens),
                                    bytes_to_mib(state_bytes),
                                    prompt_tokens.len(),
                                ),
                            );
                        }
                    }
                    Err(error) => {
                        if debug::enabled(DebugTopic::Llm) {
                            debug::log(
                                DebugTopic::Llm,
                                None,
                                format!(
                                    "prefix cache restore failed; rebuilding prompt: {error}"
                                ),
                            );
                        }
                        if let Some(cache_key) = planned_key.as_deref() {
                            if let Ok(mut cache) = self.prefix_cache.lock() {
                                cache.remove(cache_key);
                            }
                        }
                        // Rebuilt whole, the prompt is kept under `cacheKey`.
                        store_key = request.cache_key.clone();
                        target = make_context()?;
                        if !decode_yielding(&mut target, &mut batch, &prompt_tokens, 0, run)? { return Ok(cancelled(started)); }
                        if cache_capture_allowed {
                            match capture_sequence_state(target.context()) {
                                Ok(state) => {
                                    pending_cache_state = Some((prompt_tokens.len(), state));
                                }
                                Err(snapshot_error) if debug::enabled(DebugTopic::Llm) => {
                                    debug::log(
                                        DebugTopic::Llm,
                                        None,
                                        format!(
                                            "prefix cache fallback snapshot failed: {snapshot_error}"
                                        ),
                                    );
                                }
                                Err(_) => {}
                            }
                        }
                    }
                }
            }
        }

        let seed = request.seed.unwrap_or(self.seed);
        let mut grammars = Vec::with_capacity(2);
        grammars.extend(grammar);
        // The tool grammar of the plan: lazy, it binds from the call's trigger on; strict, it is advanced past the
        // generation prompt the template already wrote. Off from 2026-10 (a daemon abort, whose cause was the token
        // accepted twice, fixed then), back on 2026-12-12: without it Gemma 4 wrote calls the parser could not read.
        if let Some(plan) = native_plan.as_ref().filter(|plan| !plan.grammar.is_empty()) {
            let invalid = |error: GrammarError| LlmError::Runtime(format!("invalid tool grammar: {error}"));
            let tool_grammar = if plan.grammar_lazy {
                let tokens: Vec<LlamaToken> = plan.trigger_tokens.iter().map(|&token| LlamaToken::new(token)).collect();
                LlamaSampler::grammar_lazy_patterns(&self.model, &plan.grammar, "root", &plan.trigger_patterns, &tokens).map_err(invalid)?
            } else {
                let mut strict = LlamaSampler::grammar(&self.model, &plan.grammar, "root").map_err(invalid)?;
                if plan.grammar_needs_prefill && !plan.generation_prompt.is_empty() {
                    for token in self.model.str_to_token(&plan.generation_prompt, AddBos::Never).map_err(|error| LlmError::Request(error.to_string()))? { strict.accept(token); }
                }
                strict
            };
            grammars.push(tool_grammar);
        }
        let rest = if request.greedy { LlamaSampler::greedy() } else { LlamaSampler::chain_simple([LlamaSampler::temp(0.7), LlamaSampler::top_p(0.9, 1), LlamaSampler::dist(seed)]) };
        let mut sampler = CheckFirst { grammars, rest };
        let mut decoder = UTF_8.new_decoder();
        let mut completion_tokens = 0_u32;
        let mut finish_reason = "length";
        let mut generated = String::new();
        let mut generated_tool_calls = false;
        let (mut held, mut answered) = (String::new(), false);
        // The bytes of the answer past its reasoning given as drafts, `None` once markup (a call) begins.
        let mut drafted = request.drafts.then_some(0_usize);
        // The tokens a step's check gave, decoded with it but the last (the model's own after the drafts it kept); the
        // tokens the model read so far, for the assistant; the drafts it made and those the model kept.
        let mut checked = std::collections::VecDeque::new();
        let mut read = if matches!(target, Target::Drafted(_)) { prompt_tokens.clone() } else { Vec::new() };
        let (mut draft_tokens, mut accepted_tokens) = (0_u64, 0_u64);

        for _ in 0..max_tokens {
            // A background run lets a waiting interactive one go first, between two of its tokens.
            if run.is_cancelled() || !run.yield_to_interactive()? {
                finish_reason = "cancelled";
                break;
            }
            let token = match checked.pop_front() { Some(token) => token, None => sampler.sample(target.context(), batch.n_tokens() - 1) };
            if self.model.is_eog_token(token) {
                finish_reason = "stop";
                break;
            }
            let piece = self
                .model
                .token_to_piece(token, &mut decoder, true, None)
                .map_err(|error| LlmError::Runtime(error.to_string()))?;
            completion_tokens = completion_tokens.saturating_add(1);

            if let (Some(plan), false) = (native_plan.as_ref(), stream) {
                generated.push_str(&piece);
                if let Some(stop_at) = first_stop(&generated, &plan.additional_stops) {
                    generated.truncate(stop_at);
                    finish_reason = "stop";
                    break;
                }
                if let Some((done, start)) = drafted.zip(answer_start(&generated)) {
                    let (answer, done) = (&generated[start..], done.min(generated.len() - start));
                    let (end, more) = drafted_until(answer);
                    drafted = more.then_some(end.max(done));
                    if end > done && !emit(LlmGenerationEvent::Draft(answer[done..end].to_owned())) {
                        finish_reason = "consumer_disconnected";
                        break;
                    }
                }
            } else {
                // A streamed answer is held until it is past a leading reasoning block.
                let text = if answered { Some(piece) } else {
                    held.push_str(&piece);
                    answer_start(&held).map(|start| { answered = true; held.split_off(start) })
                };
                let mut sent = |text: String| (drafted.is_none() || emit(LlmGenerationEvent::Draft(text.clone()))) && emit(LlmGenerationEvent::Text(text));
                if text.is_some_and(|text| !text.is_empty() && !sent(text)) {
                    finish_reason = "consumer_disconnected";
                    break;
                }
            }

            // A draft the model kept was decoded with the step that checked it.
            if !checked.is_empty() { continue; }
            // The token, and after it the assistant's drafts (as many as the context still holds), decoded in one pass.
            let room = context_size.saturating_sub(usize::try_from(next_position).unwrap_or(context_size).saturating_add(1));
            let drafts = target.draft(next_position, token, &read, room)?;
            batch.clear();
            for (offset, &next) in std::iter::once(&token).chain(&drafts).enumerate() {
                batch.add(next, next_position.saturating_add(offset as i32), &[0], true).map_err(|error| LlmError::Runtime(error.to_string()))?;
            }
            target.decode(&mut batch)?;
            // The model's own token after the token, then after each draft while the draft is the token it gives.
            let mut kept = 0;
            if !drafts.is_empty() {
                loop {
                    let own = sampler.sample(target.context(), kept as i32);
                    checked.push_back(own);
                    if drafts.get(kept) != Some(&own) { break; }
                    kept += 1;
                }
                target.keep(next_position, kept)?;
                (draft_tokens, accepted_tokens) = (draft_tokens + drafts.len() as u64, accepted_tokens + kept as u64);
            }
            if matches!(target, Target::Drafted(_)) { read.push(token); read.extend_from_slice(&drafts[..kept]); }
            next_position = next_position.saturating_add(1 + kept as i32);
        }

        if let (Some(plan), false) = (native_plan.as_ref(), stream) {
            if finish_reason != "cancelled" && finish_reason != "consumer_disconnected" {
                if debug::enabled(DebugTopic::Llm) {
                    debug::log(
                        DebugTopic::Llm,
                        None,
                        format!("common/chat raw generation={generated:?}"),
                    );
                }
                // Past a leading reasoning block: before a tool call, it made the parser lose the call (Gemma 4).
                let turn = common_chat::parse(plan, &generated[answer_start(&generated).unwrap_or(generated.len())..])
                    .map_err(|error| LlmError::Runtime(error.to_string()))?;
                generated_tool_calls = !turn.tool_calls.is_empty();
                if debug::enabled(DebugTopic::Llm) {
                    debug::log(
                        DebugTopic::Llm,
                        None,
                        format!("common/chat parsed turn={turn:?}"),
                    );
                }
                // The parser gives back the prefilled empty reasoning block ahead of the answer.
                let content = turn.content.get(answer_start(&turn.content).unwrap_or(turn.content.len())..).unwrap_or_default();
                if !content.is_empty()
                    && !emit(LlmGenerationEvent::Text(content.to_owned()))
                {
                    finish_reason = "consumer_disconnected";
                }
                if finish_reason != "consumer_disconnected" {
                    for (index, call) in turn.tool_calls.into_iter().enumerate() {
                        if call.name.trim().is_empty() {
                            return Err(LlmError::Runtime(
                                "llama.cpp parsed a tool call without a name".to_owned(),
                            ));
                        }
                        if !call.arguments.is_object() {
                            return Err(LlmError::Runtime(
                                "llama.cpp parsed non-object tool arguments".to_owned(),
                            ));
                        }
                        let id = if call.id.trim().is_empty() {
                            format!("call-{}", index + 1)
                        } else {
                            call.id
                        };
                        if !emit(LlmGenerationEvent::ToolCall {
                            id,
                            name: call.name,
                            arguments: call.arguments,
                        }) {
                            finish_reason = "consumer_disconnected";
                            break;
                        }
                    }
                }
            }
        }

        let seeding = store_key.is_some() && store_key != request.cache_key;
        if let Some(cache_key) = store_key.as_deref() {
            // A seed is kept for the next requests; the request's own key as before.
            let keep_cache = (generated_tool_calls || request.keep_cache || seeding)
                && finish_reason != "cancelled"
                && finish_reason != "consumer_disconnected";
            if let Ok(mut cache) = self.prefix_cache.lock() {
                if keep_cache {
                    if let Some((prefix_tokens, state)) = pending_cache_state {
                        let result = cache.store(
                            cache_key.to_owned(),
                            prompt_tokens.clone(),
                            prefix_tokens,
                            state,
                        );
                        if debug::enabled(DebugTopic::Llm) {
                            debug::log(
                                DebugTopic::Llm,
                                None,
                                if result.stored {
                                    format!(
                                        "prefix cache stored prefixTokens={prefix_tokens} stateMiB={} evicted={} totalMiB={}",
                                        bytes_to_mib(result.state_bytes),
                                        result.evicted,
                                        bytes_to_mib(cache.bytes),
                                    )
                                } else {
                                    format!(
                                        "prefix cache skipped stateMiB={} exceedsMaxMiB={}",
                                        bytes_to_mib(result.state_bytes),
                                        bytes_to_mib(cache.max_bytes),
                                    )
                                },
                            );
                        }
                    } else if cache_hit {
                        cache.update_reference(cache_key, prompt_tokens.clone());
                    }
                } else {
                    let removed = cache.remove(cache_key);
                    if removed && debug::enabled(DebugTopic::Llm) {
                        debug::log(
                            DebugTopic::Llm,
                            None,
                            "prefix cache released at end of tool run",
                        );
                    }
                }
            }
        }

        Ok(LlmGenerationStats {
            prompt_tokens: prompt_tokens.len() as u64,
            cached_prompt_tokens: cached_prompt_tokens as u64,
            completion_tokens: u64::from(completion_tokens),
            elapsed_ms: elapsed_millis(started),
            finish_reason,
            draft_tokens,
            accepted_tokens,
        })
    }

    fn common_chat_plan(&self, request: &LlmGenerateInput) -> Result<CommonChatPlan, LlmError> {
        let messages_json = oaicompat_messages_json(&request.messages)?;
        let tools_json = oaicompat_tools_json(&request.tools)?;
        let template = if request.tools.is_empty() {
            &self.template
        } else {
            self.tool_template.as_ref().unwrap_or(&self.template)
        };
        let template = template
            .to_str()
            .map_err(|error| LlmError::Template(error.to_string()))?;
        let bos = self.special_token_piece(self.model.token_bos());
        let eos = self.special_token_piece(self.model.token_eos());
        let thinking_mode = self.common_chat_thinking_mode(request);
        let plan = common_chat::apply(
            template,
            &bos,
            &eos,
            &messages_json,
            &tools_json,
            common_chat_tool_choice(request.tool_choice),
            thinking_mode,
        )
        .map_err(|error| LlmError::Template(error.to_string()))?;
        if debug::enabled(DebugTopic::Llm) {
            let tool_names = request
                .tools
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>();
            debug::log(
                DebugTopic::Llm,
                None,
                format!(
                    "common/chat plan toolChoice={} thinkingRequested={} thinkingEffective={} supportsThinking={} tools={tool_names:?} format={} reasoningFormat={} grammarLazy={} grammarNeedsPrefill={} generationPrompt={:?} triggerPatterns={:?} triggerTokens={:?} additionalStops={:?}",
                    request.tool_choice.as_str(),
                    self.thinking.as_str(),
                    thinking_mode.as_str(),
                    plan.supports_thinking,
                    plan.format,
                    plan.reasoning_format,
                    plan.grammar_lazy,
                    plan.grammar_needs_prefill,
                    plan.generation_prompt,
                    plan.trigger_patterns,
                    plan.trigger_tokens,
                    plan.additional_stops,
                ),
            );
        }
        Ok(plan)
    }

    /// The prompt of a request, and the common/chat plan when tools or a reasoning policy need it.
    fn render(&self, request: &LlmGenerateInput) -> Result<(Option<CommonChatPlan>, String), LlmError> {
        if request_uses_tools(request) || !matches!(self.thinking, LlmThinking::Auto) || request.thinking.is_some() {
            let plan = self.common_chat_plan(request)?;
            let prompt = plan.prompt.clone();
            return Ok((Some(plan), prompt));
        }
        let messages = request.messages.iter().map(|message| LlamaChatMessage::new(message.role.clone(), message.content.clone()).map_err(|error| LlmError::Request(error.to_string()))).collect::<Result<Vec<_>, _>>()?;
        Ok((None, self.model.apply_chat_template(&self.template, &messages, true).map_err(|error| LlmError::Template(error.to_string()))?))
    }

    fn common_chat_thinking_mode(&self, request: &LlmGenerateInput) -> CommonChatThinkingMode {
        if let Some(thinking) = request.thinking {
            return if thinking { CommonChatThinkingMode::On } else { CommonChatThinkingMode::Off };
        }
        match self.thinking {
            LlmThinking::On => CommonChatThinkingMode::On,
            LlmThinking::Off => CommonChatThinkingMode::Off,
            LlmThinking::Auto => {
                if request_uses_tools(request) {
                    CommonChatThinkingMode::Off
                } else {
                    CommonChatThinkingMode::Auto
                }
            }
        }
    }

    fn special_token_piece(&self, token: LlamaToken) -> String {
        let mut decoder = UTF_8.new_decoder();
        self.model
            .token_to_piece(token, &mut decoder, true, None)
            .unwrap_or_default()
    }
}

fn common_chat_tool_choice(choice: LlmToolChoice) -> CommonChatToolChoice {
    match choice {
        LlmToolChoice::Auto => CommonChatToolChoice::Auto,
        LlmToolChoice::None => CommonChatToolChoice::None,
        LlmToolChoice::Required => CommonChatToolChoice::Required,
    }
}

fn request_uses_tools(request: &LlmGenerateInput) -> bool {
    !request.tools.is_empty()
        || request.messages.iter().any(|message| {
            !message.tool_calls.is_empty()
                || message.tool_call_id.is_some()
                || message.role.eq_ignore_ascii_case("tool")
        })
}

fn oaicompat_messages_json(messages: &[LlmMessageInput]) -> Result<String, LlmError> {
    let messages = messages
        .iter()
        .map(|message| {
            let mut value = json!({
                "role": message.role,
                "content": message.content,
            });
            if let Some(tool_call_id) = message.tool_call_id.as_ref() {
                value["tool_call_id"] = JsonValue::String(tool_call_id.clone());
            }
            if !message.tool_calls.is_empty() {
                value["tool_calls"] = JsonValue::Array(
                    message
                        .tool_calls
                        .iter()
                        .map(|tool_call| {
                            Ok(json!({
                                "id": tool_call.id,
                                "type": "function",
                                "function": {
                                    "name": tool_call.name,
                                    "arguments": serde_json::to_string(&tool_call.arguments)
                                        .map_err(|error| LlmError::Request(error.to_string()))?,
                                }
                            }))
                        })
                        .collect::<Result<Vec<_>, LlmError>>()?,
                );
            }
            Ok(value)
        })
        .collect::<Result<Vec<_>, LlmError>>()?;
    serde_json::to_string(&messages).map_err(|error| LlmError::Request(error.to_string()))
}

fn oaicompat_tools_json(tools: &[LlmToolDefinition]) -> Result<String, LlmError> {
    let tools = tools
        .iter()
        .map(|tool| {
            json!({
                "type": "function",
                "function": {
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": tool.parameters,
                }
            })
        })
        .collect::<Vec<_>>();
    serde_json::to_string(&tools).map_err(|error| LlmError::Request(error.to_string()))
}

/// Gemma 4 opens its answer with a reasoning channel, empty when reasoning is off; the bridge strips `<think>` only.
const THOUGHT: (&str, &str) = ("<|channel>thought", "<channel|>");

/// Where the answer starts after a leading reasoning block and its blanks, `None` while the text may still be one.
fn answer_start(text: &str) -> Option<usize> {
    let (open, close) = THOUGHT;
    let blanks = |text: &str| text.len() - text.trim_start().len();
    let rest = &text[blanks(text)..];
    if rest.len() < open.len() && open.starts_with(rest) { return None; }
    if !rest.starts_with(open) { return Some(0); }
    let after = text.len() - rest.len() + rest.find(close)? + close.len();
    Some(after + blanks(&text[after..]))
}

/// How far the drafts of `answer` go, and whether they go on: up to the markup a call starts with, a `<` that may begin
/// it held back.
fn drafted_until(answer: &str) -> (usize, bool) {
    answer.find("<|").map_or((answer.len() - usize::from(answer.ends_with('<')), true), |markup| (markup, false))
}

fn first_stop(generated: &str, stops: &[String]) -> Option<usize> {
    stops
        .iter()
        .filter(|stop| !stop.is_empty())
        .filter_map(|stop| generated.find(stop))
        .min()
}


#[derive(Debug)]
struct PromptPrefixCache {
    entries: HashMap<String, PromptPrefixCacheEntry>,
    bytes: usize,
    max_bytes: usize,
    clock: u64,
}

#[derive(Debug)]
struct PromptPrefixCacheEntry {
    /// Full prompt from the most recent request using this key. This is kept
    /// only to discover how far the stable prefix moved when compaction or
    /// tool exposure changes the rendered prompt.
    reference_tokens: Vec<LlamaToken>,
    /// Number of tokens represented by `state`. The snapshot can be shorter
    /// than `reference_tokens`: after the first mismatch we intentionally keep
    /// the stable common prefix instead of snapshotting the mutable tail.
    prefix_tokens: usize,
    state: Arc<SeqState>,
    state_bytes: usize,
    last_used: u64,
}

#[derive(Debug)]
enum PrefixCachePlan {
    Disabled,
    Miss {
        capture_tokens: usize,
        common_prefix_tokens: usize,
    },
    Hit {
        prefix_tokens: usize,
        state: Arc<SeqState>,
        state_bytes: usize,
    },
}

#[derive(Debug, Clone, Copy)]
struct PrefixCacheStoreResult {
    stored: bool,
    state_bytes: usize,
    evicted: usize,
}

impl PromptPrefixCache {
    fn new(max_bytes: usize) -> Self {
        Self {
            entries: HashMap::new(),
            bytes: 0,
            max_bytes,
            clock: 0,
        }
    }

    /// `stable`: where the prompt part its next requests share ends (0 when unknown), captured on a first miss.
    fn plan( &mut self, key: &str, prompt_tokens: &[LlamaToken], allow_capture: bool, stable: usize, ) -> PrefixCachePlan {
        if self.max_bytes == 0 {
            return PrefixCachePlan::Disabled;
        }
        self.clock = self.clock.wrapping_add(1);
        let now = self.clock;

        let Some(entry) = self.entries.get(key) else {
            return PrefixCachePlan::Miss {
                capture_tokens: cache_capture_length(prompt_tokens.len(), stable, allow_capture),
                common_prefix_tokens: 0,
            };
        };
        let common_prefix_tokens = crate::helpers::common_prefix_len(&entry.reference_tokens, prompt_tokens);
        let can_restore = entry.prefix_tokens >= MIN_PREFIX_CACHE_TOKENS
            && entry.prefix_tokens < prompt_tokens.len()
            && entry.prefix_tokens <= common_prefix_tokens;
        if can_restore {
            let entry = self.entries.get_mut(key).expect("prefix cache entry still exists");
            entry.last_used = now;
            return PrefixCachePlan::Hit {
                prefix_tokens: entry.prefix_tokens,
                state: Arc::clone(&entry.state),
                state_bytes: entry.state_bytes,
            };
        }

        self.remove(key);
        PrefixCachePlan::Miss {
            capture_tokens: cache_capture_length(
                prompt_tokens.len(),
                common_prefix_tokens,
                allow_capture,
            ),
            common_prefix_tokens,
        }
    }

    fn store( &mut self, key: String, reference_tokens: Vec<LlamaToken>, prefix_tokens: usize, state: Arc<SeqState>, ) -> PrefixCacheStoreResult {
        let state_bytes = state.byte_len();
        self.remove(&key);
        if self.max_bytes == 0 || state_bytes > self.max_bytes {
            return PrefixCacheStoreResult {
                stored: false,
                state_bytes,
                evicted: 0,
            };
        }

        let mut evicted = 0usize;
        while self.bytes.saturating_add(state_bytes) > self.max_bytes {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(key, _)| key.clone());
            let Some(oldest) = oldest else { break; };
            self.remove(&oldest);
            evicted = evicted.saturating_add(1);
        }

        self.clock = self.clock.wrapping_add(1);
        self.bytes = self.bytes.saturating_add(state_bytes);
        self.entries.insert(
            key,
            PromptPrefixCacheEntry {
                reference_tokens,
                prefix_tokens,
                state,
                state_bytes,
                last_used: self.clock,
            },
        );
        PrefixCacheStoreResult {
            stored: true,
            state_bytes,
            evicted,
        }
    }

    fn update_reference(&mut self, key: &str, reference_tokens: Vec<LlamaToken>) {
        self.clock = self.clock.wrapping_add(1);
        if let Some(entry) = self.entries.get_mut(key) {
            entry.reference_tokens = reference_tokens;
            entry.last_used = self.clock;
        }
    }

    fn remove(&mut self, key: &str) -> bool {
        let Some(entry) = self.entries.remove(key) else {
            return false;
        };
        self.bytes = self.bytes.saturating_sub(entry.state_bytes);
        true
    }
}

fn cache_capture_length( prompt_tokens: usize, common_prefix_tokens: usize, allow_capture: bool, ) -> usize {
    if !allow_capture || prompt_tokens < MIN_PREFIX_CACHE_TOKENS {
        return 0;
    }
    if common_prefix_tokens >= MIN_PREFIX_CACHE_TOKENS
        && common_prefix_tokens < prompt_tokens
    {
        common_prefix_tokens
    } else {
        prompt_tokens
    }
}

fn capture_sequence_state( context: &llama_cpp_2::context::LlamaContext<'_>, ) -> Result<Arc<SeqState>, String> {
    context
        .state_seq_get(0, LlamaStateSeqFlags::empty())
        .map(Arc::new)
        .map_err(|error| error.to_string())
}

/// The grammars checked on the token the other samplers chose, and applied to the whole vocabulary only when they refuse
/// it, as llama.cpp's server does: applied to Gemma 4's 262 144 tokens they cost ~48 ms on every token.
struct CheckFirst { grammars: Vec<LlamaSampler>, rest: LlamaSampler }

impl CheckFirst {
    /// The token, accepted by every sampler once: accepting it twice advanced a grammar twice and aborted the daemon on
    /// `GGML_ASSERT(!stacks.empty())` (`llama_sampler_sample` accepts it itself).
    fn sample(&mut self, context: &llama_cpp_2::context::LlamaContext<'_>, index: i32) -> LlamaToken {
        if self.grammars.is_empty() { return self.rest.sample(context, index); }
        let mut candidates = context.token_data_array_ith(index);
        candidates.apply_sampler(&self.rest);
        let allowed = candidates.selected_token().filter(|&token| {
            let mut alone = LlamaTokenDataArray::new(vec![LlamaTokenData::new(token, 1.0, 0.0)], false);
            self.grammars.iter().for_each(|grammar| alone.apply_sampler(grammar));
            alone.data[0].logit().is_finite()
        });
        let token = allowed.unwrap_or_else(|| {
            let mut candidates = context.token_data_array_ith(index);
            self.grammars.iter().for_each(|grammar| candidates.apply_sampler(grammar));
            candidates.apply_sampler(&self.rest);
            candidates.selected_token().unwrap_or_else(|| context.model.token_eos())
        });
        self.grammars.iter_mut().for_each(|grammar| grammar.accept(token));
        self.rest.accept(token);
        token
    }
}

/// The context a generation decodes in, the assistant drafting for it when the node has one (`OGD_LLM_DRAFT_MODEL`).
enum Target<'a> { Plain(LlamaContext<'a>), Drafted(Box<MtpSpeculative<'a>>) }

impl<'a> Target<'a> {
    fn context(&self) -> &LlamaContext<'a> { match self { Self::Plain(context) => context, Self::Drafted(drafted) => drafted.target_context() } }
    fn context_mut(&mut self) -> &mut LlamaContext<'a> { match self { Self::Plain(context) => context, Self::Drafted(drafted) => drafted.target_context_mut() } }
    /// Decodes `batch`, the assistant then reading the model's hidden states of it.
    fn decode(&mut self, batch: &mut LlamaBatch<'_>) -> Result<(), LlmError> {
        self.context_mut().decode(batch).map_err(|error| LlmError::Runtime(error.to_string()))?;
        if let Self::Drafted(drafted) = self { drafted.process(batch).map_err(|error| LlmError::Runtime(error.to_string()))?; }
        Ok(())
    }
    /// The assistant's drafts after `token` at `position`, at most `room`; none without an assistant.
    fn draft(&mut self, position: i32, token: LlamaToken, read: &[LlamaToken], room: usize) -> Result<Vec<LlamaToken>, LlmError> {
        let Self::Drafted(drafted) = self else { return Ok(Vec::new()) };
        // Drafts not checked would leave the assistant waiting for the count kept: none is asked for then.
        if room == 0 { return Ok(Vec::new()); }
        let mut drafts = drafted.draft(position, token, read).map_err(|error| LlmError::Runtime(error.to_string()))?;
        drafts.truncate(room);
        Ok(drafts)
    }
    /// The first `kept` drafts after the token at `position` stay: the cache forgets the others, the assistant learns how many.
    fn keep(&mut self, position: i32, kept: usize) -> Result<(), LlmError> {
        let Self::Drafted(drafted) = self else { return Ok(()) };
        let after = u32::try_from(i64::from(position) + 1 + kept as i64).map_err(|_| LlmError::Runtime("draft position overflow".to_owned()))?;
        drafted.target_context_mut().clear_kv_cache_seq(Some(0), Some(after), None).map_err(|error| LlmError::Runtime(error.to_string()))?;
        drafted.accept(u16::try_from(kept).unwrap_or(u16::MAX)).map_err(|error| LlmError::Runtime(error.to_string()))
    }
}

/// Decodes `tokens` from `start` in chunks of `PROMPT_CHUNK`, a background run letting a waiting interactive one go first
/// before each; `false` if it was cancelled meanwhile.
fn decode_yielding(target: &mut Target<'_>, batch: &mut LlamaBatch<'_>, tokens: &[LlamaToken], start: usize, run: &mut ScheduledRun) -> Result<bool, LlmError> {
    for (index, chunk) in tokens.chunks(PROMPT_CHUNK).enumerate() {
        if run.is_cancelled() || !run.yield_to_interactive()? { return Ok(false); }
        batch.clear();
        add_tokens_at(batch, chunk, start + index * PROMPT_CHUNK)?;
        target.decode(batch)?;
    }
    Ok(true)
}

/// A generation cancelled before it produced anything.
fn cancelled(started: Instant) -> LlmGenerationStats {
    LlmGenerationStats { prompt_tokens: 0, cached_prompt_tokens: 0, completion_tokens: 0, elapsed_ms: elapsed_millis(started), finish_reason: "cancelled", draft_tokens: 0, accepted_tokens: 0 }
}

fn add_tokens_at( batch: &mut LlamaBatch<'_>, tokens: &[LlamaToken], start_position: usize, ) -> Result<(), LlmError> {
    for (offset, token) in tokens.iter().enumerate() {
        let absolute = start_position
            .checked_add(offset)
            .ok_or_else(|| LlmError::Request("prompt position overflow".to_owned()))?;
        let position = i32::try_from(absolute)
            .map_err(|_| LlmError::Request("prompt position exceeds i32::MAX".to_owned()))?;
        let logits = offset.saturating_add(1) == tokens.len();
        batch
            .add(*token, position, &[0], logits)
            .map_err(|error| LlmError::Runtime(error.to_string()))?;
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct SelectedGpu {
    index: usize,
    name: String,
    description: String,
    backend: String,
    memory_total: usize,
    memory_free: usize,
}

/// Model parameters for the configured device: on CUDA, every visible device (`CUDA_VISIBLE_DEVICES` restricts them),
/// the model spread over them by `OGD_LLM_SPLIT` (whole layers by default, in proportion to each card's free memory).
fn model_params_for_config( backend: &LlamaBackend, config: &LlmConfig, ) -> Result<(LlamaModelParams, Vec<SelectedGpu>), LlmError> {
    let cpu = || (LlamaModelParams::default().with_n_gpu_layers(0), Vec::new());
    let gpus: Vec<SelectedGpu> = list_llama_ggml_backend_devices().iter().filter(|device| device.backend.eq_ignore_ascii_case("cuda")).map(selected_gpu).collect();
    let offload = backend.supports_gpu_offload();
    match config.device {
        LlmDevice::Cpu => return Ok(cpu()),
        LlmDevice::Auto if !offload || gpus.is_empty() => return Ok(cpu()),
        LlmDevice::Cuda if !offload || gpus.is_empty() => {
            let (problem, hint) = match (offload, cfg!(feature = "cuda")) {
                (false, true) => ("llama.cpp reports no usable GPU offload backend", "the CUDA backend is compiled in; check the NVIDIA driver and container runtime"),
                (false, false) => ("llama.cpp reports no usable GPU offload backend", "build og-core with the `cuda` feature, or provide a dynamic CUDA backend"),
                (true, true) => ("no CUDA device is visible to llama.cpp", "check CUDA visibility and the NVIDIA container runtime"),
                (true, false) => ("no CUDA device is visible to llama.cpp", "build og-core with the `cuda` feature"),
            };
            return Err(LlmError::Backend(format!("OGD_LLM_DEVICE=cuda requested, but {problem}; {hint}")));
        }
        LlmDevice::Auto | LlmDevice::Cuda => {}
    }
    let indexes: Vec<usize> = gpus.iter().map(|gpu| gpu.index).collect();
    let split = match config.split { LlmSplit::Layer => LlamaSplitMode::Layer, LlmSplit::Row => LlamaSplitMode::Row, LlmSplit::Tensor => LlamaSplitMode::Tensor };
    let mut params = LlamaModelParams::default().with_devices(&indexes).map_err(|error| LlmError::Backend(format!("cannot select CUDA devices {indexes:?}: {error}")))?;
    if gpus.len() > 1 { params = params.with_split_mode(split); }
    params = match config.gpu_layers { LlmGpuLayers::Auto => params, LlmGpuLayers::All => params.with_n_gpu_layers(u32::MAX), LlmGpuLayers::Count(count) => params.with_n_gpu_layers(count) };
    if let Some(pattern) = cpu_moe_pattern(config.cpu_moe) {
        // llama.cpp keeps the pattern's pointer for the model's life: one model is loaded per process, the few bytes are leaked once.
        let pattern = Box::leak(std::ffi::CString::new(pattern).map_err(|error| LlmError::Backend(error.to_string()))?.into_boxed_c_str());
        std::pin::Pin::new(&mut params).add_cpu_buft_override(pattern);
    }
    Ok((params, gpus))
}

/// The tensors `OGD_LLM_CPU_MOE` keeps in host memory: the experts of its first `layers` layers (all of them past the
/// model's), as llama.cpp's `--n-cpu-moe`.
fn cpu_moe_pattern(layers: u32) -> Option<String> {
    let experts = r"\.ffn_(up|down|gate|gate_up)_(ch|)exps";
    match layers {
        0 => None,
        u32::MAX => Some(experts.to_owned()),
        layers => Some(format!(r"^blk\.({}){experts}", (0..layers).map(|layer| layer.to_string()).collect::<Vec<_>>().join("|"))),
    }
}

fn selected_gpu(device: &llama_cpp_2::LlamaBackendDevice) -> SelectedGpu {
    SelectedGpu { index: device.index, name: device.name.clone(), description: device.description.clone(), backend: device.backend.clone(), memory_total: device.memory_total, memory_free: device.memory_free }
}

fn log_device_selection( backend: &LlamaBackend, config: &LlmConfig, selected: &[SelectedGpu], ) {
    eprintln!("[llm] backend.cuda.compiled={} backend.gpuOffload={}", cfg!(feature = "cuda"), backend.supports_gpu_offload());
    eprintln!("[llm] device.requested={}", config.device.as_str());
    if selected.is_empty() {
        eprintln!("[llm] device.selected=cpu");
        if !matches!(config.gpu_layers, LlmGpuLayers::Auto) { eprintln!("[llm] gpuLayers.requested={} ignored because CPU is selected", config.gpu_layers.label()); }
        return;
    }
    for device in selected {
        eprintln!("[llm] device.selected=cuda:{} backend={} name={:?} description={:?} gpu.vram.total={} MiB gpu.vram.free={} MiB", device.index, device.backend, device.name, device.description, bytes_to_mib(device.memory_total), bytes_to_mib(device.memory_free));
    }
    let split = if selected.len() > 1 { config.split.as_str() } else { "none" };
    eprintln!("[llm] gpus={} split={split} gpuLayers.requested={} cpuMoe={}", selected.len(), config.gpu_layers.label(), match config.cpu_moe { u32::MAX => "all".to_owned(), layers => layers.to_string() });
}

fn bytes_to_mib(bytes: usize) -> usize {
    bytes / (1024 * 1024)
}

fn model_name(path: &Path) -> String {
    path.file_name()
        .and_then(|value| value.to_str())
        .map_or_else(|| path.display().to_string(), |value| value.to_owned())
}

#[derive(Debug, Clone, PartialEq)]
pub enum LlmGenerationEvent {
    /// The answer as it is written, asked by `drafts`: shown meanwhile, replaced by the answer or the call.
    Draft(String),
    Text(String),
    ToolCall {
        id: String,
        name: String,
        arguments: JsonValue,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LlmGenerationStats {
    pub prompt_tokens: u64,
    pub cached_prompt_tokens: u64,
    pub completion_tokens: u64,
    pub elapsed_ms: u64,
    pub finish_reason: &'static str,
    /// Tokens the assistant drafted (`OGD_LLM_DRAFT_MODEL`), and those of them the model kept.
    pub draft_tokens: u64,
    pub accepted_tokens: u64,
}

crate::helpers::described! {
#[derive(Debug)]
pub enum LlmError {
    Unconfigured => "LLM service is not configured",
    Busy(message: String) => "{message}",
    Backend(message: String) => "{message}",
    Model(message: String) => "{message}",
    Template(message: String) => "{message}",
    Request(message: String) => "{message}",
    Runtime(message: String) => "{message}",
}
}

impl LlmError {
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Unconfigured => "llm.unconfigured",
            Self::Busy(_) => "llm.queue_full",
            Self::Backend(_) => "llm.backend_failed",
            Self::Model(_) => "llm.model_failed",
            Self::Template(_) => "llm.template_failed",
            Self::Request(_) => "llm.invalid_request",
            Self::Runtime(_) => "llm.generation_failed",
        }
    }
}

impl Error for LlmError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test] fn cpu_moe_keeps_the_experts_of_the_first_layers_in_host_memory() { assert_eq!(cpu_moe_pattern(0), None); assert_eq!(cpu_moe_pattern(3).as_deref(), Some(r"^blk\.(0|1|2)\.ffn_(up|down|gate|gate_up)_(ch|)exps")); assert_eq!(cpu_moe_pattern(u32::MAX).as_deref(), Some(r"\.ffn_(up|down|gate|gate_up)_(ch|)exps")); }
    #[test] fn a_leading_reasoning_block_is_not_the_answer() { assert_eq!(answer_start("<|channel>thought\n<channel|>Salut !"), Some(28)); assert_eq!(answer_start("  <|chan"), None); assert_eq!(answer_start("<|channel>thought\nhmm"), None); assert_eq!(answer_start("Salut"), Some(0)); assert_eq!(answer_start(""), None); }
    #[test] fn drafts_stop_where_a_call_begins() { assert_eq!(["Bonjour", "Bonjour <", "a < b", "Je regarde.<|tool_call>call:x"].map(drafted_until), [(7, true), (8, true), (5, true), (11, false)]); }
    #[test] fn common_prefix_stops_at_first_difference() { let left = [ LlamaToken::new(1), LlamaToken::new(2), LlamaToken::new(3), LlamaToken::new(4), ]; let right = [ LlamaToken::new(1), LlamaToken::new(2), LlamaToken::new(9), LlamaToken::new(4), ]; assert_eq!(crate::helpers::common_prefix_len(&left, &right), 2); }
    #[test] fn cache_capture_prefers_stable_common_prefix() { assert_eq!(cache_capture_length(1000, 0, true), 1000); assert_eq!(cache_capture_length(1000, 650, true), 650); assert_eq!(cache_capture_length(1000, 64, true), 1000); assert_eq!(cache_capture_length(1000, 650, false), 0); }
}
