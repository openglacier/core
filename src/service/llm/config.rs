#![cfg_attr(rustfmt, rustfmt_skip)]
use std::{
    env,
    error::Error,
    num::NonZeroU32,
    path::PathBuf,
};

const DEFAULT_CONTEXT_SIZE: u32 = 4096;
/// The tokens one answer may take: those the Agent asks for its synthesis (`OGD_AGENT_SYNTHESIS_MAX_TOKENS`).
const DEFAULT_MAX_TOKENS: u32 = 1024;
const DEFAULT_SEED: u32 = 1234;
const DEFAULT_MAX_PARALLEL: u32 = 1;
const DEFAULT_QUEUE_SIZE: u32 = 16;
const DEFAULT_DRAFT_TOKENS: u32 = 3;
/// Room for the prefixes of a Place (routing and intent): the state of a 31B dense model at 4k tokens is 1.1 GiB.
const DEFAULT_PREFIX_CACHE_MAX_BYTES: u64 = 4 * 1024 * 1024 * 1024;
const _: () = assert!(DEFAULT_CONTEXT_SIZE > 0 && DEFAULT_MAX_TOKENS > 0 && DEFAULT_MAX_PARALLEL > 0);

crate::helpers::named! {
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LlmDevice {
    Auto => "auto",
    Cpu => "cpu",
    Cuda => "cuda",
}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LlmGpuLayers {
    Auto,
    All,
    Count(u32),
}

impl LlmGpuLayers {
    pub fn label(self) -> String {
        match self {
            Self::Auto => "auto".to_owned(),
            Self::All => "all".to_owned(),
            Self::Count(value) => value.to_string(),
        }
    }
}

crate::helpers::named! {
/// How a model is spread over several GPUs (`OGD_LLM_SPLIT`): whole layers per card (default), or each matrix cut across them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LlmSplit { Layer => "layer", Row => "row", Tensor => "tensor" }
}

crate::helpers::named! {
/// Type of the attention cache, keys and values alike (`OGD_LLM_KV_CACHE`, `q8_0` by default: half of `f16`, the Agent
/// bench no worse); a quantized one needs flash attention, which llama.cpp then turns on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LlmKvCache { F16 => "f16", Q8_0 => "q8_0", Q4_0 => "q4_0" }
}

crate::helpers::named! {
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LlmThinking {
    Auto => "auto",
    On => "on",
    Off => "off",
}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LlmConfig {
    pub model_path: Option<PathBuf>,
    pub context_size: NonZeroU32,
    pub threads: Option<i32>,
    pub max_tokens: u32,
    pub seed: u32,
    pub max_parallel: u32,
    pub queue_size: u32,
    pub chat_template: Option<String>,
    pub device: LlmDevice,
    pub gpu_layers: LlmGpuLayers,
    /// Layers, from the first, whose mixture-of-experts weights stay in host memory while the rest of the model goes
    /// to the GPUs (`OGD_LLM_CPU_MOE`, a count or `all`; llama.cpp's `--n-cpu-moe`): a MoE larger than the cards
    /// keeps on them what every token reads. 0: none.
    pub cpu_moe: u32,
    /// Split of the model over every visible CUDA device (restricted by `CUDA_VISIBLE_DEVICES`); unused with one.
    pub split: LlmSplit,
    /// Thinking policy for chat-template rendering. `auto` preserves the
    /// existing tool-safe behavior: native/template behavior without tools and
    /// no-think for tool-oriented turns. `on` and `off` force the mode for all
    /// generations through llama.cpp common/chat.
    pub thinking: LlmThinking,
    /// Maximum host-memory budget used by ephemeral llama.cpp sequence-state
    /// snapshots for intra-Agent prompt-prefix reuse. Set to 0 to disable.
    pub prefix_cache_max_bytes: u64,
    pub kv_cache: LlmKvCache,
    /// Cache of the sliding-window layers as long as the context (`OGD_LLM_SWA_FULL=on`). Off by default: those layers
    /// keep their window only (Gemma 4: 50 layers of 60, 1 024 positions), the same attention in a fraction of the memory.
    pub swa_full: bool,
    /// Pooling of `llm.embed` (`OGD_LLM_POOLING`: mean, cls, last or none); `None` keeps the model's own.
    pub pooling: Option<LlmPooling>,
    /// The assistant that drafts the model's next tokens (`OGD_LLM_DRAFT_MODEL`, a `gemma4-assistant` GGUF such as the MTP
    /// assistant of Gemma 4 31B): the model checks the drafts in one pass and keeps those it would have written itself.
    /// `None`: no drafts.
    pub draft_model_path: Option<PathBuf>,
    /// Tokens the assistant drafts per step (`OGD_LLM_DRAFT_TOKENS`): 3 to 4 measured best, and a batch of 7 has no
    /// attention kernel for a q8_0 cache on a P100.
    pub draft_tokens: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LlmPooling { None, Mean, Cls, Last }

impl LlmConfig {
    pub fn from_environment() -> Result<Self, LlmConfigError> {
        let pooling = [("", None), ("model", None), ("none", Some(LlmPooling::None)), ("mean", Some(LlmPooling::Mean)), ("cls", Some(LlmPooling::Cls)), ("last", Some(LlmPooling::Last))];
        let gpu_layers = match var("OGD_LLM_GPU_LAYERS")? {
            None => LlmGpuLayers::Auto,
            Some(value) => match value.trim().to_ascii_lowercase().as_str() {
                "auto" => LlmGpuLayers::Auto, "all" => LlmGpuLayers::All,
                layers => LlmGpuLayers::Count(layers.parse().map_err(|source| LlmConfigError::Integer { name: "OGD_LLM_GPU_LAYERS", value: value.clone(), source })?),
            },
        };
        let cpu_moe = match var("OGD_LLM_CPU_MOE")? {
            None => 0,
            Some(value) if value.trim().eq_ignore_ascii_case("all") => u32::MAX,
            Some(value) => value.trim().parse().map_err(|source| LlmConfigError::Integer { name: "OGD_LLM_CPU_MOE", value: value.clone(), source })?,
        };
        Ok(Self {
            model_path: crate::helpers::env_text("OGD_LLM_MODEL").map(PathBuf::from),
            context_size: NonZeroU32::new(positive("OGD_LLM_CONTEXT_SIZE", DEFAULT_CONTEXT_SIZE)?).unwrap_or(NonZeroU32::MIN),
            // Every core by default: llama.cpp's own default (4, and one busy core measured with a 35B partly on CPU)
            // leaves the CPU part of a model idle.
            threads: match var("OGD_LLM_THREADS")? { Some(_) => Some(positive("OGD_LLM_THREADS", 1)?), None => std::thread::available_parallelism().ok().and_then(|cores| i32::try_from(cores.get()).ok()) },
            max_tokens: positive("OGD_LLM_MAX_TOKENS", DEFAULT_MAX_TOKENS)?,
            seed: integer("OGD_LLM_SEED", DEFAULT_SEED)?,
            max_parallel: positive("OGD_LLM_MAX_PARALLEL", DEFAULT_MAX_PARALLEL)?,
            queue_size: integer("OGD_LLM_QUEUE_SIZE", DEFAULT_QUEUE_SIZE)?,
            chat_template: crate::helpers::env_text("OGD_LLM_CHAT_TEMPLATE"),
            device: choice("OGD_LLM_DEVICE", LlmDevice::Auto, &[("auto", LlmDevice::Auto), ("cpu", LlmDevice::Cpu), ("cuda", LlmDevice::Cuda)], "auto, cpu or cuda")?,
            gpu_layers,
            cpu_moe,
            split: choice("OGD_LLM_SPLIT", LlmSplit::Layer, &[("layer", LlmSplit::Layer), ("row", LlmSplit::Row), ("tensor", LlmSplit::Tensor)], "layer, row or tensor")?,
            thinking: choice("OGD_LLM_THINKING", LlmThinking::Auto, &[("auto", LlmThinking::Auto), ("on", LlmThinking::On), ("true", LlmThinking::On), ("1", LlmThinking::On), ("off", LlmThinking::Off), ("false", LlmThinking::Off), ("0", LlmThinking::Off)], "auto, on or off")?,
            prefix_cache_max_bytes: integer("OGD_LLM_PREFIX_CACHE_MAX_BYTES", DEFAULT_PREFIX_CACHE_MAX_BYTES)?,
            kv_cache: choice("OGD_LLM_KV_CACHE", LlmKvCache::Q8_0, &[("f16", LlmKvCache::F16), ("q8_0", LlmKvCache::Q8_0), ("q4_0", LlmKvCache::Q4_0)], "f16, q8_0 or q4_0")?,
            swa_full: choice("OGD_LLM_SWA_FULL", false, &[("on", true), ("true", true), ("1", true), ("off", false), ("false", false), ("0", false)], "on or off")?,
            pooling: choice("OGD_LLM_POOLING", None, &pooling, "model, mean, cls, last or none")?,
            draft_model_path: crate::helpers::env_text("OGD_LLM_DRAFT_MODEL").map(PathBuf::from),
            draft_tokens: positive("OGD_LLM_DRAFT_TOKENS", DEFAULT_DRAFT_TOKENS)?,
        })
    }
}

fn var(name: &'static str) -> Result<Option<String>, LlmConfigError> { crate::helpers::env_var(name).map_err(|source| LlmConfigError::Environment { name, source }) }

/// An integer setting, `default` when it is unset.
fn integer<T: std::str::FromStr<Err = std::num::ParseIntError>>(name: &'static str, default: T) -> Result<T, LlmConfigError> {
    var(name)?.map_or(Ok(default), |value| value.parse().map_err(|source| LlmConfigError::Integer { name, value, source }))
}

/// An integer setting greater than zero.
fn positive<T: std::str::FromStr<Err = std::num::ParseIntError> + PartialOrd + Default>(name: &'static str, default: T) -> Result<T, LlmConfigError> {
    let value = integer(name, default)?;
    if value <= T::default() { return Err(LlmConfigError::Invalid(format!("{name} must be greater than zero"))); }
    Ok(value)
}

/// A setting among `choices` (in any case), `default` when it is unset.
fn choice<T: Copy>(name: &'static str, default: T, choices: &[(&str, T)], expected: &str) -> Result<T, LlmConfigError> {
    let Some(value) = var(name)? else { return Ok(default) };
    let key = value.trim().to_ascii_lowercase();
    choices.iter().find(|(word, _)| *word == key).map(|(_, choice)| *choice).ok_or_else(|| LlmConfigError::Invalid(format!("{name} must be one of {expected}; got {value:?}")))
}

crate::helpers::described! {
#[derive(Debug)]
pub enum LlmConfigError {
    Environment { name: &'static str, source: env::VarError } => "cannot read {name}: {source}",
    Integer { name: &'static str, value: String, source: std::num::ParseIntError } => "invalid {name} value {value:?}: {source}",
    Invalid(message: String) => "{message}",
}
}

impl Error for LlmConfigError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Environment { source, .. } => Some(source),
            Self::Integer { source, .. } => Some(source),
            Self::Invalid(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test] fn thinking_labels_are_stable() { assert_eq!(LlmThinking::Auto.as_str(), "auto"); assert_eq!(LlmThinking::On.as_str(), "on"); assert_eq!(LlmThinking::Off.as_str(), "off"); }
}
