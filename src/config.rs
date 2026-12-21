// ─── config.rs ───────────────────────────────────────────────
// This module is responsible for reading the user's YAML configuration file
// and turning it into typed Rust structs so the rest of the program can use
// the settings safely.
//
// We also allow certain sensitive values (tokens, port) to be overridden by
// environment variables at runtime, which is useful for Docker deployments.
// ──────────────────────────────────────────────────────────────

use std::collections::HashMap;
use std::env;
use std::path::PathBuf;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_yaml::Value;

// ──────────────────────────────────────────────────────────────
// Top-level configuration struct
// ──────────────────────────────────────────────────────────────
// This matches the *root* of the YAML file. Every field here is a section
// that appears at the top level in `config.yaml`.
//
// Example:
//   pnyx:
//     ...
//   iris:
//     ...
//   models:
//     ...
//
// `#[derive(Debug, Clone)]` tells Rust to automatically generate:
//   • Debug  – pretty-printing for log messages
//   • Clone  – ability to duplicate the struct in memory
//
// ──────────────────────────────────────────────────────────────
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub pnyx: PnyxConfig, // Gateway connection settings
    pub iris: IrisConfig,
    // Local models are global and shared across every PNYX profile. A profile
    // only selects which PNYX token (key) to use; it partitions external models.
    pub models: HashMap<String, ModelConfig>,
    #[serde(skip)]
    pub config_path: PathBuf, // Not serialized — used for write-back
    #[serde(skip)]
    pub read_only: bool, // Not serialized — set via IRIS_CONFIG_READONLY env var
}

// ──────────────────────────────────────────────────────────────
// PNYX gateway connection settings
// ──────────────────────────────────────────────────────────────
// ──────────────────────────────────────────────────────────────
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PnyxConfig {
    pub base_url: String,     // e.g. "https://gateway.pnyxai.com"
    pub service_name: String, // e.g. "text-generation"
    pub profile_tokens: HashMap<String, String>,
    pub default_profile: String,
}

impl PnyxConfig {
    /// Build the full gateway URL: {base_url}/relay/{service_name}
    pub fn gateway_relay_url(&self) -> String {
        format!(
            "{}/relay/{}",
            self.base_url.trim_end_matches('/'),
            self.service_name
        )
    }
    pub fn gateway_insights_url(&self) -> String {
        format!("{}/insights", self.base_url.trim_end_matches('/'))
    }
    pub fn gateway_traces_url(&self) -> String {
        format!("{}/traces", self.base_url.trim_end_matches('/'))
    }

    pub fn access_token(&self, profile: Option<&str>) -> &str {
        profile
            .and_then(|name| self.profile_tokens.get(name))
            .or_else(|| self.profile_tokens.get(&self.default_profile))
            .or_else(|| self.profile_tokens.get("default"))
            .expect("PnyxConfig must contain at least one profile token")
    }

    /// Returns true when `name` matches a configured profile token key.
    /// Used to recognise a profile embedded in the request URL path
    /// (e.g. `/<profile>/v1/...`) so the matching token can be selected.
    pub fn is_known_profile(&self, name: &str) -> bool {
        self.profile_tokens.contains_key(name)
    }
}

// ──────────────────────────────────────────────────────────────
// Iris-sidecar-specific settings
// ──────────────────────────────────────────────────────────────
// If the whole `iris:` block is missing, we create an `IrisConfig::default()`.
// ──────────────────────────────────────────────────────────────
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IrisConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token: Option<String>, // Optional bearer token clients must send to Iris
    pub port: u16, // TCP port to listen on (default 8080)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fallback: Option<FallbackConfig>, // Optional fallback to local model on gateway errors
    #[serde(skip_serializing_if = "Option::is_none")]
    pub web_ui: Option<WebUiConfig>, // Optional web UI dashboard configuration
}

impl Default for IrisConfig {
    fn default() -> Self {
        IrisConfig {
            token: None,
            port: default_port(),
            fallback: None,
            web_ui: None,
        }
    }
}

// ──────────────────────────────────────────────────────────────
// Fallback configuration
// ──────────────────────────────────────────────────────────────
// Controls whether Iris should forward requests to a local model when the
// gateway fails or returns a non-success status code.
// ──────────────────────────────────────────────────────────────
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FallbackConfig {
    pub on_gateway_error: bool, // When true, fallback on any gateway error or non-success status
    pub fallback_model: String, // "random" or a specific model tag
}

// ──────────────────────────────────────────────────────────────
// Web UI configuration
// ──────────────────────────────────────────────────────────────
// Controls the built-in admin dashboard server.
// ──────────────────────────────────────────────────────────────
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebUiConfig {
    pub enabled: bool,
    pub port: u16,
    #[serde(default = "default_bind_address")]
    pub bind_address: String,
}

// ──────────────────────────────────────────────────────────────
// Per-model configuration (mandatory fields)
// ──────────────────────────────────────────────────────────────
// Each entry under the `models:` map in YAML becomes one of these structs.
//
// Fields:
//   • endpoint          – Base URL of the local model (e.g. http://localhost:1234)
//   • model_name        – Model identifier to send in the JSON payload
//   • max_model_len     – Context length (in tokens) of the model.
//   • input/output/cache – Optional: USD per 1M tokens (input, output, cached).
//                         Absent or null means 0, so pre-cost configs keep
//                         working and are advertised to the gateway as 0.
//   • custom_api_path   – Optional: overrides the incoming request path when
//                         Iris calls this local model.
//   • custom_headers    – Optional: extra HTTP headers sent to this local model
//                         on generation and health-check requests (e.g. auth).
// ──────────────────────────────────────────────────────────────
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelConfig {
    pub endpoint: String,   // Base URL of the local model
    pub model_name: String, // Model identifier to use in the JSON payload
    pub max_model_len: u64, // Context length (tokens) of the model
    #[serde(default, skip_serializing_if = "is_zero")]
    pub input: f64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub output: f64,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub cache: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub custom_api_path: Option<String>, // Optional path override for local model calls
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub custom_headers: HashMap<String, String>, // Optional headers sent to the local model
}

// ──────────────────────────────────────────────────────────────
// Default-value helpers
// ──────────────────────────────────────────────────────────────
// These plain functions are referenced by `#[serde(default = "...")]`.
// They must return the exact type of the field they serve.
// ──────────────────────────────────────────────────────────────
fn is_zero(value: &f64) -> bool {
    *value == 0.0
}

/// A usable cost: a finite, non-negative number of USD per 1M tokens.
pub fn is_valid_cost(cost: f64) -> bool {
    cost.is_finite() && cost >= 0.0
}

/// Read an optional per-model cost (USD per 1M tokens).
/// Absent or null means "no cost set" and becomes 0.0, which keeps older
/// configs working and makes the `Pnyx-Local-Suppliers` header advertise 0.
/// A present value must be a finite, non-negative number.
fn model_cost_from_value(value: Option<&Value>, field: &str) -> Result<f64> {
    let Some(value) = value else {
        return Ok(0.0);
    };
    if value.is_null() {
        return Ok(0.0);
    }
    let cost = value.as_f64().ok_or_else(|| {
        anyhow::anyhow!("Invalid field: {field} must be a number of USD per 1M tokens")
    })?;
    if !is_valid_cost(cost) {
        anyhow::bail!("Invalid field: {field} must be a finite, non-negative number");
    }
    Ok(cost)
}

fn default_base_url() -> String {
    "https://gateway.pnyxai.com".to_string()
}

fn default_service_name() -> String {
    "text-generation".to_string()
}

fn default_port() -> u16 {
    8080
}

fn default_bind_address() -> String {
    "0.0.0.0".to_string()
}

/// Parse a boolean from an environment variable.
/// Accepts "true", "1", "yes" (case-insensitive); anything else is false.
fn parse_bool_env(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "true" | "1" | "yes"
    )
}

// ──────────────────────────────────────────────────────────────
// Manual parsing from serde_yaml::Value
// ──────────────────────────────────────────────────────────────
impl Config {
    fn from_value(value: Value, config_path: PathBuf) -> Result<Self> {
        let pnyx = PnyxConfig::from_value(value.get("pnyx"))
            .with_context(|| "Missing or invalid required section: pnyx")?;
        let iris =
            IrisConfig::from_value(value.get("iris")).with_context(|| "Invalid section: iris")?;
        let models = match value.get("models") {
            Some(v) => models_from_value(v)?,
            None => HashMap::new(),
        };
        Ok(Config {
            pnyx,
            iris,
            models,
            config_path,
            read_only: false,
        })
    }
}

impl PnyxConfig {
    fn from_value(value: Option<&Value>) -> Result<Self> {
        let value = value.ok_or_else(|| anyhow::anyhow!("Missing required section: pnyx"))?;
        let base_url = value
            .get("base_url")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .unwrap_or_else(|| default_base_url());
        let service_name = value
            .get("service_name")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .unwrap_or_else(|| default_service_name());
        let mut profile_tokens = match value.get("profile_tokens") {
            Some(tokens) => serde_yaml::from_value::<HashMap<String, String>>(tokens.clone())
                .with_context(|| "pnyx.profile_tokens must be a map of profile names to tokens")?,
            None => HashMap::new(),
        };
        if let Some(access_token) = value.get("access_token").and_then(|v| v.as_str()) {
            profile_tokens.insert("default".to_string(), access_token.to_string());
        }
        if profile_tokens.is_empty() {
            anyhow::bail!("Missing required field: pnyx.profile_tokens");
        }
        let default_profile = value
            .get("default_profile")
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .unwrap_or_else(|| "default".to_string());
        Ok(PnyxConfig {
            base_url,
            service_name,
            profile_tokens,
            default_profile,
        })
    }
}

impl IrisConfig {
    fn from_value(value: Option<&Value>) -> Result<Self> {
        match value {
            Some(v) => {
                let token = v
                    .get("token")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());
                let port = v
                    .get("port")
                    .and_then(|v| v.as_u64())
                    .map(|p| p as u16)
                    .unwrap_or_else(|| default_port());
                let fallback = v
                    .get("fallback")
                    .map(|f| FallbackConfig::from_value(f))
                    .transpose()
                    .with_context(|| "Invalid section: iris.fallback")?;
                let web_ui = v
                    .get("web_ui")
                    .and_then(|v| v.as_mapping())
                    .map(|_| WebUiConfig::from_value(v.get("web_ui")))
                    .transpose()
                    .with_context(|| "Invalid section: iris.web_ui")?;
                Ok(IrisConfig {
                    token,
                    port,
                    fallback,
                    web_ui,
                })
            }
            None => Ok(IrisConfig::default()),
        }
    }
}

impl FallbackConfig {
    fn from_value(value: &Value) -> Result<Self> {
        let on_gateway_error = value
            .get("on_gateway_error")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let fallback_model = value
            .get("fallback_model")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .ok_or_else(|| anyhow::anyhow!("Missing required field: fallback.fallback_model"))?;
        Ok(FallbackConfig {
            on_gateway_error,
            fallback_model,
        })
    }
}

impl WebUiConfig {
    fn from_value(value: Option<&Value>) -> Result<Self> {
        let value = value.ok_or_else(|| anyhow::anyhow!("Missing web_ui config value"))?;
        let enabled = value
            .get("enabled")
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        let port = value
            .get("port")
            .and_then(|v| v.as_u64())
            .map(|p| p as u16)
            .unwrap_or(8081);
        let bind_address = value
            .get("bind_address")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .unwrap_or_else(|| default_bind_address());
        Ok(WebUiConfig {
            enabled,
            port,
            bind_address,
        })
    }
}

impl ModelConfig {
    fn from_value(value: Option<&Value>) -> Result<Self> {
        let value = value.ok_or_else(|| anyhow::anyhow!("Missing model config value"))?;
        let endpoint = value
            .get("endpoint")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .ok_or_else(|| anyhow::anyhow!("Missing required field: endpoint"))?;
        let model_name = value
            .get("model_name")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
            .ok_or_else(|| anyhow::anyhow!("Missing required field: model_name"))?;
        let max_model_len = value
            .get("max_model_len")
            .and_then(|v| v.as_u64())
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Missing required field: max_model_len (must be a positive integer of tokens)"
                )
            })?;
        if max_model_len == 0 {
            anyhow::bail!("Invalid field: max_model_len must be greater than 0");
        }
        let input = model_cost_from_value(value.get("input"), "input")?;
        let output = model_cost_from_value(value.get("output"), "output")?;
        let cache = model_cost_from_value(value.get("cache"), "cache")?;
        let custom_api_path = value
            .get("custom_api_path")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let custom_headers = match value.get("custom_headers") {
            Some(v) if !v.is_null() => serde_yaml::from_value::<HashMap<String, String>>(v.clone())
                .with_context(|| "custom_headers must be a map of string to string")?,
            _ => HashMap::new(),
        };
        Ok(ModelConfig {
            endpoint,
            model_name,
            max_model_len,
            input,
            output,
            cache,
            custom_api_path,
            custom_headers,
        })
    }
}

fn models_from_value(value: &Value) -> Result<HashMap<String, ModelConfig>> {
    let mapping = value
        .as_mapping()
        .ok_or_else(|| anyhow::anyhow!("models section must be a map"))?;
    let mut models = HashMap::new();
    for (k, v) in mapping {
        let key = k
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("Model name must be a string"))?
            .to_string();
        let cfg = ModelConfig::from_value(Some(v))
            .with_context(|| format!("Invalid config for model '{}'", key))?;
        models.insert(key, cfg);
    }
    Ok(models)
}

// ──────────────────────────────────────────────────────────────
// Loading logic
// ──────────────────────────────────────────────────────────────
impl Config {
    /// The main entry point for loading configuration.
    /// 1. Resolve the YAML file path (env var or hard-coded fallback).
    /// 2. Read the file into a string.
    /// 3. Parse the YAML into `Config`.
    /// 4. Apply environment-variable overrides (PNYX_TOKEN, PNYX_IRIS_TOKEN, IRIS_PORT).
    /// 5. Apply read-only mode (IRIS_CONFIG_READONLY) for stateless deployments.
    /// 6. Return the finished config.
    pub fn load() -> Result<Self> {
        // Step 1 – figure out which file to read
        let path = Self::resolve_path();

        // Step 2 – read the raw text from disk
        let content = std::fs::read_to_string(&path)
            .with_context(|| format!("Failed to read config file: {:?}", path))?;

        // Step 3 – parse YAML into a generic Value, then convert to Config
        let value: Value = serde_yaml::from_str(&content)
            .with_context(|| format!("Failed to parse config file: {:?}", path))?;
        let mut config = Config::from_value(value, path.clone())
            .with_context(|| format!("Failed to convert config file: {:?}", path))?;

        // Step 4 – environment overrides (highest priority)
        for (name, token) in env::vars() {
            if let Some(profile) = name.strip_prefix("PNYX_TOKEN_") {
                if !profile.is_empty() {
                    config
                        .pnyx
                        .profile_tokens
                        .insert(profile.to_ascii_lowercase(), token);
                }
            }
        }
        if let Ok(profile) = env::var("PNYX_PROFILE") {
            if config.pnyx.profile_tokens.contains_key(&profile) {
                config.pnyx.default_profile = profile;
            }
        }
        if let Ok(token) = env::var("PNYX_TOKEN") {
            config
                .pnyx
                .profile_tokens
                .insert("default".to_string(), token);
            if config.pnyx.default_profile == "default" {
                config.pnyx.default_profile = "default".to_string();
            }
        }
        if let Ok(token) = env::var("PNYX_IRIS_TOKEN") {
            config.iris.token = Some(token);
        }
        if let Ok(port_str) = env::var("IRIS_PORT") {
            if let Ok(port) = port_str.parse::<u16>() {
                config.iris.port = port;
            }
        }

        // Step 5 – read-only mode (for stateless deployments where config.yaml is immutable)
        if let Ok(val) = env::var("IRIS_CONFIG_READONLY") {
            config.read_only = parse_bool_env(&val);
        }
        if config.read_only {
            tracing::info!("Config is read-only (IRIS_CONFIG_READONLY): web UI edits and config saves are disabled");
        }

        Ok(config)
    }

    /// Save the current configuration back to disk.
    /// Uses serde_yaml to produce a clean YAML file.
    /// Refuses to write when running in read-only mode.
    pub fn save(&self) -> Result<()> {
        if self.read_only {
            anyhow::bail!(
                "Config is read-only (IRIS_CONFIG_READONLY); refusing to write {:?}",
                self.config_path
            );
        }
        let yaml =
            serde_yaml::to_string(self).with_context(|| "Failed to serialize config to YAML")?;
        std::fs::write(&self.config_path, yaml)
            .with_context(|| format!("Failed to write config file: {:?}", self.config_path))?;
        tracing::info!("Saved config to {:?}", self.config_path);
        Ok(())
    }

    /// Decide where the YAML file lives.
    /// Priority:
    ///   1. `IRIS_CONFIG_PATH` environment variable
    ///   2. `$HOME/.config/iris-sidecar/config.yaml`
    ///   3. `config.yaml` in the current working directory (fallback of last resort)
    fn resolve_path() -> PathBuf {
        env::var("IRIS_CONFIG_PATH")
            .map(PathBuf::from) // env var is set → use it directly
            .unwrap_or_else(|_| {
                // env var is missing → compute a fallback
                if let Ok(home) = env::var("HOME") {
                    PathBuf::from(home)
                        .join(".config")
                        .join("iris-sidecar")
                        .join("config.yaml")
                } else {
                    PathBuf::from("config.yaml")
                }
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_model_custom_headers() {
        let value: Value = serde_yaml::from_str(
            r#"
endpoint: "http://localhost:1234"
model_name: "local-llama"
max_model_len: 32000
custom_headers:
  Authorization: "Bearer local-token"
  X-Custom: "value"
"#,
        )
        .unwrap();

        let model = ModelConfig::from_value(Some(&value)).unwrap();
        assert_eq!(model.max_model_len, 32000);
        assert_eq!(
            model
                .custom_headers
                .get("Authorization")
                .map(String::as_str),
            Some("Bearer local-token")
        );
        assert_eq!(
            model.custom_headers.get("X-Custom").map(String::as_str),
            Some("value")
        );
    }

    #[test]
    fn empty_model_custom_headers_default_to_empty_map() {
        let value: Value = serde_yaml::from_str(
            r#"
endpoint: "http://localhost:1234"
model_name: "local-llama"
max_model_len: 128000
"#,
        )
        .unwrap();

        let model = ModelConfig::from_value(Some(&value)).unwrap();
        assert!(model.custom_headers.is_empty());
    }

    #[test]
    fn missing_max_model_len_is_rejected() {
        let value: Value = serde_yaml::from_str(
            r#"
endpoint: "http://localhost:1234"
model_name: "local-llama"
"#,
        )
        .unwrap();

        let err = ModelConfig::from_value(Some(&value)).unwrap_err();
        assert!(err.to_string().contains("max_model_len"));
    }

    #[test]
    fn non_numeric_max_model_len_is_rejected() {
        let value: Value = serde_yaml::from_str(
            r#"
endpoint: "http://localhost:1234"
model_name: "local-llama"
max_model_len: "32k"
"#,
        )
        .unwrap();

        assert!(ModelConfig::from_value(Some(&value)).is_err());
    }

    #[test]
    fn zero_max_model_len_is_rejected() {
        let value: Value = serde_yaml::from_str(
            r#"
endpoint: "http://localhost:1234"
model_name: "local-llama"
max_model_len: 0
"#,
        )
        .unwrap();

        assert!(ModelConfig::from_value(Some(&value)).is_err());
    }

    #[test]
    fn missing_costs_default_to_zero() {
        let value: Value = serde_yaml::from_str(
            r#"
endpoint: "http://localhost:1234"
model_name: "local-llama"
max_model_len: 32000
"#,
        )
        .unwrap();

        let model = ModelConfig::from_value(Some(&value)).unwrap();
        assert_eq!((model.input, model.output, model.cache), (0.0, 0.0, 0.0));
    }

    #[test]
    fn parses_model_costs_in_usd_per_million_tokens() {
        let value: Value = serde_yaml::from_str(
            r#"
endpoint: "http://localhost:1234"
model_name: "local-llama"
max_model_len: 32000
input: 0.5
output: 2
cache: 0.125
"#,
        )
        .unwrap();

        let model = ModelConfig::from_value(Some(&value)).unwrap();
        assert_eq!((model.input, model.output, model.cache), (0.5, 2.0, 0.125));
    }

    #[test]
    fn negative_cost_is_rejected() {
        let value: Value = serde_yaml::from_str(
            r#"
endpoint: "http://localhost:1234"
model_name: "local-llama"
max_model_len: 32000
input: -0.5
"#,
        )
        .unwrap();

        assert!(ModelConfig::from_value(Some(&value)).is_err());
    }

    #[test]
    fn non_numeric_cost_is_rejected() {
        let value: Value = serde_yaml::from_str(
            r#"
endpoint: "http://localhost:1234"
model_name: "local-llama"
max_model_len: 32000
output: "0.5 USD"
"#,
        )
        .unwrap();

        assert!(ModelConfig::from_value(Some(&value)).is_err());
    }

    #[test]
    fn zero_costs_are_omitted_when_saving() {
        let value: Value = serde_yaml::from_str(
            r#"
endpoint: "http://localhost:1234"
model_name: "local-llama"
max_model_len: 32000
input: 0
"#,
        )
        .unwrap();

        let model = ModelConfig::from_value(Some(&value)).unwrap();
        let yaml = serde_yaml::to_string(&model).unwrap();
        assert!(!yaml.contains("input"));
        assert!(!yaml.contains("output"));
        assert!(!yaml.contains("cache"));
    }

    #[test]
    fn parse_bool_env_accepts_common_truthy_values() {
        assert!(parse_bool_env("true"));
        assert!(parse_bool_env("TRUE"));
        assert!(parse_bool_env("1"));
        assert!(parse_bool_env("yes"));
    }

    #[test]
    fn parse_bool_env_treats_everything_else_as_false() {
        assert!(!parse_bool_env("false"));
        assert!(!parse_bool_env("FALSE"));
        assert!(!parse_bool_env("0"));
        assert!(!parse_bool_env("no"));
    }
}
