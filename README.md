# Iris - PNYX Gateway Sidecar

A sidecar app to use your local models in the [Pnyx Gateway](https://www.pnyxai.com) router!


![Iris, por Pierre -Narcisse Guérin (detalle, óleo Iris y Morfeo.)](/assets/iris.png)

Iris bridges any client to Pnyx, handling request forwarding, local model routing and fallback.
- Ultra-lightweight (written in Rust) 
- Open-source
- Super easy to setup

## How it works

![](/assets/diagram.png)


Iris transparently relays HTTP traffic. For every request, Iris checks the health of all configured local models and reports to the gateway that they are available locally. If the gateway finds that the request is suitable for local generation (given the prompt difficulty and/or generation budget) it instructs Iris to generate locally. Iris intercepts the response, modifies it, and forwards the request to a **local model** instead using the configuration Iris owns.
If your local model is offline or the requests is too complex, the gateway will route it to the most suitable model in your Pnyx working group.

### Key features
- **Health monitoring**: Before every request, Iris checks the health of all local models and reports only the healthy ones to the gateway (no downtime due to local hiccups).
- **Full local model ownership**: Iris controls 100% of the local model configuration (endpoint, model name, context length, etc). The gateway is told which models are healthy via the `Pnyx-Local-Suppliers` header, formatted as `<tag>;<max_model_len>;<input>;<output>;<cache>` cost tuples (USD per 1M tokens; unset costs are sent as `0`).
- **Environment overrides**: Sensitive tokens and the listening port can be set via environment variables.
- **Streaming support**: Responses from both the gateway and local models are streamed back to the user (SSE/JSON).
- **Docker ready**: Includes a `Dockerfile` and `docker-compose.yml` for quick deployment without installing Rust.
- **Gateway fallback**: When enabled, Iris can automatically forward requests to a healthy local model if the gateway returns an error (e.g., connection failure, unauthorized, or payment required). Set `fallback.on_gateway_error: true` and choose a specific model tag or `"random"` for `fallback.fallback_model`.
- **Built-in Web UI**: Iris includes a live admin dashboard (enabled by default on port `8081`) where you can view model health, request stats, and edit the configuration in real time. The dashboard auto-refreshes every 10 seconds and updates `config.yaml` automatically when you make changes. Set `IRIS_CONFIG_READONLY=true` to run the dashboard in view-only mode (for stateless deployments), which hides all config-editing controls and refuses any write to `config.yaml`.

## Configuration

Iris reads a YAML configuration file. By default it looks at:

```sh
~/.config/iris-sidecar/config.yaml
# and
./config.yaml
```

You can override the path with the `IRIS_CONFIG_PATH` environment variable.

### Example `config.yaml`

```yaml
pnyx:
  # Named tokens per pnyx profile.
  profile_tokens:
    default: "your-pnyx-token"
    # workgroup-a: "another-pnyx-token"
  # Default profile to be used if none is set using the call path
  default_profile: "default"
  # Backward-compatible fallback: a single `access_token` is treated as the
  # "default" profile entry. Prefer `profile_tokens` for multi-profile setups.
  # access_token: "your-pnyx-token"
  # Optional: defaults to "https://gateway.pnyxai.com"
  # base_url: "https://gateway.pnyxai.com"
  # Optional: defaults to "text-generation"
  # service_name: "text-generation"

iris:
  # Optional: OpenAI-style bearer token that clients must send to Iris
  # token: "local-iris-token"
  # Optional: defaults to
  # port: 8080
  # Optional: fallback to a local model when the gateway fails or returns an error
  # fallback:
  #   on_gateway_error: true
  #   fallback_model: "random"  # Use "random" or a specific model tag
  # Optional: built-in admin dashboard (enabled by default on port 8081)
  # web_ui:
  #   enabled: true
  #   port: 8081
  #   bind_address: "0.0.0.0"

models:
  my-local-llm-model:
    # Mandatory: the base URL of the local model endpoint
    endpoint: "http://localhost:1234"
    # Mandatory: the model name to use in the OpenAI-compatible JSON payload
    model_name: "local-llama"
    # Mandatory: context window in tokens. Iris advertises each healthy local
    # model to the gateway via `Pnyx-Local-Suppliers` as
    # `<tag>;<max_model_len>;<input>;<output>;<cache>`.
    max_model_len: 32768
    # Optional: USD per 1M tokens (missing values default to 0)
    # input: 0.0
    # output: 0.0
    # cache: 0.0
    # Optional: overrides the incoming request path when calling this local model
    # custom_api_path: "/v1/chat/completions"
    # Optional: extra headers sent to this local model on generation and health checks
    # custom_headers:
    #   Authorization: "Bearer local-token"
```

### Environment variables

| Variable | Description |
|----------|-------------|
| `IRIS_CONFIG_PATH` | Path to the YAML configuration file. |
| `PNYX_TOKEN` | Overrides the `default` profile token (`pnyx.profile_tokens.default`). |
| `PNYX_TOKEN_<PROFILE>` | Overrides the token for `<profile>` (e.g. `PNYX_TOKEN_WORKGROUP_A`). Profile names are lowercased. |
| `PNYX_PROFILE` | Selects the active profile by setting `pnyx.default_profile` (must match a key in `pnyx.profile_tokens`). |
| `PNYX_IRIS_TOKEN` | Overrides `iris.token` from the config. |
| `IRIS_PORT` | Overrides `iris.port` from the config. |
| `IRIS_CONFIG_READONLY` | When `true` (default `false`), the config becomes read-only for stateless deployments. The Web UI hides all config-mutating controls (add/remove model, update token, save fallback) and the `/api/config` and `/api/models` endpoints return `403 Forbidden`. `config.yaml` is never written. |

## Running locally

### Prerequisites
- Rust toolchain (1.75+)

### Build & run

```bash
cargo build --release
./target/release/iris-sidecar
```

### Docker

```bash
docker-compose up --build
```

Mount your `config.yaml` into the container via the compose volume definition.
