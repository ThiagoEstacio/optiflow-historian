# SPRINT 3C - ANALYTICS DATA DENSITY ENGINE

## Objetivo

Criar uma camada read-only no OptiFlow Historian para medir densidade historica, cobertura de amostras e prontidao analitica por asset/tag, sem alterar compressao, deadband, retencao, OPERA, Context, Connect ou GatewayBus.

## Escopo implementado

Arquivos:

- `app/services/analytics_density.py`
- `app/api/routes_analytics_density.py`
- `app/main.py`

Endpoints:

```text
GET /api/v1/analytics/density
GET /api/v1/analytics/density/{asset_id}
GET /api/v1/analytics/density/{asset_id}/{tag_id}
```

## Formula

Janela padrao:

```text
window_days = 30
```

Expectativa minima para analytics:

```text
expected_samples = window_days * 24
```

Isto representa uma amostra minima por hora, preservando a ideia de densidade analitica sem transformar o Historian em data logger bruto.

Coverage ratio:

```text
coverage_ratio = actual_samples / expected_samples
```

Limite:

```text
0.0 <= coverage_ratio <= 1.0
```

Classificacao:

```text
GOOD      coverage_ratio >= 0.80
DEGRADED  0.50 <= coverage_ratio < 0.80
POOR      coverage_ratio < 0.50
```

Heartbeat candidate:

```text
heartbeat_recommended = density_status == "poor" OR sample_count < 30
```

Analytics readiness score:

Cada tag parte de 100 pontos.

Penalidades:

```text
-20 degraded
-50 poor
-30 insufficient_history, quando sample_count < 30
```

O score do asset e a media dos scores das tags, limitado entre 0 e 100.

## Resiliencia

Ausencia de dados nao retorna HTTP 500.

Payloads esperados:

```json
{"status": "not_found", "asset_id": "NO-ASSET"}
```

```json
{"status": "not_found", "asset_id": "VRP-SAO-CRM-001", "tag_id": "no_tag"}
```

Em erro de banco, os endpoints retornam:

```json
{"status": "degraded", "reason": "historian_unavailable"}
```

## Observabilidade

Logs adicionados:

```text
analytics_density.calculated
analytics_density.good
analytics_density.degraded
analytics_density.poor
analytics_density.heartbeat_candidate
```

Campos enviados via `extra`:

```text
asset_id
tag_id
sample_count
coverage_ratio
density_status
analytics_readiness_score
```

Prometheus nao foi adicionado nesta sprint.

## Validacao

Compilar:

```bash
cd /home/thiago/digital-twin-opera/optiflow-historian
python3 -m compileall -q app
```

Rebuild isolado do Historian:

```bash
cd /home/thiago/digital-twin-opera/optiflow-platform
docker compose up --build -d historian
```

Validar endpoints:

```bash
curl -sS http://localhost:8100/api/v1/analytics/density
curl -sS http://localhost:8100/api/v1/analytics/density/VRP-SAO-CRM-001
curl -sS http://localhost:8100/api/v1/analytics/density/VRP-SAO-CRM-001/pj
```

Validar not found:

```bash
curl -sS http://localhost:8100/api/v1/analytics/density/NO-ASSET
curl -sS http://localhost:8100/api/v1/analytics/density/VRP-SAO-CRM-001/no_tag
```

Validar statuses `good`, `degraded` e `poor`:

```bash
curl -sS "http://localhost:8100/api/v1/analytics/density/VRP-SAO-CRM-001?window_days=20"
```

## Evidencias observadas

Historian:

```text
optiflow-historian Up healthy
```

Endpoint agregado:

```json
[
  {"asset_id": "VRP-SAO-CRM-001", "window_days": 30, "analytics_readiness_score": 48}
]
```

Endpoint por asset, janela padrao de 30 dias:

```json
{
  "asset_id": "VRP-SAO-CRM-001",
  "window_days": 30,
  "analytics_readiness_score": 48,
  "tags": [
    {
      "tag_id": "pj",
      "sample_count": 159,
      "expected_samples": 720,
      "coverage_ratio": 0.2208,
      "density_status": "poor",
      "heartbeat_recommended": true
    },
    {
      "tag_id": "pm",
      "sample_count": 296,
      "expected_samples": 720,
      "coverage_ratio": 0.4111,
      "density_status": "poor",
      "heartbeat_recommended": true
    },
    {
      "tag_id": "pos",
      "sample_count": 2,
      "expected_samples": 720,
      "coverage_ratio": 0.0028,
      "density_status": "poor",
      "heartbeat_recommended": true,
      "insufficient_history": true
    },
    {
      "tag_id": "sp",
      "sample_count": 2,
      "expected_samples": 720,
      "coverage_ratio": 0.0028,
      "density_status": "poor",
      "heartbeat_recommended": true,
      "insufficient_history": true
    },
    {
      "tag_id": "vz",
      "sample_count": 4085,
      "expected_samples": 720,
      "coverage_ratio": 1.0,
      "density_status": "good",
      "heartbeat_recommended": false
    }
  ]
}
```

Endpoint por tag:

```json
{
  "asset_id": "VRP-SAO-CRM-001",
  "window_days": 30,
  "analytics_readiness_score": 50,
  "tag": {
    "tag_id": "pj",
    "sample_count": 159,
    "expected_samples": 720,
    "coverage_ratio": 0.2208,
    "density_status": "poor",
    "heartbeat_recommended": true
  }
}
```

Janela de 20 dias para confirmar status `degraded`:

```json
{
  "tag_id": "pm",
  "sample_count": 296,
  "expected_samples": 480,
  "coverage_ratio": 0.6167,
  "density_status": "degraded"
}
```

## Resultado

Antes, o ecossistema sabia que o Baseline & Anomaly Engine sofria com baixa densidade historica.

Depois, o Historian consegue medir:

- densidade historica por tag;
- cobertura historica por tag;
- prontidao analitica por asset;
- tags candidatas a heartbeat futuro.

Nada foi gravado no pipeline. O heartbeat e apenas recomendado, nao executado.
