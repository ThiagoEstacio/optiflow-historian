# SPRINT 3D - ANALYTICS HEARTBEAT SIMULATION ENGINE

## Objetivo

Criar um simulador deterministico e read-only de politicas de heartbeat analitico no OptiFlow Historian.

O simulador responde, antes de qualquer mudanca real de armazenamento:

- quanto o `coverage_ratio` aumentaria;
- quanto o `analytics_readiness_score` aumentaria;
- quantas amostras adicionais seriam geradas;
- qual seria o custo relativo de armazenamento.

## Escopo implementado

Arquivos:

- `app/services/heartbeat_simulator.py`
- `app/api/routes_heartbeat_simulator.py`
- `app/main.py`

Endpoints:

```text
GET /api/v1/analytics/heartbeat
GET /api/v1/analytics/heartbeat/{asset_id}
GET /api/v1/analytics/heartbeat/{asset_id}/{tag_id}
```

## Fontes usadas

O simulador usa o Analytics Density Engine da Sprint 3C:

```text
sample_count
coverage_ratio
density_status
analytics_readiness_score
```

Nao acessa Redis, nao grava dados, nao altera writer, nao altera deadband, compressao ou retencao.

## Politicas simuladas

Janela mensal fixa para estimativa:

```text
30 dias
```

Amostras adicionais por politica:

| Politica | Formula | Amostras adicionais/mes |
| --- | --- | ---: |
| heartbeat_15m | 30 * 24 * 4 | 2880 |
| heartbeat_30m | 30 * 24 * 2 | 1440 |
| heartbeat_60m | 30 * 24 | 720 |
| heartbeat_120m | 30 * 12 | 360 |

## Formula de simulacao

Para cada tag:

```text
estimated_sample_count = current_sample_count + additional_samples_per_month
estimated_coverage_ratio = estimated_sample_count / expected_samples
```

Com limite:

```text
0.0 <= estimated_coverage_ratio <= 1.0
```

`expected_samples` vem do Analytics Density Engine:

```text
expected_samples = window_days * 24
```

Status estimado:

```text
GOOD      estimated_coverage_ratio >= 0.80
DEGRADED  0.50 <= estimated_coverage_ratio < 0.80
POOR      estimated_coverage_ratio < 0.50
```

Readiness estimado:

```text
100 base
-20 degraded
-50 poor
-30 insufficient_history, quando estimated_sample_count < 30
```

## Recomendacao de politica

Baseada no `coverage_ratio` atual:

| Condicao | Politica |
| --- | --- |
| coverage_ratio >= 0.80 | NO_ACTION |
| 0.60 <= coverage_ratio < 0.80 | HEARTBEAT_120M |
| 0.40 <= coverage_ratio < 0.60 | HEARTBEAT_60M |
| 0.20 <= coverage_ratio < 0.40 | HEARTBEAT_30M |
| coverage_ratio < 0.20 | HEARTBEAT_15M |

Para asset, a politica recomendada e a mais conservadora entre as tags.

## Storage Cost Index

Indice relativo, sem estimar bytes ou disco:

```text
storage_cost_index = additional_samples_per_month / current_sample_count
```

Se `current_sample_count == 0`, o indice retorna `null`.

## Resiliencia

Ausencia de dados nao retorna HTTP 500.

Payloads esperados:

```json
{"status": "not_found", "asset_id": "NO-ASSET"}
```

```json
{"status": "not_found", "asset_id": "VRP-SAO-CRM-001", "tag_id": "no_tag"}
```

Em erro de banco:

```json
{"status": "degraded", "reason": "historian_unavailable"}
```

Em erro no Density Engine:

```json
{"status": "degraded", "reason": "density_engine_unavailable"}
```

## Observabilidade

Logs adicionados:

```text
heartbeat_simulation.started
heartbeat_simulation.completed
heartbeat_simulation.recommended
heartbeat_simulation.no_action
```

Campos:

```text
asset_id
tag_id
current_coverage_ratio
recommended_policy
estimated_coverage_ratio
storage_cost_index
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
curl -sS http://localhost:8100/api/v1/analytics/heartbeat
curl -sS http://localhost:8100/api/v1/analytics/heartbeat/VRP-SAO-CRM-001
curl -sS http://localhost:8100/api/v1/analytics/heartbeat/VRP-SAO-CRM-001/pj
```

Validar not found:

```bash
curl -sS http://localhost:8100/api/v1/analytics/heartbeat/NO-ASSET
curl -sS http://localhost:8100/api/v1/analytics/heartbeat/VRP-SAO-CRM-001/no_tag
```

## Evidencias observadas

Historian:

```text
optiflow-historian Up healthy
```

Endpoint agregado:

```json
[
  {
    "asset_id": "VRP-SAO-CRM-001",
    "window_days": 30,
    "recommended_policy": "HEARTBEAT_15M",
    "analytics_readiness_score": 48,
    "estimated_analytics_readiness_score": 100
  }
]
```

Endpoint por tag `VRP-SAO-CRM-001/pj`:

```json
{
  "asset_id": "VRP-SAO-CRM-001",
  "tag_id": "pj",
  "current": {
    "sample_count": 161,
    "coverage_ratio": 0.2236,
    "density_status": "poor",
    "analytics_readiness_score": 50
  },
  "simulations": {
    "heartbeat_15m": {
      "additional_samples_per_month": 2880,
      "estimated_sample_count": 3041,
      "estimated_coverage_ratio": 1.0,
      "estimated_density_status": "good",
      "estimated_analytics_readiness_score": 100,
      "storage_cost_index": 17.8882
    },
    "heartbeat_30m": {
      "additional_samples_per_month": 1440,
      "estimated_sample_count": 1601,
      "estimated_coverage_ratio": 1.0,
      "estimated_density_status": "good",
      "estimated_analytics_readiness_score": 100,
      "storage_cost_index": 8.9441
    },
    "heartbeat_60m": {
      "additional_samples_per_month": 720,
      "estimated_sample_count": 881,
      "estimated_coverage_ratio": 1.0,
      "estimated_density_status": "good",
      "estimated_analytics_readiness_score": 100,
      "storage_cost_index": 4.472
    },
    "heartbeat_120m": {
      "additional_samples_per_month": 360,
      "estimated_sample_count": 521,
      "estimated_coverage_ratio": 0.7236,
      "estimated_density_status": "degraded",
      "estimated_analytics_readiness_score": 80,
      "storage_cost_index": 2.236
    }
  },
  "recommended_policy": "HEARTBEAT_30M"
}
```

Endpoint por asset `VRP-SAO-CRM-001`:

```text
recommended_policy = HEARTBEAT_15M
```

Motivo: tags `sp` e `pos` possuem cobertura extremamente baixa, entao a recomendacao do asset usa a politica mais conservadora entre as tags.

## Resultado

Antes, o Historian sabia quais tags tinham baixa densidade.

Depois, o Historian consegue simular politicas de heartbeat e comparar:

- ganho de cobertura;
- ganho de readiness;
- amostras adicionais;
- custo relativo de armazenamento.

Nenhum heartbeat real foi gravado. A sprint apenas prepara a decisao quantitativa para uma futura implementacao.
