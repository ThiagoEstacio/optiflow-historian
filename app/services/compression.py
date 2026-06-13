"""
Compressão de séries temporais — algoritmos PI-equivalentes.

DeadbandFilter  → Exception Reporting: descarta leituras dentro de um deadband absoluto.
SwingingDoor    → Swinging Door Trending (SDT): compressão por tolerância angular.
                  Mesmo algoritmo usado internamente pelo OSIsoft PI Data Archive.

Pipeline recomendado:
    DeadbandFilter → SwingingDoor → TimescaleDB write
"""
from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any


# ─── Deadband (Exception Reporting) ──────────────────────────────────────────

class DeadbandFilter:
    """
    Descarta um ponto se |novo - último_gravado| < deadband.
    Força gravação após max_gap_s segundos mesmo sem mudança (heartbeat).
    """

    def __init__(self, default_deadband: float = 0.0, max_gap_s: float = 300.0):
        self._default   = default_deadband
        self._max_gap_s = max_gap_s
        self._last_val: dict[str, float]    = {}
        self._last_ts:  dict[str, datetime] = {}
        self._config:   dict[str, float]    = {}

    def configure(self, tag_key: str, deadband: float) -> None:
        """tag_key = f'{device_id}.{tag_id}'"""
        self._config[tag_key] = deadband

    def should_write(self, tag_key: str, ts: datetime, value: float) -> bool:
        db = self._config.get(tag_key, self._default)

        last_val = self._last_val.get(tag_key)
        last_ts  = self._last_ts.get(tag_key)

        # Primeiro ponto — sempre grava
        if last_val is None:
            self._last_val[tag_key] = value
            self._last_ts[tag_key]  = ts
            return True

        # Heartbeat: força gravação após max_gap_s mesmo sem mudança
        gap = (ts - last_ts).total_seconds() if last_ts else 0.0
        if gap >= self._max_gap_s:
            self._last_val[tag_key] = value
            self._last_ts[tag_key]  = ts
            return True

        # Deadband: descarta se dentro do threshold
        if db > 0.0 and abs(value - last_val) < db:
            return False

        self._last_val[tag_key] = value
        self._last_ts[tag_key]  = ts
        return True


# ─── Swinging Door Trending ───────────────────────────────────────────────────

@dataclass
class _SDTState:
    """Estado interno do SDT para uma tag."""
    pivot_ts:    datetime
    pivot_val:   float
    slope_hi:    float = math.inf    # slope máximo permitido (porta alta)
    slope_lo:    float = -math.inf   # slope mínimo permitido (porta baixa)
    prev_ts:     datetime = field(default=None)   # type: ignore
    prev_val:    float    = field(default=None)   # type: ignore


class SwingingDoor:
    """
    Swinging Door Trending — idêntico ao algoritmo PI.

    deviation = tolerância em unidades de engenharia (ex: 0.5 mca).
    Para sinais ±100 mca, deviation=0.5 = 0.5% do span → compressão típica 10:1.

    Retorna True se o ponto DEVE ser armazenado.
    Quando retorna False, o ponto é descartado (pode ser interpolado do pivô anterior).
    """

    def __init__(self, default_deviation: float = 0.5):
        self._default = default_deviation
        self._state:  dict[str, _SDTState] = {}
        self._config: dict[str, float]     = {}

    def configure(self, tag_key: str, deviation: float) -> None:
        self._config[tag_key] = deviation

    def should_write(self, tag_key: str, ts: datetime, value: float) -> bool:
        dev = self._config.get(tag_key, self._default)
        st  = self._state.get(tag_key)

        # Primeiro ponto — inicializa pivô
        if st is None:
            self._state[tag_key] = _SDTState(pivot_ts=ts, pivot_val=value)
            return True

        dt = (ts - st.pivot_ts).total_seconds()
        if dt <= 0:
            return False  # ponto duplicado ou fora de ordem

        # Calcula slopes para os limites da porta
        slope_hi_new = (value + dev - st.pivot_val) / dt
        slope_lo_new = (value - dev - st.pivot_val) / dt

        # Atualiza a porta (intersection dos limites acumulados)
        new_hi = min(st.slope_hi, slope_hi_new)
        new_lo = max(st.slope_lo, slope_lo_new)

        # Porta ainda aberta — ponto cabe na interpolação, descarta
        if new_hi >= new_lo:
            st.slope_hi  = new_hi
            st.slope_lo  = new_lo
            st.prev_ts   = ts
            st.prev_val  = value
            return False

        # Porta fechou — ponto anterior era necessário; grava e reinicia pivô
        # O pivô novo é o ponto ANTERIOR (não o atual)
        if st.prev_ts is not None:
            self._state[tag_key] = _SDTState(
                pivot_ts  = st.prev_ts,
                pivot_val = st.prev_val,
                slope_hi  = (value + dev - st.prev_val) / max((ts - st.prev_ts).total_seconds(), 1e-9),
                slope_lo  = (value - dev - st.prev_val) / max((ts - st.prev_ts).total_seconds(), 1e-9),
                prev_ts   = ts,
                prev_val  = value,
            )
        else:
            self._state[tag_key] = _SDTState(pivot_ts=ts, pivot_val=value)

        return True  # grava o ponto atual (novo pivô)


# ─── Pipeline composto ────────────────────────────────────────────────────────

class CompressionPipeline:
    """
    Combina DeadbandFilter → SwingingDoor.
    Carrega configuração da tabela tag_compression_config do TimescaleDB.
    """

    def __init__(self, default_deadband: float, default_sdt: float, heartbeat_s: float = 60.0):
        self.deadband = DeadbandFilter(default_deadband)
        self.sdt      = SwingingDoor(default_sdt)
        # Heartbeat de nível de pipeline: garante ao menos 1 gravação por tag a
        # cada heartbeat_s, mesmo em regime estacionário. Sem isto, o SwingingDoor
        # veta o heartbeat do DeadbandFilter e a tag "some" do historian — o painel
        # passa a indicar "sem dado recente" apesar do pipeline saudável.
        self._heartbeat_s = heartbeat_s
        self._last_written_ts: dict[str, datetime] = {}

    def configure_tag(self, tag_key: str, deadband: float, sdt_deviation: float) -> None:
        self.deadband.configure(tag_key, deadband)
        self.sdt.configure(tag_key, sdt_deviation)

    def should_write(self, tag_key: str, ts: datetime, value: float) -> bool:
        last = self._last_written_ts.get(tag_key)
        heartbeat_due = last is not None and (ts - last).total_seconds() >= self._heartbeat_s

        # O heartbeat fura ambos os filtros (mas alimenta seus estados p/ não
        # disparar uma gravação extra logo em seguida).
        if heartbeat_due:
            self.deadband.should_write(tag_key, ts, value)
            self.sdt.should_write(tag_key, ts, value)
            self._last_written_ts[tag_key] = ts
            return True

        if not self.deadband.should_write(tag_key, ts, value):
            return False
        if not self.sdt.should_write(tag_key, ts, value):
            return False
        self._last_written_ts[tag_key] = ts
        return True
