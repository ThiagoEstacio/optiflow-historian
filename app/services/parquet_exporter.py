"""
ParquetExporter — exporta janelas históricas do TimescaleDB para Parquet.

Usado como:
  - Pipeline de treinamento do OPERA (lê Parquet via pandas/PyTorch)
  - Cold storage de longo prazo (compressão ~80% vs CSV)
  - Auditoria e compliance

Estrutura de diretórios gerada:
  /data/parquet/
    readings/
      site_id=BR-SP-SAO/
        device_type=VRP/
          year=2024/month=01/
            readings_20240101_20240131.parquet
    aggregates_1hour/
      ...
"""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

log = logging.getLogger(__name__)


class ParquetExporter:

    def __init__(self, output_dir: str, export_days: int = 30):
        self._output_dir = Path(output_dir)
        self._export_days = export_days

    async def export_range(
        self,
        start: datetime,
        end: datetime,
        site_id: str | None = None,
        device_type: str | None = None,
    ) -> list[Path]:
        """
        Exporta process_readings para Parquet particionado.
        Retorna lista dos arquivos gerados.
        """
        try:
            import pandas as pd
            import asyncpg
            from app.core.config import settings
        except ImportError as e:
            log.error("parquet_exporter.missing_dependency", extra={"error": str(e)})
            return []

        dsn = settings.TIMESCALE_URL.replace("postgresql+asyncpg://", "postgresql://")
        conn = await asyncpg.connect(dsn)

        where_clauses = ["ts >= $1", "ts < $2"]
        params: list = [start, end]

        if site_id:
            params.append(site_id)
            where_clauses.append(f"site_id = ${len(params)}")
        if device_type:
            params.append(device_type)
            where_clauses.append(f"device_type = ${len(params)}")

        where = " AND ".join(where_clauses)
        sql = f"""
            SELECT ts, site_id, device_id, device_type, tag_id, value, quality, unit
            FROM process_readings
            WHERE {where}
            ORDER BY device_id, tag_id, ts
        """

        try:
            rows = await conn.fetch(sql, *params)
        finally:
            await conn.close()

        if not rows:
            log.info("parquet_exporter.no_data", extra={"start": start, "end": end})
            return []

        df = pd.DataFrame(rows, columns=["ts", "site_id", "device_id", "device_type", "tag_id", "value", "quality", "unit"])
        df["ts"] = pd.to_datetime(df["ts"], utc=True)

        generated: list[Path] = []

        # Particiona por site_id + device_type + year/month
        for (sid, dtype), group in df.groupby(["site_id", "device_type"]):
            for (year, month), month_group in group.groupby([df["ts"].dt.year, df["ts"].dt.month]):
                out_path = (
                    self._output_dir
                    / "readings"
                    / f"site_id={sid}"
                    / f"device_type={dtype}"
                    / f"year={year}"
                    / f"month={month:02d}"
                )
                out_path.mkdir(parents=True, exist_ok=True)

                fname = out_path / f"readings_{start.strftime('%Y%m%d')}_{end.strftime('%Y%m%d')}.parquet"
                month_group.to_parquet(fname, index=False, compression="snappy", engine="pyarrow")
                generated.append(fname)
                log.info("parquet_exporter.file_written",
                          extra={"path": str(fname), "rows": len(month_group)})

        return generated

    async def run_scheduled(self, interval_hours: int = 24) -> None:
        """Loop periódico: exporta a janela dos últimos export_days dias."""
        log.info("parquet_exporter.scheduler_started", extra={"interval_h": interval_hours})
        while True:
            try:
                end   = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
                start = end - timedelta(days=self._export_days)
                files = await self.export_range(start, end)
                log.info("parquet_exporter.export_done", extra={"files": len(files)})
            except asyncio.CancelledError:
                break
            except Exception as e:
                log.error("parquet_exporter.error", extra={"error": str(e)})

            await asyncio.sleep(interval_hours * 3600)
