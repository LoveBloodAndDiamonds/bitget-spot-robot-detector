"""initial schema for bitget spot robot detector

Revision ID: 0001_initial_schema
Revises:
Create Date: 2026-12-24 13:20:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# Идентификаторы ревизии Alembic
revision: str = "0001_initial_schema"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Создаёт таблицы app_settings, signals, worker_heartbeat и trade_positions."""
    op.create_table(
        "app_settings",
        sa.Column("id", sa.SmallInteger(), autoincrement=False, nullable=False),
        sa.Column("config", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_app_settings")),
    )

    op.create_table(
        "signals",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("detected_at_ms", sa.BigInteger(), nullable=False),
        sa.Column("status", sa.String(length=16), server_default="finished", nullable=False),
        sa.Column("started_at_ms", sa.BigInteger(), server_default="0", nullable=False),
        sa.Column("last_hit_at_ms", sa.BigInteger(), server_default="0", nullable=False),
        sa.Column("ended_at_ms", sa.BigInteger(), nullable=True),
        sa.Column("symbol", sa.String(length=32), nullable=False),
        sa.Column("detector_mode", sa.String(length=24), nullable=False),
        sa.Column("period_sec", sa.Float(), nullable=True),
        sa.Column("period_std_sec", sa.Float(), nullable=True),
        sa.Column("ticks_count", sa.Integer(), nullable=False),
        sa.Column("duration_sec", sa.Float(), nullable=False),
        sa.Column("slice_min_usd", sa.Float(), nullable=False),
        sa.Column("slice_max_usd", sa.Float(), nullable=False),
        sa.Column("slice_avg_usd", sa.Float(), nullable=False),
        sa.Column("total_usd", sa.Float(), nullable=False),
        sa.Column("session_ticks_count", sa.Integer(), server_default="0", nullable=False),
        sa.Column("session_total_usd", sa.Float(), server_default="0", nullable=False),
        sa.Column("session_buy_usd", sa.Float(), server_default="0", nullable=False),
        sa.Column("session_sell_usd", sa.Float(), server_default="0", nullable=False),
        sa.Column("session_buy_ratio_pct", sa.Float(), server_default="0", nullable=False),
        sa.Column("session_duration_sec", sa.Float(), server_default="0", nullable=False),
        sa.Column("buy_ratio_pct", sa.Float(), nullable=False),
        sa.Column("price_start", sa.Float(), nullable=False),
        sa.Column("price_detect", sa.Float(), nullable=False),
        sa.Column("price_last", sa.Float(), server_default="0", nullable=False),
        sa.Column("price_max", sa.Float(), server_default="0", nullable=False),
        sa.Column("price_change_pct", sa.Float(), nullable=False),
        sa.Column("session_price_change_pct", sa.Float(), server_default="0", nullable=False),
        sa.Column("volume_24h_usd", sa.Float(), nullable=False),
        sa.Column("baseline_tpm", sa.Float(), nullable=False),
        sa.Column("baseline_usd_per_min", sa.Float(), nullable=False),
        sa.Column("confidence_score", sa.Float(), nullable=False),
        sa.Column("slices_json", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "recent_slices_json",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column("telegram_sent", sa.Boolean(), nullable=False),
        sa.Column("telegram_error", sa.Text(), nullable=True),
        sa.Column("telegram_message_id", sa.BigInteger(), nullable=True),
        sa.Column("telegram_chat_id", sa.String(length=64), nullable=True),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_signals")),
    )
    op.create_index("ix_signals_created_at", "signals", ["created_at"], unique=False)
    op.create_index(
        "ix_signals_symbol_created_at",
        "signals",
        ["symbol", "created_at"],
        unique=False,
    )
    op.create_index(
        "ix_signals_status_created_at",
        "signals",
        ["status", "created_at"],
        unique=False,
    )

    op.create_table(
        "worker_heartbeat",
        sa.Column("id", sa.SmallInteger(), autoincrement=False, nullable=False),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("metrics", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_worker_heartbeat")),
    )

    op.create_table(
        "trade_positions",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("closed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("signal_id", sa.BigInteger(), nullable=True),
        sa.Column("symbol", sa.String(length=32), nullable=False),
        sa.Column("trading_mode", sa.String(length=16), server_default="paper", nullable=False),
        sa.Column("side", sa.String(length=8), server_default="BUY", nullable=False),
        sa.Column("status", sa.String(length=16), server_default="opening", nullable=False),
        sa.Column("order_usdt", sa.Float(), server_default="0", nullable=False),
        sa.Column("quantity", sa.Float(), server_default="0", nullable=False),
        sa.Column("notional_usd", sa.Float(), server_default="0", nullable=False),
        sa.Column("entry_price", sa.Float(), server_default="0", nullable=False),
        sa.Column("mark_price", sa.Float(), server_default="0", nullable=False),
        sa.Column("exit_price", sa.Float(), nullable=True),
        sa.Column("stop_loss_price", sa.Float(), nullable=True),
        sa.Column("take_profit_price", sa.Float(), nullable=True),
        sa.Column("unrealized_pnl_usd", sa.Float(), server_default="0", nullable=False),
        sa.Column("realized_pnl_usd", sa.Float(), server_default="0", nullable=False),
        sa.Column("realized_pnl_pct", sa.Float(), server_default="0", nullable=False),
        sa.Column("client_order_id", sa.String(length=64), nullable=True),
        sa.Column("entry_order_id", sa.String(length=64), nullable=True),
        sa.Column("sl_order_id", sa.String(length=64), nullable=True),
        sa.Column("tp_order_id", sa.String(length=64), nullable=True),
        sa.Column("close_reason", sa.String(length=64), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.PrimaryKeyConstraint("id", name=op.f("pk_trade_positions")),
    )
    op.create_index(
        "ix_trade_positions_status_created_at",
        "trade_positions",
        ["status", "created_at"],
        unique=False,
    )
    op.create_index(
        "ix_trade_positions_symbol_status",
        "trade_positions",
        ["symbol", "status"],
        unique=False,
    )
    op.create_index(
        "ix_trade_positions_signal_id",
        "trade_positions",
        ["signal_id"],
        unique=False,
    )


def downgrade() -> None:
    """Удаляет все таблицы приложения."""
    op.drop_index("ix_trade_positions_signal_id", table_name="trade_positions")
    op.drop_index("ix_trade_positions_symbol_status", table_name="trade_positions")
    op.drop_index("ix_trade_positions_status_created_at", table_name="trade_positions")
    op.drop_table("trade_positions")
    op.drop_table("worker_heartbeat")
    op.drop_index("ix_signals_status_created_at", table_name="signals")
    op.drop_index("ix_signals_symbol_created_at", table_name="signals")
    op.drop_index("ix_signals_created_at", table_name="signals")
    op.drop_table("signals")
    op.drop_table("app_settings")
