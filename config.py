import os
from dataclasses import dataclass


def _parse_channel_id(raw: str | None, fallback: int) -> int:
    if not raw:
        return fallback
    cleaned = raw.strip()
    if not cleaned:
        return fallback
    return int(cleaned)


@dataclass(frozen=True)
class Settings:
    bot_token: str
    gemini_api_key: str
    target_channel_id: int


def load_settings() -> Settings:
    bot_token = os.environ.get("BOT_TOKEN", "").strip()
    gemini_api_key = os.environ.get("GEMINI_API_KEY", "").strip()

    default_channel_id = -1005926489403
    target_channel_id = _parse_channel_id(
        os.environ.get("TARGET_CHANNEL_ID"),
        fallback=default_channel_id,
    )

    if not bot_token:
        raise RuntimeError("BOT_TOKEN topilmadi")

    return Settings(
        bot_token=bot_token,
        gemini_api_key=gemini_api_key,
        target_channel_id=target_channel_id,
    )
