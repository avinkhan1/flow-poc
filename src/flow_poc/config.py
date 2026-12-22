from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="FLOW_", env_file=".env", extra="ignore")

    app_database_url: str
    dispatcher_database_url: str
    owner_database_url: str | None = None
    jwt_secret: SecretStr

    classify_capacity: int = 60
    prompt_version: str = "v1"
    model: str = "keyword-stub"
    dispatch_interval_seconds: float = 2.0
    api_pool_size: int = 10
