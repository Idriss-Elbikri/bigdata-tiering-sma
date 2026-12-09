from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    # Configuration générale
    APP_NAME: str = "BigData Multi-Tier Storage SMA"
    STORAGE_MODE: str = "static"  # "static" ou "dynamic"

    # Niveau HOT : Redis
    REDIS_HOST: str = "localhost"
    REDIS_PORT: int = 6379
    REDIS_DB: int = 0
    HOT_CAPACITY_MB: float = 50.0

    # Niveau WARM & Métadonnées : PostgreSQL
    PG_HOST: str = "127.0.0.1"
    PG_PORT: int = 5438
    PG_USER: str = "tiering_user"
    PG_PASSWORD: str = "tiering_pass"
    PG_DB: str = "tiering_db"
    WARM_CAPACITY_MB: float = 500.0

    # Niveau ARCHIVE : MinIO
    MINIO_ENDPOINT: str = "localhost:9000"
    MINIO_ACCESS_KEY: str = "minioadmin"
    MINIO_SECRET_KEY: str = "minioadmin123"
    MINIO_BUCKET: str = "archive-tier"
    MINIO_SECURE: bool = False

    # Bus inter-agents : RabbitMQ
    RABBITMQ_HOST: str = "localhost"
    RABBITMQ_PORT: int = 5672
    RABBITMQ_USER: str = "guest"
    RABBITMQ_PASSWORD: str = "guest"

    class Config:
        env_file = ".env"
        extra = "ignore"


settings = Settings()