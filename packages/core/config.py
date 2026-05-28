import os
from dotenv import load_dotenv

# Load environment variables from .env if present
load_dotenv()

class Config:
    # Database Configuration
    DATABASE_URL = os.getenv("DATABASE_URL")
    DB_POOL_MIN_SIZE = int(os.getenv("DB_POOL_MIN_SIZE", "5"))
    DB_POOL_MAX_SIZE = int(os.getenv("DB_POOL_MAX_SIZE", "20"))
    DB_CONNECT_TIMEOUT = float(os.getenv("DB_CONNECT_TIMEOUT", "10.0"))
    DB_SSL_REQUIRED = os.getenv("DB_SSL_REQUIRED", "true").lower() == "true"

    # Kafka Configuration
    KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    KAFKA_SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL")
    KAFKA_SSL_CA_LOCATION = os.getenv("KAFKA_SSL_CA_LOCATION")
    KAFKA_SSL_CERTFILE = os.getenv("KAFKA_SSL_CERTFILE")
    KAFKA_SSL_KEYFILE = os.getenv("KAFKA_SSL_KEYFILE")
    KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "intel-group")

    # FastAPI Configuration
    # Railway passes the port to bind to in the PORT env var. Support PORT as fallback/override for API_PORT.
    PORT = int(os.getenv("PORT", os.getenv("API_PORT", "8000")))
    CORS_ALLOWED_ORIGINS = os.getenv("CORS_ALLOWED_ORIGINS", "")

    # API Keys & Integrations
    GROQ_API_KEY = os.getenv("GROQ_API_KEY")
    GROQ_MODEL = os.getenv("GROQ_MODEL", "llama-3.3-70b-versatile")
    OPENSKY_USER = os.getenv("OPENSKY_USER")
    OPENSKY_PASS = os.getenv("OPENSKY_PASS")
    OPENSKY_API_KEY = os.getenv("OPENSKY_API_KEY")
    OTX_KEY = os.getenv("OTX_KEY")
    GLOBAL_FISH_API = os.getenv("GLOBAL_FISH_API")

    @classmethod
    def validate(cls, service_name: str) -> None:
        """Validate required configuration variables for the specified service name."""
        if not cls.KAFKA_BOOTSTRAP_SERVERS:
            raise ValueError(f"[{service_name}] KAFKA_BOOTSTRAP_SERVERS is required but not configured.")
        
        if service_name == "control-plane":
            if not cls.DATABASE_URL:
                raise ValueError("[control-plane] DATABASE_URL is required but not configured.")

# Instantiate global config
config = Config
