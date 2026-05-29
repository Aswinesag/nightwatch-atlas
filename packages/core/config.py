import os
from dotenv import load_dotenv

# Load environment variables from .env if present
load_dotenv()

def resolve_path(path_val):
    if not path_val:
        return None
    if os.path.isabs(path_val):
        return path_val
    project_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    return os.path.abspath(os.path.join(project_root, path_val))

# Bootstrap certificates from env contents if available
def _bootstrap_certs():
    ca_pem = os.getenv("KAFKA_CA_PEM")
    service_cert = os.getenv("KAFKA_SERVICE_CERT")
    service_key = os.getenv("KAFKA_SERVICE_KEY")
    
    if ca_pem or service_cert or service_key:
        project_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        certs_dir = os.path.join(project_root, "certs")
        os.makedirs(certs_dir, exist_ok=True)
        
        if ca_pem:
            ca_path = os.path.join(certs_dir, "ca.pem")
            with open(ca_path, "w", encoding="utf-8") as f:
                f.write(ca_pem.strip() + "\n")
            os.environ["KAFKA_SSL_CA_LOCATION"] = ca_path
            print(f"[config] Dynamically bootstrapped KAFKA_CA_PEM to: {ca_path}", flush=True)
            
        if service_cert:
            cert_path = os.path.join(certs_dir, "service.cert")
            with open(cert_path, "w", encoding="utf-8") as f:
                f.write(service_cert.strip() + "\n")
            os.environ["KAFKA_SSL_CERTFILE"] = cert_path
            print(f"[config] Dynamically bootstrapped KAFKA_SERVICE_CERT to: {cert_path}", flush=True)
            
        if service_key:
            key_path = os.path.join(certs_dir, "service.key")
            with open(key_path, "w", encoding="utf-8") as f:
                f.write(service_key.strip() + "\n")
            os.environ["KAFKA_SSL_KEYFILE"] = key_path
            print(f"[config] Dynamically bootstrapped KAFKA_SERVICE_KEY to: {key_path}", flush=True)

_bootstrap_certs()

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
        
        if cls.KAFKA_SECURITY_PROTOCOL == "SSL":
            ca_path = resolve_path(cls.KAFKA_SSL_CA_LOCATION)
            cert_path = resolve_path(cls.KAFKA_SSL_CERTFILE)
            key_path = resolve_path(cls.KAFKA_SSL_KEYFILE)

            if not ca_path or not os.path.exists(ca_path):
                raise ValueError(
                    f"[{service_name}] KAFKA_SECURITY_PROTOCOL is set to SSL, but KAFKA_SSL_CA_LOCATION "
                    f"file is missing or does not exist: {cls.KAFKA_SSL_CA_LOCATION} (resolved: {ca_path})"
                )
            if not cert_path or not os.path.exists(cert_path):
                raise ValueError(
                    f"[{service_name}] KAFKA_SECURITY_PROTOCOL is set to SSL, but KAFKA_SSL_CERTFILE "
                    f"file is missing or does not exist: {cls.KAFKA_SSL_CERTFILE} (resolved: {cert_path})"
                )
            if not key_path or not os.path.exists(key_path):
                raise ValueError(
                    f"[{service_name}] KAFKA_SECURITY_PROTOCOL is set to SSL, but KAFKA_SSL_KEYFILE "
                    f"file is missing or does not exist: {cls.KAFKA_SSL_KEYFILE} (resolved: {key_path})"
                )
        
        if service_name == "control-plane":
            if not cls.DATABASE_URL:
                raise ValueError("[control-plane] DATABASE_URL is required but not configured.")


# Instantiate global config
config = Config

