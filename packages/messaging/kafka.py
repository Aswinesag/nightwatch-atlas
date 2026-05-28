from kafka import KafkaProducer, KafkaConsumer
import json
import os
from core import config, get_logger

logger = get_logger("messaging.kafka")

BROKER = config.KAFKA_BOOTSTRAP_SERVERS
GROUP_ID = config.KAFKA_GROUP_ID

# SSL Configuration from environment variables (e.g. for Aiven Kafka)
SECURITY_PROTOCOL = config.KAFKA_SECURITY_PROTOCOL
SSL_CA_LOCATION = config.KAFKA_SSL_CA_LOCATION
SSL_CERTFILE = config.KAFKA_SSL_CERTFILE
SSL_KEYFILE = config.KAFKA_SSL_KEYFILE


# Optional aiokafka imports for async processing
try:
    from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
    AIOKAFKA_AVAILABLE = True
except ImportError:
    AIOKAFKA_AVAILABLE = False

def _get_ssl_config():
    """
    Returns SSL configuration dictionary if security protocol is set.
    Resolves relative certificate paths to absolute paths based on the project root and creates an SSLContext.
    """
    config = {}
    if SECURITY_PROTOCOL:
        config["security_protocol"] = SECURITY_PROTOCOL

    def resolve_path(path_val):
        if not path_val:
            return None
        if os.path.isabs(path_val):
            return path_val
        # The package is at packages/messaging/kafka.py.
        # Project root is three levels up.
        project_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        resolved = os.path.abspath(os.path.join(project_root, path_val))
        if os.path.exists(resolved):
            return resolved
        return path_val

    if SECURITY_PROTOCOL == "SSL":
        cafile = resolve_path(SSL_CA_LOCATION)
        certfile = resolve_path(SSL_CERTFILE)
        keyfile = resolve_path(SSL_KEYFILE)

        if cafile or certfile or keyfile:
            import ssl
            context = ssl.create_default_context(purpose=ssl.Purpose.SERVER_AUTH, cafile=cafile)
            if certfile and keyfile:
                context.load_cert_chain(certfile=certfile, keyfile=keyfile)
            config["ssl_context"] = context

    return config

def get_producer():
    ssl_config = _get_ssl_config()
    return KafkaProducer(
        bootstrap_servers=BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        api_version=(2, 5, 0),
        **ssl_config
    )

def get_consumer(topic, group_id=None):
    ssl_config = _get_ssl_config()
    return KafkaConsumer(
        topic,
        bootstrap_servers=BROKER,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",
        group_id=group_id or GROUP_ID,
        api_version=(2, 5, 0),
        **ssl_config
    )

def get_async_producer():
    if not AIOKAFKA_AVAILABLE:
        raise ImportError("aiokafka is required for asynchronous Kafka operations. Please install it.")
    ssl_config = _get_ssl_config()
    return AIOKafkaProducer(
        bootstrap_servers=BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        **ssl_config
    )

def get_async_consumer(topic, group_id=None):
    if not AIOKAFKA_AVAILABLE:
        raise ImportError("aiokafka is required for asynchronous Kafka operations. Please install it.")
    ssl_config = _get_ssl_config()
    return AIOKafkaConsumer(
        topic,
        bootstrap_servers=BROKER,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",
        group_id=group_id or GROUP_ID,
        **ssl_config
    )


class KafkaClient:
    def producer(self):
        return get_producer()

    def consumer(self, topic, group_id=None):
        return get_consumer(topic, group_id=group_id)

    def async_producer(self):
        return get_async_producer()

    def async_consumer(self, topic, group_id=None):
        return get_async_consumer(topic, group_id=group_id)
