from confluent_kafka.admin import AdminClient, NewTopic
from common import BROKER, log

admin = AdminClient({"bootstrap.servers": BROKER})
topics = [NewTopic(name, num_partitions=1, replication_factor=1,
                   config={"cleanup.policy": "delete", "retention.ms": "604800000"})
          for name in ("vacancies", "answers")]
for topic, future in admin.create_topics(topics, request_timeout=30).items():
    future.result()
    log(topic=topic, partitions=1, replication_factor=1, retention_days=7)