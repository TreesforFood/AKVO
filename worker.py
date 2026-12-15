# import os
# import redis
# #from redis
# #from rq import Worker, Queue, Connection
# from rq import Worker, Queue, Connection
#
# listen = ['high', 'default', 'low']
#
# redis_url = os.getenv('REDIS_URL', 'redis://localhost:6379')
#
# conn = redis.from_url(redis_url)
#
# if __name__ == '__main__':
#     with Connection(conn):
#         worker = Worker(map(Queue, listen))
#         worker.work()

import os
import redis
from rq import Worker, Queue

redis_url = os.environ.get("REDIS_URL")

redis_conn = redis.from_url(
    redis_url,
    ssl_cert_reqs="none"
)

listen = ["default"]

queues = [
    Queue(name, connection=redis_conn)
    for name in listen
]

worker = Worker(queues, connection=redis_conn)

worker.work()
