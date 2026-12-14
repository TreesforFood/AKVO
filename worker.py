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
from rq import Worker, Queue, Connection

listen = ['high', 'default', 'low']

redis_url = os.environ.get('REDIS_URL')

if not redis_url:
    raise RuntimeError("REDIS_URL is missing")

conn = redis.from_url(
    redis_url,
    socket_connect_timeout=10,
    socket_timeout=30,
    health_check_interval=30,
)

if __name__ == '__main__':
    with Connection(conn):
        worker = Worker(map(Queue, listen))
        worker.work()
