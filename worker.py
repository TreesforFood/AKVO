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

listen = ['high', 'default', 'low']

redis_url = os.environ.get('REDIS_URL')

if not redis_url:
    raise RuntimeError("REDIS_URL environment variable is missing")

conn = redis.from_url(redis_url)

if __name__ == '__main__':
    queues = [Queue(name, connection=conn) for name in listen]
    worker = Worker(queues, connection=conn)
    worker.work()
