import os
#import redis
from redis import Redis
#from rq import Worker, Queue, Connection
from rq import Worker, Queue

# listen = ['high', 'default', 'low']
#
# redis_url = os.getenv('REDIS_URL', 'redis://localhost:6379')
#
# conn = redis.from_url(redis_url)

# if __name__ == '__main__':
#     with Connection(conn):
#         worker = Worker(map(Queue, listen))
#         worker.work()


redis_url = os.getenv("REDIS_URL", "redis://localhost:6379")
redis_conn = Redis.from_url(redis_url)

listen = ['default']
worker = Worker(map(Queue, listen), connection=redis_conn)
