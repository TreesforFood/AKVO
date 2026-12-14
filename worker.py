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


# Fetch Redis URL from environment variables
redis_url = os.getenv("REDIS_URL")

if not redis_url:
    raise ValueError("REDIS_URL environment variable is not set!")

# Connect to Redis
redis_conn = Redis.from_url(redis_url)

# Define queues to listen to
listen = ['default']

# Start the worker
worker = Worker(map(Queue, listen), connection=redis_conn)

if __name__ == "__main__":
    worker.work()
