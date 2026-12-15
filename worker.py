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


Sign up for free
my dyno on heroku is not working. This is related to a connection to redis. I see that the URI of redis is with rediss://: while on heroku, my worker.py and the url is refering to redis://:

This is very likely a Redis connection configuration issue involving TLS/SSL.

The difference between redis:// and rediss:// is important, especially when using Redis on Heroku.

1. What's the difference?
redis:// — Connects to Redis without TLS encryption.

rediss:// — Connects to Redis using TLS/SSL encryption.

If your Heroku Redis (or Heroku Data for Redis) instance provides a URL beginning with:


text
rediss://:password@hostname:port
Your Python worker must use that exact URL, including rediss://.

2. Check your worker.py
If you currently have something like:


python
import redis

redis_url = os.environ.get("REDIS_URL")

r = redis.from_url(redis_url)
This should work, provided that REDIS_URL contains the correct rediss:// URL.

However, if you have something like:


python
redis_url = os.environ.get("REDIS_URL").replace("rediss://", "redis://")
Remove the replacement.

3. Check your Heroku environment variables
Run:


bash
heroku config:get REDIS_URL -a YOUR_APP_NAME
Check whether the URL starts with rediss:// or redis://.

If it starts with rediss://, your worker should use that value directly.

4. Check your Redis Python library
Make sure your Redis library supports TLS:


bash
pip show redis
If necessary, upgrade it:


bash
pip install --upgrade redis
Then update your requirements.txt:


text
redis>=5.0.0
5. Restart your worker dyno
After making the changes:


bash
git add .
git commit -m "Fix Redis TLS connection"
git push heroku main
Then restart:


bash
heroku restart -a YOUR_APP_NAME
Let's pinpoint the problem
I'd like to see two things:

Your Redis connection code in worker.py — particularly the part where you initialize Redis.

The exact error from Heroku logs. Run:


bash
heroku logs --tail -a YOUR_APP_NAME
You can paste the error here.

Please redact your Redis password and credentials before sharing.

With those two pieces of information, I can help identify whether the problem is TLS configuration, the Redis Python client, or an incorrect environment variable.


Where should I do the pip show redis?

Run pip show redis in your local terminal, inside your project's Python virtual environment (the same environment where you run your application).

Steps
Open a terminal in your project directory.

Activate your virtual environment, if you use one:

Mac/Linux:


bash
source venv/bin/activate
Windows:


bash
venv\Scripts\activate
Run:


bash
pip show redis
You'll see something like:


text
Name: redis
Version: 5.0.1
Location: ...
Important for Heroku
You can also check which Redis version Heroku installs by looking at your requirements.txt file.

If you want to check the package installed in your actual Heroku worker dyno, run:


bash
heroku run python -m pip show redis -a YOUR_APP_NAME
My recommendation: Start with the local terminal and share the Redis version you get. Then we can check whether your Python Redis client supports the rediss:// connection.


This is my log: 2026-12-15T00:14:27.810093+00:00 heroku[worker.2]: State changed from crashed to starting
2026-12-15T00:14:42.787748+00:00 heroku[worker.2]: Starting process with command `python worker.py`
2026-12-15T00:14:43.470993+00:00 heroku[worker.2]: State changed from starting to up
2026-12-15T00:14:44.298955+00:00 heroku[worker.2]: Process exited with status 1
2026-12-15T00:14:44.234862+00:00 app[worker.2]: Traceback (most recent call last):
2026-12-15T00:14:44.234876+00:00 app[worker.2]: File "/app/.heroku/python/lib/python3.12/site-packages/redis/connection.py", line 592, in read_response
2026-12-15T00:14:44.235020+00:00 app[worker.2]: response = self._parser.read_response(disable_decoding=disable_decoding)
2026-12-15T00:14:44.235291+00:00 app[worker.2]: ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
2026-12-15T00:14:44.235301+00:00 app[worker.2]: File "/app/.heroku/python/lib/python3.12/site-packages/redis/_parsers/resp2.py", line 15, in read_response
2026-12-15T00:14:44.235380+00:00 app[worker.2]: result = self._read_response(disable_decoding=disable_decoding)
2026-12-15T00:14:44.235592+00:00 app[worker.2]: ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
2026-12-15T00:14:44.235595+00:00 app[worker.2]: File "/app/.heroku/python/lib/python3.12/site-packages/redis/_parsers/resp2.py", line 25, in _read_response
2026-12-15T00:14:44.235659+00:00 app[worker.2]: raw = self._buffer.readline()
2026-12-15T00:14:44.235776+00:00 app[worker.2]: ^^^^^^^^^^^^^^^^^^^^^^^
2026-12-15T00:14:44.235788+00:00 app[worker.2]: File "/app/.heroku/python/lib/python3.12/site-packages/redis/_parsers/socket.py", line 115, in readline
2026-12-15T00:14:44.235871+00:00 app[worker.2]: self._read_from_socket()
2026-12-15T00:14:44.235895+00:00 app[worker.2]: File "/app/.heroku/python/lib/python3.12/site-packages/redis/_parsers/socket.py", line 65, in _read_from_socket
2026-12-15T00:14:44.235957+00:00 app[worker.2]: data = self._sock.recv(socket_read_size)
2026-12-15T00:14:44.236099+00:00 app[worker.2]: ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
2026-12-15T00:14:44.236126+00:00 app[worker.2]: ConnectionResetError: [Errno 104] Connection reset by peer
2026-12-15T00:14:44.236126+00:00 app[worker.2]:
2026-12-15T00:14:44.236137+00:00 app[worker.2]: During handling of the above exception, another exception occurred:
2026-12-15T00:14:44.236137+00:00 app[worker.2]:
2026-12-15T00:14:44.236148+00:00 app[worker.2]: Traceback (most recent call last):
2026-12-15T00:14:44.236150+00:00 app[worker.2]: File "/app/worker.py", line 39, in <module>
2026-12-15T00:14:44.236214+00:00 app[worker.2]: worker = Worker(map(Queue, listen))
2026-12-15T00:14:44.236346+00:00 app[worker.2]: ^^^^^^^^^^^^^^^^^^^^^^^^^^
2026-12-15T00:14:44.236359+00:00 app[worker.2]: File "/app/.heroku/python/lib/python3.12/site-packages/rq/worker.py", line 205, in __init__
2026-12-15T00:14:44.236457+00:00 app[worker.2]: connection.client_setname(self.name)
2026-12-15T00:14:44.236490+00:00 app[worker.2]: File "/app/.heroku/python/lib/python3.12/site-packages/redis/commands/core.py", line 702, in client_setname
2026-12-15T00:14:44.236716+00:00 app[worker.2]: return self.execute_command("CLIENT SETNAME", name, **kwargs)
2026-12-15T00:14:44.236916+00:00 app[worker.2]: ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
2026-12-15T00:14:44.236927+00:00 app[worker.2]: File "/app/.heroku/python/lib/python3.12/site-packages/redis/client.py", line 559, in execute_command
2026-12-15T00:14:44.237102+00:00 app[worker.2]: return self._execute_command(*args, **options)
2026-12-15T00:14:44.237272+00:00 app[worker.2]: ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
2026-12-15T00:14:44.237283+00:00 app[worker.2]: File "/app/.heroku/python/lib/python3.12/site-packages/redis/client.py", line 565, in _execute_command
2026-12-15T00:14:44.237448+00:00 app[worker.2]: conn = self.connection or pool.get_connection(command_name, **options)
2026-12-15T00:14:44.237717+00:00 app[worker.2]: ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
2026-12-15T00:14:44.237726+00:00 app[worker.2]: File "/app/.heroku/python/lib/python3.12/site-packages/redis/connection.py", line 1422, in get_connection
2026-12-15T00:14:44.238083+00:00 app[worker.2]: connection.connect()
2026-12-15T00:14:44.238111+00:00 app[worker.2]: File "/app/.heroku/python/lib/python3.12/site-packages/redis/connection.py", line 369, in connect
2026-12-15T00:14:44.238235+00:00 app[worker.2]: self.on_connect()
2026-12-15T00:14:44.238261+00:00 app[worker.2]: File "/app/.heroku/python/lib/python3.12/site-packages/redis/connection.py", line 434, in on_connect
2026-12-15T00:14:44.238391+00:00 app[worker.2]: auth_response = self.read_response()
2026-12-15T00:14:44.238603+00:00 app[worker.2]: ^^^^^^^^^^^^^^^^^^^^
2026-12-15T00:14:44.238610+00:00 app[worker.2]: File "/app/.heroku/python/lib/python3.12/site-packages/redis/connection.py", line 600, in read_response
2026-12-15T00:14:44.238837+00:00 app[worker.2]: raise ConnectionError(
2026-12-15T00:14:44.238881+00:00 app[worker.2]: redis.exceptions.ConnectionError: Error while reading from ec2-34-240-47-253.eu-west-1.compute.amazonaws.com:13140 : (104, 'Connection reset by peer')
2026-12-15T00:14:44.326633+00:00 heroku[worker.2]: State changed from up to crashed

Thanks, this log is very useful. I can narrow down the problem considerably.

What is happening?
The important line is:


text
redis.exceptions.ConnectionError:
Error while reading from ec2-34-240-47-253.eu-west-1.compute.amazonaws.com:13140
(104, 'Connection reset by peer')
And the key part of the traceback is:


text
File "/app/worker.py", line 39
worker = Worker(map(Queue, listen))
The worker starts successfully, but the Redis server resets the connection during authentication.

This makes the redis:// versus rediss:// difference a very strong suspect.

If your Redis provider requires TLS and your worker connects using redis://, the connection may be rejected.

1. Check your worker.py
If you're using Python RQ, your connection should look something like this:


python
import os
import redis
from rq import Worker, Queue

redis_url = os.environ.get("REDIS_URL")

#redis_conn = redis.from_url(redis_url)
redis_conn = redis.from_url(
    redis_url,
    ssl_cert_reqs=None
)

listen = ["default"]

worker = Worker(
    map(lambda name: Queue(name, connection=redis_conn), listen),
    connection=redis_conn
)

worker.work()
