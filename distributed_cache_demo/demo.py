from distributed_cache import DistributedCache
import time

USER_KEY = "user:42"

cache = DistributedCache(node_ids=["A","B","C"], replication=2, R=1, W=2)
print("SET k -> 123 (ttl=2s)")
cache.set("k", 123, ttl=2.0)
print("GET k =", cache.get("k"))
time.sleep(2.5)
print("GET k after TTL =", cache.get("k"))
cache.set(USER_KEY, {"name":"Ana","city":"Bogotá"})
print("GET user:42 =", cache.get(USER_KEY))
cache.delete(USER_KEY)
print("GET user:42 after delete =", cache.get(USER_KEY))
