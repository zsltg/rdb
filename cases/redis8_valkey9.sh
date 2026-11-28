#!/bin/sh
# Makes the dumps redis_8_10*.rdb, valkey_9_1.rdb and valkey_9_2*.rdb from real servers.
#
# Run it on a host with Docker. The images are:
#   redis:8.10.3@sha256:1f88291b4c57bdf249f02eb085a8669889b2d2954e91d4de5118a5da6b78dd53
#   valkey/valkey-bundle:9.1.4@sha256:c64007296a2a38398d4be63847e1c9890954e45574c16cbe607883ba71c6b985
#   valkey/valkey-bundle:9.2.0@sha256:cc210fe648eea982a9b3d76c429859ca150e2b653aa9b3cd81e58c9b49940404
# The image digests are the multi-arch indexes. The script writes the dumps
# into the current directory.
set -eu

REDIS=redis:8.10.3@sha256:1f88291b4c57bdf249f02eb085a8669889b2d2954e91d4de5118a5da6b78dd53
VALKEY=valkey/valkey-bundle:9.1.4@sha256:c64007296a2a38398d4be63847e1c9890954e45574c16cbe607883ba71c6b985
VALKEY92=valkey/valkey-bundle:9.2.0@sha256:cc210fe648eea982a9b3d76c429859ca150e2b653aa9b3cd81e58c9b49940404

# fill writes one key of each type and encoding. The small listpack limits
# force the other encodings with few elements. $1 is the CLI, $2 is "redis"
# for the commands that only Redis 8.10 has.
fill() {
	cli=$1
	c() { docker exec rdb-fixture "$cli" "$@" >/dev/null; }
	c FLUSHALL
	c CONFIG SET list-max-listpack-size 2
	c CONFIG SET set-max-listpack-entries 2
	c CONFIG SET set-max-intset-entries 2
	c CONFIG SET zset-max-listpack-entries 2
	c CONFIG SET hash-max-listpack-entries 2
	c SET str:plain hello
	c SET str:int 12345
	c SET str:ttl soon PX 86400000
	c RPUSH list:small a b
	c RPUSH list:quick a b c d e
	c SADD set:intset 1 2
	c SADD set:listpack x y
	c SADD set:hash a b c d
	c ZADD zset:listpack 1 a 2 b
	c ZADD zset:skiplist 1 a 2 b 3 c 1.5 d
	c HSET hash:listpack f1 v1 f2 v2
	c HSET hash:table f1 v1 f2 v2 f3 v3
	c HSET hash:lpttl f1 v1 f2 v2
	c HPEXPIRE hash:lpttl 86400000 FIELDS 1 f1
	c HSET hash:htttl f1 v1 f2 v2 f3 v3
	c HPEXPIRE hash:htttl 86400000 FIELDS 1 f2
	c XADD stream:plain 1-1 a 1
	c XADD stream:plain 2-1 b 2
	c XADD stream:group 1-1 k v
	c XADD stream:group 2-1 k w
	c XGROUP CREATE stream:group g1 0
	c XREADGROUP GROUP g1 alice COUNT 2 STREAMS stream:group '>'
	if [ "$2" = redis ]; then
		c XNACK stream:group g1 FAIL IDS 1 1-1
		c XADD stream:idmp IDMP p1 i1 '*' k v
		c CONFIG SET hash-min-template-entries 2
		c CONFIG SET hash-max-template-entries 100
		c HSET tmpl:a name ann age 30
		c HSET tmpl:b name bob age 41
	fi
	c JSON.SET json:doc '$' '{"a":1,"b":[true,null]}'
	c SAVE
}

run() {
	docker run -d --rm --name rdb-fixture "$1" >/dev/null
	sleep 2
}

stop() {
	docker stop rdb-fixture >/dev/null
}

run "$REDIS"
fill redis-cli redis
docker cp rdb-fixture:/data/dump.rdb redis_8_10.rdb
docker exec rdb-fixture redis-cli FLUSHALL >/dev/null
docker exec rdb-fixture redis-cli CONFIG SET hash-min-template-entries 2 >/dev/null
docker exec rdb-fixture redis-cli HSET t:lp name ann age 30 >/dev/null
docker exec rdb-fixture redis-cli HSET t:arr name bob bio "$(printf '%080d' 7)" >/dev/null
docker exec rdb-fixture redis-cli SAVE >/dev/null
docker cp rdb-fixture:/data/dump.rdb redis_8_10_hash_templates.rdb
# The DUMP payloads in core/redis8_test.go come from these two commands.
docker exec rdb-fixture redis-cli --no-raw DUMP t:lp
docker exec rdb-fixture redis-cli --no-raw DUMP t:arr
docker exec rdb-fixture redis-cli FLUSHALL >/dev/null
docker exec rdb-fixture redis-cli ARSET arr:a 0 hello >/dev/null
docker exec rdb-fixture redis-cli ARSET arr:a 5 42 >/dev/null
docker exec rdb-fixture redis-cli SET str:after x >/dev/null
docker exec rdb-fixture redis-cli SAVE >/dev/null
docker cp rdb-fixture:/data/dump.rdb redis_8_10_array.rdb
stop

run "$VALKEY"
fill valkey-cli valkey
docker cp rdb-fixture:/data/dump.rdb valkey_9_1.rdb
stop

# Valkey 9.2 writes RDB version 81. It has the same keys as valkey_9_1.rdb.
run "$VALKEY92"
fill valkey-cli valkey
docker cp rdb-fixture:/data/dump.rdb valkey_9_2.rdb
# A dump with only path hashes (the Valkey type "pathhash", RDB object type 23).
docker exec rdb-fixture valkey-cli FLUSHALL >/dev/null
docker exec rdb-fixture valkey-cli PHSET ph:one /a/b FIELDS 2 f1 v1 f2 v2 >/dev/null
docker exec rdb-fixture valkey-cli PHSET ph:one /a/c FIELDS 1 g 1 >/dev/null
docker exec rdb-fixture valkey-cli PHSET ph:two "" FIELDS 1 empty path >/dev/null
docker exec rdb-fixture valkey-cli SAVE >/dev/null
docker cp rdb-fixture:/data/dump.rdb valkey_9_2_path_hash.rdb
# The same keys with whole-file LZ4 compression. The file starts with a VCS
# envelope instead of the VALKEY081 header, and the decoder refuses it.
docker exec rdb-fixture valkey-cli CONFIG SET rdbcompression lz4 >/dev/null
docker exec rdb-fixture valkey-cli SAVE >/dev/null
docker cp rdb-fixture:/data/dump.rdb valkey_9_2_lz4.rdb
stop
