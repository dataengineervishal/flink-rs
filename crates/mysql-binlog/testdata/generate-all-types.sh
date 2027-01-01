#!/usr/bin/env bash
# Copyright 2027 The flink-rs Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Regenerates all-types.binlog and its reference decoding, all-types.mysqlbinlog.txt, which is
# MySQL's own decoder (mysqlbinlog -vv) run on the same file. Needs Docker.
set -euo pipefail
cd "$(dirname "$0")"

IMAGE=${MYSQL_IMAGE:-mysql:8.0.46}
NAME=flink-rs-all-types-fixture
docker rm -f "$NAME" >/dev/null 2>&1 || true
docker run -d --name "$NAME" -e MYSQL_ROOT_PASSWORD=fixture "$IMAGE" \
  --server-id=1 --log-bin=mysql-bin --binlog-format=ROW --binlog-row-image=FULL \
  --binlog-row-metadata=MINIMAL --gtid-mode=ON --enforce-gtid-consistency=ON >/dev/null
trap 'docker rm -f "$NAME" >/dev/null' EXIT

until docker exec "$NAME" mysqladmin -uroot -pfixture ping 2>/dev/null | grep -q alive; do sleep 2; done
# the entrypoint restarts the server once; wait for the final one
sleep 5
until docker exec "$NAME" mysqladmin -uroot -pfixture ping 2>/dev/null | grep -q alive; do sleep 2; done

docker exec -i "$NAME" mysql -uroot -pfixture < all-types.sql 2>/dev/null
# the workload's binlog is the one before the last FLUSH
file=$(docker exec "$NAME" mysql -uroot -pfixture -N -e "SHOW BINARY LOGS" 2>/dev/null | tail -2 | head -1 | cut -f1)
docker cp "$NAME:/var/lib/mysql/$file" all-types.binlog
chmod 644 all-types.binlog
# the server image ships no mysqlbinlog; use the MySQL client tools installed locally
mysqlbinlog -vv --base64-output=DECODE-ROWS all-types.binlog > all-types.mysqlbinlog.txt
echo "wrote all-types.binlog ($file) and all-types.mysqlbinlog.txt ($(mysqlbinlog --version))"
