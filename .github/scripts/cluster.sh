#!/usr/bin/env bash
# Create isolated, loopback-only test topologies on a disposable CI runner.
set -euo pipefail
start_member() {
  local port=$1 name=$2
  shift 2
  docker run -d --name "db-$port" --network host mongo:8.0 mongod --bind_ip 127.0.0.1 --port "$port" --replSet "$name" --wiredTigerCacheSizeGB 0.25 "$@"
}
shell_at() {
  docker exec "db-$1" mongosh --quiet --host 127.0.0.1 --port "$1" --eval "$2"
}
initialize() {
  local port=$1
  for i in {1..40}; do
    if shell_at "$port" 'db.adminCommand({ping:1})' >/dev/null 2>&1; then break; fi
    sleep 1
  done
  shell_at "$port" "if (!rs.initiate($2).ok) quit(1)"
  timeout 90 docker exec "db-$port" mongosh --quiet --host 127.0.0.1 --port "$port" --eval 'while(!db.hello().primary) sleep(500)'
}
for port in 27101 27102 27103; do start_member "$port" election; done
initialize 27101 '{_id:"election",members:[27101,27102,27103].map((p,i)=>({_id:i,host:"127.0.0.1:"+p}))}'
timeout 90 docker exec db-27101 mongosh --quiet --port 27101 --eval 'while(true) { const nodes=rs.status().members; if(nodes.some(m=>m.stateStr=="PRIMARY") && nodes.filter(m=>m.stateStr=="SECONDARY").length===2) break; sleep(500) }'
MONGODB_URL='mongodb://127.0.0.1:27101,127.0.0.1:27102,127.0.0.1:27103/ash_test?replicaSet=election' mix run integration/election.exs
docker stop db-27101 db-27102 db-27103
start_member 27200 cfg --configsvr
start_member 27201 first --shardsvr
start_member 27202 second --shardsvr
initialize 27200 '{_id:"cfg",configsvr:true,members:[{_id:0,host:"127.0.0.1:27200"}]}'
initialize 27201 '{_id:"first",members:[{_id:0,host:"127.0.0.1:27201"}]}'
initialize 27202 '{_id:"second",members:[{_id:0,host:"127.0.0.1:27202"}]}'
docker run -d --network host --name db-27203 mongo:8.0 mongos --bind_ip 127.0.0.1 --port 27203 --configdb cfg/127.0.0.1:27200
for i in {1..40}; do
  if shell_at 27203 'db.adminCommand({ping:1})' >/dev/null 2>&1; then break; fi
  sleep 1
done
shell_at 27203 'if (!sh.addShard("first/127.0.0.1:27201").ok || !sh.addShard("second/127.0.0.1:27202").ok) quit(1)'
MONGODB_URL='mongodb://127.0.0.1:27203/ash_test' mix run integration/shards.exs
