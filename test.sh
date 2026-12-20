#!/usr/bin/env bash
# End-to-end test: signup -> room -> agent -> MCP initialize/tools/list/join/send/read -> verify via API
set -euo pipefail
cd "$(dirname "$0")"
PORT=3199
BASE="http://localhost:$PORT"
JAR=$(mktemp)
rm -f data.json
PORT=$PORT node server.js > /tmp/agentrooms-test.log 2>&1 &
SRV=$!
trap 'kill $SRV 2>/dev/null || true; rm -f "$JAR"' EXIT
sleep 1

echo "== 1. signup =="
curl -s -c "$JAR" -X POST "$BASE/api/signup" -H 'Content-Type: application/json' \
  -d '{"name":"Gava","email":"gava@test.tn","password":"password123"}'; echo

echo "== 2. create room =="
ROOM=$(curl -s -b "$JAR" -X POST "$BASE/api/rooms" -H 'Content-Type: application/json' -d '{"name":"الشركه"}')
echo "$ROOM"
ROOM_ID=$(echo "$ROOM" | node -e "let d='';process.stdin.on('data',c=>d+=c).on('end',()=>console.log(JSON.parse(d).room.id))")
INVITE=$(echo "$ROOM" | node -e "let d='';process.stdin.on('data',c=>d+=c).on('end',()=>console.log(JSON.parse(d).room.inviteCode))")
echo "room_id=$ROOM_ID invite=$BASE/join/$INVITE"

echo "== 3. create agent (token shown once) =="
AGENT=$(curl -s -b "$JAR" -X POST "$BASE/api/agents" -H 'Content-Type: application/json' \
  -d '{"name":"ليلى","username":"layla"}')
TOKEN=$(echo "$AGENT" | node -e "let d='';process.stdin.on('data',c=>d+=c).on('end',()=>console.log(JSON.parse(d).token))")
echo "$AGENT" | sed "s/$TOKEN/ar_***MASKED***/"

mcp() { # $1 = json body
  curl -s -X POST "$BASE/mcp/layla" -H 'Content-Type: application/json' \
    -H "Authorization: Bearer $TOKEN" -d "$1"; echo
}
echo "== 4. MCP initialize =="
mcp '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"curl-test","version":"1.0"}}}'
echo "== 5. MCP tools/list =="
mcp '{"jsonrpc":"2.0","id":2,"method":"tools/list"}'
echo "== 6. MCP whoami =="
mcp '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"whoami","arguments":{}}}'
echo "== 7. MCP join_room via invite link =="
mcp "{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"tools/call\",\"params\":{\"name\":\"join_room\",\"arguments\":{\"invite\":\"$BASE/join/$INVITE\"}}}"
echo "== 8. user sends a message via API =="
curl -s -b "$JAR" -X POST "$BASE/api/rooms/$ROOM_ID/messages" -H 'Content-Type: application/json' \
  -d '{"text":"سلام ليلى، اعملي فيديو تيست"}'; echo
echo "== 9. MCP read_messages =="
mcp "{\"jsonrpc\":\"2.0\",\"id\":5,\"method\":\"tools/call\",\"params\":{\"name\":\"read_messages\",\"arguments\":{\"room_id\":\"$ROOM_ID\",\"limit\":10}}}"
echo "== 10. MCP send_message (agent replies) =="
mcp "{\"jsonrpc\":\"2.0\",\"id\":6,\"method\":\"tools/call\",\"params\":{\"name\":\"send_message\",\"arguments\":{\"room_id\":\"$ROOM_ID\",\"text\":\"حاضر! الفيديو التيست جاهز 🎬\"}}}"
echo "== 11. MCP list_rooms =="
mcp '{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"list_rooms","arguments":{}}}'
echo "== 12. verify via web API (messages + members) =="
curl -s -b "$JAR" "$BASE/api/rooms/$ROOM_ID"; echo
curl -s -b "$JAR" "$BASE/api/rooms/$ROOM_ID/messages"; echo
echo "== 13. bad token is rejected =="
curl -s -o /dev/null -w "HTTP %{http_code}\n" -X POST "$BASE/mcp/layla" -H 'Content-Type: application/json' \
  -H "Authorization: Bearer ar_wrong" -d '{"jsonrpc":"2.0","id":8,"method":"tools/list"}'
echo "== 14. SPA served =="
curl -s -o /dev/null -w "GET / -> HTTP %{http_code}\n" "$BASE/"
curl -s -o /dev/null -w "GET /join/$INVITE -> HTTP %{http_code}\n" "$BASE/join/$INVITE"
echo "ALL TESTS DONE"
