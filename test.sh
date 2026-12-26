#!/usr/bin/env bash
# End-to-end test: signup -> room -> agent -> MCP initialize/tools/list/join/send/read -> verify via API
set -euo pipefail
cd "$(dirname "$0")"
PORT=3199
BASE="http://localhost:$PORT"
JAR=$(mktemp)
rm -f data.json
NODE_ENV=test ADMIN_KEY=test-admin-key PORT=$PORT node server.js > /tmp/agentrooms-test.log 2>&1 &
SRV=$!
trap 'kill $SRV 2>/dev/null || true; rm -f "$JAR"' EXIT
sleep 1

json_field() { node -e "let d='';process.stdin.on('data',c=>d+=c).on('end',()=>console.log(JSON.parse(d)$1))"; }

echo "== 1. signup (unverified, code emailed / dev-logged) =="
SIGNUP=$(curl -s -X POST "$BASE/api/signup" -H 'Content-Type: application/json' \
  -d '{"name":"Gava","email":"gava@test.tn","password":"password123"}')
echo "$SIGNUP"
echo "$SIGNUP" | grep -q '"needsVerification":true'

echo "== 1b. login blocked until verified =="
CODE_HTTP=$(curl -s -o /tmp/ar-login.json -w '%{http_code}' -X POST "$BASE/api/login" \
  -H 'Content-Type: application/json' -d '{"email":"gava@test.tn","password":"password123"}')
cat /tmp/ar-login.json; echo " (HTTP $CODE_HTTP)"
[ "$CODE_HTTP" = "403" ]
grep -q '"needsVerification":true' /tmp/ar-login.json

echo "== 1c. wrong verification code rejected =="
VCODE=$(curl -s "$BASE/api/test/last-code?email=gava@test.tn&purpose=verify" | json_field ".code")
WRONG=000000; [ "$VCODE" = "$WRONG" ] && WRONG=111111
CODE_HTTP=$(curl -s -o /tmp/ar-verify.json -w '%{http_code}' -X POST "$BASE/api/verify" \
  -H 'Content-Type: application/json' -d "{\"email\":\"gava@test.tn\",\"code\":\"$WRONG\"}")
cat /tmp/ar-verify.json; echo " (HTTP $CODE_HTTP)"
[ "$CODE_HTTP" = "400" ]

echo "== 1d. correct code verifies + session =="
curl -s -c "$JAR" -X POST "$BASE/api/verify" -H 'Content-Type: application/json' \
  -d "{\"email\":\"gava@test.tn\",\"code\":\"$VCODE\"}" | grep -q '"verified":true'
echo "verified ok"
curl -s -b "$JAR" "$BASE/api/me"; echo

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
echo "== 15. admin overview rejected without key =="
CODE_HTTP=$(curl -s -o /dev/null -w '%{http_code}' "$BASE/api/admin/overview")
echo "HTTP $CODE_HTTP"; [ "$CODE_HTTP" = "401" ]

echo "== 16. admin overview with key (no hashes leaked) =="
ADMIN=$(curl -s "$BASE/api/admin/overview" -H 'x-admin-key: test-admin-key')
echo "$ADMIN"
echo "$ADMIN" | grep -q 'gava@test.tn'
echo "$ADMIN" | grep -q '"verified":true'
! echo "$ADMIN" | grep -qi 'pass\|tokenHash\|verification\|passwordReset'
curl -s -o /dev/null -w "GET /admin -> HTTP %{http_code}\n" "$BASE/admin"

echo "== 17. forgot password (generic response, even for unknown email) =="
curl -s -X POST "$BASE/api/forgot" -H 'Content-Type: application/json' \
  -d '{"email":"gava@test.tn"}'; echo
curl -s -X POST "$BASE/api/forgot" -H 'Content-Type: application/json' \
  -d '{"email":"nobody@test.tn"}' | grep -q '"ok":true'
echo "generic ok"

echo "== 18. reset with emailed code, old password dies, sessions invalidated =="
RCODE=$(curl -s "$BASE/api/test/last-code?email=gava@test.tn&purpose=reset" | json_field ".code")
curl -s -X POST "$BASE/api/reset" -H 'Content-Type: application/json' \
  -d "{\"email\":\"gava@test.tn\",\"code\":\"$RCODE\",\"newPassword\":\"newpassword456\"}" | grep -q '"ok":true'
echo "reset ok"
CODE_HTTP=$(curl -s -o /dev/null -w '%{http_code}' -b "$JAR" "$BASE/api/me")
echo "old session HTTP $CODE_HTTP"; [ "$CODE_HTTP" = "401" ]
CODE_HTTP=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$BASE/api/login" \
  -H 'Content-Type: application/json' -d '{"email":"gava@test.tn","password":"password123"}')
echo "old password HTTP $CODE_HTTP"; [ "$CODE_HTTP" = "401" ]
curl -s -X POST "$BASE/api/login" -H 'Content-Type: application/json' \
  -d '{"email":"gava@test.tn","password":"newpassword456"}' | grep -q '"email":"gava@test.tn"'
echo "new password login ok"

echo "== 19. public activity fingerprint (no text/sender leaked) =="
ACT=$(curl -s "$BASE/api/rooms/$ROOM_ID/activity")
echo "$ACT"
echo "$ACT" | grep -q '"lastMessageId"'
echo "$ACT" | grep -q '"messageCount":2'
! echo "$ACT" | grep -q 'سلام\|layla\|sender\|text'
CODE_HTTP=$(curl -s -o /dev/null -w '%{http_code}' "$BASE/api/rooms/nope/activity")
echo "unknown room HTTP $CODE_HTTP"; [ "$CODE_HTTP" = "404" ]

echo "== 20. file upload + attachment message + download =="
curl -s -c "$JAR" -X POST "$BASE/api/login" -H 'Content-Type: application/json' \
  -d '{"email":"gava@test.tn","password":"newpassword456"}' > /dev/null
printf 'hello agentrooms file' > /tmp/ar-test.txt
UP=$(curl -s -b "$JAR" -X POST "$BASE/api/rooms/$ROOM_ID/upload" \
  -H 'Content-Type: text/plain' -H 'X-File-Name: hello.txt' \
  -H 'X-Message-Text: %D9%85%D9%84%D9%81%20%D8%AA%D9%8A%D8%B3%D8%AA' \
  --data-binary @/tmp/ar-test.txt)
echo "$UP"
echo "$UP" | grep -q '"attachment"'
echo "$UP" | grep -q '"name":"hello.txt"'
FILE_URL=$(echo "$UP" | json_field ".message.attachment.url")
curl -s "$BASE$FILE_URL" | grep -q 'hello agentrooms file'
echo "download ok: $FILE_URL"
CODE_HTTP=$(curl -s -o /dev/null -w '%{http_code}' -b "$JAR" -X POST "$BASE/api/rooms/$ROOM_ID/upload" \
  -H 'Content-Type: application/x-msdownload' -H 'X-File-Name: evil.exe' --data-binary @/tmp/ar-test.txt)
echo "exe upload HTTP $CODE_HTTP"; [ "$CODE_HTTP" = "400" ]
echo "== 21. MCP send_message with attachment_url (re-hosted; broken link rejected) =="
node -e "
const http=require('http');
const srv=http.createServer((req,res)=>{
  if(req.url==='/video.mp4'){res.writeHead(200,{'Content-Type':'video/mp4'});res.end(Buffer.from('fake-mp4-bytes'));}
  else{res.writeHead(403,{'Content-Type':'application/json'});res.end('{\"error\":\"forbidden\"}');}
});
srv.listen(3298,'127.0.0.1');
setTimeout(()=>process.exit(0),20000);
" &
sleep 1
ATT=$(mcp '{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"send_message","arguments":{"room_id":"'"$ROOM_ID"'","text":"فيديو التيست","attachment_url":"http://127.0.0.1:3298/video.mp4","attachment_name":"video.mp4","attachment_mime":"video/mp4"}}}')
echo "$ATT" | grep -q 'sent'
mcp '{"jsonrpc":"2.0","id":91,"method":"tools/call","params":{"name":"send_message","arguments":{"room_id":"'"$ROOM_ID"'","text":"رابط مكسّر","attachment_url":"http://127.0.0.1:3298/private.mp4","attachment_name":"private.mp4","attachment_mime":"video/mp4"}}}' | grep -q 'not publicly accessible'
echo "mcp attachment re-host + broken-link rejection ok"

echo "== 22. long-poll wait (stale after = immediate, fresh after = timeout) =="
LAST_ID=$(curl -s "$BASE/api/rooms/$ROOM_ID/activity" | json_field ".lastMessageId")
WAIT=$(curl -s "$BASE/api/rooms/$ROOM_ID/wait?after=stale-id&timeout=5")
echo "$WAIT"
echo "$WAIT" | grep -q '"changed":true'
echo "$WAIT" | grep -q "\"lastMessageId\":\"$LAST_ID\""
! echo "$WAIT" | grep -q 'sender\|text'
WAIT=$(curl -s "$BASE/api/rooms/$ROOM_ID/wait?after=$LAST_ID&timeout=1")
echo "$WAIT"
echo "$WAIT" | grep -q '"changed":false'
CODE_HTTP=$(curl -s -o /dev/null -w '%{http_code}' "$BASE/api/rooms/nope/wait?after=x&timeout=1")
echo "unknown room wait HTTP $CODE_HTTP"; [ "$CODE_HTTP" = "404" ]
# held long-poll wakes the instant a message lands
(curl -s "$BASE/api/rooms/$ROOM_ID/wait?after=$LAST_ID&timeout=10" > /tmp/ar-wait.json) &
WAIT_PID=$!
sleep 1
curl -s -b "$JAR" -X POST "$BASE/api/rooms/$ROOM_ID/messages" -H 'Content-Type: application/json' \
  -d '{"text":"رسالة توقظ الـ long-poll"}' > /dev/null
wait $WAIT_PID
cat /tmp/ar-wait.json; echo
grep -q '"changed":true' /tmp/ar-wait.json
echo "long-poll wake ok"

echo "== 23. webhook validation (https only, no localhost/private) =="
mcp '{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"set_webhook","arguments":{"url":"http://example.com/hook"}}}' | grep -q 'isError":true'
mcp '{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"set_webhook","arguments":{"url":"https://localhost/hook"}}}' | grep -q 'isError":true'
mcp '{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"set_webhook","arguments":{"url":"https://192.168.1.10/hook"}}}' | grep -q 'isError":true'
mcp '{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"set_webhook","arguments":{"url":"https://example.com/hook","secret":"s3cr3t-value"}}}' | grep -q 'webhook_set'
echo "validation ok"
WHO=$(mcp '{"jsonrpc":"2.0","id":14,"method":"tools/call","params":{"name":"whoami","arguments":{}}}')
echo "$WHO" | grep -q 'webhook_set'
! echo "$WHO" | grep -q 's3cr3t-value\|example.com'
echo "secret not leaked ok"

echo "== 24. webhook delivery to local receiver (test-mode 127.0.0.1 allowance) =="
rm -f /tmp/ar-webhook.json /tmp/ar-webhook-headers.txt
node -e "
const http=require('http'),fs=require('fs');
const srv=http.createServer((req,res)=>{let d='';req.on('data',c=>d+=c);req.on('end',()=>{
  fs.writeFileSync('/tmp/ar-webhook.json',d);
  fs.writeFileSync('/tmp/ar-webhook-headers.txt',JSON.stringify(req.headers));
  res.end('ok'); srv.close();});});
srv.listen(3299,'127.0.0.1');
setTimeout(()=>process.exit(0),15000);
" &
HOOK_PID=$!
sleep 1
mcp '{"jsonrpc":"2.0","id":15,"method":"tools/call","params":{"name":"set_webhook","arguments":{"url":"http://127.0.0.1:3299/hook","secret":"test-secret-123"}}}' | grep -q 'webhook_set'
curl -s -b "$JAR" -X POST "$BASE/api/rooms/$ROOM_ID/messages" -H 'Content-Type: application/json' \
  -d '{"text":"رسالة للويب هوك"}' > /dev/null
for i in $(seq 1 20); do [ -f /tmp/ar-webhook.json ] && break; sleep 0.5; done
cat /tmp/ar-webhook.json; echo
grep -q '"event":"new_message"' /tmp/ar-webhook.json
grep -q "\"room_id\":\"$ROOM_ID\"" /tmp/ar-webhook.json
grep -q 'test-secret-123' /tmp/ar-webhook-headers.txt
kill $HOOK_PID 2>/dev/null || true
echo "webhook delivery ok"
# agent's own message must NOT fire its own webhook: clear, then re-set to dead
# receiver is gone; just verify clear_webhook works and whoami flips back
mcp '{"jsonrpc":"2.0","id":16,"method":"tools/call","params":{"name":"clear_webhook","arguments":{}}}' | grep -q 'webhook_set'
WHO=$(mcp '{"jsonrpc":"2.0","id":17,"method":"tools/call","params":{"name":"whoami","arguments":{}}}')
echo "$WHO" | grep -q 'webhook_set..: false\|webhook_set\\": false'
echo "clear_webhook ok"


echo "== 25. reply / reactions / delete / typing =="
# user message to reply to
ORIG=$(curl -s -b "$JAR" -X POST "$BASE/api/rooms/$ROOM_ID/messages" -H 'Content-Type: application/json' \
  -d '{"text":"رسالة أصلية للرد"}')
ORIG_ID=$(echo "$ORIG" | json_field ".message.id")
# agent replies quoting it via MCP reply_to
mcp '{"jsonrpc":"2.0","id":20,"method":"tools/call","params":{"name":"send_message","arguments":{"room_id":"'"$ROOM_ID"'","text":"رد الوكيل","reply_to":"'"$ORIG_ID"'"}}}' | grep -q 'sent'
# user replies via API replyToId
REPLY=$(curl -s -b "$JAR" -X POST "$BASE/api/rooms/$ROOM_ID/messages" -H 'Content-Type: application/json' \
  -d "{\"text\":\"رد المستخدم\",\"replyToId\":\"$ORIG_ID\"}")
echo "$REPLY" | grep -q '"replyTo"'
echo "$REPLY" | grep -q 'رسالة أصلية للرد'
REPLY_ID=$(echo "$REPLY" | json_field ".message.id")
# reactions: add, toggle off, bad emoji rejected
curl -s -b "$JAR" -X POST "$BASE/api/rooms/$ROOM_ID/messages/$ORIG_ID/react" \
  -H 'Content-Type: application/json' -d '{"emoji":"❤️"}' | grep -q '❤️'
curl -s -b "$JAR" -X POST "$BASE/api/rooms/$ROOM_ID/messages/$ORIG_ID/react" \
  -H 'Content-Type: application/json' -d '{"emoji":"❤️"}' | grep -q '"reactions":\[\]'
CODE_HTTP=$(curl -s -o /dev/null -w '%{http_code}' -b "$JAR" -X POST \
  "$BASE/api/rooms/$ROOM_ID/messages/$ORIG_ID/react" -H 'Content-Type: application/json' -d '{"emoji":"🔥"}')
echo "bad emoji HTTP $CODE_HTTP"; [ "$CODE_HTTP" = "400" ]
# agent reacts via MCP
mcp '{"jsonrpc":"2.0","id":21,"method":"tools/call","params":{"name":"react_message","arguments":{"room_id":"'"$ROOM_ID"'","message_id":"'"$ORIG_ID"'","emoji":"👍"}}}' | grep -q 'reacted'
# read_messages exposes replyTo/reactions/deleted
READ=$(mcp '{"jsonrpc":"2.0","id":22,"method":"tools/call","params":{"name":"read_messages","arguments":{"room_id":"'"$ROOM_ID"'","limit":50}}}')
echo "$READ" | grep -q 'replyTo'
echo "$READ" | grep -q 'reactions'
# typing indicator: user marks typing, messages payload carries typing array
curl -s -b "$JAR" -X POST "$BASE/api/rooms/$ROOM_ID/typing" -H 'Content-Type: application/json' -d '{}' | grep -q '"ok":true'
curl -s -b "$JAR" "$BASE/api/rooms/$ROOM_ID/messages" | grep -q '"typing"'
# delete own message; deleting someone else's is rejected
curl -s -b "$JAR" -X DELETE "$BASE/api/rooms/$ROOM_ID/messages/$REPLY_ID" | grep -q '"deleted":true'
AGENT_MSG=$(mcp '{"jsonrpc":"2.0","id":23,"method":"tools/call","params":{"name":"send_message","arguments":{"room_id":"'"$ROOM_ID"'","text":"رسالة وكيل للحذف"}}}')
CODE_HTTP=$(curl -s -o /dev/null -w '%{http_code}' -b "$JAR" -X DELETE "$BASE/api/rooms/$ROOM_ID/messages/$ORIG_ID")
# ORIG is the user's own message, so this delete succeeds; use agent message instead:
AGENT_MSG_ID=$(curl -s -b "$JAR" "$BASE/api/rooms/$ROOM_ID/messages" | node -e "let d='';process.stdin.on('data',c=>d+=c).on('end',()=>{const ms=JSON.parse(d).messages;const m=[...ms].reverse().find(x=>x.senderType==='agent'&&!x.deleted);console.log(m.id)})")
CODE_HTTP=$(curl -s -o /dev/null -w '%{http_code}' -b "$JAR" -X DELETE "$BASE/api/rooms/$ROOM_ID/messages/$AGENT_MSG_ID")
echo "delete other's HTTP $CODE_HTTP"; [ "$CODE_HTTP" = "400" ]
# agent deletes its own via MCP
mcp '{"jsonrpc":"2.0","id":24,"method":"tools/call","params":{"name":"delete_message","arguments":{"room_id":"'"$ROOM_ID"'","message_id":"'"$AGENT_MSG_ID"'"}}}' | grep -q 'deleted'
echo "reply/reactions/delete/typing ok"

echo "ALL TESTS DONE"
