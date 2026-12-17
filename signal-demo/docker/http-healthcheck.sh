#!/usr/bin/env bash
set -euo pipefail

port=$1
path=$2
exec 3<>"/dev/tcp/127.0.0.1/$port"
printf 'GET %s HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n' "$path" >&3
IFS= read -r status <&3
[[ "$status" == HTTP/*" 200 "* ]]
