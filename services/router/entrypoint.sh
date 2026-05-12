#!/bin/sh
set -eu

mkdir -p /etc/nginx/conf.d

if [ ! -f /etc/nginx/conf.d/upstream.conf ]; then
    cp /etc/nginx/upstream.default.conf /etc/nginx/conf.d/upstream.conf
fi

python3 /reload_server.py &
exec nginx -g 'daemon off;'
