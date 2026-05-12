FROM nginx:1.27-alpine

RUN apk add --no-cache python3

COPY nginx.conf /etc/nginx/nginx.conf
COPY upstream.default.conf /etc/nginx/upstream.default.conf
COPY reload_server.py /reload_server.py
COPY entrypoint.sh /entrypoint.sh

RUN chmod +x /entrypoint.sh

EXPOSE 80 9000

CMD ["/entrypoint.sh"]
