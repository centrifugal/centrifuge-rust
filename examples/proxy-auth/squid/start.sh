#!/bin/sh
# A self-signed certificate for the HTTPS port, shared with the client
# through /tls; then Squid once the KDC has written the keytab.
set -e
if [ ! -f /tls/proxy.crt ]; then
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 30 \
    -subj /CN=localhost -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" -addext "extendedKeyUsage=serverAuth" \
    -keyout /tls/proxy.key -out /tls/proxy.crt 2>/dev/null
  chmod 644 /tls/proxy.key /tls/proxy.crt
fi
while [ ! -s /keytab/http.keytab ]; do sleep 0.5; done
mkdir -p /var/log/squid && touch /var/log/squid/access.log /var/log/squid/cache.log && chown proxy /var/log/squid/access.log /var/log/squid/cache.log
tail -qF /var/log/squid/access.log /var/log/squid/cache.log &
exec squid -N -f /etc/squid/squid.conf
