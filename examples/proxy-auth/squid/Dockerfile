# ubuntu/squid:latest (Squid 6.13, Ubuntu 24.04), pinned.
FROM ubuntu/squid@sha256:6a097f68bae708cedbabd6188d68c7e2e7a38cedd05a176e1cc0ba29e3bbe029
RUN apt-get update \
 && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends python3 python3-pip openssl \
 && pip3 install --break-system-packages pyspnego==0.12.0 \
 && rm -rf /var/lib/apt/lists/*
COPY squid.conf /etc/squid/squid.conf
COPY ntlm_helper.py ntlm_helper.sh /etc/squid/
COPY ntlm_users /etc/squid/ntlm_users
COPY start.sh /start.sh
ENTRYPOINT []
CMD ["sh", "/start.sh"]
