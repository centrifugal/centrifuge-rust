#!/bin/sh
# Squid renames a helper's argv[0] to "(python3)", from which Python can't
# find its packages; a shell in between keeps Python's argv[0] intact.
exec /usr/bin/python3 /etc/squid/ntlm_helper.py
