"""Squid NTLM authenticator: verifies NTLM against /etc/squid/ntlm_users
with pyspnego (Squid's helper protocol: YR/KK in, TT/OK/ERR out)."""
import base64
import os
import sys

os.environ.setdefault("NTLM_USER_FILE", "/etc/squid/ntlm_users")
import spnego  # noqa: E402

ctx = None
for line in sys.stdin:
    cmd, _, blob = line.strip().partition(" ")
    try:
        token = base64.b64decode(blob) if blob else b""
        if cmd == "YR":
            ctx = spnego.server(protocol="ntlm")
            out = ctx.step(token)
            print("TT " + base64.b64encode(out).decode(), flush=True)
        elif cmd == "KK" and ctx is not None:
            ctx.step(token)
            if ctx.complete:
                print("OK user=" + str(ctx.client_principal).replace(" ", "_"), flush=True)
            else:
                print("ERR message=incomplete", flush=True)
            ctx = None
        else:
            print("BH message=unexpected", flush=True)
    except Exception as e:  # a wrong password raises here
        ctx = None
        msg = str(e).replace(" ", "_").replace("\n", "_")[:200]
        print("ERR message=" + msg, flush=True)
        print("ntlm_helper: rejected: " + str(e), file=sys.stderr, flush=True)
