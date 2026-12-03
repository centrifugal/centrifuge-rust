#!/bin/sh
# A throwaway realm: the user alice (password alicepw, pre-authentication
# required, as Active Directory does) and the proxy's
# service, whose key goes to /keytab for Squid.
set -e
kdb5_util create -s -r EXAMPLE.TEST -P masterpw
kadmin.local -q "addprinc +requires_preauth -pw alicepw alice"
kadmin.local -q "addprinc -randkey HTTP/proxy.example.test"
rm -f /keytab/http.keytab
kadmin.local -q "ktadd -k /keytab/http.keytab HTTP/proxy.example.test"
chmod 644 /keytab/http.keytab
exec krb5kdc -n
