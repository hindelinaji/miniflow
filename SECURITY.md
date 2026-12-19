# Security scope

MiniFlow is a single-user local prototype. The HTTP process accepts loopback binding only and checks the socket peer, Host, Origin, and forwarding headers. Serve it directly on a trusted machine. The application does not implement user accounts, roles, sessions, tenant isolation, TLS termination, or rate limiting.

The REST reader accepts HTTP(S) JSON, rejects credentials embedded in the URL, validates redirects, and connects to validated public destination addresses by default. Proxy environment settings are disabled for these requests. MINIFLOW_ALLOW_PRIVATE_API=1 is an explicit local override for trusted private sources. Do not place secrets in REST URLs.

Uploads use generated filenames and parsed CSV or JSON. Both upload routes have application limits. Storage and logs can contain sensitive data. Restrict filesystem and database access, retain backups, and follow your own retention policy. File logs rotate. API exports guard formula-leading values in CSV cells. Audit records remain mutable database rows.

Response playbooks simulate firewall, endpoint isolation, reputation, notifications, and ticketing. No real security product is contacted by these actions.
