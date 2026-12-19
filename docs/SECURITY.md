# Security Implementation

IMPLEMENTED: loopback peer enforcement, external Host/Origin/forwarding-header rejection, PBKDF2-SHA256 password hashing, 12-hour expiring sessions, HttpOnly bearer/cookie session support, OWNER/ADMIN/EDITOR/VIEWER role values, workspaces, workspace membership tables, and secret-free REST URL handling.

PARTIAL: role and workspace enforcement is server-side for session presence but is not yet applied to every resource domain. Complete RBAC must be expanded before multi-user deployment.

Kafka status, event-inspection, and DLQ endpoints use the normal authentication hook. They are not yet scoped to a workspace; do not treat the current workspace tables as tenant isolation.

NOT IMPLEMENTED: TLS termination, rate limiting, tenants, and production authentication hardening. Keep MiniFlow on a trusted local machine.
