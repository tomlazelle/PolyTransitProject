-- Development only: the two logins the dashboard needs (they must differ), as members of the group roles docs/dashboard-audit-postgres.sql creates.
CREATE ROLE dashboard_app LOGIN PASSWORD 'dev-only-audit-writer' IN ROLE dashboard_audit_writer;
CREATE ROLE dashboard_retention LOGIN PASSWORD 'dev-only-audit-retention' IN ROLE dashboard_audit_retention;
