# Security policy

## Reporting a vulnerability

Please **do not open a public issue**. Report privately through GitHub: the repository's **Security** tab, then
**Report a vulnerability** (private vulnerability reporting). Include the affected component and version, the impact,
and steps to reproduce.

You can expect an acknowledgement within a few days. Fixes are released as patch versions and credited in the release
notes unless you prefer otherwise.

## Scope and expectations

* Supported: the latest released version of each package.
* The sample applications and `docker-compose.yml` are for local development: they use default RabbitMQ credentials, an
  unauthenticated Contract Registry and no TLS. Do not expose them to a network you do not trust.
* The Contract Registry API has no authentication by design in this release; put it behind your own gateway.
* Payloads are never written to logs by the framework. A change that logs payloads is a security bug.
