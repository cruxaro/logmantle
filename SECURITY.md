# Security reporting

Report suspected vulnerabilities privately to the repository owner through your existing private contact channel. If you lack a private contact, ask the owner to establish one before sending reproduction details.

Include the commit or candidate version, affected platform, configuration and the smallest reproduction you can share. Send redacted logs and test data. Keep TLS private keys, credentials, real event payloads and production configuration out of reports.

The [threat model](THREAT_MODEL.md) defines the trust and failure boundaries. Run `make security` to scan the production executable and public Go client and `make release-audit` to verify native dependency notices and check tracked history for common credential signatures. The audit results describe the checks that ran.
