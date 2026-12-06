# ADR 0008. Compose volume and credentials boundaries

Status: accepted for M7

Use a dedicated bridge with one static address per voter. Publish only client ports on host loopback. Health and readiness probes run from inside containers so operator listeners retain the runtime loopback restriction.

Use separate data and runtime credential volumes for each voter. A disconnected one-off container sets ownership and receives only the intended voter's credential files over stdin. The runtime mounts that credential volume read-only and runs without root or Linux capabilities. The two demonstration authority keys are kept in memory during issuance. Client credentials stay on the host.

Use a randomized Compose project name persisted in the private state directory. Verify volume and project labels before cleanup. Container creation and startup operate separately from starting the fresh voter state. A local image and host credential staging files can be retained for inspection after project cleanup.
