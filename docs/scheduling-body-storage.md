# Scheduled message body storage

By default a scheduled message is stored whole in the scheduling engine (native PostgreSQL, Hangfire or Quartz). With a **body store** a large message is kept in
a directory or volume instead, and the engine keeps a small reference. Design: [ADR 013](adr/013-scheduled-body-storage.md).

## Settings

| Setting | Default | Meaning |
| --- | --- | --- |
| `SchedulingOptions.InlineMaxBytes` / `Scheduling:BodyStore:InlineMaxBytes` | 262144 | Envelopes larger than this go to the body store (ignored without a store). |
| `SchedulingOptions.MaxBodyBytes` / `Scheduling:BodyStore:MaxBodyBytes` | unlimited | Largest message accepted at all, store or no store. Larger: `ScheduleBodyTooLargeException`, HTTP `413 body_too_large`. |
| `Scheduling:BodyStore:Type` (gateway) | `inline` | `inline`, `server-storage`, `azure-blob` or `aws-s3`. |
| `Scheduling:BodyStore:Path` (gateway) | none | Directory for `server-storage`. Required for that type. |

## Server storage (a directory)

```csharp
services.AddFileSystemBodyStore(o => o.Path = "/var/lib/polytransit/bodies");   // package PolyTransit.Scheduling.BodyStore.FileSystem
services.AddPostgresScheduling(connection, configureScheduling: o => o.InlineMaxBytes = 64 * 1024);
```

Register the **same store in every process that schedules and every process that dispatches** (your service, `Scheduler.Worker`, the Hangfire server, the Quartz
node, the gateway). The directory must be durable and shared by all of them: a mounted volume, a network share, or a persistent volume claim. A container's
writable layer is lost on restart, and a schedule whose body is gone fails at its due time (the dispatch error names the missing body).

The gateway reads the same settings from configuration, for example `Scheduling__BodyStore__Type=server-storage`, `Scheduling__BodyStore__Path=/data/bodies`
and a volume mounted at `/data/bodies`. Each gateway request is also limited by `Gateway__MaxBodyBytes` (1 MiB by default): raise it if requests may be larger.

## Deploying the directory store

The directory must be **durable** and **the same directory for every process that schedules or dispatches** (your services, `Scheduler.Worker`, Hangfire servers, Quartz nodes, the gateway). Each process needs read, write and delete rights on it; nothing else may write into it.

- **Linux:** a dedicated directory such as `/var/lib/polytransit/bodies`, owned by the service account (`install -d -o polytransit -g polytransit -m 750 /var/lib/polytransit/bodies`). Several hosts need a shared filesystem (NFS, CephFS, EFS); local disks are only right for a single host. Use a filesystem with atomic rename (every common one).
- **Windows:** a directory such as `D:\PolyTransit\Bodies` (or a UNC share for several hosts), with *Modify* granted to the service account (`icacls D:\PolyTransit\Bodies /grant "DOMAIN\svc-polytransit:(OI)(CI)M"`). Keep it out of folders that a sync or backup agent holds open. Set `Scheduling__BodyStore__Path` / `o.Path` with the full path.
- **Docker:** mount a named volume or bind mount, and point `Scheduling__BodyStore__Path` at the mount. `docker compose --profile bodystore up -d --build --wait` starts the gateway with the `schedule-bodies` volume (set `POLYTRANSIT_BODY_INLINE_MAX_BYTES=16` to see even small messages stored). A container's own filesystem is lost with the container: always mount a volume.
- **Kubernetes:** a `ReadWriteMany` persistent volume claim when more than one pod schedules or dispatches (a `ReadWriteOnce` claim only works for a single pod):

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata: { name: polytransit-schedule-bodies }
spec:
  accessModes: [ReadWriteMany]
  resources: { requests: { storage: 5Gi } }
---
# in each Deployment that schedules or dispatches
spec:
  template:
    spec:
      securityContext: { fsGroup: 10001 }          # so a non-root user can write the volume
      containers:
        - name: gateway
          env:
            - { name: Scheduling__BodyStore__Type, value: server-storage }
            - { name: Scheduling__BodyStore__Path, value: /data/bodies }
          volumeMounts: [{ name: bodies, mountPath: /data/bodies }]
      volumes:
        - { name: bodies, persistentVolumeClaim: { claimName: polytransit-schedule-bodies } }
```

Back the directory up with the scheduling database: a restored database whose bodies are missing fails those schedules at their due time.

## Health and metrics

A configured body store is part of the gateway's `/health/ready` (it writes, reads back and deletes a tiny probe body; the result is cached for 30 seconds and the probe times out after 10, so frequent probes do not become frequent storage calls, and the probe is not counted in the metrics). In your own service add it with `services.AddHealthChecks().AddScheduledBodyStoreCheck()`.

Metrics are on the meter `PolyTransit.Scheduling` (`AddMeter("PolyTransit.Scheduling")` with OpenTelemetry), recorded for every store type, never with keys or contents:

| Metric | Tags | Meaning |
| --- | --- | --- |
| `polytransit.scheduling.body_store.operations` | `store`, `operation` (write/read/delete/list), `outcome` (ok/missing/error/incomplete) | Operations. A rising `read`/`missing` or `error` means schedules are failing to dispatch. |
| `polytransit.scheduling.body_store.duration` (s) | same | Operation latency. |
| `polytransit.scheduling.body_store.bytes` | `store`, `direction` (written/read) | Body bytes moved. |
| `polytransit.scheduling.body_store.swept` | `store` | Bodies the sweeper removed. |

## Azure Blob Storage

```csharp
services.AddAzureBlobBodyStore(o =>
{
    o.ServiceUri = new Uri("https://myaccount.blob.core.windows.net");   // managed identity / workload identity / developer sign-in
    o.Container = "polytransit-schedule-bodies";
});
```

Package `PolyTransit.Scheduling.BodyStore.Azure`. Authenticate with `ServiceUri` (uses `DefaultAzureCredential`, preferred) or a `ConnectionString` (also the Azurite emulator string for local development). The identity needs
**Storage Blob Data Contributor** on the container (read, write, delete, list). With `CreateContainerIfMissing` (default) the container is created on first write, which also needs permission to create containers;
set it to `false` when the container is provisioned for you. Blob uploads are atomic, so a reader sees a whole body or none. Use a container only PolyTransit writes to: the sweeper treats keys it did not write as foreign and leaves them alone, but an unrelated container is still not a good home.

Gateway configuration:

```
Scheduling__BodyStore__Type=azure-blob
Scheduling__BodyStore__Azure__ServiceUri=https://myaccount.blob.core.windows.net
Scheduling__BodyStore__Azure__Container=polytransit-schedule-bodies
# or Scheduling__BodyStore__Azure__ConnectionString=... ; Scheduling__BodyStore__Azure__CreateContainerIfMissing=false
```

Do not put an account key in a file you commit; pass the connection string as a secret, or better use the managed identity.

## AWS S3 (and S3-compatible)

```csharp
services.AddAwsS3BodyStore(o =>
{
    o.Bucket = "my-polytransit-bodies";   // must already exist
    o.Region = "eu-west-1";
    o.Prefix = "polytransit/bodies/";     // optional: share a bucket
});
```

Package `PolyTransit.Scheduling.BodyStore.Aws`. Credentials come from the standard AWS chain (environment, shared profile, IAM role, EKS IRSA / pod identity); give a key pair only for S3-compatible services. The identity needs
`s3:PutObject`, `s3:GetObject`, `s3:DeleteObject` and `s3:ListBucket` on the bucket (and prefix). Without `s3:ListBucket` a missing object reads as 403 instead of 404, and the sweeper cannot list.
S3 writes are atomic and reads-after-writes are strongly consistent. For an S3-compatible server (MinIO, Ceph, Cloudflare R2, ...) set `ServiceUrl` (and usually `ForcePathStyle`); then `Region` is used only as the signing region.
With a `Prefix`, only keys under it are listed, read or removed.

Gateway configuration:

```
Scheduling__BodyStore__Type=aws-s3
Scheduling__BodyStore__Aws__Bucket=my-polytransit-bodies
Scheduling__BodyStore__Aws__Region=eu-west-1
# optional: Aws__Prefix, Aws__ServiceUrl, Aws__ForcePathStyle=true, Aws__AccessKey / Aws__SecretKey (pass as secrets)
```

## Cleanup sweeper

```csharp
services.AddScheduledBodySweeper(o => { o.Interval = TimeSpan.FromHours(1); o.MinAge = TimeSpan.FromHours(1); });
```

Run it in one process (or several; removal is idempotent) that has the store and the scheduling provider registered. In the gateway set
`Scheduling__BodyStore__Sweeper__Enabled=true` (optional `Sweeper__Interval`, `Sweeper__MinAge`, `Sweeper__UnknownMinAge` as `hh:mm:ss`). `MinAge` must comfortably exceed the longest create call, so a create still in flight is never mistaken for an orphan. A body whose key the sweeper did not write is never removed. The sweeper must use the **same scheduling database and the same store** as the schedulers: against another database every schedule looks unknown, so bodies the provider does not know are only removed after the longer `UnknownMinAge` (1 day). Owners longer than 48 bytes are keyed by a hash: their bodies are removed on cancel but not swept.

## Behaviour to know

- A body is written before its schedule exists. An idempotent replay or a conflict removes the extra body; a creation that failed in an unknown way keeps it (it may have been applied).
- Cancelling a schedule removes its body at once (a failed removal is left to the sweeper).
- Bodies are kept after dispatch (a redelivery needs them) until the **sweeper** removes them: it deletes bodies of dispatched or cancelled schedules and of schedules the engine no longer knows (retention purge, or a create that never committed), at least `MinAge` (1 hour) after they were written. Scheduled, dispatching and failed schedules keep their body (a failed one until the engine purges it).
- Dispatch checks the stored size and SHA-256; a body that was changed or truncated is never published.
