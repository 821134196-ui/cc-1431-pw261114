# Background worker configuration — rendered from the SHARED bundle
# bundle={{BUNDLE_VERSION}} revision={{TEMPLATE_REVISION}}
apiVersion: config.local/v1
kind: WorkerConfig
metadata:
  name: background-worker
  namespace: {{ENV_ID}}
  labels:
    app: background-worker
    env: {{ENV_ID}}
    env_tag: {{ENV_SHORT}}
    cluster: {{CLUSTER}}
spec:
  instance_id: cfg-worker-{{ENV_SHORT}}
  display_name: {{ENV_DISPLAY}} background worker
  queue: jobs-{{ENV_ID}}
  concurrency: {{WORKER_CONCURRENCY}}
  heartbeat_interval_seconds: 10
  log_level: {{LOG_LEVEL}}
  env_uuid_prefix: {{ENV_UUID_PREFIX}}
