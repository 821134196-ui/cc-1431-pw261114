# Edge gateway configuration — rendered from the SHARED bundle
# bundle={{BUNDLE_VERSION}} revision={{TEMPLATE_REVISION}}
# This same template renders for both 测试 and 预发; the resource name
# `edge-gateway` is identical in each environment's namespace.
apiVersion: config.local/v1
kind: GatewayConfig
metadata:
  name: edge-gateway
  namespace: {{ENV_ID}}
  labels:
    app: edge-gateway
    env: {{ENV_ID}}
    env_tag: {{ENV_SHORT}}
    cluster: {{CLUSTER}}
    template_revision: {{TEMPLATE_REVISION}}
spec:
  instance_id: cfg-edge-gateway-{{ENV_SHORT}}
  display_name: {{ENV_DISPLAY}} edge gateway
  listen:
    host: 0.0.0.0
    port: 8080
  upstream:
    host: edge-{{ENV_ID}}.{{ENV_DOMAIN}}
    port: 8443
  replicas: {{REPLICAS}}
  log_level: {{LOG_LEVEL}}
  env_uuid_prefix: {{ENV_UUID_PREFIX}}
