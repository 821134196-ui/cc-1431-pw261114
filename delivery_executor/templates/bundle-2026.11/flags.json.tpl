{
  "_comment": "Feature flags rendered from the SHARED bundle {{BUNDLE_VERSION}}",
  "namespace": "{{ENV_ID}}",
  "flags": {
    "new_checkout_flow": {{FLAG_NEW_CHECKOUT}},
    "pointwise_delivery": true,
    "shared_queue_drain": {{FLAG_SHARED_QUEUE}},
    "env_tag": "{{ENV_SHORT}}",
    "instance_id": "cfg-flags-{{ENV_SHORT}}",
    "cluster": "{{CLUSTER}}",
    "template_revision": "{{TEMPLATE_REVISION}}",
    "env_uuid_prefix": "{{ENV_UUID_PREFIX}}"
  }
}
