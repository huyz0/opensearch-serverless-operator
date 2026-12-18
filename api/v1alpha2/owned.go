package v1alpha2

// OwnedSettingKeys are the node settings the operator sets itself. The CEL
// rule on NodeSettings and SecretSettings refuses them, and a test holds the
// rule and these lists to the same keys.
var OwnedSettingKeys = []string{
	"node.name",
	"cluster.name",
	"node.attr.zone",
	"network.host",
	"http.host",
	"http.port",
	"transport.host",
	"transport.port",
	"serverless.node.roles",
	"serverless.node.advertise_addr",
	"serverless.node.base",
	"serverless.node.http_addr",
	"serverless.node.transport_addr",
	"serverless.node.store",
	"serverless.node.fs_root",
	"serverless.node.memory_bytes",
	"serverless.node.page_cache_dir",
	"serverless.node.page_cache_bytes",
	"serverless.node.plugins",
	"serverless.node.plugins_dir",
	"serverless.node.plugins_state_dir",
	"serverless.node.security",
	"serverless.node.security_admin_user",
	"serverless.node.security_admin_hash",
	"serverless.node.edge_tls_addr",
	"serverless.node.edge_tls_cert",
	"serverless.node.edge_tls_key",
	"serverless.node.edge_tls_client_ca",
	"serverless.node.edge_h2c_addr",
	"serverless.node.edge_grpc_addr",
	"serverless.node.edge_h3_addr",
	"serverless.node.s3_access_key",
	"serverless.node.s3_bucket",
	"serverless.node.s3_endpoint",
	"serverless.node.s3_region",
	"serverless.node.s3_secret_key",
	"serverless.store.type",
	"serverless.store.path",
	"serverless.store.bucket",
	"serverless.store.region",
	"serverless.store.endpoint",
	"serverless.store.path_style_access",
	"serverless.membership.provider",
}

// OwnedSettingPrefixes are refused the same way: every key under them is the
// operator's, and a force. key would replace one of the operator's keys.
var OwnedSettingPrefixes = []string{
	"path.",
	"force.",
	"serverless.membership.kubernetes.",
	"serverless.membership.k8s.",
}
