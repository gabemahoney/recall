package config

// TakesCutoverPurge reports whether this kind shows a Cutover Purge in status,
// including before its first cycle. It depends only on the configured kind;
// the runner separately requires the connector's ExhaustiveLister capability.
func (c ConnectorInstanceConfig) TakesCutoverPurge() bool {
	return c.Kind == ConnectorKindSlack
}
