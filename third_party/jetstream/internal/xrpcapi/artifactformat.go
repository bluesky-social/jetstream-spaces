package xrpcapi

func artifactFormatVersion(version uint16) uint16 {
	if version == 0 {
		return 1
	}
	return version
}
