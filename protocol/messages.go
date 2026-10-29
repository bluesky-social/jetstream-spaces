package protocol

// ListManagedSpacesParams selects one page from the app catalogue.
type ListManagedSpacesParams struct {
	Limit  int    `json:"limit,omitempty"`
	Cursor string `json:"cursor,omitempty"`
}

// ListManagedSpacesResult contains sorted unique space references.
type ListManagedSpacesResult struct {
	Spaces   []string `json:"spaces"`
	Revision string   `json:"revision"`
	Cursor   *string  `json:"cursor,omitempty"`
}

// GetAuthorizationParams requests a grant for one managed space.
type GetAuthorizationParams struct {
	Space           string   `json:"space"`
	ExcludeGrantIDs []string `json:"excludeGrantIds,omitempty"`
}

// GetAuthorizationResult contains the app's current authorization decision.
type GetAuthorizationResult struct {
	Space             string  `json:"space"`
	DelegationToken   string  `json:"delegationToken"`
	GrantID           string  `json:"grantId"`
	ClientAttestation *string `json:"clientAttestation,omitempty"`
}

// NotifySpaceAvailableParams identifies a durable availability hint.
type NotifySpaceAvailableParams struct {
	Space string `json:"space"`
}
