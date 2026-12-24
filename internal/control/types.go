package control

// Candidate is the normalized token event accepted by the control plane.
// Source is the input adapter name; Key/EventKey preserve source-specific
// dedupe identity before token binding.
type Candidate struct {
	Source          string
	Chain           string
	Token           string
	Key             string
	Symbol          string
	EventKey        string
	MetadataRef     string
	ImageRef        string
	UpstreamGateway string
	EventTS         int64
	SeenMS          int64
	Attempt         int
	ReceivedNS      int64
	QueuedNS        int64
}

type Admission struct {
	Accepted    bool
	Reason      string
	FirstSource string
	FirstMS     int64
	LagMS       int64
}

type ImageRow struct {
	Status    string
	CID       string
	Bytes     int64
	Error     string
	SourceURL string
	UpdatedAt int64
}

type TokenRow struct {
	Chain       string
	Token       string
	Symbol      string
	ImageKey    string
	CID         string
	Status      string
	SourceURL   string
	UpdatedAt   int64
	MetaCID     *string
	MetaStatus  *string
	ReadyMS     *int64
	FirstSource string
}

type RecentToken struct {
	Chain     string
	Token     string
	CID       string
	Status    string
	UpdatedAt int64
}

type RecentImage struct {
	ImageKey  string
	Status    string
	CID       string
	Bytes     int64
	Error     string
	SourceURL string
	UpdatedAt int64
}

type Snapshot struct {
	Counters      map[string]int64
	Images        map[string]int64
	Candidates    int64
	MetadataCache int64
}
