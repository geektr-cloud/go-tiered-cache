package fs

// Option configures a Cache or Store.
type Option func(*options)

type options struct {
	sync bool
}

// WithSync controls file syncing. A Cache syncs after each successful WriteAt
// and before a hard-link handoff. A Store syncs its temporary file before
// publishing it. It does not sync the containing directory.
func WithSync(enabled bool) Option {
	return func(o *options) {
		o.sync = enabled
	}
}

func resolveOptions(opts []Option) options {
	var o options
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	return o
}
