package client

import "github.com/THUIGinX/IGinX-client-go/rpc"

// InsertOption customizes an insert request.
type InsertOption interface {
	applyInsert(*insertOptions)
}

// QueryOption customizes a query request.
type QueryOption interface {
	applyQuery(*filterOptions)
}

// DeleteOption customizes a request that deletes columns or the data in them.
type DeleteOption interface {
	applyDelete(*filterOptions)
}

// TagOption is accepted wherever columns can be filtered by their tags.
type TagOption interface {
	QueryOption
	DeleteOption
}

// PrecisionOption is accepted wherever a request carries keys to be read as timestamps.
type PrecisionOption interface {
	InsertOption
	QueryOption
}

type insertOptions struct {
	precision *rpc.TimePrecision
}

type filterOptions struct {
	precision  *rpc.TimePrecision
	tagsList   []map[string][]string
	filterType *rpc.TagFilterType
}

type timePrecisionOption rpc.TimePrecision

func (o timePrecisionOption) applyInsert(opts *insertOptions) {
	opts.precision = rpc.TimePrecisionPtr(rpc.TimePrecision(o))
}

func (o timePrecisionOption) applyQuery(opts *filterOptions) {
	opts.precision = rpc.TimePrecisionPtr(rpc.TimePrecision(o))
}

// WithTimePrecision sets the unit of the keys in the request. Without it the server applies its
// own default, which is nanoseconds.
func WithTimePrecision(precision rpc.TimePrecision) PrecisionOption {
	return timePrecisionOption(precision)
}

type tagsListOption []map[string][]string

func (o tagsListOption) applyQuery(opts *filterOptions)  { opts.tagsList = o }
func (o tagsListOption) applyDelete(opts *filterOptions) { opts.tagsList = o }

// WithTagsList filters columns by several groups of tags. It replaces the single group that can be
// given as a parameter of some methods.
func WithTagsList(tagsList []map[string][]string) TagOption {
	return tagsListOption(tagsList)
}

type tagFilterTypeOption rpc.TagFilterType

func (o tagFilterTypeOption) applyQuery(opts *filterOptions) {
	opts.filterType = rpc.TagFilterTypePtr(rpc.TagFilterType(o))
}

func (o tagFilterTypeOption) applyDelete(opts *filterOptions) {
	opts.filterType = rpc.TagFilterTypePtr(rpc.TagFilterType(o))
}

// WithTagFilterType sets how the groups of tags are combined. Without it the server uses
// TagFilterType_Or, which only looks at the first value of each tag.
//
// TagFilterType_WithoutTag selects the columns that have no tag and needs no tags to be given.
func WithTagFilterType(filterType rpc.TagFilterType) TagOption {
	return tagFilterTypeOption(filterType)
}

func newInsertOptions(options []InsertOption) *insertOptions {
	opts := &insertOptions{}
	for _, option := range options {
		option.applyInsert(opts)
	}
	return opts
}

func newQueryOptions(tags map[string][]string, options []QueryOption) *filterOptions {
	opts := &filterOptions{tagsList: singleTagGroup(tags)}
	for _, option := range options {
		option.applyQuery(opts)
	}
	opts.normalize()
	return opts
}

func newDeleteOptions(tags map[string][]string, options []DeleteOption) *filterOptions {
	opts := &filterOptions{tagsList: singleTagGroup(tags)}
	for _, option := range options {
		option.applyDelete(opts)
	}
	opts.normalize()
	return opts
}

func singleTagGroup(tags map[string][]string) []map[string][]string {
	if len(tags) == 0 {
		return nil
	}
	return []map[string][]string{tags}
}

// normalize sends a filter exactly when there is one. The server only looks at the filter type if
// the list of tags is present, so WithoutTag has to come with a list, though an empty one.
func (o *filterOptions) normalize() {
	if o.filterType != nil && *o.filterType == rpc.TagFilterType_WithoutTag {
		o.tagsList = []map[string][]string{}
	} else if len(o.tagsList) == 0 {
		o.tagsList = nil
		o.filterType = nil
	}
}
