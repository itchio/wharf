package pwr

import (
	"context"
	"fmt"
	"strings"

	"github.com/itchio/headway/state"
	"github.com/itchio/httpkit/eos"
	"github.com/itchio/httpkit/eos/option"
	"github.com/itchio/lake/tlc"
)

// A LockMap is an array of channels, corresponding to file indices
// of a container. If set, a healer must attempt to receive from the
// corresponding channel before starting to heal a file. Users of healers
// should generally pass an array of fresh channels and close them once
// the file becomes available for healing.
type LockMap []chan any

func NewLockMap(container *tlc.Container) LockMap {
	lockMap := make([]chan any, len(container.Files))
	for i := range lockMap {
		lockMap[i] = make(chan any)
	}
	return lockMap
}

// A Healer consumes wounds and tries to repair them by creating
// directories, symbolic links, and writing the correct data into files.
type Healer interface {
	WoundsConsumer

	SetConsumer(consumer *state.Consumer)
	SetLockMap(lockmap LockMap)
	TotalHealed() int64
}

// An ArchiveOpener opens the archive a healer repairs from. consumer
// receives progress and retry messages while the archive is read. It must
// return a file or an error. The healer calls it at most once, only when a
// file needs healing, and closes the file when done.
type ArchiveOpener func(ctx context.Context, consumer *state.Consumer) (eos.File, error)

// OpenArchivePath returns an ArchiveOpener for a local path or an http(s)
// URL, opened with eos.Open.
func OpenArchivePath(path string) ArchiveOpener {
	return func(ctx context.Context, consumer *state.Consumer) (eos.File, error) {
		return eos.Open(ctx, path, option.WithConsumer(consumer))
	}
}

// ParseHealSpec takes a spec of the form "type,location" and returns an
// opener for the archive it names. Only "archive,<path or URL>" is
// supported.
func ParseHealSpec(spec string) (ArchiveOpener, error) {
	tokens := strings.SplitN(spec, ",", 2)
	if len(tokens) != 2 {
		return nil, fmt.Errorf("Invalid healer spec: expected 'type,url' but got '%s'", spec)
	}

	healerType := tokens[0]
	healerURL := tokens[1]

	switch healerType {
	case "archive":
		return OpenArchivePath(healerURL), nil
	case "manifest":
		return nil, fmt.Errorf("Manifest healer: stub")
	}

	return nil, fmt.Errorf("Unknown healer type %s", healerType)
}

// NewHealer takes a spec (see ParseHealSpec) and a target folder and
// returns a healer that knows how to repair target from spec.
func NewHealer(spec string, target string) (Healer, error) {
	open, err := ParseHealSpec(spec)
	if err != nil {
		return nil, err
	}
	return &ArchiveHealer{
		Open:   open,
		Target: target,
	}, nil
}
