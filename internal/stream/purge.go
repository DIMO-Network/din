package stream

import (
	"context"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"
)

// PurgeSubject removes every WAL message of one cloudevent subject (a car
// DID), across all event types, from the partition stream that owns it.
//
// It purges only when sanitizeToken(ceSubject) == ceSubject. A sanitized
// token can collide with another subject (dots become '-'), so for such a
// subject a purge could delete a different vehicle's messages; it returns
// purged=false, err=nil and the caller logs the skip. did:dimo DIDs are
// [a-z2-7:] and always pass.
func PurgeSubject(ctx context.Context, js jetstream.JetStream, ceSubject string, partitions int) (bool, error) {
	if partitions <= 0 {
		partitions = 1
	}
	tok := sanitizeToken(ceSubject)
	if tok != ceSubject {
		return false, nil
	}
	filter := fmt.Sprintf("%s.*.%s", SubjectRoot, tok)
	if partitions > 1 {
		filter += fmt.Sprintf(".p%03d", Partition(ceSubject, partitions))
	}
	name := StreamNameFor(Partition(ceSubject, partitions), partitions)
	s, err := js.Stream(ctx, name)
	if err != nil {
		return false, fmt.Errorf("opening stream %s: %w", name, err)
	}
	if err := s.Purge(ctx, jetstream.WithPurgeSubject(filter)); err != nil {
		return false, fmt.Errorf("purging %s on %s: %w", filter, name, err)
	}
	return true, nil
}
