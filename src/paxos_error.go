package paxocache

import "fmt"

type PaxosErrorCode int
const (
	PAXOS_ERROR_PARTITION_ALREADY_INITTED = iota
)

type PaxosError struct {
	code PaxosErrorCode
	partition string
}

func (this *PaxosError) Error() string {
	return fmt.Sprintf("Partition already initted: %s", this.partition)
}

func (this *PaxosError) Is(target error) bool {
	casted, ok := target.(*PaxosError)
	return ok && casted.code == this.code
}

var ErrPartitionAlreadyInitted = &PaxosError{
	PAXOS_ERROR_PARTITION_ALREADY_INITTED, "",
}
