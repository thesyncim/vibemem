package genmigrate

import "fmt"

// InstallState summarizes the state-root fields checked at the writer-exclusive
// migration install boundary.
type InstallState struct {
	StoreID                      [16]byte
	Generation                   uint64
	NextLogicalID                uint64
	PrimaryRoot                  PageRef
	MigrationManifestOffset      uint64
	MigrationInstalledGeneration uint64
}

// InstallRequest carries the preconditions and commit hooks for
// PublishStagedStateConditional.
type InstallRequest struct {
	Active             bool
	TxStoreID          [16]byte
	TxGeneration       uint64
	TxNextLogicalID    uint64
	Current            InstallState
	Target             InstallState
	LogicalFieldsEqual bool
	Descriptor         []byte
	ValidateDescriptor DecodePublicationFunc
	SetDescriptor      func(descriptor []byte) error
	PublishConditional func(expectedCurrentGeneration uint64) error
}

// PublishStagedStateConditional enforces the short writer-exclusive
// installation boundary for an already fsynced, unreachable generation.
// It preserves all logical fields, permits only physical roots to change,
// requires the install marker to match target generation, requires a valid
// topology-only (zero-mutation) publication descriptor, and invokes conditional
// publication against current.Generation.
func PublishStagedStateConditional(req InstallRequest) error {
	if !req.Active || len(req.Descriptor) == 0 ||
		req.Current.Generation == 0 ||
		req.Target.Generation != req.Current.Generation+1 ||
		req.Target.StoreID != req.Current.StoreID ||
		req.Target.StoreID != req.TxStoreID ||
		req.Target.Generation != req.TxGeneration ||
		req.Target.NextLogicalID != req.TxNextLogicalID ||
		req.Target.PrimaryRoot == (PageRef{}) ||
		req.Current.MigrationManifestOffset == 0 ||
		req.Current.MigrationInstalledGeneration != 0 ||
		req.Target.MigrationInstalledGeneration != req.Target.Generation ||
		!req.LogicalFieldsEqual ||
		req.ValidateDescriptor == nil ||
		req.SetDescriptor == nil ||
		req.PublishConditional == nil {
		return fmt.Errorf("%w: staged state install", ErrInvalidWrite)
	}
	mutations, err := req.ValidateDescriptor(req.Descriptor, func([]byte) error {
		return fmt.Errorf("%w: staged install descriptor", ErrInvalidWrite)
	})
	if err != nil {
		return err
	}
	if mutations != 0 {
		return fmt.Errorf("%w: staged install descriptor", ErrInvalidWrite)
	}
	if err := req.SetDescriptor(req.Descriptor); err != nil {
		return err
	}
	return req.PublishConditional(req.Current.Generation)
}
